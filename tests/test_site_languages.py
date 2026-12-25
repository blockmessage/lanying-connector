import copy
import hashlib
import json
import unittest
from unittest.mock import Mock, patch

import lanying_site_languages as languages


def set_repository_files(repo, files):
    repo.read.side_effect = lambda path, *args, **kwargs: files.get(path)
    repo.request.return_value = {'tree': [
        languages.entry(path, content) for path, content in files.items() if content is not None
    ]}


class SiteLanguagesTest(unittest.TestCase):
    def test_adopt_versioned_growai_without_losing_locale_overrides_or_repeating_commit(self):
        repo = Mock()
        layout = languages.layout_for('zh-hans', {'default_language': 'en', 'overrides': {'en': {}}}, 'zh-hans')
        manifest = {'template': 'seenical', 'repository_version': 1, 'patch_level': 1,
                    **{key: value for key, value in layout.items() if key != 'version'}}
        files = {'book.json': {'plugins': ['extra@1', 'lanying-grow-ai@^1.0.13'],
                               'pluginsConfig': {'lanying-grow-ai': {'sitemap_hostname': 'https://example.test/'}}},
                 'en/book.json': {'title': 'Support', 'pluginsConfig': {'lanying-grow-ai': {'footer_note': 'Help'}}},
                 'zh-hans/book.json': {'title': '支持', 'pluginsConfig': {'lanying-grow-ai': {'footer_note': '帮助'}}}}
        repo.json.side_effect = lambda path, *args, **kwargs: files.get(path)
        repo.read.return_value = None
        repo.request.return_value = {'tree': {'sha': 'tree'}}
        repo.blob.side_effect = lambda content: content
        repo.create_commit.return_value = ('new', 'tree2')
        site = {'language': 'zh-hans', 'custom_site_url': 'https://primary.test/'}
        self.assertEqual('new', languages.adopt_growai_repository(
            repo, 'base', 'master', site, layout, 'seenical.json', manifest))
        changes = repo.create_commit.call_args.args[2]
        self.assertEqual(set(files) | {'seenical.json'}, set(changes))
        for path, old in list(files.items()):
            updated = json.loads(changes[path]['sha'])
            self.assertEqual('https://primary.test/', updated['pluginsConfig']['logo']['url'])
            self.assertEqual(old['pluginsConfig']['lanying-grow-ai'], updated['pluginsConfig']['seenical'])
            self.assertNotIn('lanying-grow-ai', updated['pluginsConfig'])
            self.assertEqual(old.get('title'), updated.get('title'))
            files[path] = updated
        self.assertEqual(['extra@1', languages.SEENICAL_PLUGIN], files['book.json']['plugins'])
        final = json.loads(changes['seenical.json']['sha'])
        self.assertEqual({**manifest, 'patch_level': 2}, final)
        self.assertEqual('new', languages.adopt_growai_repository(
            repo, 'new', 'master', site, layout, 'seenical.json', final))
        repo.create_commit.assert_called_once()

    @patch.object(languages, 'Repository')
    def test_adoption_only_repairs_the_official_formatter_from_local_files(self, template):
        repo = Mock()
        layout = languages.layout_for('en', {'default_language': 'en', 'overrides': {}})
        path = 'scripts/subdirectory_summary.py'
        repo.json.return_value = None
        repo.request.return_value = {'tree': {'sha': 'tree'}}
        repo.blob.side_effect = lambda content: content
        repo.create_commit.return_value = ('new', 'tree2')
        with patch.object(languages, 'LEGACY_SUMMARY_FORMATTER', hashlib.sha256(b'old').hexdigest()):
            for script in (b'old', b'custom'):
                repo.read.side_effect = lambda name, *args, **kw: script if name == path else None
                languages.adopt_growai_repository(repo, 'base', 'master', {'language': 'en'}, layout,
                                                  'seenical.json', {}, book={'plugins': ['lanying-grow-ai']})
                changes = repo.create_commit.call_args.args[2]
                if script == b'old':
                    self.assertEqual((languages.LEGACY_TEMPLATE / path).read_bytes(), changes[path]['sha'])
                else:
                    self.assertNotIn(path, changes)
        template.assert_not_called()

    def test_combined_layout_save_keeps_manifest_fields_and_batch_language(self):
        settings = {'default_language': 'zh-hans', 'overrides': {'en': {}}}
        site = {'language': 'zh-hans', 'site_languages': settings, 'site_template': 'seenical'}
        layout = languages.layout_for('zh-hans', settings, 'zh-hans')
        manifest = {k: v for k, v in layout.items() if k != 'version'}
        manifest.update(template='seenical', repository_version=1, extra='keep')
        repo = Mock()
        books = {'book.json': {'plugins': ['seenical@1.0.1'], 'pluginsConfig': {'seenical': {}}}}
        repo.json.side_effect = lambda path, *_args, **_kwargs: books.get(path)
        set_repository_files(repo, {'en/README.md': b'# Home', 'zh-hans/README.md': b'# Home'})
        repo.blob.side_effect = lambda data: data
        with patch.object(languages, 'read_repository_manifest', return_value=manifest):
            current, path, _ = languages.read_site_layout(repo, 'head', site)
        new_site = {**site, 'site_languages': {**settings, 'default_language': 'en'}}
        languages.sync(repo, 'main', '', 'head', current, new_site, lambda s, b, c: b, None,
                       previous=languages.book_sync_state(site), manifest=manifest, layout_path=path)
        plugin_patch = repo.commit.call_args.kwargs['patch_entries']
        self.assertEqual({'book.json', 'seenical.json'}, set(plugin_patch))
        books['book.json'] = json.loads(plugin_patch['book.json']['sha'])
        self.assertEqual(['seenical@^1.0.2'], books['book.json']['plugins'])
        entries = repo.commit.call_args.args[1]
        self.assertNotIn('site-layout.json', entries)
        updated = json.loads(entries['seenical.json']['sha'])
        self.assertEqual('keep', updated['extra'])
        self.assertNotIn('version', updated)
        self.assertEqual('seenical', updated['template'])
        self.assertEqual(1, updated['repository_version'])
        stamped = json.loads(plugin_patch['seenical.json']['sha'])
        self.assertEqual({**updated, 'patch_level': 1}, stamped)
        with patch.object(languages, 'read_repository_manifest', return_value=stamped):
            current, path, _ = languages.read_site_layout(repo, 'head', site)
        languages.sync(repo, 'main', '', 'head', current, new_site, lambda s, b, c: b, None,
                       previous=languages.book_sync_state(new_site), manifest=stamped, layout_path=path)
        self.assertEqual({}, repo.commit.call_args.args[1])
        self.assertEqual({}, repo.commit.call_args.kwargs['patch_entries'])
        self.assertEqual('/', current['languages']['en']['public_path'])
        self.assertEqual('zh-hans', languages.release_language(current, {'article_language': 'zh-hans'}, 'en'))
        books['site-layout.json'] = layout
        with patch.object(languages, 'read_repository_manifest', return_value=stamped):
            effective, path, loaded = languages.read_site_layout(repo, 'head', site)
        self.assertEqual((layout, 'site-layout.json', stamped), (effective, path, loaded))
        self.assertEqual('zh-hans', effective['default_language'])
        self.assertEqual('en', stamped['default_language'])

    def test_delete_only_confirmed_locale_and_keep_default_at_root(self):
        for deleted, kept in [('zh-hans', 'en'), ('en', 'zh-hans')]:
            with self.subTest(deleted=deleted):
                original = {'language': 'zh-hans', 'site_languages': {'default_language': kept, 'overrides': {'en': {}}}}
                layout = languages.layout_for('zh-hans', original['site_languages'], kept)
                site = {'language': kept, 'name': 'Site', 'site_languages': {'default_language': kept, 'overrides': {}}}
                repo = Mock()
                files = {f'{code}/{name}': b'keep' for code in (deleted, kept)
                         for name in ('README.md', 'wiki/article.md', 'assets/logo.png')}
                set_repository_files(repo, files)
                repo.json.side_effect = lambda path, *args, **kwargs: (
                    {'language': 'zh-hans', 'pluginsConfig': {'seenical': {}}} if path == 'book.json' else {})
                repo.blob.side_effect = lambda content: content
                args = (repo, 'master', '', 'head', layout, site, lambda setting, book, fields: book, None)
                with self.assertRaisesRegex(ValueError, 'cannot be removed'):
                    languages.sync(*args)
                languages.sync(*args, delete_languages=[deleted])
                entries = repo.commit.call_args.args[1]
                self.assertEqual([deleted], [path for path, item in entries.items() if item['sha'] is None])
                self.assertEqual('tree', entries[deleted]['type'])
                self.assertNotIn(f'{kept}/wiki/article.md', entries)
                self.assertNotIn(f'{kept}/assets/logo.png', entries)
                updated = json.loads(entries['site-layout.json']['sha'])
                self.assertEqual({kept: {'source_dir': kept, 'public_path': '/'}}, updated['languages'])
                self.assertNotIn(deleted, entries['LANGS.md']['sha'].decode())
                with self.assertRaisesRegex(ValueError, 'not enabled'):
                    languages.release_language(updated, {'article_language': deleted}, kept)

    def test_patch_only_replaces_the_known_deployment_workflow(self):
        path = '.github/workflows/build.yml'
        old = b'push:\n      - master\npull_request:\n      - master\nold callback\n'
        new = (languages.LEGACY_TEMPLATE / path).read_bytes()
        with patch.object(languages, 'LEGACY_WORKFLOW_SHA256', hashlib.sha256(old).hexdigest()):
            updated = languages.updated_deployment_workflow(old.replace(b'master', b'main'), 'main')
            self.assertEqual(new.replace(b'      - master\n', b'      - main\n', 2), updated)
            for content in (new, old + b'custom step', old.replace(b'master', b'main', 1), None):
                self.assertIsNone(languages.updated_deployment_workflow(content, 'main'))

    def test_asset_priority_patches_official_builder_once_on_single_and_multilingual_sites(self):
        path = 'scripts/language_layout.py'
        script = (b'def finalize():\n    for item in source:\n' + languages.LEGACY_ASSET_COLLISION
                  + b'    for new in files:\n        pass\n')
        repo = Mock()
        repo.blob.side_effect = lambda data: data
        files = {path: script}
        set_repository_files(repo, files)
        repo.json.return_value = {}
        site = {'language': 'en', 'site_template': 'seenical'}
        manifest = {'template': 'seenical', 'repository_version': 1, 'patch_level': 2}
        with patch.object(languages, 'COMBINED_LAYOUT_BUILDER', hashlib.sha256(script).hexdigest()):
            for overrides in ({}, {'ja': {}}):
                layout = languages.layout_for('en', {'default_language': 'en', 'overrides': overrides}, 'en')
                def apply():
                    return languages.repository_patches(repo, 'head', 'main', site, layout, 'seenical.json', manifest,
                                                        book={'plugins': ['seenical']}, root_tree={'tree': []})
                files[path] = script
                updates = apply()
                self.assertEqual({path}, set(updates))
                files[path] = updates[path]['sha']
                self.assertIn(languages.LOCAL_ASSET_PRECEDENCE, files[path])
                self.assertEqual({}, apply())
                previous = languages.with_asset_precedence(script)
                files[path] = previous
                self.assertEqual({}, apply())
                files[path] = previous + b'# custom build\n'
                self.assertEqual({}, apply())
                files[path] = script + b'# custom build\n'
                self.assertEqual({}, apply())

    def test_native_build_upgrade_installs_the_make_target_and_helper_together(self):
        makefile = b'build:\n\t$(GITBOOK) build\n\t$(MAKE) refine\n'
        files = {'Makefile': makefile}
        repo = Mock()
        set_repository_files(repo, files)
        with patch.object(languages, 'TEMPLATE_MAKEFILE_SHA256', hashlib.sha256(makefile).hexdigest()):
            changes = {}
            languages.patch_native_build(repo, 'head', changes)
            self.assertEqual((languages.LEGACY_TEMPLATE / languages.NATIVE_BUILD_SCRIPT).read_bytes(),
                             changes[languages.NATIVE_BUILD_SCRIPT])
            self.assertIn(b'python3 scripts/build_languages.py $(GITBOOK)', changes['Makefile'])
            for current in (changes, {'Makefile': makefile + b'# custom'},
                            {'Makefile': makefile, languages.NATIVE_BUILD_SCRIPT: b'custom helper'}):
                with patch.dict(files, current):
                    retry = {}
                    languages.patch_native_build(repo, 'head', retry)
                    self.assertEqual({}, retry)

    def test_current_patch_level_updates_only_official_workflow_once(self):
        path = '.github/workflows/build.yml'
        layout = languages.layout_for('en', {'default_language': 'en', 'overrides': {}})
        manifest = {'template': 'seenical', 'repository_version': 1, 'patch_level': 2}
        repo = Mock()
        repo.blob.side_effect = lambda content: content
        def apply():
            return languages.repository_patches(repo, 'sha', 'master', {'language': 'en'}, layout,
                                                'seenical.json', manifest, book={'plugins': ['seenical']})
        with patch.object(languages, 'GITHUB_WAIT_WORKFLOW_SHA256', hashlib.sha256(b'old wait').hexdigest()):
            repo.read.return_value = b'old wait'
            updated = apply()
            self.assertEqual({path}, set(updated))
            repo.read.return_value = updated[path]['sha']
            self.assertEqual({}, apply())
            repo.read.return_value = b'old wait with custom steps'
            self.assertEqual({}, apply())

    @patch.object(languages, 'LEGACY_LAYOUT_BUILDERS', {hashlib.sha256(b'old renderer\ndef main():\nold reader').hexdigest()})
    @patch.object(languages, 'TEMPLATE_MAKEFILE_SHA256', hashlib.sha256(b'make').hexdigest())
    def test_repository_patch_can_be_reverted_independently_of_settings(self):
        from test_grow_ai_patch import load_grow_ai
        transform = load_grow_ai().transform_site_to_book_json
        site = {'name': 'Docs', 'language': 'zh-hans', 'footer_note': 'New note', 'site_template': 'seenical'}
        old_site = {**site, 'footer_note': 'Old note'}
        layout = languages.layout_for('zh-hans', {'default_language': 'zh-hans', 'overrides': {}})
        del layout['legacy_root_language']  # First-generation sites keep articles below /zh-hans/.
        layout['extra'] = {'keep': True}
        script_path = 'scripts/language_layout.py'
        files = {
            'book.json': json.dumps({'plugins': ['other@2', 'seenical@1.0.0'],
                                     'pluginsConfig': {'seenical': {'keep': 'yes'}, 'other': {'key': 2}}}).encode(),
            'zh-hans/book.json': b'{"title": "Original title"}',
            'zh-hans/README.md': b'# My home',
            'site-layout.json': json.dumps(layout).encode(),
            '.bookignore': b'/private',
            'Makefile': b'make',
            script_path: b'old renderer\ndef main():\nold reader',
        }
        repo = Mock()
        set_repository_files(repo, files)
        repo.json.side_effect = lambda path, *args, **kwargs: json.loads(files[path]) if path in files else None
        repo.blob.side_effect = lambda data: data
        def sync(previous):
            current, path, manifest = languages.read_site_layout(repo, 'head', site)
            languages.sync(repo, 'master', '', 'head', current, site,
                           lambda settings, book, changed: transform(settings, book, 'org', 'docs', 'master', changed),
                           None, manifest=manifest, layout_path=path, previous=languages.book_sync_state(previous))
            call = repo.commit.call_args
            settings = {k: entry['sha'] for k, entry in call.args[1].items()}
            upgrade = {k: entry['sha'] for k, entry in call.kwargs['patch_entries'].items()}
            return settings, upgrade

        original_local = files['zh-hans/book.json']
        files['zh-hans/book.json'] = b'{"plugins": ["-seenical"]}'
        settings, upgrade = sync(site)
        self.assertEqual({}, settings)
        self.assertNotIn('book.json', upgrade)
        self.assertIn('seenical.json', upgrade)
        files['zh-hans/book.json'] = original_local

        repo.commit.side_effect = ValueError('branch advanced')
        with self.assertRaisesRegex(ValueError, 'branch advanced'):
            sync(old_site)
        self.assertNotIn('seenical.json', files)
        repo.commit.side_effect = None
        settings, upgrade = sync(old_site)
        self.assertEqual({'book.json', 'zh-hans/book.json'}, set(settings))
        self.assertEqual({'.bookignore', 'seenical.json', 'book.json', 'site-layout.json', script_path}, set(upgrade))
        configured = json.loads(settings['book.json'])
        self.assertIn('seenical@1.0.0', configured['plugins'])
        root = json.loads(upgrade['book.json'])
        self.assertEqual(['other@2', 'seenical@^1.0.2'], root['plugins'])
        self.assertEqual({'key': 2}, root['pluginsConfig']['other'])
        self.assertEqual('yes', root['pluginsConfig']['seenical']['keep'])
        self.assertEqual('New note', root['pluginsConfig']['seenical']['footer_note'])
        self.assertEqual(configured, {**root, 'plugins': configured['plugins']})
        self.assertEqual('Original title', json.loads(settings['zh-hans/book.json'])['title'])
        self.assertEqual(b'/private\n/seenical.json\n', upgrade['.bookignore'])
        expected_layout = {key: value for key, value in layout.items() if key != 'version'}
        self.assertEqual({'template': 'seenical', 'repository_version': 1, 'patch_level': 1, **expected_layout},
                         json.loads(upgrade['seenical.json']))
        self.assertIsNone(upgrade['site-layout.json'])
        self.assertTrue(upgrade[script_path].startswith(b'old renderer\ndef main():\n'))
        self.assertIn(b'seenical.json', upgrade[script_path])
        files.update(settings)
        before_patch = dict(files)
        files.update(upgrade)
        del files['site-layout.json']
        repo.blob.reset_mock()
        self.assertEqual(({}, {}), sync(site))
        repo.blob.assert_not_called()
        files.clear()
        files.update(before_patch)
        settings, reapplied = sync(site)
        self.assertEqual({}, settings)
        self.assertEqual(upgrade, reapplied)
        files.update(reapplied)
        del files['site-layout.json']
        self.assertEqual(({}, {}), sync(site))

        # A language change and the migration in the same push must also survive a patch revert.
        files.clear()
        files.update(before_patch)
        files['en/README.md'] = b'# Home'
        files['en/book.json'] = b'{}'
        files['seenical.json'] = b'{"template":"seenical","repository_version":1}'
        layout['languages']['en'] = {'source_dir': 'en', 'public_path': '/en/'}
        files['site-layout.json'] = json.dumps(layout).encode()
        site['site_languages'] = {'default_language': 'en', 'overrides': {'en': {}}}
        settings, upgrade = sync({**site, 'site_languages': {'default_language': 'zh-hans', 'overrides': {'en': {}}}})
        configured_layout = json.loads(settings['site-layout.json'])
        migrated = json.loads(upgrade['seenical.json'])
        self.assertEqual('en', migrated['default_language'])
        self.assertEqual('/', migrated['languages']['en']['public_path'])
        self.assertEqual({k: v for k, v in configured_layout.items() if k != 'version'},
                         {k: v for k, v in migrated.items() if k not in ('repository_version', 'patch_level', 'template')})

    @patch.object(languages, 'COMBINED_LAYOUT_BUILDER', hashlib.sha256(b'combined reader').hexdigest())
    @patch.object(languages, 'TEMPLATE_MAKEFILE_SHA256', hashlib.sha256(b'make').hexdigest())
    def test_layout_and_workflow_repairs_are_independent_of_the_footer(self):
        repo = Mock()
        files = {'.bookignore': b'/seenical.json\n', 'scripts/language_layout.py': b'combined reader',
                 'Makefile': b'make', languages.NATIVE_BUILD_SCRIPT: b'custom helper'}
        set_repository_files(repo, files)
        layout = languages.layout_for('zh-hans', {'default_language': 'zh-hans', 'overrides': {}})
        repo.blob.side_effect = lambda content: content
        site = {'site_template': 'seenical', 'language': 'zh-hans'}
        def run_patch(book, manifest=None):
            return languages.repository_patches(repo, 'head', 'main', site, layout, 'site-layout.json',
                                               manifest or {}, book=book, local_books={})
        for plugins in (['seenical@^1.0.0'], ['-seenical'], ['seenical@1.0.2'], ['seenical@file:custom'],
                        ['seenical@1.0.0', '-seenical']):
            self.assertEqual({'seenical.json', 'site-layout.json'}, set(run_patch({'plugins': plugins})))
        self.assertEqual({}, run_patch({'plugins': ['lanying-grow-ai@1.0.0']}))
        book = {'plugins': ['seenical@^1.0.2']}
        changes = run_patch(book, {'extra': True})
        self.assertEqual({'seenical.json', 'site-layout.json'}, set(changes))
        self.assertTrue(json.loads(changes['seenical.json']['sha'])['extra'])
        workflow_path = '.github/workflows/build.yml'
        old = b'push:\n      - master\npull_request:\n      - master\nold build'
        with patch.dict(files, {workflow_path: old.replace(b'master', b'main')}), \
                patch.object(languages, 'LEGACY_WORKFLOW_SHA256', hashlib.sha256(old).hexdigest()):
            changes = run_patch(book)
            expected = (languages.LEGACY_TEMPLATE / workflow_path).read_bytes()
            self.assertEqual(expected.replace(b'      - master\n', b'      - main\n', 2), changes[workflow_path]['sha'])
            self.assertEqual({'seenical.json', 'site-layout.json', workflow_path}, set(changes))
            migrated = languages.repository_patches(repo, 'head', 'main', site, layout, 'seenical.json',
                                                    {'template': 'seenical', 'repository_version': 1},
                                                    book={'plugins': ['seenical@file:custom']}, local_books={})
            self.assertEqual({workflow_path, 'seenical.json'}, set(migrated))
            stamped = json.loads(migrated['seenical.json']['sha'])
            files[workflow_path] = migrated[workflow_path]['sha']
            repo.read.reset_mock()
            repo.json.reset_mock()
            repo.json.return_value = {'plugins': ['seenical@file:custom']}
            self.assertEqual({}, languages.repository_patches(repo, 'next', 'main', site, layout, 'seenical.json', stamped))
            self.assertTrue(all(call.args[0] in ('.github/workflows/build.yml', 'scripts/language_layout.py', 'Makefile', languages.NATIVE_BUILD_SCRIPT) for call in repo.read.call_args_list))
            repo.json.assert_called_once_with('book.json', 'next')
        for path in ('scripts/language_layout.py', 'Makefile', '.github/workflows/build.yml'):
            with self.subTest(path=path), patch.dict(files, {path: b'custom build using site-layout.json'}):
                self.assertEqual({}, run_patch(book))

    def test_removing_locale_plugin_override_upgrades_official_pin_on_save_or_publication(self):
        site = {'site_template': 'seenical', 'language': 'zh-hans'}
        layout = languages.layout_for('zh-hans', {'default_language': 'zh-hans', 'overrides': {}}, 'zh-hans')
        repo = Mock()
        repo.blob.side_effect = lambda data: data
        # Settings saves pass the edited books. Article publication reads them from the commit.
        for save, pin in ((True, 'seenical@1.0.0'), (False, 'seenical@1.0.1')):
            with self.subTest(save=save):
                books = {'book.json': {'plugins': ['other', pin]}, 'zh-hans/book.json': {'plugins': ['custom']}}
                repo.json.side_effect = lambda path, *args, **kw: books[path]
                repo.read.return_value = None
                def patches(manifest):
                    inputs = {'book': books['book.json'], 'local_books': {'zh-hans': books['zh-hans/book.json']}} if save else {}
                    return languages.repository_patches(repo, 'head', 'main', site, layout, 'seenical.json', manifest, **inputs)
                initial = patches({'template': 'seenical', 'repository_version': 1})
                self.assertEqual({'seenical.json'}, set(initial))
                stamped = json.loads(initial['seenical.json']['sha'])
                self.assertEqual(1, stamped['patch_level'])
                repo.read.reset_mock()
                self.assertEqual({}, patches(stamped))
                del books['zh-hans/book.json']['plugins']
                changes = patches(stamped)
                self.assertEqual({'book.json'}, set(changes))
                books['book.json'] = json.loads(changes['book.json']['sha'])
                self.assertEqual(['other', languages.SEENICAL_PLUGIN], books['book.json']['plugins'])
                self.assertEqual({}, patches(stamped))
                self.assertTrue(all(call.args[0] in ('.github/workflows/build.yml', 'scripts/language_layout.py', 'Makefile', languages.NATIVE_BUILD_SCRIPT) for call in repo.read.call_args_list))

    def test_migrated_site_repairs_selector_once_without_overwriting_custom_configuration(self):
        site = {'site_template': 'seenical', 'language': 'zh-hans'}
        layout = languages.layout_for('zh-hans', {'default_language': 'zh-hans', 'overrides': {'en': {}}}, 'zh-hans')
        navigation = b'\ndef add_language_navigation(page, new, path, langs, url):\n    return page\n'
        script = (b'def finalize():\n    if new:\n        ' + languages.FLOATING_CALL +
                  b'\n    else:\n        shutil.copy2(src, dst)\n' + navigation + b'\ndef publish_build(): pass\n\ndef main(): pass\n')
        files = {'scripts/language_layout.py': script, 'book.json': b'{"plugins":["seenical@file:custom"]}',
                 'en/book.json': b'{"title":"My EN"}'}
        repo = Mock()
        set_repository_files(repo, files)
        repo.blob.side_effect = lambda data: data
        repo.json.side_effect = lambda name, *args, **kw: json.loads(files[name]) if name in files else None
        files['seenical.json'] = b'{"template":"seenical","repository_version":1,"patch_level":1}'
        def patch_site():
            return languages.repository_patches(repo, 'head', 'master', site, layout, 'seenical.json',
                                                json.loads(files['seenical.json']))
        with patch.object(languages, 'LEGACY_LAYOUT_BUILDERS', {hashlib.sha256(script).hexdigest()}):
            for overrides in ({'plugins': ['-versions-select']},
                              {'pluginsConfig': {'versions': {'type': 'branches'}}},
                              {'pluginsConfig': {'versions': {'options': [{'value': '/custom', 'text': 'Custom'}]}}}):
                with self.subTest(overrides=overrides), patch.dict(files, {'en/book.json': json.dumps(overrides).encode()}):
                    self.assertEqual({}, patch_site())
            with patch.dict(files, {'scripts/language_layout.py': script.replace(b'return page', b'return my_custom_navigation(page)')}):
                self.assertEqual({}, patch_site())
            with patch.dict(files, {'scripts/language_layout.py': script + b'\ncustom_build()\n'}):
                self.assertEqual({}, patch_site())
            for custom in (b'if new: ' + languages.FLOATING_CALL,
                           languages.FLOATING_CALL + b'  # custom handling',
                           languages.FLOATING_CALL + b'\n        ' + languages.FLOATING_CALL):
                with self.subTest(custom=custom), patch.dict(files, {
                        'scripts/language_layout.py': script.replace(languages.FLOATING_CALL, custom)}):
                    self.assertEqual({}, patch_site())
            # GitHub returns the subtree SHA for the current snapshot and the post-patch tree.
            def tree_request(method, path, **kwargs):
                if method == 'POST':
                    self.assertEqual('language_layout.py', kwargs['json']['tree'][0]['path'])
                    return {'sha': 'patched-scripts'}
                tree_sha = 'original-scripts' if files['scripts/language_layout.py'] == script else 'patched-scripts'
                return {'tree': [{'path': 'scripts', 'type': 'tree', 'sha': tree_sha}]}
            repo.request.side_effect = tree_request
            changes = patch_site()
            self.assertEqual({'book.json', 'zh-hans/book.json', 'en/book.json', 'scripts/language_layout.py', 'seenical.json'}, set(changes))
            files.update({path: entry['sha'] for path, entry in changes.items()})
            self.assertEqual(['seenical@file:custom', languages.SELECTOR_PLUGIN], json.loads(files['book.json'])['plugins'])
            patched = files['scripts/language_layout.py']
            compile(patched, 'language_layout.py', 'exec')
            self.assertIn(b'\n        ' + languages.SELECTOR_CALL + b'\n    else:', patched)
            self.assertEqual(script, languages.original_selector_renderer(patched))
            with patch.dict(files, {'scripts/language_layout.py': patched.replace(languages.SELECTOR_CALL, languages.FLOATING_CALL)}):
                self.assertNotIn('scripts/language_layout.py', patch_site())
            self.assertEqual('My EN', json.loads(files['en/book.json'])['title'])
            self.assertEqual(['/', '/en/'], [x['value'] for x in json.loads(files['en/book.json'])['pluginsConfig']['versions']['options']])
            repo.blob.reset_mock()
            repo.read.reset_mock()
            self.assertEqual({}, patch_site())
            repo.blob.assert_not_called()
            self.assertTrue(all(call.args[0] in ('.github/workflows/build.yml', 'scripts/language_layout.py', 'Makefile', languages.NATIVE_BUILD_SCRIPT) for call in repo.read.call_args_list))
            files['en/book.json'] = json.dumps({**json.loads(files['en/book.json']), 'title': 'New copy'}).encode()
            self.assertEqual({}, patch_site())
            self.assertTrue(all(call.args[0] in ('.github/workflows/build.yml', 'scripts/language_layout.py', 'Makefile', languages.NATIVE_BUILD_SCRIPT) for call in repo.read.call_args_list))
            # Restoring the old script alone or removing only the plugin triggers a recheck.
            with patch.dict(files, {'scripts/language_layout.py': script}):
                self.assertIn('scripts/language_layout.py', patch_site())
            book = json.loads(files['book.json'])
            book['plugins'].remove(languages.SELECTOR_PLUGIN)
            with patch.dict(files, {'book.json': json.dumps(book).encode()}):
                self.assertIn('book.json', patch_site())
            self.assertEqual({'.github/workflows/build.yml', 'scripts/language_layout.py', 'Makefile'},
                             {call.args[0] for call in repo.read.call_args_list})

    @patch.object(languages, 'COMBINED_LAYOUT_BUILDER', hashlib.sha256(b'combined reader').hexdigest())
    @patch.object(languages, 'TEMPLATE_MAKEFILE_SHA256', hashlib.sha256(b'make').hexdigest())
    def test_multilingual_growai_migrates_layout_once_and_keeps_all_content(self):
        site = {'language': 'zh-hans', 'name': 'Docs',
                'site_languages': {'default_language': 'zh-hans', 'overrides': {'en': {}}}}
        layout = languages.layout_for('zh-hans', site['site_languages'], 'zh-hans')
        layout['extra'] = {'keep': True}
        files = {
            'site-layout.json': languages.json_bytes(layout),
            'book.json': b'{"plugins":["lanying-grow-ai@^1.0.13"],"pluginsConfig":{"lanying-grow-ai":{}}}',
            'en/book.json': b'{"title":"Custom EN"}', 'zh-hans/book.json': b'{"title":"Custom ZH"}',
            'en/README.md': b'# Home', 'zh-hans/README.md': b'# Docs',
            'en/wiki/article.md': b'EN', 'zh-hans/wiki/article.md': b'ZH',
            '.bookignore': b'/site-layout.json\n/seenical.json\n',
            'scripts/language_layout.py': b'combined reader', 'Makefile': b'make',
            '.github/workflows/build.yml': b'standard build',
        }
        repo = Mock()
        set_repository_files(repo, files)
        repo.json.side_effect = lambda path, *a, **kw: json.loads(files[path]) if path in files else None
        repo.blob.side_effect = lambda data: data

        def save():
            current, path, manifest = languages.read_site_layout(repo, 'head', site)
            languages.sync(repo, 'master', '', 'head', current, site, lambda _s, book, _c: book, None,
                           manifest=manifest, layout_path=path, previous=languages.book_sync_state(site))
            self.assertEqual({}, repo.commit.call_args.args[1])
            return repo.commit.call_args.kwargs['patch_entries']

        for path, content in (('scripts/language_layout.py', b'legacy reader'),
                              ('seenical.json', b'customer file'),
                              ('.github/workflows/build.yml', b'--config site-layout.json')):
            with self.subTest(path=path), patch.dict(files, {path: content}):
                self.assertEqual({}, save())

        entries = save()
        self.assertEqual({'site-layout.json', 'seenical.json'}, set(entries))
        self.assertIsNone(entries['site-layout.json']['sha'])
        manifest = json.loads(entries['seenical.json']['sha'])
        self.assertEqual({**{k: v for k, v in layout.items() if k != 'version'},
                          'template': 'seenical', 'repository_version': 1}, manifest)
        del files['site-layout.json']
        files['seenical.json'] = entries['seenical.json']['sha']
        repo.blob.reset_mock()
        self.assertEqual({}, save())
        repo.blob.assert_not_called()
        migrated, path, _ = languages.read_site_layout(repo, 'head', site)
        self.assertEqual('seenical.json', path)
        self.assertEqual(layout['languages'], migrated['languages'])
        self.assertEqual('en', languages.release_language(migrated, {'article_language': 'en'}, 'zh-hans'))

    def test_invalid_layout_identifies_filename_and_field(self):
        repo = languages.Repository('https://example.test', {})
        manifest = {'template': 'seenical', 'repository_version': 1}
        for path in ('seenical.json', 'site-layout.json'):
            header = manifest if path == 'seenical.json' else {'version': 2}
            extra_field = {'source_dir': 'en', 'public_path': '/en/', 'label': 'English'}
            for raw, reason in ((json.dumps({**header, 'languages': {'en': extra_field}, 'default_language': 'en'}), 'language_fields'),
                                (b'{', 'json'), (b'null', 'object'), (b'[]', 'object'),
                                (json.dumps({**header, 'languages': ['en']}), 'languages'),
                                (json.dumps({**header, 'languages': {'en': {}}, 'default_language': 'ja'}), 'default_language'),
                                (json.dumps({**header, 'languages': {'en': []}, 'default_language': 'en'}), 'source_dir')):
                with self.subTest(path=path, raw=raw), \
                        patch.object(repo, 'read', side_effect=lambda name, *a, **kw: raw if name == path else None), \
                        self.assertRaises(languages.SiteLayoutError) as failure:
                    languages.read_site_layout(repo, 'base', {'site_template': 'seenical'})
                self.assertEqual((path, reason), (failure.exception.filename, failure.exception.reason))

    def test_repository_manifest_rejects_unknown_or_invalid_versions(self):
        repo = Mock()
        for raw in (b'not json', b'null', b'{}', b'{"repository_version": true}', b'{"repository_version": -1}',
                    b'{"template": "seenical", "repository_version": 2}', b'{"repository_version": 1}',
                    b'{"template": "other", "repository_version": 0}',
                    b'{"template":"seenical","repository_version":1,"patch_level":-1}',
                    b'{"template":"seenical","repository_version":1,"patch_level":true}'):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                repo.read.return_value = raw
                languages.read_repository_manifest(repo, 'head')

    def test_saves_use_the_repository_plugin_without_renaming_legacy_keys(self):
        for key in ('seenical', 'lanying-grow-ai'):
            with self.subTest(key=key):
                book = {'plugins': [key + '@^1.0.0'], 'pluginsConfig': {
                    'edit-link': {'base': 'github'}, key: {'sitemap_hostname': 'https://customer.example'}}}
                repo = Mock()
                books = {'book.json': book, 'en/book.json': {'pluginsConfig': {key: {'custom': 'EN'}}}}
                repo.json.side_effect = lambda path, *_args, **_opts: books.get(path)
                repo.read.return_value = b'# Home'
                repo.blob.side_effect = lambda data: data
                settings = {'default_language': 'en', 'overrides': {'en': {'footer_note': 'English'}}}
                layout = languages.layout_for('zh-hans', settings)
                site = {'name': 'Docs', 'language': 'zh-hans', 'site_languages': settings, 'footer_note': '中文'}
                languages.sync(repo, 'main', '', 'head', layout, site, lambda _, config, changed: config, None)
                entries = repo.commit.call_args.args[1]
                for code, footer in [('en', 'English'), ('zh-hans', '中文')]:
                    plugins = json.loads(entries[code + '/book.json']['sha'])['pluginsConfig']
                    self.assertEqual(footer, plugins[key]['footer_note'])
                    self.assertEqual('github', plugins['edit-link']['base'])
                    if code == 'en':
                        self.assertEqual('EN', plugins[key]['custom'])
                    self.assertNotIn('seenical' if key == 'lanying-grow-ai' else 'lanying-grow-ai', plugins)

    def test_save_repairs_generated_edit_link_without_overwriting_custom_link(self):
        base = 'https://github.com/org/site/blob/master'
        root = {'pluginsConfig': {'seenical': {}, 'edit-link': {'base': base}}}
        books = {
            'book.json': root,
            'zh-hans/book.json': {'pluginsConfig': {'edit-link': {'base': base + '/zh-hans', 'label': '编辑'}}},
            'en/book.json': {'pluginsConfig': {'edit-link': {'base': 'https://github.com/org/other/blob/main'}}},
        }
        repo = Mock()
        repo.json.side_effect = lambda path, *_args, **_kwargs: books.get(path)
        repo.read.return_value = b'# Home'
        repo.blob.side_effect = lambda content: content
        settings = {'default_language': 'zh-hans', 'overrides': {'en': {}}}
        site = {'name': 'Docs', 'language': 'zh-hans', 'site_languages': settings}
        languages.sync(repo, 'master', '', 'head', languages.layout_for('zh-hans', settings), site,
                       lambda _site, book, _fields: book, None, previous=languages.book_sync_state(site))

        entries = repo.commit.call_args.args[1]
        self.assertEqual({'zh-hans/book.json'}, set(entries))
        update = json.loads(entries['zh-hans/book.json']['sha'])
        self.assertEqual({'base': base, 'label': '编辑'}, update['pluginsConfig']['edit-link'])

    def test_primary_domain_updates_only_seenical_logo_across_languages(self):
        settings = {'default_language': 'zh-hans', 'overrides': {
            'en': {'official_website_url': 'https://brand.test/en'}, 'ja': {}}}
        site = {'name': 'Docs', 'language': 'zh-hans', 'site_languages': settings,
                'official_website_url': 'https://brand.test/zh'}
        layout = languages.layout_for('zh-hans', settings)
        books = {prefix + 'book.json': {'pluginsConfig': {
            'logo': {'logo': prefix + 'brand.png', 'url': '/original'},
            'tbfed-pagefooter': {'copyright': 'Custom footer'},
            'canonical-link': {'base': 'https://seo.test/'},
            'seenical': {'sitemap_hostname': 'https://seo.test/'}}}
                 for prefix in ('', 'zh-hans/', 'en/', 'ja/')}
        books['book.json']['plugins'] = ['seenical@^1.0.2']
        repo = Mock()
        repo.request.return_value = {'object': {'sha': 'head'}}
        repo.json.side_effect = lambda path, *_a, **_kw: layout if path == 'site-layout.json' else (
            copy.deepcopy(books.get(path)))
        repo.blob.side_effect = lambda data: data

        def sync(after):
            repo.commit.reset_mock()
            languages.sync_logo_links(repo, after)
            if not repo.commit.called:
                return {}
            return {path: json.loads(entry['sha']) for path, entry in repo.commit.call_args.args[1].items()}

        for url in ('https://docs.first.test/', 'https://help.other.test/', ''):
            updated = dict(site, custom_site_url=url)
            changes = sync(updated)
            self.assertEqual(books.keys(), changes.keys())
            for path, book in changes.items():
                fallback = {'en/book.json': 'https://brand.test/en', 'ja/book.json': '/'}.get(
                    path, site['official_website_url'])
                books[path]['pluginsConfig']['logo']['url'] = url or fallback
                self.assertEqual(books[path], book)
            site = updated
            self.assertEqual({}, sync(site))
        books['book.json']['plugins'] = ['lanying-grow-ai']
        self.assertEqual({}, sync(dict(site, custom_site_url='https://legacy.test/')))

    def test_logo_sync_ignores_pending_language_upgrade_and_absent_books(self):
        repo = Mock()
        repo.request.return_value = {'object': {'sha': 'published'}}
        repo.blob.side_effect = lambda data: data
        site = {'language': 'zh-hans', 'custom_site_url': 'https://kb.test/',
                'github_base_dir': '/docs/', 'github_base_branch': 'release',
                'language_upgrade_url': 'pending', 'site_languages': {
                    'overrides': {'ja': {'title': 'Not approved'}}}}
        layout = languages.layout_for('zh-hans', {'default_language': 'zh-hans', 'overrides': {'en': {}}})
        books = {'docs/book.json': {'plugins': ['seenical']},
                 'docs/en/book.json': {'title': 'Published', 'pluginsConfig': {'logo': {'url': '/old'}}},
                 'docs/ja/book.json': {'title': 'Unmanaged'}, 'docs/site-layout.json': layout}
        repo.json.side_effect = lambda path, *_a, **_kw: books.get(path)
        repo.read.return_value = None
        languages.sync_logo_links(repo, site)
        parent, entries, branch, head = repo.commit.call_args.args
        self.assertEqual(('published', 'release', ''), (parent, branch, head))
        self.assertEqual({'docs/book.json', 'docs/en/book.json'}, set(entries))
        self.assertEqual('Published', json.loads(entries['docs/en/book.json']['sha'])['title'])
        repo.commit.reset_mock()
        books['docs/book.json']['plugins'] = ['lanying-grow-ai']
        languages.sync_logo_links(repo, site)
        repo.commit.assert_not_called()

    def test_self_managed_book_without_manifest_updates_existing_locale_only(self):
        repo = Mock()
        repo.request.return_value = {'object': {'sha': 'head'}}
        repo.blob.side_effect = lambda data: data
        repo.read.return_value = None
        books = {'book.json': {'plugins': ['seenical']},
                 'en/book.json': {'pluginsConfig': {'logo': {'url': 'https://old.test/'}}}}
        repo.json.side_effect = lambda path, *_a, **_kw: books.get(path)
        languages.sync_logo_links(repo, {'language': 'zh-hans', 'custom_site_url': 'https://kb.test/'})
        entries = repo.commit.call_args.args[1]
        self.assertEqual(books.keys(), entries.keys())
        for change in entries.values():
            self.assertEqual('https://kb.test/', json.loads(change['sha'])['pluginsConfig']['logo']['url'])

    def test_domain_fallback_does_not_publish_unsynced_localized_websites(self):
        repo = Mock()
        repo.request.return_value = {'object': {'sha': 'head'}}
        repo.blob.side_effect = lambda data: data
        repo.read.return_value = None
        books = {'book.json': {'plugins': ['seenical']}, 'en/book.json': {}, 'ja/book.json': {}}
        repo.json.side_effect = lambda path, *_a, **_kw: copy.deepcopy(books.get(path))
        site = {'language': 'zh-hans', 'custom_site_url': '', 'official_website_url': 'https://live.test/',
                'site_languages': {'overrides': {'en': {'official_website_url': 'https://old.test/'},
                                                 'ja': {'official_website_url': 'https://jp.test/'}}}}
        previous = languages.book_sync_state(site)
        site['site_languages']['overrides']['en']['official_website_url'] = 'https://unpublished.test/'
        languages.sync_logo_links(repo, site, published=previous)
        urls = {p: json.loads(v['sha'])['pluginsConfig']['logo']['url'] for p, v in repo.commit.call_args.args[1].items()}
        self.assertEqual({'book.json': 'https://live.test/', 'en/book.json': '/', 'ja/book.json': 'https://jp.test/'}, urls)
        for flags in ({'site_languages_sync_status': 'failed'}, {'site_languages_sync_pending': 'on'},
                      {'language_upgrade_url': 'pending'}):
            languages.sync_logo_links(repo, {**site, **flags})
            for change in repo.commit.call_args.args[1].values():
                self.assertEqual('/', json.loads(change['sha'])['pluginsConfig']['logo']['url'])
            languages.sync_logo_links(repo, {**site, **flags, 'title': 'Unsynced'}, published=previous)
            self.assertEqual(urls, {p: json.loads(v['sha'])['pluginsConfig']['logo']['url']
                                    for p, v in repo.commit.call_args.args[1].items()})

    def test_ordinary_save_repairs_failed_domain_removal_in_hosted_and_self_managed_books(self):
        from test_grow_ai_patch import load_grow_ai
        grow = load_grow_ai()
        settings = {'default_language': 'zh-hans', 'overrides': {'en': {'official_website_url': 'https://en.test/'}}}
        layout = languages.layout_for('zh-hans', settings)
        old = {'app_id': 'app', 'site_id': '7', 'type': 'gitbook', 'language': 'zh-hans',
               'github_url': 'https://github.com/org/docs', 'custom_site_url': 'https://removed.test/',
               'official_website_url': 'https://brand.test/', 'site_languages': settings}
        site = dict(old, custom_site_url='', title='New')
        repo = Mock()
        books = {p: {'pluginsConfig': {'logo': {'url': old['custom_site_url']}}}
                 for p in ('book.json', 'zh-hans/book.json', 'en/book.json')}
        books['book.json']['plugins'] = ['seenical']
        books['site-layout.json'] = layout
        repo.json.side_effect = lambda path, *_a, **_kw: copy.deepcopy(books.get(path))
        repo.read.side_effect = lambda p, *_a, **_kw: b'# Home' if p.endswith('/README.md') else None
        repo.request.return_value = {'object': {'sha': 'head'}}
        repo.blob.side_effect = lambda data: data
        grow.managed_site_repository = Mock(return_value=(repo, 'org', 'docs'))
        grow.site_book_baseline = Mock(return_value=languages.book_sync_state(old))
        grow.save_book_sync_result = Mock()
        for hosted in (True, False):
            repo.commit.reset_mock()
            if hosted:
                languages.sync(repo, 'master', '', 'head', layout, site,
                               lambda s, b, changes: grow.transform_site_to_book_json(s, b, 'org', 'docs', 'master', changes),
                               None, previous=languages.book_sync_state(old))
            else:
                self.assertEqual({'result': 'ok'}, grow.sync_single_language_book(old, site))
                grow.save_book_sync_result.assert_called_once_with(
                    site, {'book_sync_state': json.dumps(languages.book_sync_state(site))})
            repo.commit.assert_called_once()
            updated = {path: json.loads(change['sha']) for path, change in repo.commit.call_args.args[1].items()}
            self.assertEqual('New', updated['book.json']['title'])
            for path in ('book.json', 'zh-hans/book.json', 'en/book.json'):
                url = 'https://en.test/' if path.startswith('en/') else 'https://brand.test/'
                self.assertEqual(url, updated[path]['pluginsConfig']['logo']['url'])

    def test_settings_save_applies_active_domain_without_changing_official_footer(self):
        from test_grow_ai_patch import load_grow_ai
        transform = load_grow_ai().transform_site_to_book_json
        site = {'custom_site_url': 'https://primary.test/', 'official_website_url': 'https://brand.test/'}
        book = {'plugins': ['seenical'], 'pluginsConfig': {'tbfed-pagefooter': {}}}
        updated = transform(site, book, 'org', 'site', 'master', {'official_website_url'})
        plugins = updated['pluginsConfig']
        self.assertIn('https://brand.test/', plugins['tbfed-pagefooter']['copyright'])
        self.assertEqual('https://primary.test/', plugins['logo']['url'])
        self.assertEqual('https://primary.test/', transform(
            site, book, 'org', 'site', 'master', set())['pluginsConfig']['logo']['url'])
        self.assertEqual(languages.book_sync_state(site), languages.book_sync_state(dict(site, custom_site_url='')))

    def test_title_and_keywords_preserve_per_language_repository_overrides(self):
        from test_grow_ai_patch import load_grow_ai
        transform = load_grow_ai().transform_site_to_book_json
        key = 'lanying-grow-ai'
        book = {'plugins': [key], 'pluginsConfig': {key: {'footer_note': 'handwritten'}}}
        local = {'title': 'Old', 'pluginsConfig': {key: {'footer_note': 'local'},
                 'logo': {'logo': 'custom.png'}, 'meta': {'data': [{'name': 'robots', 'content': 'noindex'}]}}}
        before = {'name': 'Site', 'language': 'zh-hans', 'site_languages': {
            'default_language': 'zh-hans', 'overrides': {'en': {'title': 'Old'}}}}
        site = {**before, 'site_languages': {'default_language': 'en',
                'overrides': {'en': {'title': 'Updated', 'meta_keywords': 'docs'}}}}
        repo = Mock()
        repo.json.side_effect = lambda name, *_a, **_kw: {'book.json': book, 'en/book.json': local}.get(name)
        set_repository_files(repo, {'zh-hans/README.md': b'# Home', 'en/README.md': b'# Home'})
        repo.blob.side_effect = lambda data: data
        languages.sync(repo, 'master', '', 'head', languages.layout_for('zh-hans', before['site_languages']), site,
                       lambda s, b, changes: transform(s, b, 'org', 'site', 'master', changes), None,
                       previous=languages.book_sync_state(before))
        entries = repo.commit.call_args.args[1]
        self.assertEqual({'en/book.json', 'site-layout.json'}, set(entries))
        updated = json.loads(entries['en/book.json']['sha'])
        self.assertEqual('Updated', updated['title'])
        self.assertEqual(local['pluginsConfig']['logo'], updated['pluginsConfig']['logo'])
        self.assertEqual(local['pluginsConfig'][key], updated['pluginsConfig'][key])
        self.assertEqual([{'name': 'robots', 'content': 'noindex'}, {'name': 'keywords', 'content': 'docs'}],
                         updated['pluginsConfig']['meta']['data'])

    def test_admin_site_name_does_not_replace_localized_titles(self):
        key = 'lanying-grow-ai'
        settings = {'default_language': 'zh-hans', 'overrides': {'en': {'title': ''}}}
        old = {'name': 'Old name', 'language': 'zh-hans', 'site_languages': settings, 'title': ''}
        site = {**old, 'name': 'New name'}
        repo = Mock()
        books = {'book.json': {'pluginsConfig': {key: {}}},
                 'zh-hans/book.json': {'title': '中文标题'}, 'en/book.json': {'title': 'English title'}}
        repo.json.side_effect = lambda path, *_args, **_kwargs: books.get(path)
        repo.read.return_value = b'# Home'
        repo.blob.side_effect = lambda data: data
        languages.sync(repo, 'master', '', 'head', languages.layout_for('zh-hans', settings), site,
                       lambda _settings, book, _fields: book, None, previous=languages.book_sync_state(old))
        self.assertEqual({}, repo.commit.call_args.args[1])

    def test_homepage_changes_without_reassigning_either_language(self):
        settings = languages.normalize({'default_language': 'en', 'overrides': {'en': {'title': 'Guide'}}}, 'zh-hans')
        layout = languages.layout_for('zh-hans', settings, 'zh-hans')
        self.assertEqual('en', layout['default_language'])
        self.assertEqual('/', layout['languages']['zh-hans']['public_path'])
        self.assertEqual('/en/', layout['languages']['en']['public_path'])
        self.assertEqual('zh-hans', languages.release_language(layout, {'article_language': 'zh-hans'}, 'zh-hans'))
        self.assertEqual('zh-hans', languages.release_language(layout, {}, 'zh-hans'))
        self.assertEqual('en', languages.release_language(layout, {'article_language': 'zh-hans', 'publish_language': 'en'}, 'zh-hans'))

    def test_switch_default_language_reassigns_both_paths_and_preserves_source(self):
        settings = {'default_language': 'zh-hans', 'overrides': {'en': {}}}
        current = languages.layout_for('zh-hans', settings, 'zh-hans')
        config = {'plugins': ['versions-select@^0.1.1', 'seenical'], 'pluginsConfig': {
            'seenical': {}, 'versions': {'type': 'languages', 'options': []}}}
        repo = Mock()
        repo.json.side_effect = lambda path, *_args, **_kwargs: config if path == 'book.json' else None
        files = {'zh-hans/README.md': b'# Chinese', 'en/README.md': b'# English',
                 'zh-hans/assets/logo.png': b'shared logo', 'zh-hans/assets/favicon.ico': b'shared icon',
                 'en/assets/favicon.ico': b'custom English icon'}
        set_repository_files(repo, files)
        repo.blob.side_effect = lambda data: data

        for default, other in (('en', 'zh-hans'), ('zh-hans', 'en')):
            with self.subTest(default=default):
                site = {'language': 'zh-hans', 'name': 'Docs',
                        'site_languages': {**settings, 'default_language': default}}
                languages.sync(repo, 'master', '', 'head', current, site,
                               lambda _site, book, _fields: book, None)
                changes = repo.commit.call_args.args[1]
                current = json.loads(changes['site-layout.json']['sha'])
                self.assertEqual(default, current['default_language'])
                self.assertEqual(default, current['legacy_root_language'])
                self.assertEqual({'source_dir': default, 'public_path': '/'}, current['languages'][default])
                self.assertEqual({'source_dir': other, 'public_path': f'/{other}/'}, current['languages'][other])
                self.assertEqual('zh-hans', languages.release_language(current, {'article_language': 'zh-hans'}, 'en'))
                self.assertEqual('en', languages.release_language(current, {'article_language': 'en'}, 'zh-hans'))
                for code in ('zh-hans', 'en'):
                    self.assertNotIn(f'{code}/README.md', changes)
                    options = json.loads(changes[f'{code}/book.json']['sha'])['pluginsConfig']['versions']['options']
                    self.assertEqual(['/', f'/{other}/'], [option['value'] for option in options])
                if default == 'en':
                    self.assertNotIn('en/assets/logo.png', changes)
                    self.assertNotIn('en/assets/favicon.ico', changes)

    def test_switching_back_keeps_deleted_overrides_absent_after_the_shared_file_changes(self):
        settings = {'default_language': 'en', 'overrides': {'en': {}}}
        current = languages.layout_for('zh-hans', settings, 'en')
        repo = Mock()
        config = {'pluginsConfig': {'seenical': {}}}
        repo.json.side_effect = lambda path, *_args, **_kwargs: config if path == 'book.json' else None
        repo.blob.side_effect = lambda data: data
        assets = ('assets/logo.png', 'assets/styles/website.css', 'assets/fonts/body.woff2')
        files = {'en/README.md': b'English', 'zh-hans/README.md': b'Chinese'}
        for name in assets:
            files[name] = b'shared'
            files['zh-hans/' + name] = b'Chinese override'
        for default in ('zh-hans', 'en'):
            if default == 'en':
                files.update({name: b'updated shared' for name in assets})
            set_repository_files(repo, files)
            site = {'language': 'zh-hans', 'name': 'Docs', 'site_languages': {**settings, 'default_language': default}}
            languages.sync(repo, 'master', '', 'head', current, site, lambda _, book, fields: book, None)
            changes = repo.commit.call_args.args[1]
            files.update({path: item['sha'] for path, item in changes.items()})
            current = json.loads(files['site-layout.json'])
            self.assertEqual(default, current['legacy_root_language'])
            for name in assets:
                self.assertNotIn('en/' + name, files)
                self.assertEqual(b'Chinese override', files['zh-hans/' + name])
                self.assertEqual(b'updated shared' if default == 'en' else b'shared', files[name])

    def test_first_default_switch_keeps_shared_assets_out_of_existing_language_sources(self):
        before = {'default_language': 'en', 'overrides': {'en': {}}}
        current = languages.layout_for('zh-hans', before)
        site = {'language': 'zh-hans', 'name': 'Docs',
                'site_languages': {**before, 'default_language': 'zh-hans'}}
        stylesheet = 'assets/styles/website.css'
        repo = Mock()
        config = {'pluginsConfig': {'seenical': {}, 'logo': {'logo': '/assets/logo.png'}}}
        repo.json.side_effect = lambda path, *_args, **_kwargs: config if path == 'book.json' else None
        files = {'zh-hans/README.md': b'# Chinese', 'en/README.md': b'# English',
                 'assets/logo.png': b'logo', 'zh-hans/assets/logo.png': b'logo',
                 'assets/favicon.ico': b'old icon', 'zh-hans/assets/favicon.ico': b'old icon',
                 'en/assets/favicon.ico': b'English icon',
                 'assets/apple-touch-icon.png': b'shared custom icon',
                 stylesheet: b'body {}', f'zh-hans/{stylesheet}': b'body {}',
                 f'en/{stylesheet}': b'@import url("../../../assets/styles/website.css");\n',
                 'assets/fonts/custom.woff2': b'custom font'}
        set_repository_files(repo, files)
        repo.blob.side_effect = lambda data: data

        languages.sync(repo, 'master', '', 'head', current, site, lambda _site, book, _fields: book, None)
        changes = repo.commit.call_args.args[1]
        for asset in ('assets/logo.png', 'assets/favicon.ico', stylesheet):
            self.assertNotIn(asset, changes)
            self.assertNotIn(f'zh-hans/{asset}', changes)
        self.assertNotIn('en/assets/logo.png', changes)
        self.assertNotIn('en/assets/favicon.ico', changes)
        self.assertNotIn('assets/apple-touch-icon.png', changes)
        self.assertNotIn('en/assets/apple-touch-icon.png', changes)
        self.assertNotIn('zh-hans/assets/apple-touch-icon.png', changes)
        self.assertNotIn(f'en/{stylesheet}', changes)
        self.assertNotIn('assets/fonts/custom.woff2', changes)
        self.assertNotIn('en/assets/fonts/custom.woff2', changes)

        files.update({path: item['sha'] for path, item in changes.items()})
        current = json.loads(files['site-layout.json'])
        files['assets/logo.png'] = b'updated shared logo'
        set_repository_files(repo, files)
        languages.sync(repo, 'master', '', 'head', current, {**site, 'site_languages': before},
                       lambda _site, book, _fields: book, None)
        changes = repo.commit.call_args.args[1]
        self.assertEqual('en', json.loads(changes['site-layout.json']['sha'])['legacy_root_language'])
        self.assertNotIn('assets/logo.png', changes)
        self.assertNotIn('en/assets/logo.png', changes)

    def test_switch_preserves_existing_primary_css_import_and_local_assets(self):
        before = {'default_language': 'zh-hans', 'overrides': {'en': {}}}
        layout = languages.layout_for('zh-hans', before, 'zh-hans')
        site = {'language': 'zh-hans', 'name': 'Docs', 'site_languages': {**before, 'default_language': 'en'}}
        repo = Mock()
        stylesheet = 'assets/styles/website.css'
        files = {'zh-hans/README.md': b'# Chinese', 'en/README.md': b'# English',
                 f'zh-hans/{stylesheet}': b'p {color:red}',
                 f'en/{stylesheet}': b'@import url("../../../zh-hans/assets/styles/website.css");\n',
                 'zh-hans/assets/fonts/body.woff2': b'source font',
                 'en/assets/logo.png': b'local logo'}
        set_repository_files(repo, files)
        repo.json.side_effect = lambda path, *_args, **_kwargs: {'pluginsConfig': {'seenical': {}}} if path == 'book.json' else None
        repo.blob.side_effect = lambda data: data
        languages.sync(repo, 'master', '', 'head', layout, site, lambda _site, book, _fields: book, None)
        changes = repo.commit.call_args.args[1]
        self.assertNotIn(f'en/{stylesheet}', changes)
        self.assertNotIn('en/assets/fonts/body.woff2', changes)
        self.assertNotIn('en/assets/logo.png', changes)

    def test_removing_original_language_materializes_other_locales_styles_and_media(self):
        current = languages.layout_for('zh-hans', {'default_language': 'en', 'overrides': {'en': {}, 'ja': {}}}, 'en')
        site = {'name': 'Docs', 'language': 'en', 'site_languages': {'default_language': 'en', 'overrides': {'ja': {}}}}
        repo = Mock()
        stylesheet = 'assets/styles/website.css'
        css = b'body {background:url(../hero.svg)} @font-face {src:url(../../fonts/body.woff2?v=1)}'
        files = {f'{code}/README.md': b'# Site' for code in current['languages']}
        files.update({
            f'zh-hans/{stylesheet}': css, 'zh-hans/assets/hero.svg': b'hero', 'zh-hans/fonts/body.woff2': b'font',
            f'en/{stylesheet}': b'@import url("../../../zh-hans/assets/styles/website.css");\nh1 { color:red }',
            f'ja/{stylesheet}': b'@import url("../../../zh-hans/assets/styles/website.css");\n',
            'ja/assets/hero.svg': b'hero', 'en/fonts/body.woff2': b'font',
            'zh-hans/wiki/article.md': b'old article', 'zh-hans/assets/unused.png': b'unused',
        })
        set_repository_files(repo, files)
        repo.json.side_effect = lambda path, *args, **kwargs: (
            {'language': 'zh-hans', 'pluginsConfig': {'seenical': {}}} if path == 'book.json' else {})
        repo.blob.side_effect = lambda data: data

        languages.sync(repo, 'master', '', 'head', current, site, lambda _site, book, _fields: book,
                       None, delete_languages=['zh-hans'])
        changes = repo.commit.call_args.args[1]
        self.assertIsNone(changes['zh-hans']['sha'])
        for code in ('en', 'ja'):
            self.assertIn(b'@import url("website.zh-hans.css");', changes[f'{code}/{stylesheet}']['sha'])
            self.assertEqual(css, changes[f'{code}/assets/styles/website.zh-hans.css']['sha'])
            self.assertNotIn(f'{code}/assets/unused.png', changes)
            self.assertNotIn(f'{code}/wiki/article.md', changes)
        self.assertIn(b'h1 { color:red }', changes['en/' + stylesheet]['sha'])
        self.assertEqual(b'hero', changes['en/assets/hero.svg']['sha'])
        self.assertEqual(b'font', changes['ja/fonts/body.woff2']['sha'])
        self.assertNotIn('en/fonts/body.woff2', changes)
        self.assertNotIn('ja/assets/hero.svg', changes)

        del files['zh-hans/assets/hero.svg']
        set_repository_files(repo, files)
        repo.commit.reset_mock()
        with self.assertRaises(languages.LanguageStylesheetError) as error:
            languages.sync(repo, 'master', '', 'head', current, site, lambda _site, book, _fields: book,
                           None, delete_languages=['zh-hans'])
        self.assertEqual('zh-hans/' + stylesheet, error.exception.path)
        repo.commit.assert_not_called()

    def test_language_deletion_resolves_links_from_previous_public_layout(self):
        sheet = 'en/assets/styles/custom.css'
        image = 'assets/photo 1.svg'
        for old_root in ('en', 'zh-hans'):
            with self.subTest(old_root=old_root):
                settings = {'default_language': old_root, 'overrides': {'en': {}}}
                layout = languages.layout_for('zh-hans', settings, old_root)
                site = {'name': 'Docs', 'language': 'en', 'site_url': 'https://host.test/',
                        'custom_site_url': 'https://custom.test/',
                        'site_languages': {'default_language': 'en', 'overrides': {}}}
                route = '/zh-hans/' if old_root == 'en' else '/'
                links = [origin + route + 'assets/photo%201.svg?v=1#icon'
                         for origin in ('', 'https://host.test', '//custom.test', 'https://alias.test', 'https://canonical.test/docs')]
                external = 'https://external.test' + route + 'assets/photo%201.svg'
                outside = 'https://canonical.test/other' + route + 'assets/photo%201.svg'
                css = ' '.join(f'p{{background:url("{url}")}}' for url in [*links, external, outside])
                files = {sheet: css.encode(), 'zh-hans/' + image: b'old image',
                         'en/README.md': b'# English', 'zh-hans/README.md': b'# Chinese'}
                repo = Mock()
                set_repository_files(repo, files)
                repo.json.side_effect = lambda path, *args, **kwargs: (
                    {'language': 'zh-hans', 'pluginsConfig': {'seenical': {},
                     'canonical-link': {'baseURL': 'https://canonical.test/docs/'}}} if path == 'book.json' else {})
                repo.blob.side_effect = lambda data: data

                def sync():
                    languages.sync(repo, 'master', '', 'head', layout, site, lambda _, book, fields: book,
                                   None, delete_languages=['zh-hans'], bound_site_urls=['https://alias.test/'])

                sync()
                changes = repo.commit.call_args.args[1]
                self.assertEqual(b'old image', changes['en/' + image]['sha'])
                result = changes[sheet]['sha'].decode()
                self.assertEqual(5, result.count('url("../photo%201.svg?v=1#icon")'))
                self.assertIn(external, result)
                self.assertIn(outside, result)

                files['en/' + image] = b'different custom image'
                set_repository_files(repo, files)
                repo.commit.reset_mock()
                sync()
                changes = repo.commit.call_args.args[1]
                self.assertNotIn('en/' + image, changes)
                self.assertEqual(result, changes[sheet]['sha'].decode())
                # Without an English override, the migrated links use the existing root file.
                del files['en/' + image]
                files[image] = b'shared image'
                set_repository_files(repo, files)
                sync()
                changes = repo.commit.call_args.args[1]
                self.assertNotIn(image, changes)
                self.assertNotIn('en/' + image, changes)
                self.assertEqual(result, changes[sheet]['sha'].decode())

    def test_switch_preserves_stylesheet_and_relative_media_outside_assets(self):
        settings = {'default_language': 'zh-hans', 'overrides': {'en': {}}}
        current = languages.layout_for('zh-hans', settings)
        stylesheet = 'assets/styles/website.css'
        original_css = (b'body {background: url("../../shared-hero.svg")} '
                        b'@font-face {src:url(\'../../fonts/body.woff2?v=1\')} '
                        b'p {background: url("/static/banner.png")} '
                        b'/* url("../../unused.svg") */')
        repo = Mock()
        files = {
            'zh-hans/README.md': b'# Chinese',
            'en/README.md': b'# English',
            'zh-hans/' + stylesheet: b'body {color:blue}',
            'en/' + stylesheet: b'@import url("../../../assets/styles/website.css");\n',
            stylesheet: original_css,
            'shared-hero.svg': b'hero',
            'fonts/body.woff2': b'font',
            'en/fonts/body.woff2': b'custom English font',
            'static/banner.png': b'public banner',
            'unused.svg': b'unused image',
        }
        set_repository_files(repo, files)
        repo.json.side_effect = lambda path, *_args, **_kwargs: {'pluginsConfig': {'seenical': {}}} if path == 'book.json' else None
        repo.blob.side_effect = lambda data: data

        site = {'language': 'zh-hans', 'name': 'Docs', 'site_languages': {**settings, 'default_language': 'en'}}
        languages.sync(repo, 'master', '', 'head', current, site, lambda _, config, changed: config, None)
        changes = repo.commit.call_args.args[1]
        self.assertNotIn(f'en/{stylesheet}', changes)
        self.assertNotIn(f'zh-hans/{stylesheet}', changes)
        self.assertNotIn('en/shared-hero.svg', changes)
        self.assertNotIn('zh-hans/shared-hero.svg', changes)
        self.assertNotIn('shared-hero.svg', changes)
        self.assertNotIn('zh-hans/fonts/body.woff2', changes)
        self.assertNotIn('fonts/body.woff2', changes)
        self.assertNotIn('en/fonts/body.woff2', changes)
        self.assertNotIn('static/banner.png', changes)
        self.assertNotIn('unused.svg', changes)

        # A prefixed site can have localized the CSS while retaining its public root assets.
        files[f'en/{stylesheet}'] = original_css
        files['en/shared-hero.svg'] = files['zh-hans/shared-hero.svg'] = b'hero'
        files['zh-hans/fonts/body.woff2'] = b'font'
        set_repository_files(repo, files)
        languages.sync(repo, 'master', '', 'head', current, site, lambda _, config, changed: config, None)
        later_changes = repo.commit.call_args.args[1]
        self.assertNotIn('shared-hero.svg', later_changes)
        self.assertNotIn('fonts/body.woff2', later_changes)
        self.assertNotIn('en/shared-hero.svg', later_changes)
        self.assertNotIn(f'en/{stylesheet}', later_changes)

    def test_deletion_preserves_shared_and_language_specific_assets(self):
        current = languages.layout_for('zh-hans', {'default_language': 'zh-hans', 'overrides': {'en': {}, 'ja': {}}}, 'zh-hans')
        site = {'name': 'Docs', 'language': 'en', 'site_languages': {'default_language': 'en', 'overrides': {'ja': {}}}}
        for asset in ('assets/hero.svg', 'images/hero.svg', 'downloads/guides/product.pdf'):
            with self.subTest(asset=asset):
                repo = Mock()
                files = {asset: b'shared', 'ja/' + asset: b'shared', 'en/' + asset: b'English',
                         'en/README.md': b'# English', 'ja/README.md': b'# Japanese', 'zh-hans/README.md': b'# Chinese',
                         'en/assets/styles/custom.css': b'p{background:url(/images/hero.svg)}',
                         'images/only-at-root.svg': b'root only', 'ja/images/only-at-root.svg': b'root only',
                         'scripts/build.js': b'root tooling', 'en/scripts/build.js': b'local script'}
                set_repository_files(repo, files)
                repo.json.side_effect = lambda path, *_args, **_kwargs: (
                    {'language': 'zh-hans', 'pluginsConfig': {'seenical': {}}} if path == 'book.json' else {})
                repo.blob.side_effect = lambda data: data

                def sync():
                    languages.sync(repo, 'master', '', 'head', current, site, lambda _, book, fields: book,
                                   None, delete_languages=['zh-hans'])

                for english in (b'English', b'shared'):
                    files['en/' + asset] = english
                    set_repository_files(repo, files)
                    sync()
                    changes = repo.commit.call_args.args[1]
                    for untouched in (asset, 'en/' + asset, 'ja/' + asset, 'images/only-at-root.svg', 'scripts/build.js'):
                        self.assertNotIn(untouched, changes)

    def test_switch_default_language_rejects_occupied_path_before_writing(self):
        settings = {'default_language': 'zh-hans', 'overrides': {'en': {}}}
        current = languages.layout_for('zh-hans', settings, 'zh-hans')
        site = {'language': 'zh-hans', 'name': 'Docs',
                'site_languages': {**settings, 'default_language': 'en'}}
        repo = Mock()
        repo.read.side_effect = lambda path, *_args, **_kwargs: b'occupied' if path == 'en/zh-hans' else None
        with self.assertRaisesRegex(ValueError, 'en/zh-hans'):
            languages.sync(repo, 'master', '', 'head', current, site, Mock(), None)
        repo.blob.assert_not_called()
        repo.commit.assert_not_called()

    def test_publish_uses_batch_language_and_validates_destination(self):
        layout = languages.layout_for('zh-hans', {'default_language': 'zh-hans', 'overrides': {}})
        with self.assertRaisesRegex(ValueError, 'not enabled'):
            languages.release_language(layout, {'article_language': 'en'}, 'zh-hans')
        self.assertEqual('', languages.release_language(None, {'article_language': 'en'}, 'zh-hans'))
        self.assertEqual('/en/articles', languages.scoped_directory('/en', '/articles'))
        with self.assertRaisesRegex(ValueError, 'inside'):
            languages.scoped_directory('/en', '../zh-hans/articles')

    def test_legacy_directory_collision_stops_before_writing(self):
        repo = Mock()
        repo.read.side_effect = [None, b'make refine release_finish']
        repo.json.return_value = {'language': 'zh-hans'}
        repo.request.return_value = {'tree': [{'path': 'en/assets', 'type': 'tree'}]}
        with self.assertRaisesRegex(ValueError, 'path already exists: en'):
            languages.legacy_upgrade_entries(repo, 'base', 'zh-hans', 'master')
        repo.blob.assert_not_called()

    @patch.object(languages, 'Repository')
    def test_single_language_adoption_preserves_existing_en_articles(self, template):
        repo = Mock()
        workflow = b'make refine release_finish'
        repo.json.return_value = {'language': 'zh-hans'}
        repo.read.side_effect = lambda path, *args, **opts: workflow if path.endswith('build.yml') else None
        repo.request.return_value = {'tree': [
            languages.entry(path, path) for path in ['README.md', 'SUMMARY.md', 'AGENTS.md', 'en/wiki/page.md']]}
        with patch.object(languages, 'FLAT_WORKFLOWS', {hashlib.sha256(workflow).hexdigest()}):
            entries = languages.legacy_upgrade_entries(repo, 'base', 'zh-hans', 'master', adopt=True)
        template.assert_not_called()
        self.assertEqual('en/wiki/page.md', entries['zh-hans/en/wiki/page.md']['sha'])
        self.assertNotIn('AGENTS.md', entries)
        self.assertNotIn('zh-hans/AGENTS.md', entries)
        current = languages.layout_for('zh-hans', {'default_language': 'zh-hans', 'overrides': {}}, 'zh-hans')
        self.assertEqual('/', current['languages']['zh-hans']['public_path'])
        repo.read.side_effect = lambda path, *args, **opts: b'directory' if path == 'zh-hans/en' else None
        for default in ('zh-hans', 'en'):
            settings = {'default_language': default, 'overrides': {'en': {}}}
            with self.assertRaisesRegex(ValueError, 'zh-hans/en'):
                languages.sync(repo, 'master', '', 'base', current, {'language': 'zh-hans', 'site_languages': settings}, None, None)
        repo.commit.assert_not_called()

    def test_flat_migration_preserves_mixed_workflow_branches(self):
        repo = Mock()
        repo.json.return_value = {'language': 'en'}
        official = b'push:\n      - master\npull_request:\n      - master\nmake refine release_finish'
        set_repository_files(repo, {'.github/workflows/build.yml': official.replace(b'master', b'main', 1)})
        with patch.object(languages, 'FLAT_WORKFLOWS', {hashlib.sha256(official).hexdigest()}):
            for adopt in (True, False):
                with self.assertRaisesRegex(ValueError, 'workflow'):
                    languages.legacy_upgrade_entries(repo, 'base', 'en', 'main', adopt=adopt)
        repo.blob.assert_not_called()

    def test_flat_migrations_stop_before_writing_custom_exclusions_or_downloads(self):
        repo = Mock()
        workflow = b'make refine release_finish'
        repo.json.return_value = {'language': 'zh-hans', 'plugins': ['lanying-grow-ai']}
        for path in ('.gitignore', '.ignore', '.bookignore', 'scripts/docs/download.txt',
                     'tests/example-data.json', languages.NATIVE_BUILD_SCRIPT):
            with self.subTest(path=path), patch.object(languages, 'FLAT_WORKFLOWS', {hashlib.sha256(workflow).hexdigest()}):
                set_repository_files(repo, {'README.md': b'home', 'SUMMARY.md': b'contents',
                                            '.github/workflows/build.yml': workflow, path: b'custom'})
                with self.assertRaisesRegex(ValueError, 'cannot be migrated safely'):
                    languages.legacy_upgrade_entries(repo, 'base', 'zh-hans', 'master')
                with self.assertRaisesRegex(ValueError, 'cannot be migrated safely'):
                    languages.adopt_growai_repository(repo, 'base', 'master', {'language': 'zh-hans'},
                                                      None, 'site-layout.json', {})
        repo.blob.assert_not_called()
        repo.create_commit.assert_not_called()

    @patch.object(languages, 'Repository')
    def test_legacy_upgrade_moves_content_and_keeps_gitbook_tooling(self, template):
        repo = Mock()
        repo.read.side_effect = [None, b'make refine release_finish']
        repo.json.return_value = {'language': 'zh-hans'}
        repo.request.return_value = {'tree': [
            {'path': name, 'sha': f'sha-{name}', 'mode': '100644', 'type': 'blob'}
            for name in ['README.md', 'SUMMARY.md', 'AGENTS.md', 'articles/AGENTS.md', 'articles/guide.md', 'assets/logo.png']
        ] + [languages.entry('scripts/subdirectory_summary.py', '73c1bc6dff5661be5c1325de733ef3deea3f6a65'),
             languages.entry('tests/test_subdirectory_summary.py', '83a598ae28837a1ac63f3ce43362e4ed910dda87')]}
        repo.blob.side_effect = lambda data: data
        changes = languages.legacy_upgrade_entries(repo, 'base', 'zh-hans', 'master')
        template.assert_not_called()
        self.assertEqual((languages.LEGACY_TEMPLATE / languages.NATIVE_BUILD_SCRIPT).read_bytes(),
                         changes[languages.NATIVE_BUILD_SCRIPT]['sha'])
        self.assertIn(b'python3 scripts/build_languages.py', changes['Makefile']['sha'])
        self.assertNotIn('AGENTS.md', changes)
        self.assertNotIn('zh-hans/AGENTS.md', changes)
        self.assertEqual('sha-articles/AGENTS.md', changes['zh-hans/articles/AGENTS.md']['sha'])
        self.assertIsNone(changes['articles/guide.md']['sha'])
        self.assertEqual('sha-articles/guide.md', changes['zh-hans/articles/guide.md']['sha'])
        self.assertEqual('sha-assets/logo.png', changes['zh-hans/assets/logo.png']['sha'])
        self.assertNotIn('tests/test_subdirectory_summary.py', changes)
        self.assertNotIn('zh-hans/scripts/subdirectory_summary.py', changes)

    def test_second_language_copies_complete_assets(self):
        for primary, added in (('zh-hans', 'en'), ('en', 'zh-hans')):
            with self.subTest(primary=primary):
                settings = {'default_language': primary, 'overrides': {added: {}}}
                site = {'language': primary, 'site_languages': settings, 'name': 'Docs'}
                current = languages.layout_for(primary, {'default_language': primary, 'overrides': {}}, primary)
                files = {f'{primary}/README.md': b'# Home',
                         f'{primary}/assets/styles/website.css': b'body {}',
                         f'{primary}/assets/logo.png': b'logo', f'{primary}/assets/favicon.ico': b'icon',
                         f'{primary}/assets/apple-touch-icon.png': b'touch icon',
                         f'{primary}/assets/fonts/body.woff2': b'font',
                         'assets/draft.svg': b'draft', '.bookignore': b'/assets/draft.svg\n'}
                repo = Mock()
                set_repository_files(repo, files)
                repo.json.side_effect = lambda p, *_args, **_opts: {'pluginsConfig': {'lanying-grow-ai': {}}} if p == 'book.json' else None
                repo.blob.side_effect = lambda data: data
                languages.sync(repo, 'master', '', 'parent', current, site, lambda _, config, changed: config, None)
                changes = repo.commit.call_args.args[1]
                self.assertNotIn(f'{added}/assets/draft.svg', changes)
                for source, content in files.items():
                    if '/assets/' in source:
                        self.assertEqual(content, changes[added + source.removeprefix(primary)]['sha'])
                self.assertFalse(any(path.startswith('assets/') for path in changes))

    def test_new_language_inherits_only_publishable_source_paths(self):
        for prefix in ('', 'docs/'):
            with self.subTest(prefix=prefix):
                repo = Mock()
                files = {
                    '.ignore': b'/zh-hans/assets/banners/*.svg',
                    '.gitignore': b'/zh-hans/assets/internal/',
                    '.bookignore': b'!/zh-hans/assets/banners/public.svg\n/zh-hans/assets/DRAFT.svg',
                    'zh-hans/assets/banners/draft.svg': b'draft banner',
                    'zh-hans/assets/banners/public.svg': b'public banner',
                    'zh-hans/assets/internal/private.svg': b'private',
                    'zh-hans/assets/draft.svg': b'draft',
                    'zh-hans/assets/logo.png': b'logo',
                }
                set_repository_files(repo, {prefix + name: content for name, content in files.items()})
                entries = {}
                languages.localize_assets(repo, 'parent', prefix, entries, ('zh-hans', 'en'),
                                          ('zh-hans',), 'zh-hans', 'zh-hans', upgrade=False)
                self.assertEqual({prefix + 'en/assets/banners/public.svg': b'public banner',
                                  prefix + 'en/assets/logo.png': b'logo'},
                                 {name: item['sha'] for name, item in entries.items()})

    def test_seed_assets_match_gitbook_literal_brackets(self):
        repo = Mock()
        repo.read.side_effect = lambda path, *args, **kwargs: (
            b'/zh-hans/assets/banner[1].svg\n/zh-hans/assets/hidden*.svg\n'
            b'!/zh-hans/assets/hidden[2].svg\n/zh-hans/assets/q?.svg\n'
            if path == '.bookignore' else None)
        names = ['banner[1]', 'banner1', 'hidden[2]', 'hidden2', 'q?', 'q1']
        assets = {f'assets/{name}.svg': name for name in names}
        allowed = languages.publishable_seed_assets(repo, 'parent', '', 'zh-hans/', assets)
        self.assertEqual({'banner1', 'hidden[2]', 'q1'}, set(allowed.values()))

    def test_new_localized_site_replaces_only_template_seed(self):
        for primary, root in ((code, root) for code in ('en', 'zh-hant', 'ja') for root in ('', 'zh-hans')):
            with self.subTest(primary=primary, root=root):
                repo = Mock()
                repo.read.return_value = None
                book = {'pluginsConfig': {'edit-link': {'base': 'github'}, 'lanying-grow-ai': {}}}
                repo.json.side_effect = lambda path, *_args, **_opts: book if path == 'book.json' else None
                repo.request.return_value = {'tree': [
                    {'path': 'zh-hans/README.md', 'mode': '100644', 'type': 'blob', 'sha': 'readme'},
                    {'path': 'zh-hans/assets/logo.png', 'mode': '100644', 'type': 'blob', 'sha': 'logo'},
                ]}
                blobs = {}
                def blob(data):
                    key = str(len(blobs))
                    blobs[key] = data
                    return key
                repo.blob.side_effect = blob
                current = languages.layout_for('zh-hans', {'default_language': 'zh-hans', 'overrides': {}}, root)
                site = {'language': primary, 'name': 'Docs', 'site_language_seed_pending': 'on'}
                languages.sync(repo, 'master', '', 'seed', current, site, lambda _cfg, src, changed: src, Mock())
                entries = repo.commit.call_args.args[1]
                layout = json.loads(blobs[entries['site-layout.json']['sha']])
                self.assertEqual([primary], list(layout['languages']))
                self.assertEqual('/' if root else f'/{primary}/', layout['languages'][primary]['public_path'])
                self.assertEqual(primary, languages.release_language(layout, {'article_language': primary}, primary))
                self.assertEqual('logo', entries[f'{primary}/assets/logo.png']['sha'])
                self.assertIsNone(entries['zh-hans/README.md']['sha'])

    def seenical_repo(self, codes, *, kb=True):
        layout = languages.layout_for(codes[0], {'default_language': codes[0],
                                                'overrides': {code: {} for code in codes[1:]}}, codes[0])
        manifest = {'template': 'seenical', 'repository_version': 1, 'patch_level': 2,
                    **{key: value for key, value in layout.items() if key != 'version'}}
        if kb:
            manifest['kb_template_version'] = 1
        files = {'seenical.json': json.dumps(manifest).encode(),
                 'book.json': b'{"pluginsConfig":{"seenical":{},"edit-link":{"base":"github"}}}'}
        for code in codes:
            files[f'{code}/README.md'] = b'# Home'
            files[f'{code}/SUMMARY.md'] = b'# Summary\n\n* [Home](README.md)\n'
            files[f'{code}/assets/logo.png'] = b'logo'
            if kb:
                for section in languages.KB_SECTIONS:
                    files[f'{code}/{section}/README.md'] = f'# {section}'.encode()
        repo = Mock()
        set_repository_files(repo, files)
        repo.request.return_value['tree'].append({'type': 'tree', 'path': codes[0], 'sha': 'original'})
        repo.json.side_effect = lambda path, *args, **kwargs: json.loads(files[path]) if path in files else None
        repo.blob.side_effect = lambda content: content
        return repo

    def sync_seenical_repo(self, repo, primary, pending=True):
        site = {'language': primary, 'site_template': 'seenical', 'name': 'Docs'}
        if pending:
            site['site_language_seed_pending'] = 'on'
        layout, path, manifest = languages.read_site_layout(repo, 'initial', site)
        languages.sync(repo, 'master', '', 'initial', layout, site, lambda _site, book, changed: book,
                       None, layout_path=path, manifest=manifest)
        return repo.commit.call_args.args[1]

    @patch.object(languages, 'Repository')
    def test_seenical_initial_language_uses_requested_root_and_versioned_sections(self, template):
        template.return_value.request.return_value = {
            'tree': [{'type': 'tree', 'path': 'zh-hans', 'sha': 'original'}]}
        template.return_value.read.return_value = b'# Localized home'
        for code, first, kb in [('en', 'Wiki', True), ('zh-hant', '產品百科', True),
                                ('ja', '製品情報', True), ('en', None, False)]:
            with self.subTest(code=code, kb=kb):
                repo = self.seenical_repo(['zh-hans'], kb=kb)
                entries = self.sync_seenical_repo(repo, code)
                manifest = json.loads(entries['seenical.json']['sha'])
                self.assertEqual(code, manifest['default_language'])
                self.assertEqual(code, manifest['legacy_root_language'])
                self.assertEqual({code: {'source_dir': code, 'public_path': '/'}}, manifest['languages'])
                self.assertEqual(b'logo', entries[f'{code}/assets/logo.png']['sha'])
                self.assertIsNone(entries['zh-hans/README.md']['sha'])
                summary = entries[f'{code}/SUMMARY.md']['sha'].decode()
                if kb:
                    self.assertEqual(8, summary.count('/README.md)'))
                    self.assertIn(f'* [{first}](wiki/README.md)', summary)
                    for section in ('wiki', 'compare', 'pricing', 'qa', 'integrations', 'solutions', 'glossary', 'news'):
                        self.assertIsNone(entries[f'zh-hans/{section}/README.md']['sha'])
                        self.assertIn(f'{code}/{section}/README.md', entries)
                else:
                    self.assertNotIn('en/wiki/README.md', entries)
                    self.assertNotIn('wiki/', summary)

    @patch.object(languages, 'Repository')
    def test_retry_accepts_original_seed_after_official_template_changes(self, template):
        template.return_value.read.return_value = b'# Home'
        template.return_value.request.return_value = {
            'tree': [{'type': 'tree', 'path': 'zh-hans', 'sha': 'new-template'}]}
        for kb, seed in [(False, '834dc729533ed0bc4893b91676859e01ec24750c'),
                         (True, 'f5f5f7a8226df51883562b63d290193db43f0e39'),
                         (True, '1a660a293354bc09af83fd8ea29828159fc697c8')]:
            with self.subTest(kb=kb, seed=seed):
                repo = self.seenical_repo(['zh-hans'], kb=kb)
                tree = repo.request.return_value['tree']
                next(item for item in tree if item['path'] == 'zh-hans')['sha'] = seed
                entries = self.sync_seenical_repo(repo, 'en')
                self.assertEqual('en', json.loads(entries['seenical.json']['sha'])['default_language'])
                self.assertEqual(kb, 'en/wiki/README.md' in entries)
                self.assertIsNone(entries['zh-hans/README.md']['sha'])
        template.return_value.request.assert_not_called()

    @patch.object(languages, 'Repository')
    def test_seenical_refuses_changed_seed_even_when_only_homepage_changed(self, template):
        repo = self.seenical_repo(['zh-hans'])
        tree = repo.request.return_value['tree']
        next(item for item in tree if item['path'] == 'zh-hans/README.md')['sha'] = b'# My site'
        next(item for item in tree if item['path'] == 'zh-hans')['sha'] = 'edited'
        for original in ({'tree': [{'type': 'tree', 'path': 'zh-hans', 'sha': 'original'}]},
                         {'tree': []}, {'tree': tree, 'truncated': True}):
            with self.subTest(original=original):
                template.return_value.request.return_value = original
                with self.assertRaisesRegex(ValueError, 'differs from the official'):
                    self.sync_seenical_repo(repo, 'en')
                repo.commit.assert_not_called()
                repo.blob.assert_not_called()

    @patch.object(languages, 'Repository')
    def test_seenical_existing_and_already_initialized_sites_keep_their_language_contents(self, template):
        for codes, primary, pending in [(['zh-hans'], 'zh-hans', False), (['en'], 'en', True),
                                        (['zh-hans', 'en'], 'en', False), (['zh-hans', 'en'], 'en', True)]:
            with self.subTest(codes=codes, primary=primary, pending=pending):
                repo = self.seenical_repo(codes)
                entries = self.sync_seenical_repo(repo, primary, pending)
                self.assertNotIn('seenical.json', entries)
                self.assertNotIn('LANGS.md', entries)
                self.assertFalse(any(name.endswith('.md') for name in entries))
                template.assert_not_called()

    @patch.object(languages, 'Repository')
    @patch.object(languages, 'LEGACY_SUMMARY_FORMATTER', hashlib.sha256(b'old').hexdigest())
    def test_seenical_adds_localized_template_homepages(self, template):
        for primary, added, seed in (
                ('zh-hans', 'en', 'scripts/home/en.md'), ('en', 'zh-hans', 'zh-hans/README.md'),
                ('ja', 'zh-hant', 'scripts/home/zh-hant.md'), ('zh-hant', 'ja', 'scripts/home/ja.md')):
            with self.subTest(added=added):
                template.reset_mock()
                homepage = '# Localized heading\n\n## Quick start\n'.encode()
                template.return_value.read.return_value = homepage
                repo = Mock()
                script = 'scripts/subdirectory_summary.py'
                set_repository_files(repo, {f'{primary}/README.md': b'# Custom home', script: b'old'})
                book = {'pluginsConfig': {'edit-link': {'base': 'github'}, 'seenical': {}}}
                repo.json.side_effect = lambda path, *_args, **_opts: book if path == 'book.json' else None
                repo.blob.side_effect = lambda data: data
                current = languages.layout_for(primary, {'default_language': primary, 'overrides': {}})
                site = {'language': primary, 'name': 'Docs',
                        'site_languages': {'default_language': primary, 'overrides': {added: {}}}}
                languages.sync(repo, 'master', '', 'parent', current, site,
                               lambda _site, config, _changed: config, None)
                template.return_value.read.assert_called_once_with(seed, 'master')
                patches = repo.commit.call_args.kwargs['patch_entries']
                if added in ('zh-hant', 'ja'):
                    self.assertEqual((languages.LEGACY_TEMPLATE / script).read_bytes(), patches[script]['sha'])
                else:
                    self.assertNotIn(script, patches)
                entries = repo.commit.call_args.args[1]
                self.assertEqual(homepage, entries[f'{added}/README.md']['sha'])
                self.assertNotIn(f'{primary}/README.md', entries)
                expected_label = languages.SEENICAL_HOME_LABELS[added]
                self.assertEqual(f'# Summary\n\n* [{expected_label}](README.md)\n'.encode(),
                                 entries[f'{added}/SUMMARY.md']['sha'])

    def test_seenical_sync_corrects_default_labels_and_preserves_custom_navigation(self):
        settings = {'default_language': 'zh-hans', 'overrides': {'en': {}}}
        site = {'language': 'zh-hans', 'name': 'Docs', 'site_languages': settings}
        layout = languages.layout_for('zh-hans', settings, 'zh-hans')
        tail = b'\r\n* [Documentation](articles/README.md)\r\n'
        files = {'en/README.md': b'# Home', 'zh-hans/README.md': b'# Home',
                 'en/SUMMARY.md': b'# Summary\r\n\r\n* [Documentation](README.md)' + tail,
                 'zh-hans/SUMMARY.md': '# Summary\n\n* [产品文档](README.md)'.encode()}
        books = {'book.json': {'pluginsConfig': {'seenical': {}, 'edit-link': {'label': '在GitHub上编辑'}}}}
        repo = Mock()
        set_repository_files(repo, files)
        repo.json.side_effect = lambda path, *_args, **_opts: books.get(path)
        repo.blob.side_effect = lambda content: content

        def sync():
            languages.sync(repo, 'master', '', 'parent', layout, site, lambda _s, book, _c: book, None,
                           previous=languages.book_sync_state(site))
            return {k: v['sha'] for k, v in repo.commit.call_args.args[1].items()}

        edits = sync()
        self.assertEqual(b'# Summary\r\n\r\n* [Home](README.md)' + tail, edits['en/SUMMARY.md'])
        self.assertEqual('# Summary\n\n* [首页](README.md)'.encode(), edits['zh-hans/SUMMARY.md'])
        files.update(edits)
        books['en/book.json'] = json.loads(edits['en/book.json'])
        edit_link = books['en/book.json']['pluginsConfig']['edit-link']
        self.assertEqual('Edit on GitHub', edit_link['label'])
        self.assertEqual({}, sync())

        files['en/SUMMARY.md'] = b'# Summary\n\n* [Start here](README.md)' + tail
        edit_link['label'] = 'Suggest an edit'
        self.assertEqual({}, sync())
        del edit_link['label']
        books['book.json']['pluginsConfig']['edit-link']['label'] = 'Edit with our team'
        self.assertEqual({}, sync())

    def test_seenical_footer_marks_only_site_owned_links(self):
        from test_grow_ai_patch import load_grow_ai
        transform = load_grow_ai().transform_site_to_book_json
        for key in ('seenical', 'lanying-grow-ai'):
            for official in ('', 'https://company.example/en?ref=docs#position'):
                with self.subTest(plugin=key, official=official):
                    book = {'pluginsConfig': {key: {}, 'tbfed-pagefooter': {}}}
                    site = {'language': 'en', 'copyright': 'Example', 'official_website_url': official}
                    plugins = transform(site, book, 'org', 'site', 'master',
                                        {'copyright'})['pluginsConfig']
                    footer = plugins['tbfed-pagefooter']['copyright']
                    self.assertIn(f"href='{official or '/'}'", footer)
                    self.assertIn("href='/sitemap.xml'", footer)
                    self.assertIn('>Home<' if key == 'seenical' and not official else '>Official Website<', footer)
                    self.assertEqual(key == 'seenical', 'data-seenical-site-path="/sitemap.xml"' in footer)
                    self.assertEqual(key == 'seenical' and not official, 'data-seenical-site-path="/"' in footer)

    def test_concurrent_save_rejection_does_not_change_git_refs(self):
        repo = Mock()
        repo.read.return_value = b'old file'
        book = {'pluginsConfig': {'edit-link': {'base': 'github'}, 'lanying-grow-ai': {}}}
        repo.json.side_effect = lambda path, *_args, **_opts: book if path == 'book.json' else None
        current = languages.layout_for('zh-hans', {'default_language': 'zh-hans', 'overrides': {}})
        site = {'language': 'zh-hans', 'name': 'Docs'}
        before_publish = Mock(side_effect=ValueError('site revision changed'))
        with self.assertRaisesRegex(ValueError, 'site revision changed'):
            languages.sync(repo, 'master', '', 'base', current, site,
                           lambda _cfg, src, changed: src, Mock(), before_publish=before_publish)
        repo.commit.assert_not_called()

    def test_repository_ref_wait_is_bounded_and_only_retries_ref_reads(self):
        repo = languages.Repository('https://api.github.test/repos/org/site', {})
        cases = [
            ('GET', 'git/ref/heads/master', 409, True, 4),
            ('GET', 'git/ref/heads/master', 409, False, 1),
            ('GET', 'git/ref/heads/master', 403, True, 1),
            ('PATCH', 'git/refs/heads/master', 409, True, 1),
        ]
        for method, path, status, wait_for_ref, attempts in cases:
            with self.subTest(method=method, status=status, wait_for_ref=wait_for_ref), \
                    patch.object(languages.requests, 'request', return_value=Mock(status_code=status, ok=False)) as request, \
                    patch.object(languages.time, 'sleep') as sleep:
                with self.assertRaisesRegex(ValueError, f'HTTP {status}'):
                    repo.request(method, path, wait_for_ref=wait_for_ref)
                self.assertEqual(attempts, request.call_count)
                self.assertEqual(attempts - 1, sleep.call_count)

    def test_closed_or_deleted_upgrade_no_longer_counts_as_open(self):
        repo = languages.Repository('https://example.invalid', {})
        with patch.object(repo, 'request', side_effect=[{'state': 'open'}, {'state': 'closed'}, None]) as request:
            url = 'https://github.com/example/repo/pull/5'
            self.assertTrue(repo.upgrade_is_open(url))
            self.assertFalse(repo.upgrade_is_open(url))
            self.assertFalse(repo.upgrade_is_open(url))
            self.assertFalse(repo.upgrade_is_open(''))
            request.assert_called_with('GET', 'pulls/5', missing_ok=True)

    def test_patch_commit_uses_settings_as_parent_and_updates_ref_once(self):
        repo = languages.Repository('https://example.invalid', {})
        settings = {'book.json': languages.entry('book.json', 'user-book')}
        upgrade = {'book.json': languages.entry('book.json', 'upgraded-user-book')}
        for first in (settings, {}):
            with self.subTest(settings=bool(first)):
                replies = [{'tree': {'sha': 'base-tree'}}]
                if first:
                    replies += [{'sha': 'settings-tree'}, {'sha': 'settings-head'}]
                replies += [{'sha': 'patch-tree'}, {'sha': 'patch-head'}, {}]
                with patch.object(repo, 'request', side_effect=replies) as request:
                    repo.commit('base-head', first, 'main', '', patch_entries=upgrade)
                calls = request.call_args_list
                self.assertEqual(['POST', 'git/trees'], list(calls[-3].args))
                self.assertEqual({'base_tree': 'settings-tree' if first else 'base-tree',
                                  'tree': list(upgrade.values())}, calls[-3].kwargs['json'])
                self.assertEqual(['settings-head' if first else 'base-head'], calls[-2].kwargs['json']['parents'])
                self.assertEqual(languages.TEMPLATE_PATCH_MESSAGE, calls[-2].kwargs['json']['message'])
                refs = [call for call in calls if 'git/refs/' in call.args[1]]
                self.assertEqual([calls[-1]], refs)
                request.assert_called_with('PATCH', 'git/refs/heads/main', json={'sha': 'patch-head', 'force': False})

    def test_retry_reuses_an_open_upgrade_pr(self):
        repo = languages.Repository('https://api.github.test/repos/owner/site', {})
        head = 'seenical-language-upgrade-retry'
        url = 'https://github.test/owner/site/pull/5'
        with patch.object(repo, 'request', side_effect=[{'object': {'sha': 'commit'}}, [{'html_url': url}]]) as request:
            self.assertEqual(url, repo.commit('new-parent', {}, 'master', head))
            self.assertEqual(2, request.call_count)
            request.assert_called_with('GET', 'pulls', params={
                'state': 'open', 'head': f'owner:{head}', 'base': 'master',
            })

    def test_retry_creates_pr_from_existing_upgrade_branch(self):
        repo = languages.Repository('https://api.github.test/repos/owner/site', {})
        head = 'seenical-language-upgrade-retry'
        url = 'https://github.test/owner/site/pull/5'
        with patch.object(repo, 'request', side_effect=[{'object': {'sha': 'commit'}}, [], {'html_url': url}]) as request:
            self.assertEqual(url, repo.commit('parent', {}, 'master', head))
            self.assertEqual(3, request.call_count)
            self.assertEqual(('POST', 'pulls'), request.call_args.args)
            self.assertEqual(head, request.call_args.kwargs['json']['head'])

    def test_upgrade_digest_covers_tracking_and_localized_settings(self):
        saved = {'language': 'zh-hans', 'site_languages': {'default_language': 'en'},
                 'baidu_token': 'old', 'google_token': 'old'}
        digest = languages.upgrade_digest(saved)
        for field in ('baidu_token', 'google_token', 'site_languages', 'custom_site_url'):
            with self.subTest(field=field):
                self.assertNotEqual(digest, languages.upgrade_digest({**saved, field: 'changed'}))
        self.assertEqual(digest, languages.upgrade_digest({**saved, 'agent_tools_revision': 2}))
        self.assertEqual(digest, languages.upgrade_digest({**saved, 'name': 'Renamed'}))
        self.assertEqual(digest, languages.upgrade_digest({**saved, 'custom_site_url': ''}))

    def test_pending_upgrade_can_be_found_before_receipt_is_saved(self):
        repo = languages.Repository('https://api.github.test/repos/owner/site', {})
        site = {'language_upgrade_head': 'pending-upgrade'}
        with patch.object(repo, 'request', return_value=[{'html_url': 'https://github.test/owner/site/pull/1'}]) as request:
            self.assertTrue(repo.has_open_upgrade(site, 'master'))
            request.assert_called_once_with('GET', 'pulls', params={
                'head': 'owner:pending-upgrade', 'base': 'master', 'state': 'open'})
        with patch.object(repo, 'request', return_value=[]):
            self.assertFalse(repo.has_open_upgrade(site, 'master'))
