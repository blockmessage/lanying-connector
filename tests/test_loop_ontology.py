import base64
import json
import tempfile
import unittest
from unittest.mock import MagicMock, Mock, patch

import lanying_loop_ontology as ontology
from lanying_workspace_github import blob_sha
from test_grow_ai_patch import load_grow_ai, task


class LoopOntologyTest(unittest.TestCase):
    def setUp(self):
        self.grow = grow = load_grow_ai()
        self.plan = dict(task(), site_id_list=['7'], target_dir='/qa')
        self.run = dict(task_id='task', task_run_id='run', user_id='user', article_language='en',
                        publish_language='zh-hans', start_from=0, article_count=1)
        url = 'https://github.com/team/docs'
        self.site = dict(site_id='7', language='en', type='gitbook', github_hosting='on', github_url=url,
                         github_hosting_url=url, github_base_branch='production', site_template='seenical')
        grow.get_site = Mock(return_value=self.site)
        env = patch.dict('os.environ', GITHUB_HOSTING_ORG='team', GITHUB_HOSTING_TOKEN='secret-token')
        env.start()
        self.addCleanup(env.stop)
        grow.github_repository_info = Mock(return_value={'full_name': 'team/docs', 'private': False, 'id': 7})
        self.repo = grow.site_languages.Repository('not-used', {})
        grow.managed_site_repository = Mock(return_value=(self.repo, 'team', 'docs'))
        self.repo.read = Mock(side_effect=self.read)
        self.repo.request = Mock(side_effect=self.request)
        self.head = 'a' * 40
        self.price = 'zh-hans/pricing/team.md'
        self.index = {'entities': [
            {'id': 'atlas', 'name': 'Atlas', 'pages': {'zh-hans': {'source': 'zh-hans/wiki/atlas.md'}}},
            {'id': 'team', 'name': '团队版', 'aliases': ['Pro'], 'pages': {
                'zh-hans': {'source': self.price}, 'en': {'source': 'en/pricing/other.md'}}},
            {'id': 'foreign', 'name': 'OTHER MARKET', 'pages': {'en': {'source': 'en/wiki/other.md'}}},
        ]}
        self.data = {
            ontology.INDEX: json.dumps(self.index),
            'zh-hans/SUMMARY.md': '* [团队版](pricing/team.md#price)\n* [产品](wiki/atlas.md)\n',
            self.price: '---\nvisibility: public\ndraft: false\n---\n# 团队版\n299 元/月',
            'zh-hans/wiki/atlas.md': '# Atlas\n团队知识库',
            'en/pricing/other.md': 'OTHER MARKET',
        }
        self.snapshot = {'ontology_source': {'target': grow.ontology_target(self.site, self.plan)},
                         'reference_document_ids': ['doc']}
        grow.update_task_run_field = Mock()
        self.redis = MagicMock()
        grow.lanying_redis.get_redis_connection = lambda: self.redis
        self.pipe = self.redis.pipeline.return_value.__enter__.return_value
        self.redis.hget.return_value = self.pipe.hget.return_value = 0
        self.pipe.execute.return_value = [1, 1]
        self.redis.hmget.side_effect = lambda key, fields: [None] * len(fields)
        self.redis.hsetnx.return_value = 1
        self.redis.hexists.return_value = False

    def request(self, method, path, **options):
        self.assertEqual('GET', method)
        if path == 'git/ref/heads/production':
            return {'object': {'sha': self.head}}
        self.assertTrue(path.startswith('git/trees/'), path)
        commit = path.split('/')[-1]
        return {'tree': [{'path': name, 'type': 'blob', 'mode': '100644',
                          'size': len(text.encode()), 'sha': blob_sha(self.read(name, commit))}
                         for name, text in self.data.items()]}

    def read(self, path, commit, optional=False):
        if optional and path not in self.data:
            return None
        text = self.data[path]
        if commit == 'b' * 40 and path == self.price:
            text = text.replace('299', '399')
        return text.encode()

    def load_prompt(self):
        return self.grow.load_loop_facts('app', self.plan, self.run, self.snapshot)

    def load(self):
        prompt = self.load_prompt()
        return prompt.text if prompt else None

    def set_offer(self, facts, entity=1):
        page = self.index['entities'][entity]['pages']['zh-hans']
        page.update(facts=facts, source_blob_sha=blob_sha(self.data[page['source']].encode()))
        self.data[ontology.INDEX] = json.dumps(self.index)

    def test_verified_prices_use_the_catalog_not_the_title_or_markdown_layout(self):
        self.index['entities'][1].update(type='Offer', name='Atlas 团队版')
        self.index['entities'].append({'type': 'Offer', 'name': 'Atlas 企业版',
                                      'pages': {'zh-hans': {'source': self.price}}})
        self.data[self.price] = ('\ufeff---\r\nvisibility: public\r\n---\r\n# 合同说明\r\n' + '详细条款\r\n' * 230
                                 + '团队版首购 299 元，续费 899 元。企业版 1599 元。\r\n'
                                 + '~~~\r\n示例旧价 9999 元\r\n~~~')
        self.set_offer('首购 299 元，续费 899 元。')
        self.set_offer('企业版 1599 元。', -1)
        prompt = self.load()
        catalog = json.loads(prompt.splitlines()[-1])['facts']
        self.assertEqual({'Atlas 团队版': '首购 299 元，续费 899 元。', 'Atlas 企业版': '企业版 1599 元。'},
                         {row['name']: row['facts'] for row in catalog})
        self.assertNotIn('9999', prompt)
        self.assertNotIn('详细条款', prompt)
        self.assertNotIn('OTHER MARKET', prompt)
        self.assertNotIn(self.price, [c.args[0] for c in self.repo.read.call_args_list])

    def test_blob_sha_is_for_the_source_in_the_pinned_commit(self):
        self.set_offer('团队版月付 299 元')
        initial = json.dumps(self.snapshot)
        self.assertIn('团队版月付 299 元', self.load())
        saved = self.grow.update_task_run_field.call_args.args[3]
        self.assertNotIn('团队版月付', saved)
        self.head = 'b' * 40
        self.snapshot = json.loads(saved)
        self.assertIn('团队版月付 299 元', self.load())
        self.snapshot = json.loads(initial)
        prompt = self.load()
        self.assertIn('facts_incomplete', prompt)
        self.assertNotIn('299', prompt)
        self.assertNotIn('399', prompt)
        self.data[self.price] = self.data[self.price].replace('299', '399')
        self.set_offer('团队版月付 399 元')
        self.head = 'c' * 40
        self.snapshot = json.loads(initial)
        self.assertIn('团队版月付 399 元', self.load())

    def test_large_index_and_summary_use_tree_blobs_without_changing_the_prompt(self):
        self.set_offer('299 元/月')
        expected = self.load()
        self.snapshot['ontology_source'].pop('commit')
        self.head = 'c' * 40
        mib = 1024 * 1024
        self.data[ontology.INDEX] = self.data[ontology.INDEX].ljust(mib + 1)
        summary = 'zh-hans/SUMMARY.md'
        self.data[summary] += '<!--' + 'x' * (4 * mib - len(self.data[summary].encode()) - 7) + '-->'
        blobs = {blob_sha(self.data[path].encode()): self.data[path].encode()
                 for path in (ontology.INDEX, summary)}

        def request(method, path, **options):
            if path.startswith('git/blobs/'):
                data = blobs[path.split('/')[-1]]
                return {'encoding': 'base64', 'content': base64.encodebytes(data).decode()}
            return self.request(method, path, **options)

        self.repo.request.side_effect = request
        self.assertEqual(expected, self.load())
        self.head = 'b' * 40  # Later slices must still read the first large release.
        self.repo.read.reset_mock()
        self.repo.request.reset_mock()
        self.assertEqual(expected, self.load())
        self.assertEqual(['git/trees/' + 'c' * 40] + ['git/blobs/' + sha for sha in blobs],
                         [c.args[1] for c in self.repo.request.call_args_list])
        self.assertEqual(['.ignore', '.gitignore', '.bookignore'],
                         [c.args[0] for c in self.repo.read.call_args_list])

    def test_ontology_size_limits_are_applied_before_downloading(self):
        mib = 1024 * 1024
        self.data[ontology.INDEX] = self.data[ontology.INDEX].ljust(mib)
        self.load()
        self.repo.read.assert_any_call(ontology.INDEX, self.head)
        tree = self.request('GET', 'git/trees/' + self.head)['tree']
        for path, size, mode in ((ontology.INDEX, 4 * mib + 1, '100644'),
                                 ('zh-hans/SUMMARY.md', 4 * mib + 1, '100644'),
                                 ('.bookignore', mib + 1, '100644'),
                                 (ontology.INDEX, mib + 1, '120000')):
            with self.subTest(path=path, mode=mode):
                entries = [e for e in tree if e['path'] != path]
                entries.append(dict(path=path, mode=mode, size=size, sha='d' * 40))
                self.repo.request.return_value = {'tree': entries}
                self.repo.request.side_effect = None
                self.repo.read.reset_mock()
                self.repo.request.reset_mock()
                with self.assertRaises(ValueError) as raised:
                    self.load()
                failure = self.grow.ontology_failure('app', 'run', raised.exception)
                if mode == '100644':
                    self.assertIn(path.rsplit('/', 1)[-1], failure['message'])
                    self.assertIn('1 MiB' if path == '.bookignore' else '4 MiB', failure['message'])
                else:
                    self.assertNotIn('MiB', failure['message'])
                self.assertNotIn(path, [c.args[0] for c in self.repo.read.call_args_list])
                self.assertEqual(1, self.repo.request.call_count)

    def test_large_blob_must_match_pinned_sha_and_size(self):
        data = self.data[ontology.INDEX].ljust(1024 * 1024 + 1).encode()
        self.data[ontology.INDEX] = data.decode()
        tree = self.request('GET', 'git/trees/' + self.head)
        entry = next(e for e in tree['tree'] if e['path'] == ontology.INDEX)
        self.snapshot['ontology_source']['commit'] = self.head
        for change in ({'size': len(data) + 1}, {'sha': 'd' * 40}):
            with self.subTest(change=change):
                bad_tree = {'tree': [dict(entry, **change)]}
                blob = {'encoding': 'base64', 'content': base64.b64encode(data).decode()}
                self.repo.request.side_effect = [bad_tree, blob]
                with self.assertRaisesRegex(ValueError, 'pinned tree'):
                    self.load()
        self.repo.read.assert_not_called()

    def test_generation_uses_release_language_and_keeps_article_format(self):
        grow = self.grow
        self.set_offer('299 元/月')
        self.set_offer('团队知识库', 0)
        result = grow.find_title('app', 'task', 'run', ['Pro guide'], 'off')
        grow.clean_user_message_count = Mock()
        grow.generate_article = Mock(side_effect=StopIteration)
        with self.assertRaises(StopIteration):
            grow.do_run_task_article('app', self.run, self.plan, 'article', 'bot', result['data']['title'], 'en',
                                     facts_prompt=self.load_prompt())
        self.assertIn('299 元/月', grow.generate_article.call_args.kwargs['loop_fact_context'])
        prompt = grow.generate_article.call_args.args[6]
        for value in ('299 元/月', '团队知识库', '目标栏目：qa', '文本一定要使用英文', 'Old article prompt', '<metadata>'):
            self.assertIn(value, prompt)
        self.assertNotIn('OTHER MARKET', prompt)
        self.assertNotIn('secret-token', prompt)
        self.redis.hsetnx.assert_called_once_with(grow.article_title_used_key('app', 'task'), 'Pro guide', 'run')
        self.assertNotIn(self.price, [call.args[0] for call in self.repo.read.call_args_list])

    def test_fact_policy_covers_verified_and_omitted_facts_but_not_legacy_runs(self):
        grow = self.grow
        grow.clean_user_message_count = Mock()
        grow.get_task_run = Mock(return_value={'material_input_snapshot': json.dumps(self.snapshot)})
        grow.request_to_ai = Mock(side_effect=StopIteration)

        def request(prompt):
            with self.assertRaises(StopIteration):
                grow.do_run_task_article('app', self.run, self.plan, 'article', 'bot', '团队版月付',
                                         'zh-hans', facts_prompt=prompt)
            return grow.request_to_ai.call_args.args[3:]

        for prompt in (None, self.load_prompt()):
            self.assertNotIn('seenical_ontology_facts', request(prompt)[1])
        self.data['zh-hans/SUMMARY.md'] = '* [团队版](pricing/team.md)'
        names_only = self.load_prompt()
        self.assertNotIn('Atlas', names_only.text)
        self.assertNotIn('seenical_ontology_facts', request(names_only)[1])
        self.data[self.price] = '团队版 229 元'
        self.set_offer('团队版 229 元')
        text, ext = request(self.load_prompt())
        self.assertIn('团队版 229 元', text)
        self.assertEqual('run', ext['seenical_task_run_id'])
        self.assertIs(ext['seenical_ontology_facts'], True)
        self.data[self.price] = '原文已改动'
        text, ext = request(self.load_prompt())
        self.assertIs(ext['seenical_ontology_facts'], True)
        self.assertIn('"facts_incomplete": true', text)
        self.assertNotIn('229 元', text)
        self.set_offer('条款' * 1400)
        text, ext = request(self.load_prompt())
        self.assertIs(ext['seenical_ontology_facts'], True)
        self.assertIn('"facts_incomplete": true', text)
        self.assertNotIn('条款', text)

    def mock_generation(self, *reasons):
        grow = self.grow
        grow.clean_user_message_count = Mock()
        self.run['material_input_snapshot'] = json.dumps(self.snapshot)
        grow.get_task_run = Mock(return_value=self.run)
        grow.increase_task_run_field_by_float = grow.increase_task_field_by_float = Mock()
        grow.lanying_utils.safe_json_loads = json.loads
        grow.parse_content_metadata = Mock(side_effect=StopIteration)
        chunks = []
        for i, reason in enumerate(reasons):
            message = {'content': '开头' + '正文' * 1600 + f'第{i}段末尾',
                       'ext': json.dumps({'ai': {'finish_reason': reason}})}
            chunks.append({'result': 'ok', 'data': {'messages': [message], 'message_quota_usage': 1}})
        grow.request_to_ai = Mock(side_effect=chunks)

    def test_event_uses_trigger_source_instead_of_site_topic_even_on_continuation(self):
        self.index['entities'][1]['name'] = '松塔样品台团队版'
        self.set_offer('每月 299 元，包含 12 席')
        self.plan['event_body'] = '青栎盘点单 QL-7319，在架 37 件，另有 8 件外借，目标 50 件。'
        for prompt in (self.load_prompt(), self.overflow_prompt(), None):
            self.mock_generation('length', 'stop')
            with self.assertRaises(StopIteration):
                self.grow.do_run_task_article('app', self.run, self.plan, 'article', 'bot', 'archive.md',
                                              'zh-hans', facts_prompt=prompt)
            self.assertEqual(2, self.grow.request_to_ai.call_count)
            for call in self.grow.request_to_ai.call_args_list:
                text, ext = call.args[3:]
                self.assertIn(self.plan['event_body'], text)
                self.assertEqual(ext['seenical_task_run_id'], 'run')
                for unrelated in ('松塔', '299 元', 'Atlas', '其他套餐', 'archive.md'):
                    self.assertNotIn(unrelated, text)
                self.assertNotIn('seenical_ontology_facts', ext)

    def test_event_excerpt_keeps_complete_lines_and_sentences_only(self):
        self.set_offer('团队版 299 元')
        for header, cut, rest in [('青栎盘点单 QL-7319。', '目标库存为5', '0 件'),
                                  ('Inventory. ', '5.', '50 元'),
                                  ('# 盘点单\n', 'Pro', 'duct'), ('', 'Pro', 'duct')]:
            with self.subTest(cut=cut):
                body = header.ljust(300 - len(cut), '甲') + cut + rest
                self.plan['event_body'] = body
                prompt = self.load_prompt()
                self.assertNotIn('299 元', prompt.text)
                self.mock_generation('length', 'stop')
                with self.assertRaises(StopIteration):
                    self.grow.do_run_task_article('app', self.run, self.plan, 'article', 'bot', 'archive.md',
                                                  'zh-hans', facts_prompt=prompt)
                first, continuation = self.grow.request_to_ai.call_args_list
                self.assertIn(json.dumps({'source': body}, ensure_ascii=False), first.args[3])
                if header:
                    self.assertIn(json.dumps({'source': header.strip()}, ensure_ascii=False), continuation.args[3])
                else:
                    self.assertNotIn('"source"', continuation.args[3])

    def test_event_only_includes_verified_facts_matching_the_source(self):
        self.set_offer('团队版 299 元')
        self.set_offer('无关百科事实', 0)
        self.plan['event_body'] = 'Pro 新版使用说明'
        for prompt in (self.load_prompt(), self.overflow_prompt()):
            self.assertIn('团队版 299 元', prompt.text)
            self.assertNotIn('无关百科事实', prompt.text)
            self.assertNotIn('其他套餐', prompt.text)
        self.data[self.price] = '已修改'
        self.assertNotIn('299 元', self.load())

    def test_continuations_reuse_pinned_context_without_relying_on_history(self):
        grow = self.grow
        self.set_offer('团队版 229 元')
        for facts in (self.load_prompt(), None):
            self.mock_generation('length', 'max_tokens', 'stop')
            with self.assertRaises(StopIteration):
                grow.do_run_task_article('app', self.run, self.plan, 'article', 'bot', '三个工作区月付',
                                         'en', facts_prompt=facts)
            grow.parse_content_metadata.assert_called_once()
            calls = grow.request_to_ai.call_args_list
            self.assertEqual(3, len(calls))
            for i, call in enumerate(calls[1:]):
                text, ext = call.args[3:]
                if facts:
                    for value in (facts.text, '三个工作区月付', '英文', self.plan['prompt'],
                                  'Old article prompt', f'第{i}段末尾'):
                        self.assertIn(value, text)
                    self.assertNotIn('开头', text)
                    self.assertNotIn('<metadata>', text)
                else:
                    self.assertEqual('请接着上次的回答继续生成，直接输出内容，保持文章连贯，不要有多余内容。', text)
                self.assertEqual(bool(facts), 'seenical_ontology_facts' in ext)
                self.assertNotIn('reset_prompt', ext['ai'])

    def prepare_incomplete_run(self):
        grow = self.grow
        self.set_offer('团队版 229 元')
        self.plan.update(auto_deploy='on', keywords='Team', title_reuse='off', article_language='en',
                         reference_document_ids=['doc'],
                         schedule='on', schedule_template='seenical')
        self.run.update(auto_publish_site_ids=['7'], article_language_scoped='on')
        grow.get_task = lambda *a: dict(self.plan)
        grow.lanying_chatbot.get_chatbot = Mock(return_value={'user_id': 'bot'})
        grow.send_task_run_notification = Mock()
        grow.make_task_run_result_zip_file = Mock(return_value={'result': 'error', 'message': 'file not exist'})
        grow.enqueue_task_run_publication = Mock()
        self.redis.hincrby.return_value = 4

    def test_incomplete_response_stops_batch_without_retry_or_publication(self):
        grow = self.grow
        self.prepare_incomplete_run()
        grow.set_task_schedule = Mock()
        for reasons, snapshot, notice in (
                (('length', 'length', 'length'), self.snapshot, 'length limit'),
                (('length', 'length', 'max_tokens'), {}, 'length limit'),
                (('content_filter',), {}, 'content filter'),
                (('empty_reply',), {}, 'no article text'),
                (('length', 'empty_reply'), self.snapshot, 'no article text'),
                (('length', 'content_filter'), self.snapshot, 'content filter')):
            self.snapshot = snapshot
            self.mock_generation(*reasons)
            result = grow.do_run_task('app', 'run', True)
            self.assertEqual('error', result['result'])
            self.assertFalse(result['retry'])
            self.assertIn(notice, result['message'])
            self.assertEqual(len(reasons), grow.request_to_ai.call_count)
            grow.parse_content_metadata.assert_not_called()
            grow.update_task_run_field.assert_called_with('app', 'run', 'status', 'error')
            grow.enqueue_task_run_publication.assert_not_called()
            self.redis.hdel.assert_called_with(grow.article_title_used_key('app', 'task', 'en'), 'Team')
            grow.set_task_schedule.assert_not_called()

    def test_incomplete_cycle_pauses_and_keeps_title_for_manual_recovery(self):
        grow = self.grow
        self.prepare_incomplete_run()
        self.snapshot.update(requested_reference_document_ids=['doc'], reference_document_ids=[])
        self.run['cycle_type'] = 'cycle'
        self.plan['keywords'] = 'Team\nOther'
        self.pipe.hget.return_value = self.plan['revision']
        grow.is_deduct_failed = Mock(return_value=False)
        grow.run_task = Mock()
        for reasons, template in ((('length',) * 3, 'seenical'), (('content_filter',), 'growai')):
            self.plan.update(schedule='on', schedule_template=template)
            if template == 'growai':
                self.snapshot = {}
            self.mock_generation(*reasons)
            self.pipe.hmset.reset_mock()
            self.redis.hdel.reset_mock()
            result = grow.do_run_task('app', 'run', True)
            self.assertFalse(result['retry'])
            self.pipe.hmset.assert_called_once()
            key, fields = self.pipe.hmset.call_args.args
            self.assertEqual(grow.get_task_key('app', 'task'), key)
            self.assertEqual('off', fields['schedule'])
            self.assertEqual(template, fields['schedule_template'])
            self.assertNotIn('keywords', fields)
            self.redis.hdel.assert_called_once_with(grow.article_title_used_key('app', 'task', 'en'), 'Team')
            self.plan.update(fields)
            grow.handle_schedule({'module': 'lanying_grow_ai', 'args': {'app_id': 'app', 'task_id': 'task'}})
            grow.run_task.assert_not_called()
            grow.enqueue_task_run_publication.assert_not_called()

    def test_unavailable_text_model_releases_title_and_only_pauses_recurring_runs(self):
        grow = self.grow
        self.prepare_incomplete_run()
        self.plan['loop_model'] = {'vendor': 'custom', 'model': 'writer'}
        self.snapshot['loop_model'] = self.plan['loop_model']
        self.pipe.hget.return_value = self.plan['revision']
        for cycle in ('cycle', 'none'):
            self.plan['cycle_type'] = self.run['cycle_type'] = cycle
            for code in ('model_not_support', 'invalid_vendor_auth'):
                self.mock_generation('unused')
                grow.request_to_ai = Mock(return_value={'result': 'error', 'message': code})
                self.pipe.hmset.reset_mock()
                self.redis.hdel.reset_mock()
                result = grow.do_run_task('app', 'run', True)
                self.assertFalse(result['retry'])
                self.assertIn('LOOP model unavailable', result['message'])
                self.redis.hdel.assert_called_once_with(grow.article_title_used_key('app', 'task', 'en'), 'Team')
                self.assertFalse(any('failed_times' in call.args[0] for call in self.redis.hincrby.call_args_list))
                if cycle == 'cycle':
                    self.assertEqual('off', self.pipe.hmset.call_args.args[1]['schedule'])
                else:
                    self.pipe.hmset.assert_not_called()
                grow.enqueue_task_run_publication.assert_not_called()

    def test_old_batch_cannot_pause_a_plan_after_model_change(self):
        grow = self.grow
        self.prepare_incomplete_run()
        self.run['cycle_type'] = self.plan['cycle_type'] = 'cycle'
        self.pipe.hget.return_value = self.plan['revision']
        a = {'vendor': 'alpha', 'model': 'writer'}
        b = {'vendor': 'beta', 'model': 'writer'}
        for snapshot, current in (({'loop_model': a}, b), ({}, b), ({'loop_model': a}, {})):
            self.snapshot = snapshot
            self.plan['loop_model'] = current
            self.mock_generation('content_filter')
            self.assertFalse(grow.do_run_task('app', 'run', True)['retry'])
            self.pipe.hmset.assert_not_called()
        self.snapshot = {}
        self.mock_generation('content_filter')
        grow.do_run_task('app', 'run', True)
        self.assertEqual('off', self.pipe.hmset.call_args.args[1]['schedule'])

    def test_incomplete_old_run_does_not_pause_an_edited_schedule(self):
        grow = self.grow
        self.prepare_incomplete_run()
        self.run['cycle_type'] = 'cycle'
        for snapshot, revision, cycle in (({'prompt': 'Previous prompt'}, 4, 'cycle'),
                                           ({}, 5, 'cycle'), ({}, 4, 'none'),
                                           ({'requested_reference_document_ids': ['old']}, 4, 'cycle'),
                                           ({'reference_document_ids': []}, 4, 'cycle')):
            self.plan['cycle_type'] = cycle
            self.snapshot = snapshot
            self.pipe.hget.return_value = revision
            self.mock_generation('content_filter')
            result = grow.do_run_task('app', 'run', True)
            self.assertFalse(result['retry'])
            self.pipe.hmset.assert_not_called()
            grow.enqueue_task_run_publication.assert_not_called()

    def test_temporary_model_failure_keeps_title_for_retry(self):
        grow = self.grow
        self.prepare_incomplete_run()
        self.plan['cycle_type'] = self.run['cycle_type'] = 'cycle'
        self.mock_generation('unused')
        for reason in ('tool_model_request_failed', 'fail_to_get_access_token'):
            with self.subTest(reason=reason):
                self.redis.hdel.reset_mock()
                grow.request_to_ai = Mock(return_value={'result': 'error', 'message': reason})
                result = grow.do_run_task_internal('app', 'run', True)
                self.assertTrue(result['retry'])
                self.redis.hdel.assert_called_once_with(grow.article_title_used_key('app', 'task', 'en'), 'Team')
                self.assertFalse(any('failed_times' in call.args[0] for call in self.redis.hincrby.call_args_list))
                self.pipe.hmset.assert_not_called()
                grow.enqueue_task_run_publication.assert_not_called()

    def test_run_counts_each_failed_attempt_once(self):
        grow = self.grow
        grow.send_task_run_notification = Mock()
        grow.increase_task_run_field = Mock()
        for retry, remaining in ((True, True), (True, False), (False, True)):
            with self.subTest(retry=retry, remaining=remaining):
                failure = {'result': 'error', 'message': 'generation failed', 'retry': retry}
                grow.do_run_task_internal = Mock(return_value=failure)
                grow.increase_task_run_field.reset_mock()
                grow.send_task_run_notification.reset_mock()
                if retry:
                    with self.assertRaisesRegex(Exception, 'generation failed'):
                        grow.do_run_task('app', 'run', remaining)
                else:
                    self.assertEqual(failure, grow.do_run_task('app', 'run', remaining))
                grow.increase_task_run_field.assert_called_once_with('app', 'run', 'fail_times', 1)
                status = 'retry' if retry and remaining else 'error'
                grow.update_task_run_field.assert_called_with('app', 'run', 'status', status)
                notices = [c.args[2] for c in grow.send_task_run_notification.call_args_list]
                self.assertEqual(['started'] if status == 'retry' else ['started', 'failed'], notices)

    def test_empty_cycle_releases_title_without_pausing(self):
        grow = self.grow
        self.prepare_incomplete_run()
        self.run['cycle_type'] = 'cycle'
        grow.set_task_schedule = Mock()
        self.mock_generation('length', 'empty_reply')
        result = grow.do_run_task('app', 'run', True)
        self.assertFalse(result['retry'])
        grow.set_task_schedule.assert_not_called()
        grow.enqueue_task_run_publication.assert_not_called()
        self.redis.hdel.assert_called_once_with(grow.article_title_used_key('app', 'task', 'en'), 'Team')

    def test_last_cycle_does_not_publish_or_pause_on_archive_failure(self):
        grow = self.grow
        self.prepare_incomplete_run()
        self.run.update(cycle_type='cycle', article_count=2)
        grow.get_task_run = lambda *a: dict(self.run)
        grow.set_task_schedule = Mock()
        grow.do_run_task_article = Mock(return_value={'result': 'ok', 'article_info': {}})
        grow.incrby_service_usage = Mock()
        self.redis.hsetnx.side_effect = [1, 0]
        grow.make_task_run_result_zip_file.return_value = {'result': 'error', 'message': 'download failed'}
        self.assertEqual('download failed', grow.do_run_task_internal('app', 'run', False)['message'])
        grow.set_task_schedule.assert_not_called()
        grow.enqueue_task_run_publication.assert_not_called()
        self.run.update(start_from=1, article_count=1)
        self.redis.hmget.side_effect = lambda key, fields: [b'run', None]
        grow.make_task_run_result_zip_file.return_value = {'result': 'ok'}
        self.assertEqual('ok', grow.do_run_task_internal('app', 'run', False)['result'])
        grow.do_run_task_article.assert_called_once()
        grow.enqueue_task_run_publication.assert_called_once()
        grow.set_task_schedule.assert_called_once()

    def test_retry_archive_does_not_pause_a_replenished_pool_or_repeat_publication(self):
        grow = self.grow
        self.prepare_incomplete_run()
        self.run.update(cycle_type='cycle', start_from=1, article_count=1)
        grow.get_task_run = lambda *a: dict(self.run)
        grow.make_task_run_result_zip_file.return_value = {'result': 'ok'}
        grow.set_task_schedule = Mock()
        self.plan['keywords'] = 'Team\nNew'
        self.redis.hmget.side_effect = lambda key, fields: [b'run', None, None, None]
        self.assertEqual('ok', grow.do_run_task_internal('app', 'run', False)['result'])
        grow.set_task_schedule.assert_not_called()
        grow.enqueue_task_run_publication.assert_called_once()
        self.redis.hsetnx.assert_not_called()

    def test_pause_failure_preserves_original_error_and_releases_title(self):
        grow = self.grow
        self.prepare_incomplete_run()
        self.run['cycle_type'] = 'cycle'
        grow.set_task_schedule = Mock(side_effect=grow.RedisError('unavailable'))
        self.mock_generation('content_filter')
        with self.assertLogs(level='ERROR'):
            result = grow.do_run_task('app', 'run', True)
        self.assertIn('content filter', result['message'])
        self.assertIn('pause', result['message'])
        self.assertFalse(result['retry'])
        self.redis.hdel.assert_called_once_with(grow.article_title_used_key('app', 'task', 'en'), 'Team')
        grow.enqueue_task_run_publication.assert_not_called()

    def test_title_release_failure_does_not_retry_a_stopped_cycle(self):
        grow = self.grow
        self.prepare_incomplete_run()
        self.run.update(cycle_type='cycle', article_count=2)
        self.plan['keywords'] = 'Team\nOther\nNext'
        self.pipe.hget.return_value = self.plan['revision']
        self.redis.hdel.side_effect = grow.RedisError('unavailable')
        for reasons, notice in ((('content_filter',), 'content filter'), (('length',) * 3, 'length limit')):
            with self.subTest(reason=notice):
                self.mock_generation(*reasons)
                self.pipe.hmset.reset_mock()
                self.redis.hdel.reset_mock()
                with self.assertLogs(level='ERROR'):
                    result = grow.do_run_task('app', 'run', True)
                self.assertEqual('off', self.pipe.hmset.call_args.args[1]['schedule'])
                self.redis.hdel.assert_called_once()
                self.assertFalse(result['retry'])
                self.assertIn(notice, result['message'])
                self.assertIn('title', result['message'])
                self.assertEqual(len(reasons), grow.request_to_ai.call_count)
                grow.update_task_run_field.assert_called_with('app', 'run', 'status', 'error')
                grow.enqueue_task_run_publication.assert_not_called()

    def test_upload_failure_retries_unsaved_title_instead_of_publishing_short_batch(self):
        grow = self.grow
        self.prepare_incomplete_run()
        self.plan['keywords'] = 'A\nB'
        self.run.update(cycle_type='cycle', article_count=2, start_from=1)
        grow.get_task_run = lambda *a: dict(self.run)
        grow.clean_user_message_count = grow.incrby_service_usage = Mock()
        grow.set_task_schedule = Mock()
        grow.generate_article = Mock(return_value={'result': 'ok', 'article_text': '# B',
            'article_url_prefix': 'b', 'message_quota_usage': 1})
        grow.make_task_run_result_zip_file.return_value = {'result': 'ok'}
        used = {'A': b'run'}
        self.redis.hmget.side_effect = lambda key, fields: [used.get(field) for field in fields]
        self.redis.hsetnx.side_effect = lambda key, title, run: used.setdefault(title, run) == run
        self.redis.hdel.side_effect = lambda key, title: used.pop(title)
        grow.lanying_file_storage.upload = Mock(side_effect=[
            {'result': 'error', 'message': 'fail to upload file'}, {'result': 'ok'}])
        with tempfile.TemporaryDirectory() as directory:
            grow.lanying_utils.get_temp_filename = lambda app, ext: directory + '/test' + ext
            self.assertEqual('error', grow.do_run_task_internal('app', 'run', True)['result'])
            self.assertEqual({'A': b'run'}, used)
            grow.enqueue_task_run_publication.assert_not_called()
            self.assertEqual('ok', grow.do_run_task_internal('app', 'run', False)['result'])
        self.assertEqual(['B', 'B'], [c.args[3] for c in grow.generate_article.call_args_list])
        grow.enqueue_task_run_publication.assert_called_once()

    def test_unfinished_title_claim_cannot_turn_a_failed_cycle_into_a_short_success(self):
        grow = self.grow
        self.prepare_incomplete_run()
        self.plan['keywords'] = 'A\nB'
        self.run.update(cycle_type='cycle', article_count=2, start_from=1)
        grow.get_task_run = lambda *a: dict(self.run)
        self.redis.hmget.side_effect = lambda key, fields: [b'run', None, b'run', None]
        grow.make_task_run_result_zip_file.return_value = {'result': 'ok'}
        grow.set_task_schedule = Mock()
        self.assertEqual('error', grow.do_run_task_internal('app', 'run', False)['result'])
        grow.enqueue_task_run_publication.assert_not_called()
        grow.update_task_run_field.assert_not_called()

    def test_last_cycle_uses_actual_count_and_original_publish_permission_before_pausing(self):
        grow = self.grow
        self.prepare_incomplete_run()
        self.plan['keywords'] = 'A\nB'
        self.run.update(cycle_type='cycle', article_count=2)
        grow.get_task_run = lambda *a: dict(self.run)
        grow.incrby_service_usage = Mock()
        grow.do_run_task_article = Mock(return_value={'result': 'ok', 'article_info': {}})
        grow.make_task_run_result_zip_file.return_value = {'result': 'ok'}
        grow.set_task_schedule = Mock()
        events = Mock()
        events.attach_mock(grow.enqueue_task_run_publication, 'publish')
        events.attach_mock(grow.set_task_schedule, 'pause')
        for sites, previous in ((['7'], True), ([], True), (['7'], False)):
            used = {'A': 'first'} if previous else {}
            self.redis.hmget.side_effect = lambda key, fields: [used.get(f) for f in fields]
            self.redis.hsetnx.side_effect = lambda key, title, run: used.setdefault(title, run) == run
            self.pipe.execute.return_value = [b'success']
            self.run['auto_publish_site_ids'] = sites
            events.reset_mock()
            grow.update_task_run_field.reset_mock()
            result = grow.do_run_task('app', 'run', True)
            self.assertEqual('ok', result['result'])
            if previous:
                grow.update_task_run_field.assert_any_call('app', 'run', 'article_count', 1)
            self.assertEqual(['publish', 'pause'] if sites else ['pause'], [c[0] for c in events.mock_calls])
            self.assertTrue(grow.set_task_schedule.call_args.kwargs['adopt_seenical'])

    def test_does_not_use_rebound_repository_or_changed_branch(self):
        self.load()
        self.site['github_base_branch'] = 'other'
        with self.assertRaises(ValueError):
            self.load()
        self.grow.managed_site_repository.assert_called_once()

    def test_change_before_discovery_does_not_read_the_new_site_or_stop_old_runs(self):
        self.site['github_base_branch'] = 'changed'
        with self.assertLogs(level='WARNING'):
            self.assertIsNone(self.load())
        self.assertIsNone(self.snapshot['ontology_source']['commit'])
        self.grow.managed_site_repository.assert_not_called()

    def test_legacy_and_no_index_use_original_path(self):
        for plan in (task(), dict(self.plan, dry_run='on'), dict(self.plan, site_id_list=['7', '9'])):
            self.assertIsNone(self.grow.loop_ontology_site('app', plan))
        self.site['github_hosting'] = 'off'
        self.assertIsNone(self.grow.loop_ontology_site('app', self.plan))
        self.site['github_hosting'] = 'on'
        self.data.pop(ontology.INDEX)
        self.assertIsNone(self.load())
        self.data[ontology.INDEX] = json.dumps(self.index)
        self.assertIsNone(self.load())
        self.repo.read.assert_not_called()

    def test_outage_before_discovery_only_warns_but_a_pinned_read_must_succeed(self):
        self.repo.request.side_effect = TimeoutError('secret-token')
        with self.assertLogs(level='WARNING') as log:
            self.assertIsNone(self.load())
        self.assertNotIn('secret-token', str(log.output))
        self.snapshot['ontology_source']['commit'] = self.head
        with self.assertRaises(TimeoutError):
            self.load()

    def test_bad_index_stops_the_worker_before_title_or_publish(self):
        grow = self.grow
        grow.get_task = lambda *a: self.plan
        grow.get_task_run = lambda *a: self.run
        grow.lanying_chatbot.get_chatbot = Mock(return_value={'user_id': 'bot'})
        grow.parse_file_keywords = Mock(return_value=[])
        grow.enqueue_task_run_publication = Mock()
        self.run['material_input_snapshot'] = json.dumps(self.snapshot)
        for raw in (' ' * (4 * 1024 * 1024 + 1), '{', '{}', '[]', '[{"id":"team"}]', '{"team":{"pages":{}}}',
                    '{"entities":{}}', '{"entities":{"team":42}}', '{"entities":{"team":{"pages":{}}}}',
                    '{"entities": [], "entities": []}', '{"entities": [42]}',
                    '\ufeff{"entities":[]}', '{"entities":[], "score":NaN}',
                    '{"entities":[], "score":Infinity}', '{"entities":[], "score":-Infinity}',
                    '{"entities":[{"pages":{"zh-hans":null}}]}'):
            self.data[ontology.INDEX] = raw
            result = grow.do_run_task_internal('app', 'run', False)
            self.assertEqual('error', result['result'])
            self.assertFalse(result['retry'])
            if len(raw) > 4 * 1024 * 1024:
                self.assertIn('_ontology/index.json', result['message'])
                self.assertIn('4 MiB', result['message'])
            else:
                self.assertIn('Check the LOOP site', result['message'])
        self.run.update(start_from=5, article_count=6, cycle_type='cycle')
        grow.make_task_run_result_zip_file = Mock(return_value={'result': 'ok'})
        result = grow.do_run_task_internal('app', 'run', False)
        self.assertEqual('error', result['result'])
        grow.make_task_run_result_zip_file.assert_called_once_with('app', 'run')
        grow.make_task_run_result_zip_file.return_value = {'result': 'error', 'message': 'fail to make zip file'}
        result = grow.do_run_task_internal('app', 'run', False)
        self.assertIn('ontology', result['message'])
        self.assertIn('download', result['message'])
        self.redis.hsetnx.assert_not_called()
        self.pipe.execute.assert_not_called()
        grow.enqueue_task_run_publication.assert_not_called()

    def test_empty_array_and_other_languages_use_the_original_prompt(self):
        for rows in ([], [self.index['entities'][2]]):
            self.data[ontology.INDEX] = json.dumps({'entities': rows, 'version': 1})
            self.assertEqual('', self.load())
        self.assertEqual({ontology.INDEX}, {call.args[0] for call in self.repo.read.call_args_list})

    def test_entity_ids_are_not_treated_as_format_keys(self):
        self.index['metadata'] = {'pages': 2}
        self.index['entities'][0]['id'] = 'pages'
        self.index['entities'][1]['id'] = 'entities'
        self.set_offer('团队版 299 元')
        self.assertIn('团队版 299 元', self.load())

    def test_untrusted_source_cannot_fetch_another_language_or_leave_site(self):
        for source in ('../pricing/team.md', 'zh-hans/pricing/../../private.md', 'en/pricing/other.md',
                       'zh-hans/.github/key.md', 'https://example.invalid/data.md'):
            self.index['entities'][1]['pages']['zh-hans']['source'] = source
            self.data[ontology.INDEX] = json.dumps(self.index)
            with self.assertRaises(ValueError):
                self.load()
        self.assertEqual({ontology.INDEX}, {c.args[0] for c in self.repo.read.call_args_list})

    def test_verified_offer_on_long_page_beats_an_outdated_qa(self):
        self.index['entities'].append({'id': 'old', 'name': '团队版价格问答',
                                       'pages': {'zh-hans': {'source': 'zh-hans/qa/old.md'}}})
        self.data[ontology.INDEX] = json.dumps(self.index)
        self.data['zh-hans/SUMMARY.md'] += '* [旧问答](qa/old.md)\n'
        self.data['zh-hans/qa/old.md'] = '团队版旧价 199 元'
        self.data[self.price] = '其他产品介绍\n' * 240 + '| 套餐 | 元/月 |\n|---|---|\n| 团队版 | 399 |'
        self.set_offer('团队版 399 元/月')
        prompt = self.load()
        self.assertIn('元/月', prompt)
        self.assertIn('399', prompt)
        self.assertNotIn('199', prompt)
        self.assertNotIn('zh-hans/qa/old.md', [c.args[0] for c in self.repo.read.call_args_list])

    def test_lost_claim_reselects_the_next_title(self):
        self.redis.hsetnx.side_effect = [0, 1]
        result = self.grow.find_title('app', 'task', 'run', ['A', 'B'], 'off')
        self.assertEqual({'title': 'B'}, result['data'])

    def test_reuse_rechecks_the_language_cursor_after_read(self):
        self.redis.hget.side_effect = [0, 1]
        self.pipe.hget.return_value = 1
        self.pipe.execute.return_value = [0, 0]
        result = self.grow.find_title('app', 'task', 'run', ['A', 'B'], 'on', 'zh-hans', 'on')
        self.assertEqual('B', result['data']['title'])
        self.pipe.execute.assert_called_once()
        self.pipe.hset.assert_called_with(self.grow.get_task_key('app', 'task'), 'article_cursor_zh_hans', 2)

    def test_auto_publication_stops_before_accessing_a_changed_destination(self):
        grow = self.grow
        self.plan['auto_deploy'] = 'on'
        self.run.update(status='success', zip_file='file', publication_site_id='7',
                        material_input_snapshot=json.dumps(self.snapshot))
        grow.get_task_run = Mock(return_value=self.run)
        grow.get_task = Mock(return_value=self.plan)
        grow.requests = Mock()
        grow.check_loop_publication(self.snapshot['ontology_source']['target'], self.site, self.plan, '7',
                                    grow.auto_publication_target(self.site, self.plan))
        for obj, key, value in [(self.site, 'github_base_branch', 'other'),
                                (self.site, 'github_hosting', 'off'),
                                (self.plan, 'target_dir', '/qa/other'),
                                (self.plan, 'target_summary_dir', '/wiki'),
                                (self.plan, 'auto_deploy', 'off'),
                                (self.plan, 'site_id_list', ['8'])]:
            with self.subTest(key=key):
                saved = obj[key]
                obj[key] = value
                result = grow.do_deploy_task_run_internal('app', 'run', False, auto_upgrade_site_id='7')
                self.assertFalse(result['retry'])
                self.assertIn('settings changed', result['message'])
                obj[key] = saved
        grow.requests.get.assert_not_called()

    def test_shared_page_never_supplies_facts_for_another_entity(self):
        self.index['entities'].append({'name': '企业版', 'pages': {'zh-hans': {'source': self.price}}})
        self.data[self.price] += '\n# 企业版\n899 元/月'
        self.set_offer('团队版 299 元/月')
        prompt = self.load()
        payload = json.loads(prompt.splitlines()[-1])
        self.assertEqual(['Atlas', '企业版'], payload['entities'])
        self.assertEqual([('团队版', '团队版 299 元/月')],
                         [(row['name'], row['facts']) for row in payload['facts']])
        self.assertNotIn('899', prompt)

    def test_stale_price_does_not_discard_other_verified_pages(self):
        path = 'zh-hans/pricing/other.md'
        self.data['zh-hans/SUMMARY.md'] += '* [另一款](pricing/other.md)\n'
        self.data[path] = '企业版 899 元/月'
        self.index['entities'].append({'name': '企业版', 'pages': {'zh-hans': {'source': path}}})
        self.set_offer('团队版 299 元/月')
        self.set_offer('企业版 899 元/月', -1)
        self.data[path] = '新价 999 元/月'
        prompt = self.load()
        self.assertIn('facts_incomplete', prompt)
        self.assertIn('团队版 299 元/月', prompt)
        self.assertNotIn('899', prompt)
        self.assertNotIn('999', prompt)
        self.assertNotIn(path, [call.args[0] for call in self.repo.read.call_args_list])

    def test_new_pool_and_released_titles_are_independent_of_cursor(self):
        grow = self.grow
        self.redis.hget.return_value = 5
        used = {}
        self.redis.hmget.side_effect = lambda key, fields: [used.get(f) for f in fields]
        self.redis.hsetnx.side_effect = lambda key, title, run: used.setdefault(title, run) == run
        self.redis.hdel.side_effect = lambda key, title: used.pop(title)
        def pick(run):
            return grow.find_title('app', 'task', run, ['A', 'B'], 'off', 'zh-hans', 'on')['data']['title']
        self.assertEqual('A', pick('run1'))
        self.assertEqual('B', pick('run2'))
        grow.handle_ai_response_error({'message': 'timeout', 'http_request_fail': True},
                                      'failed', 'app', 'task', 'A', 'zh-hans', 'on')
        self.assertEqual('A', pick('retry'))
        self.redis.hget.assert_not_called()
        self.redis.pipeline.assert_not_called()

    def test_old_exhausted_pool_cannot_pause_new_schedule(self):
        grow = self.grow
        grow.get_task = lambda *a: dict(self.plan, keywords='new')
        grow.get_task_run = lambda *a: dict(self.run, cycle_type='cycle',
            material_input_snapshot=json.dumps({'keywords': 'old', 'title_reuse': 'off'}))
        grow.lanying_chatbot.get_chatbot = Mock(return_value={'user_id': 'bot'})
        grow.set_task_schedule = Mock()
        grow.make_task_run_result_zip_file = Mock(return_value={'result': 'error', 'message': 'file not exist'})
        self.redis.hexists.return_value = False
        self.redis.hmget.side_effect = lambda key, fields: ['earlier', None]
        result = grow.do_run_task_internal('app', 'run', False)
        self.assertEqual('article titles are exhausted', result['message'])
        grow.set_task_schedule.assert_not_called()

    def test_history_checks_legacy_language_newlines_and_next_chunk(self):
        grow = self.grow
        titles = [str(n) for n in range(1025)]
        legacy = grow.article_title_used_key('app', 'task')
        def history(key, fields):
            return ['used' if key == legacy and name.endswith('\n') and name != '1024\n' else None
                    for name in fields]
        self.redis.hmget.side_effect = history
        for lang, expected in [('en', '1024'), ('zh-hans', '0')]:
            result = grow.find_title('app', 'task', 'run', titles, 'off', lang, 'on', 'en')
            self.assertEqual(expected, result['data']['title'])

    def test_public_summary_matches_gitbook_lists_and_ignores_code(self):
        source = ('# Summary\n\n* [Intro](README.md)\n\n*[No space](pricing/a.md)\n\n'
                  '    * [Indented](pricing/b.md)\n\n+ [Plus](pricing/c.md)\n\n'
                  '1. [Number](pricing/d.md)\n\n* [Normal](pricing/e.md)\n'
                  '    - [Nested](pricing/f.md)\n\n~~~\n* [Code](pricing/g.md)\n~~~\n')
        summary = self.grow.GitBookSummary(source, public_only=True)
        self.assertEqual({'README.md', 'pricing/c.md', 'pricing/d.md', 'pricing/e.md', 'pricing/f.md'},
                         summary.listed_articles)
        self.assertEqual(source, self.grow.GitBookSummary(source).to_markdown())
        broken = '* [Home](README.md)\n\n\n    * [Code](pricing/x.md)\n* [Public](pricing/y.md) <!--'
        self.assertEqual({'README.md', 'pricing/y.md'},
                         self.grow.GitBookSummary(broken, public_only=True).listed_articles)
        self.set_offer('299 元/月')
        for marker in ('*', '    * ', '        - '):
            self.data['zh-hans/SUMMARY.md'] = marker + '[Team](pricing/team.md)'
            self.assertNotIn('299', self.load())
        self.assertNotIn(self.price, [c.args[0] for c in self.repo.read.call_args_list])
        for marker in ('+ ', '1. '):
            self.data['zh-hans/SUMMARY.md'] = marker + '[Team](pricing/team.md)'
            self.assertIn('299', self.load())

    def test_incomplete_or_invalid_pair_never_falls_back_to_raw_price(self):
        sha = blob_sha(self.data[self.price].encode())
        for fields in (dict(facts='旧价'), dict(source_blob_sha=sha), dict(facts=[], source_blob_sha=sha),
                       dict(facts='旧价', source_blob_sha=self.head), dict(facts='旧价', source_blob_sha=sha[:7]),
                       dict(facts='旧价' * 1400, source_blob_sha=sha)):
            with self.subTest(keys=list(fields)):
                self.index['entities'][1]['pages']['zh-hans'] = dict(source=self.price, **fields)
                self.data[ontology.INDEX] = json.dumps(self.index)
                payload = json.loads(self.load().splitlines()[-1])
                self.assertTrue(payload['facts_incomplete'])
                self.assertNotIn('facts', payload)
                self.assertNotIn('299', str(payload))

    def test_versioned_sources_use_only_the_index_and_tree_for_article_content(self):
        self.set_offer('团队版每月 299 元')
        self.set_offer('Atlas 支持团队协作', 0)

        def no_article_download(path, *args, **kwargs):
            if '/pricing/' in path or '/wiki/' in path:
                raise ValueError('Article download failed')
            return self.read(path, *args, **kwargs)

        self.repo.read.side_effect = no_article_download
        payload = json.loads(self.load().splitlines()[-1])
        self.assertEqual(['Atlas 支持团队协作', '团队版每月 299 元'], [e['facts'] for e in payload['facts']])
        self.assertNotIn('sources', payload)

    def test_versioned_sources_require_a_listed_regular_file(self):
        self.set_offer('团队知识库', 0)
        self.index['entities'][1]['name'] = '已下线套餐'
        self.set_offer('团队版每月 299 元')
        for change in ({'zh-hans/SUMMARY.md': '* [Atlas](wiki/atlas.md)'},
                       {'.bookignore': '/zh-hans/pricing/team.md'}):
            previous = self.data.copy()
            self.data.update(change)
            prompt = self.load()
            self.assertNotIn('299', prompt)
            self.assertNotIn('已下线套餐', prompt)
            self.assertIn('facts_incomplete', prompt)
            self.assertIn('团队知识库', prompt)
            self.data = previous
        article = self.data.pop(self.price)
        self.assertNotIn('299', self.load())
        self.data[self.price] = article
        tree = self.request('GET', 'git/trees/' + self.head)
        next(e for e in tree['tree'] if e['path'] == self.price)['mode'] = '120000'
        self.repo.request.side_effect = lambda method, path, **kw: (
            tree if path.startswith('git/trees/') else self.request(method, path, **kw))
        self.assertNotIn('299', self.load())
        self.assertNotIn(self.price, [c.args[0] for c in self.repo.read.call_args_list])

    def test_missing_source_keeps_the_incomplete_warning_without_fetching_a_url(self):
        page = dict(url='https://example.invalid/team', facts='未核实的 299 元', source_blob_sha=self.head)
        self.data[ontology.INDEX] = json.dumps({'entities': [{'name': 'Team', 'pages': {'zh-hans': page}}]})
        prompt = self.load()
        self.assertTrue(json.loads(prompt.splitlines()[-1])['facts_incomplete'])
        self.assertNotIn('299', prompt)
        self.assertEqual([ontology.INDEX], [c.args[0] for c in self.repo.read.call_args_list])

    def test_catalog_overflow_preserves_entity_names_and_does_not_clip_prices(self):
        self.set_offer('团队知识库', 0)
        self.set_offer('299' + '条款' * 1400)
        payload = json.loads(self.load().splitlines()[-1])
        self.assertEqual({'entities': ['Atlas', '团队版'], 'facts_incomplete': True}, payload)

    def overflow_prompt(self, source=None):
        self.index['entities'].append({'name': '其他套餐', 'pages': {'zh-hans': {'source': source or self.price}}})
        self.set_offer('完整条款' * 700, -1)
        return self.load_prompt()

    def test_overflow_navigation_titles_do_not_mask_an_offer(self):
        self.index['entities'][1].update(type='Offer', name='松塔样品台团队版')
        self.set_offer('月付 299')
        title = '松塔样品台团队版两个月预算及次月剩余席位怎么算？'
        for kind, section in [('Question', 'qa'), ('Article', 'news'),
                              ('Question', 'pricing'), ('Article', 'pricing')]:
            path = f'{section}/budget-{kind}.md'
            self.data['zh-hans/' + path] = '# ' + title
            self.data['zh-hans/SUMMARY.md'] += f'* [预算]({path})\n'
            self.index['entities'].append({'type': kind, 'name': title, 'aliases': ['Pro'],
                                           'pages': {'zh-hans': {'source': 'zh-hans/' + path}}})
        prompt = self.overflow_prompt()
        for keyword in (title, title.rstrip('？'), 'Pro 月付'):
            payload = json.loads(prompt.for_title(keyword).splitlines()[-1])
            self.assertIn(title, payload['entities'])
            self.assertEqual(['月付 299'], [row['facts'] for row in payload.get('facts', [])])

    def test_overflow_untyped_pricing_entry_still_blocks_one_sided_comparison(self):
        self.set_offer('月付 299')
        self.index['entities'].append({'name': '企业版', 'pages': {'zh-hans': {'source': self.price}}})
        prompt = self.overflow_prompt()
        self.assertNotIn('"facts":', prompt.for_title('团队版与企业版对比'))
        self.assertIn('月付 299', prompt.for_title('团队版月付'))

    def test_overflow_url_only_offer_blocks_one_sided_comparison_without_fetching_url(self):
        self.index['entities'].append({'type': 'Offer', 'name': {'zh-hans': '企业版'},
                                       'aliases': {'zh-hans': ['企业包'], 'en': ['Enterprise']},
                                       'pages': {'zh-hans': {'url': '/pricing/enterprise.html'}}})
        self.set_offer('月付 299')
        prompt = self.overflow_prompt()
        for title in ('团队版与企业版对比', '团队版与企业包对比'):
            self.assertNotIn('"facts":', prompt.for_title(title))
        self.assertIn('月付 299', prompt.for_title('团队版月付'))
        self.assertNotIn('enterprise.html', prompt.text)
        self.assertFalse(any('enterprise' in call.args[0] for call in self.repo.read.call_args_list))

    def test_overflow_display_id_never_matches_but_declared_alias_still_does(self):
        self.index['entities'][0].update(id='12', name={'en': 'Enterprise'}, aliases={'zh-hans': ['企业版']})
        self.set_offer('企业报价 899', 0)
        self.set_offer('团队报价 299')
        prompt = self.overflow_prompt()
        payload = json.loads(prompt.for_title('团队版有 12 个席位吗？').splitlines()[-1])
        self.assertIn('12', payload['entities'])
        self.assertEqual(['团队报价 299'], [row['facts'] for row in payload['facts']])
        self.assertIn('企业报价 899', prompt.for_title('企业版报价'))
        self.assertNotIn('"facts":', prompt.for_title('12 个人多少钱'))

    def test_catalog_limit_is_inclusive_before_and_after_selection(self):
        def payload(prompt, title):
            return json.loads(prompt.for_title(title).splitlines()[-1])

        self.set_offer('月付 299')
        row = json.loads(self.load().splitlines()[-1])['facts'][0]
        row['facts'] += '字' * (2700 - len(json.dumps([row], ensure_ascii=False)))
        self.set_offer(row['facts'])
        prompt = self.load_prompt()
        self.assertEqual({'entities': ['Atlas'], 'facts': [row]}, payload(prompt, '无关标题'))
        self.set_offer('产品说明', 0)
        prompt = self.load_prompt()
        self.assertNotIn('facts', payload(prompt, '无关标题'))
        self.assertEqual([row], payload(prompt, '团队版')['facts'])
        self.assertNotIn('facts', payload(prompt, 'Atlas 和团队版'))
        self.set_offer(row['facts'] + '字')
        self.assertNotIn('facts', payload(self.load_prompt(), '团队版'))

    def test_overflow_matches_each_claimed_title_and_reuses_it_for_continuations(self):
        self.index['entities'][0]['name'] = {'zh-hans': '企业版', 'en': 'Business'}
        self.index['entities'][1]['aliases'] = {'zh-hans': ['Pro'], 'en': ['Team']}
        self.set_offer('企业报价 899', 0)
        self.set_offer('团队报价 299')
        prompt = self.overflow_prompt()
        self.repo.read.reset_mock()
        self.repo.request.reset_mock()
        for title, expected in [('pRo月付', ['团队报价 299']), ('企业版价格', ['企业报价 899']),
                                ('团队版 Pro 和企业版对比', ['企业报价 899', '团队报价 299']),
                                ('Product Team Business', []), ('其他套餐与团队版', [])]:
            with self.subTest(title=title):
                self.mock_generation('length', 'stop')
                with self.assertRaises(StopIteration):
                    self.grow.do_run_task_article('app', self.run, self.plan, 'article', 'bot', title,
                                                  'zh-hans', facts_prompt=prompt)
                calls = self.grow.request_to_ai.call_args_list
                self.assertEqual(2, len(calls))
                for call in calls:
                    text, ext = call.args[3:]
                    self.assertTrue(ext['seenical_ontology_facts'])
                    self.assertIn('"facts_incomplete": true', text)
                    self.assertNotIn('完整条款', text)
                    for fact in ('企业报价 899', '团队报价 299'):
                        self.assertEqual(int(fact in expected), text.count(fact))
        self.repo.read.assert_not_called()
        self.repo.request.assert_not_called()

    def test_overflow_handles_nested_names_and_ambiguous_aliases(self):
        self.index['entities'][0].update(name='高级团队版', aliases=['Pro', '甲乙'])
        self.index['entities'][1]['aliases'].append('乙丙')
        self.set_offer('高级报价 899', 0)
        self.set_offer('普通报价 299')
        prompt = self.overflow_prompt()
        self.assertNotIn('普通报价', prompt.for_title('高级团队版'))
        self.assertIn('高级报价', prompt.for_title('高级团队版'))
        self.assertIn('普通报价', prompt.for_title('高级团队版与团队版'))
        self.assertNotIn('"facts":', prompt.for_title('Pro 月付'))
        self.assertNotIn('"facts":', prompt.for_title('甲乙丙'))

    def test_overflow_never_compares_a_known_unavailable_offer(self):
        self.index['entities'][0]['name'] = '企业版'
        self.set_offer('企业报价 899', 0)
        self.set_offer('团队报价 299')
        self.overflow_prompt('zh-hans/wiki/atlas.md')
        original = self.data[self.price]
        summary = self.data['zh-hans/SUMMARY.md']
        for reason in ('stale', 'unlisted', 'missing source'):
            with self.subTest(reason=reason):
                self.data[self.price] = original + '已改价' if reason == 'stale' else original
                self.data['zh-hans/SUMMARY.md'] = '* [产品](wiki/atlas.md)' if reason == 'unlisted' else summary
                if reason == 'missing source':
                    del self.index['entities'][1]['pages']['zh-hans']['source']
                    self.data[ontology.INDEX] = json.dumps(self.index)
                prompt = self.load_prompt()
                self.assertNotIn('"facts":', prompt.for_title('企业版与团队版'))
                self.assertIn('企业报价', prompt.for_title('企业版'))

    def test_overflow_keeps_first_24_eligible_names_in_index_order(self):
        self.index['entities'].extend(
            {'name': str(i), 'pages': {'zh-hans': {'source': self.price}}} for i in range(24))
        self.set_offer('旧价格')
        self.data[self.price] += '原文已更新'
        self.set_offer('说明' * 1400, 0)
        payload = json.loads(self.load().splitlines()[-1])
        self.assertEqual(['Atlas'] + [str(i) for i in range(23)], payload['entities'])
        self.assertNotIn('facts', payload)

    def test_source_only_entries_supply_names_without_article_downloads(self):
        payload = json.loads(self.load().splitlines()[-1])
        self.assertEqual({'entities': ['Atlas', '团队版']}, payload)
        articles = [call.args[0] for call in self.repo.read.call_args_list if call.args[0].endswith('.md')]
        self.assertEqual(['zh-hans/SUMMARY.md'], articles)

    def test_gitbook_first_link_title_and_html_block(self):
        source = ('* [View prices](pricing/team.md) [Details](pricing/hidden.md)\n'
                  '* [Product](wiki/atlas.md "Product details")\n\n'
                  '<div>\n* [Not listed](pricing/example.md)\n</div>\n\n'
                  '* [Other](qa/other.md)\n')
        public = self.grow.GitBookSummary(source, public_only=True)
        self.assertEqual({'pricing/team.md', 'wiki/atlas.md', 'qa/other.md'}, public.listed_articles)
        self.assertEqual(source, self.grow.GitBookSummary(source).to_markdown())
        self.data['zh-hans/SUMMARY.md'] = source
        self.set_offer('299 元/月')
        self.assertIn('299', self.load())
        for name in ('hidden', 'example'):
            path = 'zh-hans/pricing/' + name + '.md'
            self.index['entities'][1]['pages']['zh-hans']['source'] = path
            self.data[ontology.INDEX] = json.dumps(self.index)
            self.data[path] = 'not for the model'
            self.set_offer('299 元/月')
            self.assertNotIn('299', self.load())
            self.assertNotIn(path, [c.args[0] for c in self.repo.read.call_args_list])

    def test_missing_archive_input_never_uploads_a_partial_batch(self):
        grow = self.grow
        grow.get_task_run = lambda *a: self.run
        grow.get_task_run_result_list = lambda *a: {'data': {'list': [
            {'markdown_file': 'first.md'}, {'markdown_file': 'second.md', 'image_file': 'pic.jpg'}]}}
        with tempfile.TemporaryDirectory() as directory:
            grow.lanying_utils.get_temp_filename = lambda app, ext: directory + '/test' + ext
            grow.lanying_file_storage.upload = Mock()
            for unavailable in ('second.md', 'pic.jpg'):
                def download(name, path):
                    if name == unavailable:
                        return {'result': 'error', 'message': 'fail to download file'}
                    with open(path, 'wb') as output:
                        output.write(b'ok')
                    return {'result': 'ok'}
                grow.lanying_file_storage.download = download
                result = grow.make_task_run_result_zip_file('app', 'run')
                self.assertEqual('error', result['result'])
                self.assertIn('download', result['message'])
            grow.lanying_file_storage.upload.assert_not_called()
            grow.update_task_run_field.assert_not_called()

    def test_exhaustion_compares_current_language_and_reuse_before_pausing(self):
        grow = self.grow
        plan = dict(self.plan, title_reuse='off', schedule='on', cycle_type='cycle')
        grow.get_task_run = lambda *a: dict(self.run, article_language='zh-hans', cycle_type='cycle',
            material_input_snapshot=json.dumps(plan))
        grow.lanying_chatbot.get_chatbot = Mock(return_value={'user_id': 'bot'})
        grow.set_task_schedule = Mock()
        grow.make_task_run_result_zip_file = Mock(return_value={'result': 'error', 'message': 'file not exist'})
        self.redis.hexists.return_value = False
        self.redis.hmget.side_effect = lambda key, fields: ['earlier', None]
        for change in (dict(title_reuse='on'), dict(article_language='en'), dict(article_language_scoped='off'), {}):
            grow.get_task = lambda *a: dict(plan, **change)
            result = grow.do_run_task_internal('app', 'run', False)
            self.assertEqual('article titles are exhausted', result['message'])
            self.assertEqual(not change, grow.set_task_schedule.called)
        grow.set_task_schedule.assert_called_once_with('app', 'task', 'off', 'article titles are exhausted',
                                                       adopt_seenical=False, expected_revision=plan['revision'])

    def test_worker_scans_large_pool_once_and_still_claims_each_title(self):
        grow = self.grow
        titles = [str(i) for i in range(10000)]
        grow.get_task = lambda *a: dict(self.plan, title_reuse='off', keywords='\n'.join(titles))
        grow.get_task_run = lambda *a: dict(self.run, cycle_type='cycle', article_count=6)
        grow.lanying_chatbot.get_chatbot = Mock(return_value={'user_id': 'bot'})
        grow.do_run_task_article = Mock(return_value={'result': 'ok', 'article_info': {}})
        grow.incrby_service_usage = Mock()
        self.redis.hexists.return_value = False
        self.redis.hmget.side_effect = lambda key, fields: ['old' if int(f) < 9995 else None for f in fields]
        self.assertEqual('continue', grow.do_run_task_internal('app', 'run', False)['result'])
        self.assertEqual(titles[-5:], [c.args[1] for c in self.redis.hsetnx.call_args_list])
        self.assertEqual(10, self.redis.hmget.call_count)

    def test_worker_rechecks_released_titles_before_stopping(self):
        grow = self.grow
        used = {'A': 'other'}
        self.redis.hmget.side_effect = lambda key, fields: [used.get(f) for f in fields]
        self.redis.hsetnx.side_effect = lambda key, title, run: used.setdefault(title, run) == run
        self.redis.hdel.side_effect = lambda key, title: used.pop(title)
        candidates = grow.unused_titles(self.redis, 'app', 'task', ['A', 'B'], 'en', '')
        def pick():
            return grow.find_title('app', 'task', 'run', ['A', 'B'], 'off', 'en', 'on', candidates=candidates)
        self.assertEqual('B', pick()['data']['title'])
        grow.handle_ai_response_error({'message': 'failed', 'http_request_fail': True},
                                      'failed', 'app', 'task', 'A', 'en', 'on')
        self.assertEqual('A', pick()['data']['title'])
        self.assertEqual('article titles are exhausted', pick()['message'])

    def test_automatic_pause_cannot_overwrite_an_edit_during_save(self):
        grow = self.grow
        grow.get_task = Mock(return_value=dict(self.plan, schedule='on', revision=4))
        self.pipe.hget.return_value = b'5'
        with self.assertRaises(grow.WatchError):
            grow.set_task_schedule('app', 'task', 'off', 'article titles are exhausted', expected_revision=4)
        self.pipe.execute.assert_not_called()

    def test_public_summary_nested_html_and_escaped_editor_title(self):
        summary = self.grow.GitBookSummary
        editor = summary('')
        editor.summary_list.append(editor.make_summary('', 'Plan [v2]', 'pricing/team.md'))
        text = ('<div>\n<div>Header</div>\n* [Example](pricing/example.md)\n</div>\n\n'
                + editor.to_markdown())
        self.assertIn(r'Plan \[v2\]', text)
        self.assertEqual(text, summary(text).to_markdown())
        self.assertEqual({'pricing/team.md'}, summary(text, public_only=True).listed_articles)

    def test_archive_only_retry_does_not_need_github_or_new_titles(self):
        grow = self.grow
        grow.get_task = lambda *a: dict(self.plan)
        grow.get_task_run = lambda *a: dict(self.run, cycle_type='cycle',
                                            material_input_snapshot=json.dumps(self.snapshot))
        grow.lanying_chatbot.get_chatbot = Mock(return_value={'user_id': 'bot'})
        grow.load_loop_facts = Mock(side_effect=TimeoutError())
        grow.make_task_run_result_zip_file = Mock(return_value={'result': 'ok'})
        grow.get_auto_deploy_site_list = Mock(return_value=[{'site_id': '7'}])
        grow.enqueue_task_run_publication = Mock()
        for start in (0, 1):
            self.run['start_from'] = start
            self.redis.hexists.return_value = True
            self.assertEqual('ok', grow.do_run_task_internal('app', 'run', False)['result'])
        grow.load_loop_facts.assert_not_called()
        self.redis.hsetnx.assert_not_called()
        self.assertEqual(2, grow.enqueue_task_run_publication.call_count)

    def test_retry_invalidates_partial_zip_on_first_new_result_only(self):
        grow = self.grow
        grow.get_task = lambda *a: dict(self.plan, title_reuse='off', keywords='a\nb')
        grow.get_task_run = lambda *a: dict(self.run, cycle_type='cycle', article_count=7, start_from=5,
                                            zip_file='partial.zip', file_size=77)
        grow.lanying_chatbot.get_chatbot = Mock(return_value={'user_id': 'bot'})
        grow.do_run_task_article = Mock(return_value={'result': 'ok', 'article_info': {}})
        grow.incrby_service_usage = Mock()
        grow.make_task_run_result_zip_file = Mock(return_value={'result': 'error', 'message': 'download failed'})
        grow.enqueue_task_run_publication = Mock()
        self.assertEqual('error', grow.do_run_task_internal('app', 'run', False)['result'])
        self.pipe.hdel.assert_called_once_with(grow.get_task_run_key('app', 'run'), 'zip_file')
        self.pipe.hset.assert_called_once_with(grow.get_task_run_result_key('app', 'run'), 'run_6', '{}')
        self.pipe.execute.assert_called_once()
        grow.enqueue_task_run_publication.assert_not_called()

    def test_active_or_just_released_last_title_does_not_pause_schedule(self):
        grow = self.grow
        grow.get_task = lambda *a: dict(self.plan, title_reuse='off', schedule='on')
        grow.get_task_run = lambda *a: dict(self.run, cycle_type='cycle', article_language='zh-hans')
        grow.lanying_chatbot.get_chatbot = Mock(return_value={'user_id': 'bot'})
        grow.set_task_schedule = Mock()
        grow.make_task_run_result_zip_file = Mock(return_value={'result': 'error', 'message': 'file not exist'})
        for status in (b'running', 'wait', b'error', 'success'):
            self.pipe.execute.return_value = [status]
            self.redis.hmget.side_effect = [[b'other', None], [None if status == b'error' else b'other', None]]
            self.assertEqual('article titles are exhausted', grow.do_run_task_internal('app', 'run', False)['message'])
            self.assertEqual(status == 'success', grow.set_task_schedule.called)
        grow.set_task_schedule.assert_called_once()

    def test_public_summary_waits_for_the_entire_opening_tag(self):
        for opening in ('<div\n class="intro">', '<div id="intro"\n class="note">'):
            text = (opening + '\n* [Example](pricing/example.md)\n</div>\n\n'
                    '* [Team](pricing/team.md)\n')
            self.assertEqual({'pricing/team.md'}, self.grow.GitBookSummary(text, public_only=True).listed_articles)
            self.assertEqual(text, self.grow.GitBookSummary(text).to_markdown())

    def test_packaging_retry_skips_title_file_and_keeps_schedule(self):
        grow = self.grow
        grow.get_task = lambda *a: dict(self.plan, keywords='', file_list=[{'url': 'titles'}], schedule='on')
        grow.parse_file_keywords = Mock(return_value=[])
        grow.set_task_schedule = Mock()
        grow.make_task_run_result_zip_file = Mock(return_value={'result': 'ok'})
        grow.get_auto_deploy_site_list = Mock(return_value=[{'site_id': '7'}])
        grow.enqueue_task_run_publication = Mock()
        for cycle in ('cycle', 'none'):
            grow.get_task_run = lambda *a: dict(self.run, cycle_type=cycle, start_from=1, article_count=1,
                                                auto_publish_site_ids=['7'] if cycle == 'cycle' else [])
            self.assertEqual('ok', grow.do_run_task_internal('app', 'run', False)['result'])
        grow.parse_file_keywords.assert_not_called()
        grow.set_task_schedule.assert_not_called()
        self.assertEqual(2, grow.make_task_run_result_zip_file.call_count)
        grow.enqueue_task_run_publication.assert_called_once()

    def test_incomplete_file_pool_preserves_progress_and_schedule(self):
        grow = self.grow
        grow.get_task = lambda *a: dict(self.plan, title_reuse='off', keywords='a\nb\nc\nd\ne',
                                         file_list=[{'url': 'file'}], schedule='on')
        grow.lanying_chatbot.get_chatbot = Mock(return_value={'user_id': 'bot'})
        grow.get_task_file_info = Mock(return_value={'object_name': 'titles'})
        grow.lanying_utils.get_temp_filename = Mock(return_value='titles.txt')
        grow.lanying_file_storage.download = Mock(return_value={'result': 'error'})
        grow.set_task_schedule = Mock()
        grow.make_task_run_result_zip_file = Mock()
        grow.enqueue_task_run_publication = Mock()
        for cycle in ('none', 'cycle'):
            grow.get_task_run = lambda *a: dict(self.run, cycle_type=cycle, start_from=5, article_count=6)
            for info in (None, {'object_name': 'titles'}):
                grow.get_task_file_info.return_value = info
                result = grow.do_run_task_internal('app', 'run', True)
                self.assertEqual('error', result['result'])
                self.assertTrue(result['retry'])
                self.assertIn('title file', result['message'])
        grow.update_task_run_field.assert_not_called()
        grow.set_task_schedule.assert_not_called()
        self.redis.hsetnx.assert_not_called()
        grow.make_task_run_result_zip_file.assert_not_called()
        grow.enqueue_task_run_publication.assert_not_called()
