import importlib.util
import json
import os
from io import BytesIO
from pathlib import Path
import sys
import unittest
from unittest.mock import MagicMock, Mock, patch

from flask import Flask

import lanying_site_mcp as mcp
from test_grow_ai_patch import load_grow_ai


class SiteMcpTest(unittest.TestCase):
    url = '/grow_ai/mcp/abcdef'
    admin = '/service/grow_ai/site_mcp'
    args = {'language': 'zh-hans', 'query': '个人版'}

    def setUp(self):
        grow = self.grow = load_grow_ai()
        env = patch.dict('os.environ', GITHUB_HOSTING_ORG='team', GITHUB_HOSTING_TOKEN='mock')
        env.start()
        self.addCleanup(env.stop)
        grow.get_service_status = Mock(return_value={'status': 'normal'})
        grow.calc_site_cdn_token = Mock(return_value='test-site-secret')
        grow.lanying_utils = Mock()
        grow.lanying_utils.get_internet_connector_server.return_value = 'https://api.example.org/'
        grow.lanying_redis = mcp.lanying_redis
        self.key = grow.get_site_key('app', '7')
        site = self.site = dict(site_id='7', app_id='app', status='normal', create_time='1',
            type='gitbook', github_url='https://github.com/team/kb', github_hosting='on',
            github_hosting_url='https://github.com/team/kb', github_base_branch='main',
            language='zh-hans', site_languages_enabled='on', site_languages='{"overrides":{"en":{}}}')
        hashes = {self.key: site, grow.github_site_name_key(): {'abcdef': 'team/kb'},
                  grow.github_register_site_key('team', 'kb'): {'7': 'app'}}
        strings = {grow.github_site_key('team', 'kb'): b'abcdef'}
        redis = self.redis = Mock()
        redis.hgetall.side_effect = lambda k: {f.encode(): str(v).encode() for f, v in hashes.get(k, {}).items()}
        redis.hget.side_effect = lambda k, f: redis.hgetall(k).get(f.encode())
        redis.hmget.side_effect = lambda k, *fields: [redis.hget(k, f) for f in fields]
        redis.hexists.side_effect = lambda k, f: f in hashes.get(k, {})
        redis.hset.side_effect = lambda k, f=None, v=None, mapping=None: hashes.setdefault(k, {}).update(mapping or {f: v})
        redis.hdel.side_effect = lambda k, f: hashes[k].pop(f, None)
        redis.transaction.side_effect = lambda fn, *a, **kw: fn(redis)
        redis.get.side_effect = strings.get
        redis.setex.side_effect = lambda k, ttl, v: strings.update({k: v.encode()})
        redis.incr.return_value = 1
        self.get_page = Mock(side_effect=self.download)
        for mocker in [patch.object(mcp.lanying_redis, 'get_redis_connection', return_value=redis),
                       patch.dict(os.environ, LANYING_CONNECTOR_ACCESS_TOKEN='internal'),
                       patch.object(mcp.requests.Session, 'get', self.get_page)]:
            mocker.start()
            self.addCleanup(mocker.stop)
        self.repo = Mock()
        grow.managed_site_repository = Mock(return_value=(self.repo, 'team', 'kb'))
        self.publish()
        self.app = Flask(__name__)
        path = Path(mcp.__file__).parent / 'services/grow_ai_service.py'
        spec = importlib.util.spec_from_file_location('site_mcp_http', path)
        service = importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules, lanying_grow_ai=grow, lanying_cert=Mock(), lanying_agent_tools=Mock()):
            spec.loader.exec_module(service)
        self.app.register_blueprint(service.bp)
        self.client = self.app.test_client()

    def publish(self, version='a', price=99):
        self.grow.record_deployment_result(dict(app_id='app', site_id='7', source_sha=version * 40,
            source_branch='main', mcp_root='zh-hans', site_name='abcdef', release='v1', default_language='zh-hans',
            verify_workflow_run=True, dispatch_sequence=ord(version)), 'succeeded')
        self.pages = {}
        records, entries = [], []
        for lang, section, text in [('zh-hans', 'pricing', f'个人版每月 {price} 元，不含成员权限'),
                                    ('zh-hans', 'wiki', '仅限百科'), ('en', 'pricing', 'English only')]:
            src = lang + '/' + section + '/plan.md'
            url = ('/en' if lang == 'en' else '') + '/' + section + '/plan.html'
            sha = mcp.blob_sha(text.encode())
            records.append(dict(name='个人版', pages={lang: dict(source=src, source_blob_sha=sha, url=url, facts=text)}))
            entries.append(dict(path=src, mode='100644', sha=sha))
            data = {'@type': 'Article', 'headline': 'Plan', 'inLanguage': lang, 'version': 'git-blob:' + sha, 'url': 'https://kb.example' + url}
            self.pages[url] = ('<script type="application/ld+json">' + json.dumps(data) + '</script>').encode()
        raw = json.dumps(dict(entities=records)).encode()
        self.pages['/_ontology/index.json'] = raw
        entries.append(dict(path=mcp.ontology.INDEX, mode='100644', sha=mcp.blob_sha(raw)))
        self.repo.request.return_value = dict(tree=entries, truncated=False)

    def download(self, url, *, headers, allow_redirects, **kwargs):
        path = mcp.urlsplit(url).path
        self.assertEqual(url, 'https://abcdef.site.chatai101.com' + path)
        self.assertFalse(allow_redirects)
        self.assertEqual(headers['Cdn-Token'], 'test-site-secret')
        response = mcp.requests.Response()
        response.status_code = 200
        response.raw = BytesIO(self.pages[path])
        return response

    def manage(self, action, **params):
        data = dict(app_id='app', site_id='7', action=action, revision='')
        data.update(params)
        return self.client.post(self.admin, json=data, headers={'access-token': 'internal'}).json['data']

    def enable(self, sections=('pricing',), revision=''):
        params = dict(languages=['zh-hans'], sections=list(sections), revision=revision)
        preview = self.manage('preview', **params)
        self.assertEqual(preview.get('count'), len(sections), preview)
        saved = self.manage('enable', confirmed=True, preview=preview['preview'], **params)
        self.assertTrue(saved['enabled'])
        self.assertEqual(saved['endpoint'], 'https://api.example.org' + self.url)
        return saved['revision']

    def call(self, arguments=None, **kw):
        return self.client.post(self.url, json=dict(jsonrpc='2.0', id=1, method='tools/call',
            params=dict(name='search_public_knowledge', arguments=arguments or self.args)), **kw)

    def test_admin_preview_revision_and_revocation(self):
        self.assertEqual(self.client.post(self.admin, json={}).status_code, 401)
        self.assertEqual(self.manage('get', app_id='other')['status'], 'unavailable')
        self.assertFalse(self.manage('get')['enabled'])
        self.assertEqual(self.call().status_code, 404)
        params = dict(languages=['zh-hans'], sections=['pricing'])
        preview = self.manage('preview', **params)['preview']
        self.assertEqual(self.manage('enable', preview=preview, **params)['status'], 'changed')
        self.publish('b')
        self.assertEqual(self.manage('enable', confirmed=True, preview=preview, **params)['status'], 'changed')
        first = self.enable(('pricing', 'wiki'))
        self.assertIn('仅限百科', self.call().json['result']['content'][0]['text'])
        second = self.enable(revision=first)
        self.assertEqual(self.manage('disable', revision=first)['status'], 'changed')
        self.assertNotIn('仅限百科', self.call().json['result']['content'][0]['text'])
        self.assertFalse(self.manage('disable', revision=second)['enabled'])
        self.assertEqual(self.call().status_code, 404)
        self.assertNotIn('mcp_release', self.grow.get_site('app', '7'))

    def test_public_query_only_returns_selected_current_evidence(self):
        rev = self.enable()
        result = self.call()
        self.assertEqual(result.headers['Cache-Control'], 'no-store')
        rows = json.loads(result.json['result']['content'][0]['text'])
        self.assertEqual(len(rows), 1)
        self.assertIn('99 元', rows[0]['facts'])
        self.assertEqual(rows[0]['version'], 'a' * 40)
        self.assertEqual(self.manage('test', revision=rev, arguments=self.args)['results'], rows)
        self.repo.request.assert_called_once_with('GET', 'git/trees/' + 'a'*40, params={'recursive': '1'})
        for args in (dict(self.args, language='en'), dict(self.args, section='wiki'), dict(self.args, query='不存在')):
            self.assertEqual(self.call(args).json['result']['content'][0]['text'], mcp.EMPTY)
        self.publish('b', 299)
        self.assertIn('299 元', self.call().json['result']['content'][0]['text'])
        self.pages['/pricing/plan.html'] = b'<html>Sign in</html>'
        self.assertEqual(self.call().status_code, 503)
        self.publish('c')
        self.pages['/_ontology/index.json'] += b' '
        self.assertEqual(self.call().status_code, 503)

    def test_source_and_scope_changes_fail_closed(self):
        rev = self.enable()
        self.publish('b')
        self.repo.request.return_value['tree'][1]['sha'] = '4' * 40
        self.assertEqual(self.manage('preview', languages=['zh-hans'], sections=['wiki'], revision=rev)['status'], 'empty')
        self.site['deploy_result'] = 'failed'
        self.assertEqual(self.call().status_code, 503)
        self.site['deploy_result'] = 'success'
        with patch.object(mcp, 'article', side_effect=lambda row, download: self.site.pop('mcp_access')):
            self.assertEqual(self.call().status_code, 503)
        self.assertNotIn('mcp_access', self.site)

    def test_root_language_is_not_necessarily_the_default(self):
        self.site['site_languages_published_default'] = 'en'
        self.enable()
        self.assertEqual(self.call().status_code, 200)
        self.assertEqual(mcp.public_path('en/pricing/plan.md', 'zh-hans', '/en/pricing/plan.html'), '/en/pricing/plan.html')
        self.assertEqual(mcp.public_path('zh-hans/news/a.md', '', '/zh-hans/news/a.html'), '/zh-hans/news/a.html')
        self.site['published_release'] = 'other'
        self.assertEqual(self.call().status_code, 503)

    def test_revocation_invalidates_an_older_off_state_preview(self):
        params = dict(languages=['zh-hans'], sections=['pricing'])
        token = self.manage('preview', **params)['preview']
        self.manage('disable', revision=self.enable())
        self.assertEqual(self.manage('enable', confirmed=True, preview=token, **params)['status'], 'changed')
        self.assertEqual(self.call().status_code, 404)
        del self.site['mcp_release']
        current = self.manage('get')
        self.assertEqual(self.manage('preview', revision=current['revision'], **params)['status'], 'publish')

    def test_method_and_schema_are_read_only(self):
        self.enable()
        def rpc(method, params):
            return self.client.post(self.url, json=dict(jsonrpc='2.0', id=1, method=method, params=params)).json
        self.assertEqual(rpc('initialize', {'protocolVersion': '2025-06-18'})['result']['protocolVersion'], '2025-06-18')
        tools = rpc('tools/list', {})['result']['tools']
        self.assertEqual(len(tools), 1)
        self.assertTrue(tools[0]['annotations']['readOnlyHint'])
        self.assertEqual(tools[0]['inputSchema']['properties']['section']['enum'], ['pricing'])
        self.assertEqual(rpc('tools/call', {'name': 'enable', 'arguments': {}})['error']['code'], -32602)

    def test_service_closure_denies_queries_but_keeps_revocation(self):
        revision = self.enable(('pricing', 'wiki'))
        for status in (None, {'status': 'stopped'}):
            self.grow.get_service_status.return_value = status
            self.assertEqual(self.call().status_code, 404)
            self.assertEqual(self.manage('test', revision=revision, arguments=self.args)['status'], 'unavailable')
        self.assertTrue(self.manage('get')['enabled'])
        self.assertFalse(self.manage('disable', revision=revision)['enabled'])

    def test_mixed_cdn_versions_and_missing_markers_are_not_evidence(self):
        self.enable()
        old = self.pages['/pricing/plan.html']
        self.publish('b', 299)
        current = self.pages['/pricing/plan.html']
        self.pages['/pricing/plan.html'] = old
        self.assertEqual(self.call().status_code, 503)
        self.pages['/pricing/plan.html'] = current.replace(b'"version"', b'"unused"')
        self.assertEqual(self.call().status_code, 503)
        self.pages['/pricing/plan.html'] = current
        self.assertIn('299 元', self.call().json['result']['content'][0]['text'])

    def test_stale_wiki_does_not_block_pricing_even_on_cache_hits(self):
        self.enable(('wiki', 'pricing'))
        self.publish('b', 299)
        self.repo.request.return_value['tree'][1]['sha'] = '4' * 40
        for _ in range(2):
            self.assertIn('299 元', self.call(dict(self.args, section='pricing')).json['result']['content'][0]['text'])
            self.assertEqual(self.call(dict(self.args, section='wiki')).json['result']['content'][0]['text'], mcp.EMPTY)
            self.assertNotIn('仅限百科', self.call().json['result']['content'][0]['text'])

    def test_preview_and_query_skip_inaccessible_pages(self):
        params = dict(languages=['zh-hans'], sections=['pricing', 'wiki'])
        self.pages['/pricing/plan.html'] = b'<html>Sign in</html>'
        preview = self.manage('preview', **params)
        self.assertEqual((preview['count'], preview['candidates']), (1, 2))
        self.assertEqual(preview['sample']['section'], 'wiki')
        self.assertTrue(self.manage('enable', confirmed=True, preview=preview['preview'], **params)['enabled'])
        self.assertIn('仅限百科', self.call().json['result']['content'][0]['text'])

    def test_restrict_requires_strict_subset_and_no_network(self):
        rev = self.enable(('pricing', 'wiki'))
        self.get_page.reset_mock()
        self.site['deploy_result'] = 'failed'
        for sections in (['wiki', 'pricing'], ['qa'], ['pricing', 'qa']):
            result = self.manage('restrict', revision=rev, languages=['zh-hans'], sections=sections)
            self.assertEqual(result['status'], 'invalid')
        saved = self.manage('restrict', revision=rev, languages=['zh-hans'], sections=['pricing'])
        self.assertEqual(saved['sections'], ['pricing'])
        self.get_page.assert_not_called()
        self.assertEqual(self.manage('disable', revision=rev)['status'], 'changed')
        self.site['deploy_result'] = 'success'
        self.assertEqual(self.call(dict(self.args, section='wiki')).json['result']['content'][0]['text'], mcp.EMPTY)

    def test_domain_timeout_does_not_block_revocation(self):
        rev = self.enable(('pricing', 'wiki'))
        self.site['domain_id'] = '9'

        def transaction(fn, *args, **kwargs):
            with patch.object(self.grow, 'get_custom_domain_info') as domain:
                result = fn(self.redis)
                domain.assert_not_called()
            return result

        self.redis.transaction.side_effect = transaction
        with patch.object(self.grow, 'get_custom_domain_info', side_effect=mcp.RedisError('domain timeout')):
            current = self.manage('get')
            self.assertEqual(current['website'], 'https://abcdef.site.chatai101.com/')
            saved = self.manage('restrict', revision=rev, languages=['zh-hans'], sections=['pricing'])
            self.assertEqual(saved['sections'], ['pricing'])
            self.assertEqual(self.manage('get')['sections'], ['pricing'])
            self.assertEqual(self.call(dict(self.args, section='wiki')).json['result']['content'][0]['text'], mcp.EMPTY)
            result = self.call(dict(self.args, section='pricing'))
            self.assertEqual(result.status_code, 200)
            row, = json.loads(result.json['result']['content'][0]['text'])
            self.assertEqual(row['url'], 'https://abcdef.site.chatai101.com/pricing/plan.html')
            self.assertFalse(self.manage('disable', revision=saved['revision'])['enabled'])
        self.assertEqual(self.call().status_code, 404)

    def test_domain_timeout_only_changes_citation_links(self):
        self.site['domain_id'] = '9'
        key = self.grow.get_custom_domain_info_key('app', '7', '9')
        self.redis.hset(key, mapping=dict(domain_id='9', domain_name='kb.example.org', site_name='abcdef', state='ready'))
        scope = dict(languages=['zh-hans'], sections=['pricing'])
        with patch.object(self.grow, 'get_custom_domain_info', side_effect=TimeoutError()):
            preview = self.manage('preview', **scope)
            self.assertEqual(preview['status'], 'ok')
            self.assertEqual(preview['sample']['url'], 'https://abcdef.site.chatai101.com/pricing/plan.html')
            saved = self.manage('enable', confirmed=True, preview=preview['preview'], **scope)
            tested = self.manage('test', arguments=self.args, revision=saved['revision'])
            self.assertEqual(tested['results'], [preview['sample']])
        row, = json.loads(self.call().json['result']['content'][0]['text'])
        self.assertEqual(row, dict(preview['sample'], url='https://kb.example.org/pricing/plan.html'))

    def test_failed_access_write_is_not_a_display_error(self):
        rev = self.enable()
        self.redis.transaction.side_effect = mcp.RedisError('write failed')
        self.assertEqual(self.manage('disable', revision=rev)['status'], 'unavailable')
        self.assertEqual(self.manage('get')['revision'], rev)
        self.assertEqual(self.call().status_code, 200)

    def test_base_directory_switch_drops_grant_in_the_site_write(self):
        revision = self.enable()
        grow = self.grow
        settings = Mock(app_id='app', github_hosting='on', type='gitbook', baidu_token='')
        self.redis.pipeline = MagicMock()
        pipe = self.redis.pipeline.return_value.__enter__.return_value
        pipe.hget.side_effect = self.redis.hget.side_effect
        pipe.hmset.side_effect = lambda key, fields: self.site.update(fields)
        with patch.object(grow.lanying_agent_tools_storage, 'should_save_config_revision', return_value=False), \
                patch.object(grow, 'maybe_init_github_site_repo', side_effect=lambda app, site: site), \
                patch.multiple(grow, maybe_invite_github_member=Mock(), maybe_register_github_site=Mock(),
                               maybe_init_analytics=Mock(), maybe_sync_to_github=Mock()):
            for directory in ['/docs', '/']:
                settings.to_hmset_fields.return_value = dict(github_hosting='on', github_base_dir=directory,
                    github_url='', github_token='', github_base_branch='main', language='zh-hans')
                self.assertEqual(grow.configure_site('7', settings, adopt_seenical=True)['result'], 'ok')
                self.assertNotIn('languages', json.loads(self.site['mcp_access']))
        self.assertNotEqual(revision, self.manage('get')['revision'])
        self.assertEqual(self.call().status_code, 404)

    def test_revoke_during_deployment_but_never_overwrite_a_new_grant(self):
        rev = self.enable(('pricing', 'wiki'))
        def deploy(fn, *args, **kwargs):
            self.site.update(deploy_result='pending', agent_tools_revision='7')
            return fn(self.redis)
        self.redis.transaction.side_effect = deploy
        saved = self.manage('restrict', revision=rev, languages=['zh-hans'], sections=['pricing'])
        self.assertEqual(saved['sections'], ['pricing'])
        self.site['deploy_result'] = 'success'
        self.assertFalse(self.manage('disable', revision=saved['revision'])['enabled'])
        self.site['deploy_result'] = 'success'
        self.assertEqual(self.call().status_code, 404)

        def other_admin(fn, *args, **kwargs):
            self.site['mcp_access'] = json.dumps({'revision': 'newer'})
            return fn(self.redis)
        self.redis.transaction.side_effect = other_admin
        current = self.manage('get')
        self.assertEqual(self.manage('disable', revision=current['revision'])['status'], 'changed')
        self.assertEqual(self.manage('get')['revision'], 'newer')

    def replace_index(self, index):
        raw = json.dumps(index).encode()
        self.pages['/_ontology/index.json'] = raw
        self.repo.request.return_value['tree'][-1]['sha'] = mcp.blob_sha(raw)

    def test_bad_entity_is_isolated_but_loop_and_index_validation_stay_strict(self):
        self.enable(('pricing', 'wiki'))
        self.publish('b', 299)
        index = json.loads(self.pages['/_ontology/index.json'])
        index['entities'][1]['pages']['zh-hans']['source'] = 'wiki/plan.md'
        index['entities'].insert(0, None)
        self.replace_index(index)
        with self.assertRaises(ValueError):
            list(mcp.ontology.entities_for(index, 'zh-hans'))
        for _ in range(2):
            self.assertIn('299 元', self.call(dict(self.args, section='pricing')).json['result']['content'][0]['text'])
            self.assertEqual(self.call(dict(self.args, section='wiki')).json['result']['content'][0]['text'], mcp.EMPTY)
        self.publish('c')
        self.replace_index({'entities': {}})
        self.assertEqual(self.call().status_code, 503)

    def six_pages(self, valid_position):
        index = json.loads(self.pages['/_ontology/index.json'])
        tree = self.repo.request.return_value['tree']
        plan = index['entities'].pop(0)
        original = plan['pages']['zh-hans']
        for i in range(5):
            page = dict(original, source=f'zh-hans/pricing/{i}.md',
                        url=f'/pricing/{i}.html')
            index['entities'].insert(0, dict(name='相关套餐', pages={'zh-hans': page}))
            tree.insert(0, dict(path=page['source'], mode='100644', sha=page['source_blob_sha']))
            self.pages[page['url']] = b'<html>Sign in</html>'
        index['entities'].insert(valid_position - 1, plan)
        self.replace_index(index)

    def test_retry_can_find_fifth_or_sixth_page_and_exact_names_rank_first(self):
        rev = self.enable()
        params = dict(revision=rev, languages=['zh-hans'], sections=['pricing'])
        for version, position in [('b', 5), ('c', 6)]:
            self.publish(version, 299)
            self.six_pages(position)
            # Exercise both outcomes without depending on a particular random sequence.
            with patch.object(mcp.random.Random, 'sample') as sample:
                sample.side_effect = lambda keys, n: [k for k in keys if not k[0].endswith('/plan.html')][:n]
                self.assertEqual(self.manage('preview', **params)['status'], 'unavailable')
                self.assertEqual(self.call(dict(self.args, query='每月')).status_code, 503)
                sample.side_effect = lambda keys, n: keys[-n:]
                self.get_page.reset_mock()
                preview = self.manage('preview', **params)
                self.assertEqual((preview['count'], preview['candidates']), (1, 6))
                self.assertEqual(self.get_page.call_count, 6)  # index + five pages
                self.assertEqual(self.call(dict(self.args, query='每月')).status_code, 200)
            self.get_page.reset_mock()
            self.assertEqual(self.call().status_code, 200)
            self.assertTrue(self.get_page.call_args_list[1].args[0].endswith('/pricing/plan.html'))
            self.assertLessEqual(self.get_page.call_count, 6)

    def test_fallback_id_is_searchable_but_does_not_outrank_an_alias(self):
        self.enable(('pricing', 'wiki'))
        for version, name, first in [('b', {'en': 'Pro Audio'}, 'pricing'),
                                     ('c', None, 'pricing'), ('d', {'zh-hans': 'pro'}, 'wiki')]:
            self.publish(version)
            index = json.loads(self.pages['/_ontology/index.json'])
            pricing, wiki, _ = index['entities']
            pricing.update(id='atlas-pro', name='专业版', aliases={'zh-hans': ['Pro']})
            wiki.update(id='pro', aliases={'zh-hans': ['音频'], 'en': ['Studio']})
            if name is None:
                del wiki['name']
            else:
                wiki['name'] = name
            index['entities'] = [wiki, pricing]
            self.replace_index(index)
            # LOOP still uses the ID when the localized name is absent.
            self.assertEqual(next(mcp.ontology.entities_for(index, 'zh-hans'))[1][0], 'pro')
            result = self.call(dict(self.args, query=' PRO '))
            rows = json.loads(result.json['result']['content'][0]['text'])
            self.assertEqual(rows[0]['section'], first)
            self.assertEqual({row['section'] for row in rows}, {'pricing', 'wiki'})
            self.assertIn('仅限百科', self.call(dict(self.args, query='音频')).json['result']['content'][0]['text'])
            self.assertEqual(self.call(dict(self.args, query='Studio')).json['result']['content'][0]['text'], mcp.EMPTY)

    def test_official_name_precedes_regional_aliases_even_when_listed_last(self):
        self.enable()
        self.publish('b', 299)
        self.six_pages(6)
        index = json.loads(self.pages['/_ontology/index.json'])
        for i, entity in enumerate(index['entities'][:5]):
            entity.update(name=f'个人版（地区{i}）', aliases=['个人版'])
            url = entity['pages']['zh-hans']['url']
            self.pages[url] = self.pages['/pricing/plan.html'].replace(b'/pricing/plan.html', url.encode())
        self.replace_index(index)
        rows = json.loads(self.call().json['result']['content'][0]['text'])
        self.assertEqual(len(rows), 3)
        self.assertTrue(rows[0]['url'].endswith('/pricing/plan.html'))

    def test_exact_alias_pages_take_priority_over_related_pages(self):
        self.enable()
        for version, position in [('b', 4), ('c', 5)]:
            self.publish(version, 299)
            self.six_pages(position)
            index = json.loads(self.pages['/_ontology/index.json'])
            for i, entity in enumerate(index['entities'][:6]):
                if i < position:
                    entity['aliases'] = ['个人版']
                else:
                    page = entity['pages']['zh-hans']
                    page['facts'] = '团队版可从个人版升级'
                    url = page['url']
                    self.pages[url] = self.pages['/pricing/plan.html'].replace(b'/pricing/plan.html', url.encode())
            # Several entities can cite one article. That page costs only one read.
            index['entities'].insert(0, dict(index['entities'][0], name='同页条目'))
            self.replace_index(index)
            self.get_page.reset_mock()
            with patch.object(mcp.random.Random, 'sample', side_effect=lambda keys, n: keys[-n:]) as sample:
                result = self.call()
            if position == 5:
                sample.assert_not_called()
            self.assertEqual(result.status_code, 200)
            rows = json.loads(result.json['result']['content'][0]['text'])
            self.assertIn('299 元', rows[0]['facts'])
            self.assertEqual(len(rows), 1 + (5 - position))
            self.assertEqual(self.get_page.call_count, 6)  # index + five distinct pages

    def test_confirmation_rechecks_the_same_sample_and_rejects_stale_pages(self):
        self.six_pages(5)
        data = dict(languages=['zh-hans'], sections=['pricing'])
        for i in range(5):
            url = f'/pricing/{i}.html'
            self.pages[url] = self.pages['/pricing/plan.html'].replace(b'/pricing/plan.html', url.encode())
        preview = self.manage('preview', **data)
        self.assertEqual(preview['count'], 5)
        sampled = self.get_page.call_args_list[:]
        for url in self.pages:
            if url.endswith('.html'):
                self.pages[url] = b'<html>Sign in</html>'
        self.get_page.reset_mock()
        result = self.manage('enable', confirmed=True, preview=preview['preview'], **data)
        self.assertEqual(result['status'], 'unavailable')
        self.assertEqual(self.get_page.call_args_list, sampled)
        self.assertFalse(self.manage('get')['enabled'])

    def test_layout_timeout_recovers_at_deployed_sha_only(self):
        rev = self.enable()
        grow = self.grow
        with patch.object(grow, 'requests', mcp.requests), \
                patch.object(grow.site_languages, 'read_site_layout', side_effect=TimeoutError()), \
                patch.object(grow, 'reserve_site_deployment', return_value='id') as save:
            grow.start_deploy_github_action('app', '', '7', 'team', 'kb', 'v2',
                release_commit='b'*40, return_deployment_id=True)
            receipt = save.call_args.args[0]
            receipt['dispatch_sequence'] = 98
            grow.record_deployment_result(receipt, 'succeeded')
            self.assertEqual(self.site['deploy_result'], 'success')
            self.assertEqual(self.call().status_code, 503)
        layout = dict(default_language='en', legacy_root_language='zh-hans')
        with patch.object(grow.site_languages, 'read_site_layout', return_value=(layout, '', None)) as read:
            preview = self.manage('preview', revision=rev, languages=['zh-hans'], sections=['pricing'])
            self.assertEqual(preview['sample']['version'], 'b'*40)
            self.assertEqual(self.call().status_code, 200)
            self.assertEqual(read.call_count, 1)
            self.assertEqual(read.call_args.args[:2], (self.repo, 'b'*40))

    def test_rate_limit_and_binding_lookup(self):
        self.assertEqual(self.call().status_code, 404)
        self.redis.incr.assert_not_called()
        self.enable()
        with patch.object(self.grow, 'get_github_site_id_list', wraps=self.grow.get_github_site_id_list) as owners:
            self.assertEqual(self.call().status_code, 200)
            owners.assert_called_once()
        self.redis.incr.reset_mock()
        self.redis.incr.return_value = 61
        self.assertEqual(self.call().status_code, 429)
        self.redis.incr.assert_called_once()
        self.assertTrue(self.redis.incr.call_args.args[0].endswith(':site:abcdef'))

    def test_one_network_failure_is_isolated_and_closure_during_lookup_is_honored(self):
        self.enable(('wiki', 'pricing'))
        def fetch(url, **kwargs):
            if '/pricing/' in url:
                raise mcp.TransportError('response interrupted')
            return self.download(url, **kwargs)
        with patch.object(mcp.requests.Session, 'get', side_effect=fetch):
            self.assertIn('仅限百科', self.call().json['result']['content'][0]['text'])
        self.grow.get_service_status.side_effect = [{'status': 'normal'}, {'status': 'stopped'}]
        self.assertEqual(self.call().status_code, 503)

    def test_language_and_hosting_changes_do_not_restore_old_grants(self):
        params = dict(languages=['zh-hans', 'en'], sections=['pricing'])
        token = self.manage('preview', **params)['preview']
        self.manage('enable', confirmed=True, preview=token, **params)
        self.site['mcp_access'] = self.grow.trim_mcp_access(self.site['mcp_access'], {'en'}, False)
        self.assertEqual(self.call().status_code, 200)
        self.assertEqual(self.call(dict(self.args, language='en')).json['result']['content'][0]['text'], mcp.EMPTY)
        self.site['mcp_access'] = self.grow.trim_mcp_access(self.site['mcp_access'], set(), True)
        self.assertEqual(self.call().status_code, 404)

    def test_cdn_token_stays_on_the_bound_host(self):
        self.site.update(domain_id='9', custom_site_url='https://customer.example.org/')
        domain = dict(domain_id='9', domain_name='customer.example.org', site_name='abcdef', state='ready')
        self.redis.hset(self.grow.get_custom_domain_info_key('app', '7', '9'), mapping=domain)
        scope = dict(languages=['zh-hans'], sections=['pricing'])
        preview = self.manage('preview', **scope)
        saved = self.manage('enable', confirmed=True, preview=preview['preview'], **scope)
        result = self.call(headers={'Cdn-Token': 'untrusted-client-token'})
        self.assertEqual(result.status_code, 200)
        row, = json.loads(result.json['result']['content'][0]['text'])
        self.assertIn('99 元', row['facts'])
        self.assertEqual(saved['website'], 'https://customer.example.org/')
        self.assertEqual(row['url'], 'https://customer.example.org/pricing/plan.html')
        self.assertEqual(preview['sample']['url'], row['url'])
        self.assertNotIn('test-site-secret', json.dumps([preview, saved, result.json, self.site]))
        self.assertNotIn('test-site-secret', str(self.redis.setex.call_args_list))

        self.get_page.reset_mock()
        site = mcp.Published(self.grow, self.redis, 'app', '7')
        with self.assertRaises(ValueError):
            site.download('https://abcdef.site.chatai101.com.other.invalid/article.html', 100)
        self.get_page.assert_not_called()

        redirect = mcp.requests.Response()
        redirect.status_code = 302
        redirect.headers['Location'] = self.site['custom_site_url']
        redirect.raw = BytesIO()
        self.get_page.side_effect = [redirect]
        with self.assertLogs(level='WARNING') as logs:
            self.assertEqual(self.call().status_code, 503)
        self.get_page.assert_called_once()
        self.assertFalse(self.get_page.call_args.kwargs['allow_redirects'])
        self.assertNotIn('test-site-secret', str(logs.output))

    def test_citations_follow_live_domains_without_changing_download_origin(self):
        self.site.update(domain_id='2', domain_ids='["1","2"]', custom_site_url='https://stale.example.org/')

        def update(domain_id, **fields):
            key = self.grow.get_custom_domain_info_key('app', '7', domain_id)
            self.redis.hset(key, mapping=dict(fields, domain_id=domain_id))

        def check(host):
            row, = json.loads(self.call().json['result']['content'][0]['text'])
            self.assertEqual(row['url'], 'https://' + host + '/pricing/plan.html')

        for domain_id, host in [('1', 'other.example.org'), ('2', 'main.example.org')]:
            update(domain_id, domain_name=host, site_name='abcdef', state='ready', cdn_status='online')
        self.enable()
        check('main.example.org')
        update('2', cdn_status='offline')
        check('other.example.org')
        update('1', site_name='ghijkl')
        check('abcdef.site.chatai101.com')
        update('2', cdn_status='online', state='wait_cname')
        check('abcdef.site.chatai101.com')
        update('2', state='ready')
        check('main.example.org')
        self.pages['/pricing/plan.html'] = b'<html>No current version</html>'
        self.assertEqual(self.call().status_code, 503)

    def test_transport_and_url_boundaries(self):
        self.enable()
        for code, headers in [(403, {'Origin': 'https://other.invalid'}), (400, {'MCP-Protocol-Version': 'bad'})]:
            self.assertEqual(self.call(headers=headers).status_code, code)
        self.assertEqual(self.client.get(self.url).status_code, 405)
        self.assertEqual(self.client.post(self.url, json=dict(jsonrpc='2.0', method='notifications/initialized')).status_code, 202)
        for url in ('//other/plan.html', '/pricing/%2e%2e/plan.html', '/wiki/plan.html', '/pricing/plan.html?token=abc'):
            self.assertIsNone(mcp.public_path('en/pricing/plan.md', 'en', url))
        self.redis.incr.return_value = 999
        self.assertEqual(self.call().status_code, 429)
