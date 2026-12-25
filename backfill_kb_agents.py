"""手动补齐托管 Seenical 八目录站的 AGENTS.md。先发布已审核的模板，再在 Connector 环境使用。

默认只读预检全部站点。可用 --site-id 65 限定范围，多个站点重复指定该参数。
写入需同时指定 --apply 和 --site-id 或 --all。直发会触发构建，PR 由管理员审核。
--update-previous 仅更新指定站点未改动的上一版官方指引，不能与 --all 同用。
already_current 表示已更新。guide_missing、guide_modified、ignore_missing 需核对，不自动修复。
org_not_configured 需检查托管组织配置，unverified_repository 需人工核实仓库绑定。
branch_exists 表示已有同名分支，需人工核对，即使附有 PR 链接也不代表内容已验证。
保留输出的站点、原提交和新提交记录。撤销时关闭未合并 PR，或单独 revert 补齐提交，
核对后续自定义内容并按原发布策略发布。
"""
import argparse
from collections import Counter
import json
from urllib.parse import quote

import lanying_github_hosting as hosting
import lanying_site_languages as languages
from lanying_loop_ontology import read_verified_blob
from lanying_workspace_github import blob_sha


# Pin the reviewed seenical-gitbook/AGENTS.md blob. Never copy unpublished local files.
GUIDE_SHA = '281d2624cc8c19b5e3fd7c17e526ca79c4ae069b'
PREVIOUS_GUIDE_SHA = 'c23f850923c8f3af9456b4c4610d9beb0972adb6'
HEAD = 'seenical-backfill-kb-agents'
TITLE = 'Add Seenical authoring guidance to the knowledge base'


def published_guide():
    owner = languages.TEMPLATE_REPOSITORY.split('/')[0]
    token = hosting.token_for(owner)
    repo = languages.Repository(languages.TEMPLATE_API, {'Authorization': f'token {token}'} if token else {})
    guide = repo.read('AGENTS.md', 'master')
    if blob_sha(guide) != GUIDE_SHA:
        raise ValueError('Unexpected template guide')
    return guide.decode('utf-8')


def changes(repo, files, guide):
    updates = {'AGENTS.md': guide}
    ignore = files.get('.bookignore')
    text = read_verified_blob(repo, ignore).decode('utf-8') if ignore else ''
    if not {'AGENTS.md', '/AGENTS.md'}.intersection(text.splitlines()):
        newline = '\r\n' if '\r\n' in text else '\n'
        if text and not text.endswith('\n'):
            text += newline
        updates['.bookignore'] = text + '/AGENTS.md' + newline
    return {path: dict(path=path, mode='100644', type='blob', content=value)
            for path, value in updates.items()}


def backfill_site(grow, app_id, site_id, guide, apply, report, *, update_previous=False):
    redis = grow.lanying_redis.get_redis_connection()
    key = grow.get_site_key(app_id, site_id)

    def current():
        return grow.lanying_redis.redis_hgetall(redis, key)

    site = current()
    if site.get('type') != 'gitbook' or site.get('github_hosting') != 'on':
        return 'not_hosted_kb'
    if site.get('status') != 'normal' or not site.get('create_time'):
        return 'inactive'
    name = grow.site_repository_name(site.get('github_url'))
    report['repository'] = name
    if not grow.is_standard_hosted_site(site):
        if (name and site['github_url'] == site.get('github_hosting_url')
                and not hosting.configured_org(name.partition('/')[0])):
            return 'org_not_configured'
        return 'nonstandard_binding'
    if not site.get('github_repository_id') or site.get('github_repository_id_url') != site['github_url']:
        return 'unverified_repository'
    token = grow.site_github_token(site)
    if name == languages.TEMPLATE_REPOSITORY.lower() or not token:
        return 'unavailable'
    if (grow.site_preview_ids(site) or site.get('template_initialization')
            or site.get('site_language_seed_pending') == 'on'
            or site.get('site_languages_sync_pending') == 'on'
            or site.get('site_languages_sync_status') == 'queued'):
        return 'busy'
    info = grow.github_repository_info(name, token)
    if (not info or info['full_name'].lower() != name or info.get('archived') or info.get('disabled')
            or not (info.get('permissions') or {}).get('push')):
        return 'unavailable'
    if str(info['id']) != site['github_repository_id']:
        return 'unverified_repository'
    branch = site.get('github_base_branch') or 'master'
    if branch != info['default_branch'] or site.get('commit_type') not in ('branch', 'commit', 'pull_request'):
        return 'unknown_policy'
    use_pr = site['commit_type'] == 'pull_request'
    report.update(branch=branch, mode='pr' if use_pr else 'direct')
    repo, _, _ = grow.managed_site_repository(site)
    ref = 'heads/' + quote(branch, safe='/')

    def tip():
        return repo.request('GET', 'git/ref/' + ref)['object']['sha']

    parent = tip()
    report['base'] = parent
    tree = repo.request('GET', 'git/trees/' + parent)
    if tree.get('truncated'):
        return 'incomplete_tree'
    files = {entry['path']: entry for entry in tree['tree']}
    if update_previous:
        current_guide = files.get('AGENTS.md')
        if not current_guide:
            return 'guide_missing'
        if current_guide['type'] != 'blob' or current_guide['mode'] != '100644':
            return 'path_conflict'
        if current_guide['sha'] == GUIDE_SHA:
            return 'already_current'
        if current_guide['sha'] != PREVIOUS_GUIDE_SHA:
            return 'guide_modified'
    elif 'AGENTS.md' in files:
        return 'already_present'
    if (any(p.lower() in ('agents.md', '.bookignore') and p not in ('AGENTS.md', '.bookignore') for p in files)
            or '.bookignore' in files and files['.bookignore']['mode'] != '100644'):
        return 'path_conflict'
    try:
        layout, _, manifest = languages.read_site_layout(repo, parent, {'site_template': 'seenical'})
    except languages.SiteLayoutError:
        return 'nonstandard_template'
    version = manifest.get('kb_template_version')
    if (not layout or layout['version'] != 2 or type(version) is not int or version != 1
            or manifest.get('patch_level', 0) > languages.PATCH_LEVEL):
        return 'nonstandard_template'
    if repo.request('GET', 'git/ref/heads/' + HEAD, missing_ok=True):
        report['pr'] = repo.open_upgrade(HEAD, branch)
        return 'branch_exists'
    entries = changes(repo, files, guide)
    if update_previous and '.bookignore' in entries:
        return 'ignore_missing'
    title = 'Update Seenical authoring guidance in the knowledge base' if update_previous else TITLE
    report['files'] = list(entries)
    if not apply:
        return 'ready'

    with redis.lock(grow.site_repository_lock_key(name), timeout=300, blocking_timeout=5,
                    lock_class=grow.SiteRepositoryLock):
        if current() != site or tip() != parent:
            return 'changed'
        sha, _ = repo.create_commit(parent, tree['sha'], entries, title)
        report['commit'] = sha
        if current() != site or tip() != parent:
            return 'changed'
        if not use_pr:
            repo.request('PATCH', 'git/refs/' + ref, json={'sha': sha, 'force': False})
            return 'submitted'
        repo.request('POST', 'git/refs', json={'ref': 'refs/heads/' + HEAD, 'sha': sha})
        report['pr'] = repo.request('POST', 'pulls', json={
            'head': HEAD, 'base': branch, 'title': title,
            'body': 'Check the guide and preview before merging. Close this PR if the base has changed.',
        })['html_url']
        return 'pr_created'


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                                     allow_abbrev=False)
    scope = parser.add_mutually_exclusive_group()
    scope.add_argument('--site-id', action='append', help='仅处理指定站点，可重复')
    scope.add_argument('--all', action='store_true', help='明确选择全部站点')
    parser.add_argument('--update-previous', action='store_true', help='只更新指定站点上一版未修改的官方 AGENTS.md')
    parser.add_argument('--apply', action='store_true', help='实际提交或创建 PR')
    args = parser.parse_args(argv)
    if args.update_previous and not args.site_id:
        parser.error('--update-previous 需明确指定 --site-id，不支持全量更新')
    if args.apply and not (args.all or args.site_id):
        parser.error('--apply 需明确指定 --site-id 或 --all')

    import lanying_grow_ai as grow
    try:
        guide = published_guide()
        sites = grow.get_all_site_list()
    except Exception as error:
        parser.exit(1, f'无法读取已发布的官方指引或站点清单，未写入任何仓库 ({type(error).__name__})\n')
    counts = Counter()
    for site_id in dict.fromkeys(args.site_id or sites):
        report = {'site_id': site_id}
        try:
            status = (backfill_site(grow, sites[site_id], site_id, guide, args.apply, report,
                                    update_previous=args.update_previous)
                      if site_id in sites else 'not_found')
        except Exception as error:
            # API errors can contain credentials. Only report the affected site and exception type.
            status = 'failed'
            report['error'] = type(error).__name__
        counts[status] += 1
        print(json.dumps(dict(report, status=status)), flush=True)
    print(json.dumps({'apply': args.apply, 'counts': counts}))
    return int(bool(counts.keys() - {'ready', 'submitted', 'pr_created', 'already_present', 'already_current',
                                     'not_hosted_kb', 'inactive', 'nonstandard_binding', 'nonstandard_template'}))


if __name__ == '__main__':
    raise SystemExit(main())
