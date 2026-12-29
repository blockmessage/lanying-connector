"""Private material repositories owned by the platform, never website repositories.

A connection is reserved before contacting GitHub. A retry uses its server-generated
name and verifies its marker; no caller-selected repository receives platform rights.
"""
import hashlib
import json
import re
import uuid

from sqlalchemy import text

import lanying_github_hosting as hosting
import lanying_seenical_materials as materials
from lanying_workspace_github import Repository, SyncError
from lanying_workspace_store import load, public_view, update


def available():
    return bool(hosting.creation_org(seenical=True))


def managed_name(org, workspace_id):
    prefix = 'seenical-materials' if org.lower() == hosting.legacy_org().lower() else 'seenical-raw'
    return f'{prefix}-{workspace_id}'


def managed_repository(workspace, verify=True):
    owner, _, name = workspace['repository'].partition('/')
    org = hosting.configured_org(owner)
    if not org or workspace.get('repository_type') != 'managed' or name != managed_name(org, workspace['workspace_id']):
        raise SyncError('workspace_hosting_identity_changed')
    token = hosting.token_for(org)
    if not token:
        raise SyncError('workspace_hosting_unavailable')
    repo = Repository(workspace['repository'], workspace['branch'], token)
    if verify:
        if not workspace['repository_id']:
            raise SyncError('workspace_hosting_incomplete')
        repo.verify_private(workspace['repository_id'])
    return repo


def configure(app_id, actor, data, old):
    # Called under the existing per-App configuration lock.
    if any(data.get(k) for k in ('repository', 'branch', 'directory', 'github_token')):
        raise SyncError('invalid_workspace_hosting_fields')
    if not old:
        key = data.get('creation_key', '')
        if not isinstance(key, str) or not re.fullmatch('[a-f0-9]{32}', key):
            raise SyncError('invalid_workspace_creation_key')
        with materials._engine().connect() as conn:
            existing = conn.execute(text('SELECT workspace_id FROM seenical_workspace '
                'WHERE app_id=:a AND creation_key=:k'), {'a': str(app_id), 'k': key}).scalar()
        if existing:
            old = load(app_id, existing)
        else:
            org = hosting.creation_org(seenical=True)
            if not org:
                raise SyncError('workspace_hosting_unavailable')
            wid = uuid.uuid4().hex
            name = org + '/' + managed_name(org, wid)
            with materials._engine().begin() as conn:
                conn.execute(text('INSERT INTO seenical_workspace '
                    '(app_id,workspace_id,repository_type,creation_key,repository,repository_id,branch,directory,'
                    'location_hash,github_token,actor_json,scopes_json,paused,status) '
                    "VALUES (:a,:w,'managed',:k,:r,'','main','',:h,'',:actor,'[]',1,'provisioning')"),
                    dict(a=str(app_id), w=wid, k=key, r=name,
                         h=hashlib.sha256(('managed:' + wid).encode()).hexdigest(),
                         actor=json.dumps(actor)))
            old = load(app_id, wid)
    if old.get('repository_type') != 'managed':
        raise SyncError('workspace_hosting_type_fixed')
    if old['repository_id']:
        managed_repository(old, verify=False)
        with materials._engine().begin() as conn:
            conn.execute(text('UPDATE seenical_workspace SET actor_json=:actor WHERE app_id=:a AND workspace_id=:w'),
                         dict(actor=json.dumps(actor), a=str(app_id), w=old['workspace_id']))
        return public_view(app_id, old['workspace_id'])  # Do not unpause on a duplicate submission.
    try:
        repo = managed_repository(old, verify=False)
        marker = 'Seenical material workspace ' + old['workspace_id']
        info = repo.call('GET', accepted=(200, 404))
        if info.get('http_status') == 404:
            # A fixed API endpoint; name, owner and privacy are exclusively server-owned.
            org = repo.repository.split('/')[0]
            creator = Repository(repo.repository, 'main', hosting.token_for(org))
            creator.base = 'https://api.github.com/orgs/' + org + '/repos'
            info = creator.call('POST', body={
                'name': old['repository'].split('/')[1], 'description': marker,
                'private': True, 'auto_init': True, 'has_issues': False,
                'has_projects': False, 'has_wiki': False})
        if (info.get('full_name', '').lower() != old['repository'].lower()
                or info.get('description') != marker):
            raise SyncError('workspace_hosting_identity_changed')
        rid = repo.verify_private()
        repo.branch = repo.default_branch
        repo.snapshot()  # Wait for the initial commit; manual retry keeps this same repository.
        location = hashlib.sha256(json.dumps([rid, repo.branch, ''],
            ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        with materials._engine().begin() as conn:
            conn.execute(text('UPDATE seenical_workspace SET repository_id=:rid,branch=:b,location_hash=:h,'
                "actor_json=:actor,paused=0,status='pending',error_code='' WHERE app_id=:a AND workspace_id=:w"),
                dict(rid=rid, b=repo.branch, h=location, actor=json.dumps(actor), a=str(app_id), w=old['workspace_id']))
    except SyncError as exc:
        # Keep the connection visible and retryable, even if GitHub created it before timing out.
        update(app_id, old, paused=1, status='provisioning', error_code=str(exc))
    return public_view(app_id, old['workspace_id'])


def _confirmed_username(data):
    if data.get('confirmed') is not True:
        raise SyncError('workspace_confirmation_required')
    username = data.get('github_username', '')
    if not isinstance(username, str) or not re.fullmatch(r'[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?', username):
        raise SyncError('invalid_github_username')
    return username


def invite(app_id, workspace, data):
    username = _confirmed_username(data)
    repo = managed_repository(workspace)
    result = repo.call('PUT', '/collaborators/' + username,
                       {'permission': 'push'}, accepted=(201, 204))
    view = public_view(app_id, workspace['workspace_id'])
    view['invitation'] = {'username': username,
                          'status': 'active' if result.get('http_status') == 204 else 'pending'}
    return view


def _pages(repo, path):
    for page in range(1, 101):
        rows = repo.call('GET', path + f'per_page=100&page={page}', response_type=list)
        yield from rows
        if len(rows) < 100:
            return
    raise SyncError('github_response_too_large')


def _members(repo):
    members = []
    for item in _pages(repo, '/collaborators?affiliation=direct&'):
        role = item.get('role_name')
        # Never offer changes to maintainers, owners or custom roles.
        members.append(dict(github_username=item['login'], status='active',
                            permission={'read': 'pull', 'write': 'push'}.get(role, 'other')))
    for item in _pages(repo, '/invitations?'):
        name = (item.get('invitee') or {}).get('login')
        if name:
            members.append(dict(github_username=name, status='pending', invitation_id=str(item['id']),
                                permission={'read': 'pull', 'write': 'push'}.get(item['permissions'], 'other')))
    return members


def product_members(app_id, workspace, operation, data):
    repo = managed_repository(workspace)
    members = _members(repo)
    if operation == 'status':
        return dict(public_view(app_id, workspace['workspace_id']), members=members)
    invite_id = data.get('invitation_id')
    if operation == 'revoke' and invite_id is not None:
        if (data.get('confirmed') is not True or 'github_username' in data
                or not isinstance(invite_id, str) or not re.fullmatch('[1-9][0-9]{0,19}', invite_id)
                or not any(m.get('invitation_id') == invite_id and m['permission'] != 'other' for m in members)):
            raise SyncError('invalid_invitation')
        repo.call('DELETE', '/invitations/' + invite_id, accepted=(204,))
    else:
        username = _confirmed_username(data)
        member = next((m for m in members if m['github_username'].lower() == username.lower()), None)
        if member and (member['status'] != 'active' or member['permission'] == 'other'):
            raise SyncError('github_changed')
        if operation == 'invite' and data.get('permission') in ('pull', 'push'):
            if data.get('expected_permission') != (member['permission'] if member else 'none'):
                raise SyncError('github_changed')
            repo.call('PUT', '/collaborators/' + username, {'permission': data['permission']}, accepted=(201, 204))
        elif operation == 'revoke' and member:
            repo.call('DELETE', '/collaborators/' + username, accepted=(204,))
        else:
            raise SyncError('github_changed')
    result = {'workspace_id': workspace['workspace_id'], 'members': _members(repo)}
    if operation == 'revoke' and invite_id is None:
        access = repo.call('GET', '/collaborators/' + username + '/permission', accepted=(200, 404))
        result['remaining_permission'] = access.get('permission', 'unknown')
    return result
