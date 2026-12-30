"""Server-generated, notification-only GitHub workflow; never executes repo files."""
import json
import os
import re
from urllib.parse import urlsplit

from lanying_workspace_github import SyncError, blob_sha


BASES = {'CN': 'https://butler.seenical.cn', 'GLOBAL': 'https://butler.seenical.ai'}


def workflow(workspace, region):
    identifier = workspace['workspace_id']
    if not re.fullmatch(r'[a-f0-9]{32}', identifier):
        raise SyncError('invalid_workspace_id')
    if region not in BASES:
        raise SyncError('workspace_region_required')
    base = os.getenv('SEENICAL_WORKSPACE_NOTIFY_BASE_URL', '').rstrip('/') or BASES[region]
    parsed = urlsplit(base)
    if (parsed.scheme != 'https' or not parsed.hostname or parsed.username or parsed.password
            or parsed.query or parsed.fragment or any(c.isspace() for c in base)):
        raise SyncError('workspace_notify_url_invalid')
    # A legacy fixed official host must not pin every tenant to the same region.
    if 'https://' + parsed.hostname.rstrip('.') in BASES.values():
        base = BASES[region]
    # YAML quoting alone does not disable GitHub expression interpolation.
    values = [base, workspace['branch'], workspace['directory']]
    if any('${{' in value for value in values):
        raise SyncError('workspace_workflow_expression_invalid')
    literal = lambda value: re.sub(r'([*?+!\[\]\\])', r'\\\1', value)
    root = literal(workspace['directory']) + '/' if workspace['directory'] else ''
    path = '.github/workflows/seenical-materials-' + identifier + '.yml'
    paths = [root + 'materials/**', root + 'seenical-workspace.json', path]
    url = base + '/seenical/workspaces/' + identifier + '/notify'
    content = f'''# Created by Seenical. Existing workflows are not overwritten by sync.
name: Notify Seenical materials
on:
  push:
    branches: {json.dumps([literal(workspace['branch'])])}
    paths: {json.dumps(paths)}
  workflow_dispatch:
permissions: {{}}
jobs:
  notify:
    runs-on: ubuntu-latest
    timeout-minutes: 5
    steps:
      - name: Notify
        env:
          NOTIFY_URL: {json.dumps(url)}
        run: |
          status=$(curl --fail --silent --show-error --proto '=https' \\
            --connect-timeout 10 --max-time 20 \\
            --retry 3 --retry-delay 60 --retry-max-time 240 \\
            --output /dev/null --write-out '%{{http_code}}' \\
            --request POST "$NOTIFY_URL")
          test "$status" = '202'
'''
    return path, content.encode('utf-8')


def ensure_workflow(repo, workspace, head, tree, region, warnings):
    path = '.github/workflows/seenical-materials-' + workspace['workspace_id'] + '.yml'
    existing = tree.get(path)
    if existing and (existing['type'], existing['mode']) != ('blob', '100644'):
        raise SyncError('github_regular_file_required')
    if region not in BASES:
        warnings.append('workspace_region_required')
        return head, tree
    path, content = workflow(workspace, region)
    managed = workspace.get('repository_type') == 'managed'
    if managed:
        repo.notification_workflow = (path, blob_sha(content))
    if existing:
        if existing.get('sha') == blob_sha(content) or not managed:
            return head, tree
        # Only migrate a byte-for-byte match of the other official template.
        other = 'GLOBAL' if region == 'CN' else 'CN'
        if existing.get('sha') != blob_sha(workflow(workspace, other)[1]):
            warnings.append('workspace_workflow_custom')
            return head, tree
    repo.verify_private(workspace['repository_id'])
    try:
        repo.commit(head, {path: content})
    except SyncError as exc:
        if str(exc) == 'github_access_denied':
            raise SyncError('github_workflow_write_required') from None
        raise
    return repo.snapshot()
