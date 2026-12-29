"""A single opt-in managed workspace per product. Old skill grants are unchanged."""
from collections import Counter, defaultdict, deque
from datetime import datetime
import hashlib
import json
import re
import time

from sqlalchemy import text
import lanying_intake_library as intake
import lanying_workspace_sync as sync
from lanying_workspace_github import SyncError, blob_sha
from lanying_wechat_archive import BEIJING

GRANT = '{"product":true}'


def creation_key(app):
    return hashlib.sha256(('product-raw:' + str(app)).encode()).hexdigest()[:32]


def product(app):
    with sync.materials._engine().connect() as conn:
        row = conn.execute(text('SELECT * FROM seenical_workspace WHERE app_id=:a AND creation_key=:k'),
                           dict(a=str(app), k=creation_key(app))).mappings().first()
    return dict(row) if row else None


def provision(app):
    from lanying_workspace_hosting import configure, available
    if not intake.enabled(app) or not available():
        raise SyncError('workspace_hosting_unavailable')
    with sync.locked('configure:' + str(app)):
        current = product(app)
        if current and current['repository_id']:
            return current
        configure(app, {}, {'creation_key': creation_key(app)}, current)
        return product(app)


def active(row):
    return bool(row and row.get('scopes_json') == GRANT and not row['paused'] and row['repository_id'])


def activate(app, actor, data):
    if data.get('confirmed') is not True or not intake.enabled(app):
        raise SyncError('workspace_confirmation_required')
    row = provision(app)
    if not row['repository_id']:
        raise SyncError('workspace_hosting_incomplete')
    with sync.locked(row['workspace_id']):
        sync.repository(row)
        with sync.materials._engine().begin() as conn:
            conn.execute(text('UPDATE seenical_workspace SET scopes_json=:scope, actor_json=:actor, paused=0 '
                              'WHERE app_id=:a AND workspace_id=:w'),
                         sync.params(app, row, scope=GRANT, actor=json.dumps(actor)))
    sync.enqueue(app, actor, row['workspace_id'])
    return sync.public_view(app, row['workspace_id'])


def refresh(app, actor, row):
    """Materialize all confirmed session partitions; library data is shared once."""
    import lanying_agent_tools as tools
    import lanying_embedding as emb
    entries = tools.list_seenical_conversations(app, actor)
    if entries.get('result') != 'ok':
        raise SyncError('material_conversation_unavailable')
    libraries = {str(item['embedding_uuid']): item for item in emb.list_embeddings(app)
                 if item.get('type', 'text') == 'text' and item['embedding_name'] != sync.materials.INTERNAL_NAME}
    agents, sessions = {}, []
    for binding in entries['data']['list']:
        sid = binding['seenical_session_id']
        request = {'seenical_session_id': sid}
        identity = sync.exports.identity(app, actor, request)
        _, _, knowledge = sync.exports.scope(app, actor, request)
        cid = binding['chatbot_id']
        name = binding['conversation_name']
        sessions.append(dict(chatbot_id=cid, seenical_session_id=sid, name=name,
                             skill_id=identity['skill_id'], state='synced'))
        agent = agents.setdefault(cid, dict(chatbot_id=cid, name=cid, accessible_session_ids=[],
            knowledge_base_ids=sorted({str(k['embedding_uuid']) for k in knowledge} & libraries.keys())))
        if sid.startswith('primary:'):
            agent['name'] = name
        agent['accessible_session_ids'].append(sid)
    with sync.materials._engine().begin() as conn:
        conn.execute(text('UPDATE seenical_workspace_partition SET active=0 WHERE app_id=:a AND workspace_id=:w'),
                     sync.params(app, row))
        for item in sessions:
            conn.execute(text('INSERT INTO seenical_workspace_partition '
                              '(app_id,workspace_id,skill_id,seenical_session_id,knowledge_base_ids) '
                              "VALUES (:a,:w,:s,:sid,'[]') ON DUPLICATE KEY UPDATE active=1"),
                         sync.params(app, row, s=item['skill_id'], sid=item['seenical_session_id']))
    return dict(schema_version=1, workspace_id=row['workspace_id'], agents=list(agents.values()),
                sessions=sessions, knowledge_bases=[dict(embedding_uuid=uid, name=item['embedding_name'],
                state='synced', sources=[]) for uid, item in libraries.items()])


def _documents(emb, uid, ids):
    # Only fetch the fields used by the export. Don't load text, chunks or tags.
    redis = emb.lanying_redis.get_redis_stack_connection()
    fields = ('filename', 'object_name', 'file_size', 'size', 'status', 'file_revision', 'file_sha256')
    for start in range(0, len(ids), 250):
        page = ids[start:start+250]
        with redis.pipeline(transaction=False) as pipe:
            for did in page:
                pipe.hmget(emb.get_embedding_doc_info_key(uid, did), fields)
            rows = pipe.execute()
        if len(rows) != len(page):
            raise SyncError('material_file_unavailable')
        for did, values in zip(page, rows):
            yield did, {k: v.decode() for k, v in zip(fields, values) if v is not None}


def export(app, workspace, catalog, tree, changes):
    import lanying_embedding as emb
    import lanying_wechat_chatbot as wx
    sources = wx.list_wechat_chatbots(app)
    entries = {}
    large = intake.collaboration(app)
    checksums, snapshots = {}, {}
    for kb in catalog['knowledge_bases']:
        uid = kb['embedding_uuid']
        info = intake.library(app, uid)
        from lanying_intake_feeds import subscriptions
        for source in subscriptions(app, uid):
            kb['sources'].append(dict(id=source['source_id'], type=source['kind'], name=source['name'],
                state='active' if source['enabled'] else 'manual', last_archived_at=source['last_archived_at']))
        for source in sources:
            if source.get('bind_type') == 'im_user' and source['im_user_id'] == info.get('collection_im_user_id'):
                kb['sources'].append(dict(id=source['source_id'], type='wechat', name=source.get('note') or '微信',
                    state='active' if source['auto_archive'] else 'manual', last_archived_at=source.get('last_archived_at')))
        # LRANGE is inclusive. Read one complete ID snapshot, then pipeline metadata in pages.
        ids = emb.get_embedding_doc_id_list(uid, 0, -1 if large else sync.exports.MAX_DOCUMENTS)
        if large:
            snapshots[uid] = ids
            documents = _documents(emb, uid, ids)
        else:
            documents = ((did, emb.get_doc(uid, did)) for did in ids)
        for doc_id, doc in documents:
            if not large and len(entries) >= sync.exports.MAX_DOCUMENTS:
                raise SyncError('material_export_too_large')
            if large and (('knowledge_base', doc_id) in entries or not doc.get('filename')):
                raise SyncError('material_file_unavailable')
            if not doc or not doc.get('object_name'):
                raise SyncError('material_file_unavailable')
            if doc.get('status') != 'finish' and not doc.get('file_revision'):
                # A pending document isn't evidence that the prior copy was removed.
                if doc.get('status') in ('wait', 'processing'):
                    return [], True
                raise SyncError('material_file_unavailable')
            if large and doc.get('file_revision') and doc.get('file_sha256'):
                checksums[doc_id] = doc['file_sha256']
            entries['knowledge_base', doc_id] = sync.exports.item('knowledge_base', uid, doc_id, doc, kb['name'])
    states = []
    versions = {}
    size = 0
    rows = sync.mapped_files(app, entries, dict(workspace, skill_id='product'))
    if large and any(not r.get('removed') and ('knowledge_base', r['doc_id']) not in entries for r in rows):
        # Never infer removal from a partial library listing or a moving document list.
        names = emb.list_embedding_names(app)
        current = [emb.get_embedding_name_info(app, name) for name in names]
        if (any(not kb for kb in current) or
                {str(kb['embedding_uuid']) for kb in current if kb.get('type', 'text') == 'text'
                 and kb['embedding_name'] != sync.materials.INTERNAL_NAME} != set(snapshots) or
                any(emb.get_embedding_doc_id_list(uid, 0, -1) != ids for uid, ids in snapshots.items())):
            raise SyncError('material_file_unavailable')
    paths = {'materials/' + r['path'] for r in rows}
    if any(p.startswith('materials/knowledge-bases/') and v['type'] != 'tree' and p not in paths
           for p, v in tree.items()):
        raise SyncError('readonly_changed')
    for row in rows:
        path = 'materials/' + row['path']
        remote = tree.get(path)
        if remote and remote.get('mode') != '100644':
            raise SyncError('github_regular_file_required')
        entry = entries.get(('knowledge_base', row['doc_id']))
        sha = content = None
        fingerprint = ''
        if entry:
            checksum = checksums.get(row['doc_id'])
            info = None if checksum else sync.source(entry)
            fingerprint = checksum or info['fingerprint']
            if row['source_fingerprint'] == fingerprint and row['server_sha']:
                sha = row['server_sha']
            else:
                info = info or sync.source(entry)
                size += info['size']
                if size > sync.MAX_CYCLE_BYTES and states:
                    return states, True
                content = sync.read_source(info)
                if checksum and hashlib.sha256(content).hexdigest() != checksum:
                    raise SyncError('material_file_unavailable')
                sha = blob_sha(content)
            versions[path] = sha
        remote_sha = remote['sha'] if remote else None
        decision = sync.decision(row['base_sha'] or None, sha, remote_sha, read_only=True)
        if decision == 'upload':
            if content is None:
                content = sync.read_source(info or sync.source(entry))
                if blob_sha(content) != sha:
                    raise SyncError('material_file_unavailable')
            changes[path] = content
        elif decision == 'delete_remote':
            changes[path] = None
        elif decision != 'synced':
            raise SyncError('readonly_changed')
        if (row['base_sha'], row['source_fingerprint'], row['status']) != (sha or '', fingerprint, 'synced'):
            states.append((row, sha or '', fingerprint))
        if len(changes) >= sync.MAX_CYCLE_FILES:
            return states, True
    catalog['revision'] = blob_sha(sync._json([catalog, versions]).encode())
    path = 'materials/catalog.json'
    data = sync._json(catalog).encode()
    if tree.get(path, {}).get('sha') != blob_sha(data):
        changes[path] = data
    return states, False


def append_titles(app, plan, run_key, titles, result):
    """Approve once. The normal workspace sync mirrors this edit just like Console edits."""
    import lanying_grow_ai as grow
    import lanying_redis
    db = lanying_redis.get_redis_connection()
    key = grow.get_task_key(app, plan['task_id'])
    with db.pipeline() as pipe:
        pipe.watch(key, run_key)
        if (pipe.hexists(run_key, 'decision') or not pipe.exists(key)
                or int(pipe.hget(key, 'revision') or 0) != plan['revision']):
            raise SyncError('reload_task')
        result.update(added_count=len(titles), skipped_count=len(result.get('selected_indexes', [])) - len(titles),
                      revision=plan['revision'] + int(bool(titles)))
        pipe.multi()
        if titles:
            previous = plan['keywords']
            value = previous + ('\n' if previous and not previous.endswith('\n') else '') + '\n'.join(titles)
            pipe.hset(key, mapping={'keywords': value, 'revision': result['revision'], 'update_time': int(time.time())})
        pipe.hset(run_key, 'decision', json.dumps(result))
        pipe.execute()
    if titles and plan.get('git_pool'):
        from lanying_workspace_events import materials_changed
        materials_changed(app)


def periodic(app):
    # Butler re-checks the original administrator grant before every background sync.
    row = product(app)
    if active(row) and row['requested_generation'] == row['completed_generation']:
        with sync.materials._engine().begin() as conn:
            conn.execute(text('UPDATE seenical_workspace SET requested_generation=requested_generation+1 '
                              'WHERE app_id=:a AND workspace_id=:w AND paused=0 AND '
                              '(last_synced_at IS NULL OR last_synced_at < DATE_SUB(CURRENT_TIMESTAMP,INTERVAL 30 MINUTE)) '
                              'AND requested_generation=completed_generation'), sync.params(app, row))



def pool_files(tree, tid):
    if not str(tid).isdigit():
        raise SyncError('invalid_title_pool')
    pattern = re.compile(r'titles/%s/\d{4}-\d{2}-\d{2}\.txt' % tid)
    return {p: tree[p]['sha'] for p in sorted(tree) if pattern.fullmatch(p)}


def _title_update(groups, keywords, today):
    """Keep the first available original date for each occurrence of a title."""
    if any(p > today for p in groups):
        raise SyncError('invalid_title_date')
    dates = defaultdict(deque)
    for path, lines in groups.items():
        for title in lines:
            dates[title].append(path)
    buckets = {path: [] for path in groups or [today]}
    for title in keywords:
        path = dates[title].popleft() if dates[title] else today
        buckets.setdefault(path, []).append(title)
    custom_order = keywords != [title for lines in buckets.values() for title in lines]
    changes = {p: ''.join(t + '\n' for t in lines).encode()
               for p, lines in buckets.items() if lines != groups.get(p)}
    return changes, custom_order


def reconcile_pool(app, plan, repo, head, tree):
    """Compare the last synchronized keywords and Git blob IDs, never a model output."""
    import lanying_grow_ai as grow
    import lanying_redis
    tid = plan['task_id']
    keywords = grow.parse_keywords(plan.get('keywords', ''))
    if not keywords and plan.get('file_list') and not plan.get('git_pool'):
        return head
    files = pool_files(tree, tid)
    digest = blob_sha(sync._json(keywords).encode())
    base = json.loads(plan.get('git_pool', '{}'))
    before = base.get('files', {})
    if before == files and base.get('digest') == digest:
        return head

    def read(entry):
        return grow.parse_keywords(repo.read(entry).decode('utf-8-sig'))

    groups = {p: read(tree[p]) for p in files}
    remote = [line for lines in groups.values() for line in lines]
    fields = {}
    custom_order = False
    if keywords != remote or (not files and not base):
        if before != files and digest == base.get('digest'):
            if not files:
                raise SyncError('title_pool_conflict')
            if base.get('custom_order'):
                # A cross-day Console order cannot be encoded by sorted date files.
                remaining = Counter(remote)
                ordered = []
                for title in keywords + remote:
                    if remaining[title]:
                        ordered.append(title)
                        remaining[title] -= 1
                custom_order = ordered != remote
                remote = ordered
            fields.update(keywords='\n'.join(remote), revision=plan['revision'] + 1, update_time=int(time.time()))
            if plan['title_reuse'] == 'off':
                language = grow.resolve_article_language(plan)
                fields[grow.article_cursor_field(language, plan['article_language_scoped'])] = 0
            digest = blob_sha(sync._json(remote).encode())
        else:
            today = 'titles/{}/{}.txt'.format(tid, datetime.now(BEIJING).date())
            if before != files:
                # A commit may have succeeded before the response was lost. Replay
                # the same projection from old blobs, without another Git write.
                if (not base or before.keys() - files.keys() or Counter(remote) != Counter(keywords)
                        or max(files) > today):
                    raise SyncError('title_pool_conflict')
                groups = {p: groups[p] if files[p] == sha else read(dict(type='blob', mode='100644', sha=sha))
                          for p, sha in before.items()}
                today = max(files)
            changes, custom_order = _title_update(groups, keywords, today)
            expected = {**before, **{p: blob_sha(content) for p, content in changes.items()}}
            if before != files:
                if expected != files:
                    raise SyncError('title_pool_conflict')
            elif changes:
                head = repo.commit(head, changes)
                files = expected
    fields['git_pool'] = sync._json(dict(files=files, digest=digest, custom_order=custom_order))
    db = lanying_redis.get_redis_connection()
    key = grow.get_task_key(app, tid)
    with db.pipeline() as pipe:
        pipe.watch(key)
        if (not pipe.exists(key) or int(pipe.hget(key, 'revision') or 0) != plan['revision']
                or lanying_redis.redis_hget(pipe, key, 'git_pool') != plan.get('git_pool')):
            raise SyncError('reload_task')
        pipe.multi()
        pipe.hset(key, mapping=fields)
        pipe.execute()
    return head


def sync_pools(app, repo):
    import lanying_grow_ai as grow
    head, tree = repo.snapshot()
    for tid in grow.get_task_id_list(app):
        plan = grow.get_task(app, tid)
        if plan and plan.get('schedule_template') == 'seenical' and plan.get('task_kind') != 'agent_task':
            head = reconcile_pool(app, plan, repo, head, tree)


def current_pool(app, plan, editing=False, *, running=False):
    """Only enrolled writing plans use Git for title edits and before runs."""
    if not plan.get('git_pool') or not intake.enabled(app):
        return True
    try:
        row = product(app)
        if not active(row):
            return False
        with sync.locked(row['workspace_id']):
            repo = sync.repository(row)
            reconcile_pool(app, plan, repo, *repo.snapshot())
            if editing:
                import lanying_grow_ai as grow
                latest = grow.get_task(app, plan['task_id'])
                return bool(latest and latest['revision'] == plan['revision'])
        return True
    except Exception as error:
        import logging
        logging.warning('Title synchronization failed app=%s task=%s error=%s',
                        app, plan['task_id'], type(error).__name__)
        if running and str(error) in ('workspace_busy', 'github_unavailable', 'github_changed', 'reload_task'):
            return None
        return False
