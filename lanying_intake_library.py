"""Opt-in knowledge intake. The embedding store owns files and their revisions."""
import hashlib
import json
import logging
import os
import secrets
import time

import lanying_redis


def apps():
    return {s.strip() for s in os.getenv('SEENICAL_INTAKE_APPS', '').split(',') if s.strip()}


def enabled(app):
    return str(app) in apps()


def library(app, uid):
    import lanying_embedding as emb
    info = emb.get_app_embedding_uuid_info(str(app), str(uid)) if enabled(app) else None
    if not info or str(info.get('app_id')) != str(app):
        raise ValueError('knowledge_unavailable')
    row = emb.get_embedding_name_info(app, info['embedding_name'])
    if not row or str(row['embedding_uuid']) != str(uid) or row.get('type', 'text') != 'text':
        raise ValueError('knowledge_unavailable')
    return info


OPTIONS = {'im_collection', 'notification_account', 'vector_enabled', 'source_change'}


def validate(app, data):
    if not enabled(app):
        raise ValueError('knowledge_intake_disabled')
    for option in ('im_collection', 'notification_account'):
        if option in data and data[option] != {'ensure_user': True}:
            raise ValueError('invalid_account_request')
    if type(data.get('vector_enabled', True)) is not bool:
        raise ValueError('invalid_vector_setting')
    if 'source_change' in data:
        change = data['source_change']
        if (not isinstance(change, dict) or change.get('op') != 'sync'
                or not change.get('source_id') or not change.get('request_id')
                or set(data) - {'app_id', 'embedding_uuid', 'embedding_name', 'source_change'}):
            raise ValueError('invalid_source_sync')


def configure(app, uid, data):
    import lanying_embedding as emb
    import lanying_im_api as im
    validate(app, data)
    info = library(app, uid)
    if 'vector_enabled' in data:
        emb.update_embedding_uuid_info(uid, 'vector_enabled', int(data['vector_enabled']))
    for option, field in [('im_collection', 'collection_im_user_id'),
                          ('notification_account', 'notification_im_user_id')]:
        if option in data and not info.get(field):
            result = im.register(app, 'kb' + secrets.token_hex(9), secrets.token_urlsafe(24))
            user = (result.get('data') or {}).get('user_id')
            if result.get('code') != 200 or not user:
                raise ValueError('knowledge_account_unavailable')
            db = lanying_redis.get_redis_stack_connection()
            db.hsetnx(emb.get_embedding_uuid_key(uid), field, str(user))
    if 'source_change' in data:
        import lanying_intake_wechat as wx
        wx.request_sync(app, uid, data['source_change'])


def describe(app, rows):
    if not enabled(app):
        return {}
    for row in rows:
        if row.get('type', 'text') != 'text':
            continue
        info = library(app, row['embedding_uuid'])
        row['vector_enabled'] = str(info.get('vector_enabled', 1)) != '0'
        if info.get('notification_im_user_id'):
            row['notification_im_user_id'] = info['notification_im_user_id']
        if info.get('collection_im_user_id'):
            row['im_collection'] = {'im_user_id': info['collection_im_user_id']}
    return {'capabilities': dict(knowledge_files=1, im_collection=1, wechat_source_sync=1,
                                 session_notifications=1)}


def accounts(app, ids, group=None):
    import lanying_im_api as im
    if not isinstance(ids, list) or not all(isinstance(i, str) and i for i in ids) or len(ids) != len(set(ids)):
        raise ValueError('invalid_knowledge_notifications')
    result = []
    for uid in ids:
        info = library(app, uid)
        user = info.get('notification_im_user_id')
        if not user or user == info.get('collection_im_user_id'):
            raise ValueError('notification_account_unavailable')
        if group and str(user) not in im.filter_group_member_ids(app, group, [int(user)]):
            im.admin_join_group_direct(app, group, [int(user)])
            if str(user) not in im.filter_group_member_ids(app, group, [int(user)]):
                raise ValueError('notification_account_not_in_group')
        result.append(dict(embedding_uuid=uid, im_user_id=user))
    return result


def grants_for(app, group, ids, previous):
    import lanying_im_api as im
    accounts_now = accounts(app, ids, group)
    floor = int(lanying_redis.get_redis_stack_connection().get('seenical:ready_seq:' + str(app)) or 0)
    grants = {}
    for account in accounts_now:
        uid, sender = account['embedding_uuid'], str(account['im_user_id'])
        old = previous.get(uid, {})
        if old and (old['group'] != group or old['sender'] != sender):
            raise ValueError('notification_account_changed')
        grants[uid] = old or dict(after=floor, group=group, sender=sender)
    removed = [int(g['sender']) for uid, g in previous.items() if uid not in grants and g['group'] == group]
    if removed:
        result = im.admin_kick_group_member(app, group, removed)
        if not result or result.get('code') != 200:
            raise ValueError('notification_removal_failed')
    return grants


def pending(app):
    return 'seenical:ready:' + str(app)


def can_replace(app, uid, doc_id, revision, expected_tags=None, tags=None):
    import lanying_embedding as emb
    if not enabled(app) or not isinstance(doc_id, str) or type(revision) is not int or revision < 1:
        return False
    try:
        library(app, uid)
    except ValueError:
        return False
    return replaceable(emb.get_doc(uid, doc_id) or {}, revision, expected_tags, tags)


def replaceable(doc, revision, expected_tags, tags):
    # Tag-only edits don't advance the file revision. Allow a retry of the same values.
    if tags and expected_tags is not None:
        current = doc.get('tags') or {}
        if isinstance(current, str):
            current = json.loads(current)
        if current != expected_tags and current != tags:
            return False
    return (doc.get('type') == 'file' and doc.get('status') in ('finish', 'error')
            and bool(doc.get('object_name')) and int(doc.get('file_revision', 0)) == revision)


def replacement_quota(pipe, app, old, size):
    import lanying_embedding as emb
    import lanying_stripe_entitlements as stripe
    key = emb.get_app_embedding_app_info_key(app)
    pipe.watch(key)
    delta = size - int(old.get('storage_file_size', 0))
    total = int(pipe.hget(key, 'storage_file_size') or 0) + delta
    limit = emb.get_app_config_int(app, 'lanying_connector.storage_limit')
    payg = emb.get_app_config_int(app, 'lanying_connector.storage_payg')
    if (stripe.paused({'stripe_billing': stripe.state(app)}) or
            (not (limit > 0 and payg == 1) and total > limit * 1024 * 1024)):
        raise ValueError('storage_limit')
    return key, delta, max(total, int(pipe.hget(key, 'storage_file_size_max') or 0))


def ready(app, uid, doc_id, filename, filename_on_disk, *, replacement=None):
    """Commit an immutable upload once. A vector rebuild is not a new upload."""
    import lanying_embedding as emb
    info = library(app, uid)
    db = lanying_redis.get_redis_stack_connection()
    key = emb.get_embedding_doc_info_key(uid, doc_id)
    digest = hashlib.sha256()
    with open(filename_on_disk, 'rb') as src:
        for chunk in iter(lambda: src.read(65536), b''):
            digest.update(chunk)
    sha = digest.hexdigest()
    with db.pipeline() as pipe:
        pipe.watch(key)
        old = lanying_redis.redis_hgetall(pipe, key)
        tags = replacement.get('tags') if replacement else None
        if replacement and not replaceable(old, replacement['revision'], replacement.get('expected_tags'), tags):
            raise ValueError('file_changed')
        if not old.get('object_name'):
            return False
        if old.get('file_sha256') == sha:
            # A label edit alone is not a new document event or a paid re-index.
            # A previous attempt may have committed Redis but failed to update pgvector.
            if tags:
                sync_tags = info.get('vector_enabled') != '0' and info.get('db_type') == 'pgvector'
                if sync_tags:
                    row_tags = emb.spreadsheet_tag_names(filename_on_disk, old.get('ext'))
                pipe.multi()
                pipe.hset(key, 'tags', json.dumps(tags, ensure_ascii=False))
                pipe.execute()
                if sync_tags:
                    emb.update_doc_block_tags_internal(app, uid, doc_id, tags, emb.get_embedding_uuid_info(uid),
                                                       revision=old['file_revision'], row_tags=row_tags)
            return False
        if replacement:
            size = os.path.getsize(filename_on_disk)
            usage, delta, peak = replacement_quota(pipe, app, old, size)
        revision = int(old.get('file_revision', 0)) + 1
        seq = db.incr('seenical:ready_seq:' + str(app))
        change = dict(app_id=str(app), embedding_uuid=str(uid), doc_id=str(doc_id),
                      filename=filename, file_revision=revision, ready_seq=seq,
                      change_type='file_added' if revision == 1 else 'file_updated',
                      notification_im_user_id=info.get('notification_im_user_id'),
                      created_at=time.time())
        pipe.multi()
        if replacement:
            pipe.hincrby(usage, 'storage_file_size', delta)
            pipe.hset(usage, 'storage_file_size_max', peak)
            pipe.hincrby(emb.get_embedding_uuid_key(uid), 'storage_file_size', delta)
            if tags:
                pipe.hset(key, 'tags', json.dumps(tags, ensure_ascii=False))
            pipe.hset(key, mapping=dict(filename=filename, object_name=replacement['object_name'],
                      file_size=size, storage_file_size=size, ext=emb.parse_file_ext(filename),
                      status='processing', reason='', update_time=int(time.time())))
        pipe.hset(key, mapping=dict(file_revision=revision, file_sha256=sha, ready_seq=seq))
        if change['notification_im_user_id']:
            pipe.hset(pending(app), str(seq), json.dumps(change))
        pipe.execute()
    emb.notify_workspace_material_change(uid)
    return True


def tick():
    for app in apps():
        from lanying_intake_wechat import flush
        from lanying_intake_loops import dispatch
        from lanying_product_raw import periodic
        for fn in (flush, dispatch, periodic):
            try:
                fn(app)
            except Exception as error:
                logging.warning('Seenical intake deferred app=%s stage=%s error=%s',
                                app, fn.__name__, type(error).__name__)
