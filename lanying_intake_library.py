"""Opt-in knowledge intake. The embedding store owns files and their revisions."""
import hashlib
import json
import logging
import os
import secrets
import time

import lanying_redis
import lanying_background_usage as monitor


PRODUCTS = 'seenical:intake:products'


def track(app):
    """Index products with background work. Membership never grants access."""
    lanying_redis.get_redis_stack_connection().sadd(PRODUCTS, str(app))


def library(app, uid):
    import lanying_embedding as emb
    info = emb.get_app_embedding_uuid_info(str(app), str(uid))
    if not info or str(info.get('app_id')) != str(app):
        raise ValueError('knowledge_unavailable')
    row = emb.get_embedding_name_info(app, info['embedding_name'])
    if not row or str(row['embedding_uuid']) != str(uid) or row.get('type', 'text') != 'text':
        raise ValueError('knowledge_unavailable')
    return info


OPTIONS = {'im_collection', 'notification_account', 'vector_enabled', 'source_change'}


def validate(app, data):
    if not app:
        raise ValueError('knowledge_unavailable')
    for option in ('im_collection', 'notification_account'):
        if option == 'im_collection' and isinstance(data.get(option), dict) and 'enabled' in data[option]:
            if (set(data[option]) != {'enabled'}
                    or type(data[option]['enabled']) is not bool
                    or set(data) - {'app_id', 'embedding_uuid', 'embedding_name', option}):
                raise ValueError('invalid_collection_setting')
            continue
        if option in data and data[option] != {'ensure_user': True}:
            raise ValueError('invalid_account_request')
    if type(data.get('vector_enabled', True)) is not bool:
        raise ValueError('invalid_vector_setting')
    if 'source_change' in data:
        change = data['source_change']
        if (not isinstance(change, dict) or change.get('op') not in ('create', 'update', 'remove', 'sync')
                or (change['op'] != 'create' and not change.get('source_id'))
                or (change['op'] in ('create', 'sync') and not change.get('request_id'))
                or set(data) - {'app_id', 'embedding_uuid', 'embedding_name', 'source_change'}):
            raise ValueError('invalid_source_sync')


def ensure_account(app, uid, field, *, timeout=None):
    import lanying_embedding as emb
    import lanying_im_api as im
    from lanying_workspace_sync import locked
    with locked(f'intake-account:{app}:{uid}'):
        info = library(app, uid)
        if info.get(field):
            return
        db = lanying_redis.get_redis_stack_connection()
        key = emb.get_embedding_uuid_key(uid)
        intent = field + '_registration'
        # Keep the same private, random name across a lost IM response. No password is stored.
        name = info.get(intent)
        user = None
        if name:
            user = im.registered_user(app, name)
        else:
            name = 'kb' + secrets.token_hex(12)
            db.hset(key, intent, name)
        if not user:
            result = im.register(app, name, secrets.token_urlsafe(24), timeout=timeout)
            if result.get('code') == 200:
                user = (result.get('data') or {}).get('user_id')
        if not str(user).isdigit() or int(user) <= 0:
            raise ValueError('knowledge_account_unavailable')
        owner = f'{uid}:{field}'
        registry = 'seenical:im-owners:' + str(app)
        if not db.hsetnx(registry, str(user), owner) and db.hget(registry, str(user)) != owner.encode():
            raise ValueError('knowledge_account_conflict')
        if field == 'notification_im_user_id':
            if (im.set_auth_mode(app, int(user), 3, timeout=timeout).get('code') != 200 or
                    im.set_user_stranger_chat(app, int(user), 2, timeout=timeout).get('code') != 200):
                raise ValueError('notification_privacy_failed')
        with db.pipeline() as pipe:
            pipe.watch(key)
            if pipe.hget(key, intent) != name.encode():
                raise ValueError('knowledge_unavailable')
            pipe.multi()
            pipe.hset(key, field, str(user))
            pipe.hdel(key, intent)
            pipe.execute()


def collecting(info):
    return str(info.get('collection_enabled', 1)) != '0'


def configure(app, uid, data, *, creating=False):
    import lanying_embedding as emb
    validate(app, data)
    info = library(app, uid)
    if 'enabled' in data.get('im_collection', {}):
        if not info.get('collection_im_user_id'):
            raise ValueError('unknown_collection_account')
        emb.update_embedding_uuid_info(uid, 'collection_enabled', int(data['im_collection']['enabled']))
        return
    if 'vector_enabled' in data:
        emb.update_embedding_uuid_info(uid, 'vector_enabled', int(data['vector_enabled']))
    for option, field in [('im_collection', 'collection_im_user_id'),
                          ('notification_account', 'notification_im_user_id')]:
        if option in data and not info.get(field):
            # Bound the sequential IM requests made before returning an already created library.
            ensure_account(app, uid, field, timeout=(1, 3) if creating else None)
    if 'source_change' in data:
        import lanying_intake_wechat as wx
        change = data['source_change']
        if change['op'] == 'sync' and str(change['source_id']).startswith('wx-'):
            if not collecting(info):
                raise ValueError('collection_paused')
            wx.request_sync(app, uid, change)
        else:
            import lanying_intake_feeds as feeds
            feeds.configure(app, uid, change)


def describe(app, rows):
    capabilities = dict(knowledge_files=1, im_collection=1, collection_control=1, wechat_source_sync=1,
                        session_notifications=1, rss_source=1, github_source=1, website_source=1)
    inboxes = None
    for row in rows:
        if row.get('type', 'text') != 'text':
            continue
        info = library(app, row['embedding_uuid'])
        from lanying_intake_feeds import subscriptions
        row['subscriptions'] = subscriptions(app, row['embedding_uuid'])
        row['vector_enabled'] = str(info.get('vector_enabled', 1)) != '0'
        if info.get('notification_im_user_id'):
            row['notification_im_user_id'] = info['notification_im_user_id']
        if info.get('collection_im_user_id'):
            row['im_collection'] = {'im_user_id': info['collection_im_user_id']}
            if inboxes is None:
                import lanying_wechat_chatbot as wx
                inboxes = {}
                for source in wx.list_wechat_chatbots(app):
                    if source.get('bind_type') == 'im_user' and source.get('im_user_id'):
                        inboxes.setdefault(source['im_user_id'], []).append(source)
            from lanying_intake_feeds import key
            uid = info['collection_im_user_id']
            enabled_now = collecting(info)
            row['im_collection']['enabled'] = enabled_now
            feeds = [s for s in row['subscriptions'] if s['kind'] != 'website']
            chats = inboxes.get(uid, [])
            prefix = key(app, row['embedding_uuid'])
            stack = lanying_redis.get_redis_stack_connection()
            if (uid != info.get('notification_im_user_id')
                    and stack.hget('seenical:im-owners:' + str(app), uid) ==
                        (str(row['embedding_uuid']) + ':collection_im_user_id').encode()):
                row['im_collection']['web_login'] = True
            db = lanying_redis.get_redis_connection()
            pending = sum(stack.hlen(prefix + ':' + s['source_id'] + ':pending') for s in feeds)
            pending += sum(db.hlen('seenical:inbox:' + s['source_id']) for s in chats)
            sources = feeds + chats
            latest = max(sources, key=lambda s: s.get('last_archived_at') or 0, default={})
            row['collection_status'] = dict(state='active' if enabled_now else 'paused', pending_count=pending,
                last_received_at=max((s.get('last_received_at') or 0 for s in sources), default=0) or None,
                last_archived_at=latest.get('last_archived_at'), last_batch_id=latest.get('last_batch_id'))
    return {'capabilities': capabilities}


def grants_for(app, group, ids, previous):
    import lanying_im_api as im
    if not isinstance(ids, list) or not all(isinstance(i, str) and i for i in ids) or len(ids) != len(set(ids)):
        raise ValueError('invalid_knowledge_notifications')
    # Revocation must not depend on unrelated IM accounts still being in the group.
    # Preserve their original join times so a later rejoin cannot restore access.
    grants = {uid: previous[uid] for uid in ids if uid in previous}
    if len(grants) == len(ids):
        return grants
    for uid in ids:
        if uid in grants:
            continue
        info = library(app, uid)
        sender = info.get('notification_im_user_id')
        if not sender or sender == info.get('collection_im_user_id'):
            raise ValueError('notification_account_unavailable')
        joined = im.group_member_join_time(app, group, sender)
        if not joined:
            im.admin_join_group_direct(app, group, [int(sender)])
            joined = im.group_member_join_time(app, group, sender)
            if not joined:
                raise ValueError('notification_account_not_in_group')
        grants[uid] = dict(group=group, sender=sender, joined=joined)
    floor = int(lanying_redis.get_redis_stack_connection().get('seenical:ready_seq:' + str(app)) or 0)
    for uid in grants.keys() - previous.keys():
        grants[uid]['after'] = floor
    return grants


def leave(app, group, sender):
    import lanying_im_api as im
    result = im.admin_kick_group_member(app, group, [int(sender)])
    if not result or result.get('code') != 200:
        raise ValueError('notification_removal_failed')


def cleanup_accounts(app):
    """Authorization is already gone. Retry IM cleanup only, never re-enable a grant."""
    from lanying_seenical_configuration import locked_configuration
    from lanying_intake_loops import session_config
    import lanying_agent_tools_storage as storage
    import lanying_im_api as im
    db = lanying_redis.get_redis_stack_connection()
    key = 'seenical:leave:' + str(app)
    for entry in db.smembers(key):
        sid, actor, group, sender = json.loads(entry)
        try:
            with storage.get_engine().begin() as conn:
                # A later subscription to the same account must win over a deferred removal.
                params = dict(app_id=str(app), bound_im_user_id=actor, seenical_session_id=sid)
                row = locked_configuration(conn, params)
                grants = json.loads(row['configuration']).get('_grants', {}) if row else {}
                if not any(g['group'] == group and g['sender'] == sender for g in grants.values()):
                    leave(app, group, sender)
                db.srem(key, entry)
        except Exception as exc:
            logging.warning('Notification leave pending app=%s group=%s error=%s', app, group, type(exc).__name__)
    key = 'seenical:disable:' + str(app)
    for entry in db.smembers(key):
        uid, sender = json.loads(entry)
        try:
            for session in storage.list_seenical_conversation_bindings(app):
                grant = session_config(session).get('_grants', {}).get(uid)
                if grant and grant['sender'] == sender:
                    group = grant['group']
                    if sender in im.filter_group_member_ids(app, group, [int(sender)]):
                        leave(app, group, sender)
            im.disable_notification_user(app, sender)
            db.srem(key, entry)
        except Exception as exc:
            logging.warning('Notification disable pending app=%s library=%s error=%s', app, uid, type(exc).__name__)


def revoke(app, sid, actor, previous, grants):
    removed = [json.dumps([sid, actor, g['group'], g['sender']]) for uid, g in previous.items() if uid not in grants]
    if removed:
        with lanying_redis.get_redis_stack_connection().pipeline() as pipe:
            pipe.sadd(PRODUCTS, str(app))
            pipe.sadd('seenical:leave:' + str(app), *removed)
            pipe.execute()
        cleanup_accounts(app)


def pending(app):
    return 'seenical:ready:' + str(app)


def can_replace(app, uid, doc_id, revision, expected_tags=None, tags=None):
    import lanying_embedding as emb
    if not isinstance(doc_id, str) or type(revision) is not int or revision < 1:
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
                      usage_source=monitor.channel(old),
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
        if old.get('source_kind') == 'website' and (not replacement or replacement.get('website_sync')):
            pipe.hset(key, 'website_sha256', sha)
        pipe.hset(key, mapping=dict(file_revision=revision, file_sha256=sha, ready_seq=seq))
        if change['notification_im_user_id']:
            pipe.sadd(PRODUCTS, str(app))
            pipe.hset(pending(app), str(seq), json.dumps(change))
        pipe.execute()
    emb.notify_workspace_material_change(uid)
    return True


def tick():
    from lanying_intake_wechat import flush
    from lanying_intake_loops import dispatch
    from lanying_product_raw import periodic
    from lanying_intake_feeds import schedule
    db = lanying_redis.get_redis_stack_connection()
    for product in db.smembers(PRODUCTS):
        app = product.decode()
        completed = True
        for fn in (cleanup_accounts, flush, dispatch, periodic, schedule):
            try:
                fn(app)
            except Exception as error:
                completed = False
                logging.warning('Seenical intake deferred app=%s stage=%s error=%s',
                                app, fn.__name__, type(error).__name__)
        monitor.outcome(app, 'intake', 'tick', completed)
