"""Forward verified WeChat inbox messages. Only library bindings feed the archive."""
import io
import secrets
import json
import logging
import time
import uuid
from collections import defaultdict
from redis.exceptions import WatchError

import lanying_config
import lanying_embedding as emb
import lanying_intake_library as intake
import lanying_redis
import lanying_background_usage as monitor
import lanying_wechat_archive as archive
import lanying_wechat_chatbot as wx


def valid(app, row):
    return (row.get('bind_type') == 'im_user'
            and row.get('deduct_failed', 'no') == 'no'
            and row.get('soft_status') == 'enabled' and row.get('status') == 'online')


def settings(app, data, old=None):
    uid = str(data.get('im_user_id') or (old or {}).get('im_user_id', ''))
    period = data.get('merge_period', (old or {}).get('merge_period', 'day'))
    auto = data.get('auto_archive', (old or {}).get('auto_archive') == '1')
    if (not uid.isdigit() or type(auto) is not bool
            or period not in ('hour', 'day', 'month') or data.get('bind_type', 'im_user') != 'im_user'
            or (old and (old['bind_type'] != 'im_user' or uid != old['im_user_id']))):
        raise ValueError('invalid_collection_binding')
    if old and ('ensure_user' in data or data.get('router_sub_user_ids')):
        raise ValueError('invalid_collection_binding')
    if old and not old.get('embedding_uuid'):
        if any(k in data for k in ('merge_period', 'auto_archive', 'archive_chats')):
            raise ValueError('not_a_library_binding')
        return dict(im_user_id=uid)
    if 'archive_chats' in data:
        if not old or data.get('w_id') or 'expected_archive_chats' not in data or (
                data['expected_archive_chats'] != json.loads(old.get('archive_chats', '"all"'))):
            raise ValueError('invalid_chat_scope')
        chats = data['archive_chats']
        if chats != 'all' and (not isinstance(chats, list) or not chats
                or not all(isinstance(c, str) for c in chats)
                or not set(chats) <= set(conversations(app, old))):
            raise ValueError('invalid_chat_scope')
    elif not old and 'ensure_user' in data:
        raise ValueError('invalid_collection_binding')
    for item in emb.list_embeddings(app):
        if item.get('type', 'text') != 'text':
            continue
        key = item['embedding_uuid']
        if intake.library(app, key).get('collection_im_user_id') == uid:
            update = dict(im_user_id=uid)
            if not old:
                update['embedding_uuid'] = key
            if not old or 'auto_archive' in data:
                update['auto_archive'] = int(auto)
            if not old or ('merge_period' in data and old['merge_period'] != period):
                update.update(merge_period=period, period_since=int(time.time()))
            if 'archive_chats' in data:
                update['archive_chats'] = json.dumps(chats)
            return update
    raise ValueError('unknown_collection_account')


def create(app, data, msg_types, mode, note):
    from lanying_workspace_sync import locked
    import lanying_im_api as im
    wid = data['w_id']
    if data.get('router_sub_user_ids'):
        raise ValueError('invalid_collection_binding')
    # Only the winning create returns success to Butler, which charges on success.
    with locked('wechat-im:' + app):
        login = wx.get_wid_info(app, wid) or {}
        wc = json.loads(login.get('result', '{}')).get('wcId')
        if (not wc or login.get('status') != 'wait' or login.get('wechat_chatbot_id') != ''
                or any(s.get('wc_id') == wc for s in wx.list_wechat_chatbots(app))):
            raise ValueError('invalid_or_duplicate_wechat')
        if data.get('ensure_user') is True:
            if any(k in data for k in ('im_user_id', 'auto_archive', 'merge_period', 'archive_chats')):
                raise ValueError('invalid_collection_binding')
            db = lanying_redis.get_redis_connection()
            key = 'seenical:wechat-user:' + archive.source_id(app, wc)
            name = 'wx' + secrets.token_hex(12)
            first = db.set(key, name, nx=True)
            if not first:
                name = db.get(key).decode()
            uid = None if first else im.registered_user(app, name)
            if not uid:
                registered = im.register(app, name, secrets.token_urlsafe(24))
                uid = (registered.get('data') or {}).get('user_id') if registered.get('code') == 200 else None
            if not str(uid).isdigit() or int(uid) < 1:
                raise ValueError('wechat_registration_failed')
            options = dict(im_user_id=str(uid))
        else:
            options = settings(app, data)
        intake.track(app)
        return wx.create_wechat_chatbot(app, wid, 'im_user', options['im_user_id'], msg_types,
                                        mode, note, [], collection=options)


def conversations(app, row):
    db = lanying_redis.get_redis_connection()
    key = 'seenical:inbox:' + archive.source_id(app, row['wechat_chatbot_id'])
    return lanying_redis.redis_hgetall(db, key + ':chats')


def forward(app, row, msg):
    import lanying_im_api as im
    from services.wechat_service import get_or_register_user
    from lanying_workspace_sync import locked
    sender = get_or_register_user(app, msg['source_id'] + '-' + msg['author'])
    if not sender:
        raise im.IntakeRejected('wechat_sender_unavailable')
    receiver = int(row['im_user_id'])
    group = msg['conversation'].startswith('group-')
    target = receiver
    if group:
        # Existing chatbot group mappings may contain other recipients.
        key = 'seenical:wx-group:' + msg['conversation']
        db = lanying_redis.get_redis_connection()
        target = db.get(key)
        if not target:
            with locked(key, wait_seconds=5):
                target = db.get(key)
                if not target:
                    name = 'WeChat ' + msg['conversation'][-8:]
                    created = im.create_group(app, receiver, name, user_list=[int(sender)])
                    target = (created.get('data') or {}).get('group_id')
                    if not target:
                        raise im.IntakeRejected('wechat_group_unavailable')
                    db.set(key, target)
        target = int(target)
        members = im.filter_group_member_ids(app, target, [int(sender), receiver])
        if str(receiver) not in members:
            raise im.IntakeRejected('wechat_recipient_unavailable')
        if str(sender) not in members:
            if im.admin_join_group_direct(app, target, [int(sender)]).get('code') != 200:
                raise im.IntakeRejected('wechat_sender_unavailable')
    config = lanying_config.get_lanying_connector(app)
    uid = row.get('embedding_uuid')
    if uid and intake.library(app, uid).get('collection_im_user_id') != row['im_user_id']:
        raise im.IntakeRejected('binding_changed')
    # Recheck the binding after all remote lookups, immediately before sending.
    latest = wx.get_wechat_chatbot(app, row['wechat_chatbot_id']) or {}
    if (not valid(app, latest) or any(latest.get(k) != row.get(k)
            for k in ('w_id', 'im_user_id', 'embedding_uuid', 'archive_chats'))):
        raise im.IntakeRejected('binding_changed')
    extra = {'ext': {'ai': {'channel': 'wechat'}, 'source_id': msg['source_id'], 'ref': msg['ref']}}
    return im.send_intake_message(config, app, int(sender), target,
                                  2 if group else 1, 0, msg['content'], extra)


def receive(wc_id, data, parsed, submit=None):
    if not data.get('wId'):
        return False
    link = wx.get_global_wid_info(data['wId']) or {}
    app, bid = link.get('app_id'), link.get('wechat_chatbot_id')
    if not bid:
        return False
    row = wx.get_wechat_chatbot(app, bid) or {}
    if row.get('bind_type') != 'im_user':
        return False
    if (not valid(app, row) or row['w_id'] != data['wId'] or row['wc_id'] != wc_id
            or data.get('self') or parsed.get('type') not in ('CHAT', 'GROUPCHAT')):
        return True
    uid = row.get('embedding_uuid')
    info = intake.library(app, uid) if uid else {}
    if uid and info.get('collection_im_user_id') != row['im_user_id']:
        return True
    unsupported = parsed.get('content_type') != 'TEXT'
    msg = archive.receipt(app, bid, data, dict(parsed, content_type='TEXT', content='-') if unsupported else parsed,
                          int(time.time()), row.get('merge_period', 'day'), int(row.get('period_since', 0)))
    if not msg:
        return True
    db = lanying_redis.get_redis_connection()
    inbox = 'seenical:inbox:' + msg['source_id']
    chat, ref = msg['conversation'], msg['ref']
    key = wx.get_chatbot_key(app, bid)
    if not intake.collecting(info):
        msg['skip_archive'] = True
    pending = json.dumps(dict(message=msg, receiver=row['im_user_id'], library=uid, queued_at=int(time.time())))

    def stage(pipe):
        if pipe.hexists(inbox + ':sending', ref):
            return False
        if lanying_redis.redis_hget(pipe, key, 'im_user_id') != row['im_user_id']:
            return False
        selection = json.loads(pipe.hget(key, 'archive_chats') or '"all"')
        ignored = selection != 'all' and chat not in selection
        seen = pipe.hexists(inbox + ':done', ref) or pipe.hexists(inbox, ref)
        pipe.multi()
        if uid:
            label = data.get('groupName') if chat.startswith('group-') else data.get('nickName')
            pipe.hset(inbox + ':chats', chat, str(label or '')[:80])
        if seen:
            return False
        if ignored or unsupported:
            if uid:
                pipe.hset(inbox + ':done', ref, 'excluded' if ignored else 'unsupported')
                if not ignored:
                    pipe.hincrby(key, 'unsupported_count', 1)
            return False
        pipe.hset(inbox + ':sending', ref, pending)
        return True

    # Only Redis changes are retried on a concurrent unbind or duplicate callback.
    if not db.transaction(stage, key, inbox + ':sending', inbox + ':done', inbox, value_from_callable=True):
        return True
    if submit:
        try:
            submit(deliver_receipt, app, row, msg)
        except Exception as error:
            report_receipt(app, bid, inbox, ref, type(error).__name__)
    else:
        deliver_receipt(app, row, msg)
    return True


def report_receipt(app, bid, inbox, ref, reason):
    db = lanying_redis.get_redis_connection()
    key = wx.get_chatbot_key(app, bid)
    sending = inbox + ':sending'

    def mark(pipe):
        pending = json.loads(pipe.hget(sending, ref) or 'null')
        if not pending or pending.get('reported') or not pipe.exists(key):
            return False
        pending['reported'] = True
        pipe.multi()
        pipe.hset(sending, ref, json.dumps(pending))
        pipe.hset(key, 'inbox_issue', '1')
        return True

    if db.transaction(mark, key, sending, value_from_callable=True):
        logging.warning('WeChat IM delivery unresolved app=%s binding=%s ref=%s error=%s',
                        app, bid, ref, reason)


def deliver_receipt(app, row, msg, verified_mid=None):
    db = lanying_redis.get_redis_connection()
    inbox = 'seenical:inbox:' + msg['source_id']
    bid, ref = row['wechat_chatbot_id'], msg['ref']
    key = wx.get_chatbot_key(app, bid)
    sending = inbox + ':sending'
    selection = json.loads(row.get('archive_chats', '"all"'))
    excluded = selection != 'all' and msg['conversation'] not in selection
    if not excluded:
        try:
            msg['im_message_id'] = str(verified_mid) if verified_mid else forward(app, row, msg)
        except Exception as error:
            report_receipt(app, bid, inbox, ref, type(error).__name__)
            if verified_mid is not None:
                # A manual resend also needs a fresh IM check before another attempt.
                raise ValueError('receipt_unconfirmed') from None
            return

    def finish(pipe):
        if not pipe.hexists(sending, ref) or not pipe.exists(key):
            return
        last = pipe.hlen(sending) == 1
        current = json.loads(pipe.hget(key, 'archive_chats') or '"all"')
        pipe.multi()
        if excluded or (current != 'all' and msg['conversation'] not in current):
            pipe.hset(inbox + ':done', ref, 'excluded')
        elif row.get('embedding_uuid') and not msg.get('skip_archive'):
            pipe.hsetnx(inbox, ref, json.dumps(msg))
        else:
            pipe.hset(inbox + ':done', ref, 1)
        if not excluded and row.get('embedding_uuid'):
            pipe.hset(key, 'last_received_at', int(time.time()))
        pipe.hdel(sending, ref)
        if last:
            pipe.hdel(key, 'inbox_issue')

    db.transaction(finish, key, sending)


def reconcile_receipt(app, bid, ref, *, verified_mid):
    """Operator only, after the initial worker has stopped. Zero means verified absent."""
    from lanying_workspace_sync import locked
    if type(verified_mid) is not int or verified_mid < 0:
        raise ValueError('invalid_receipt')
    source = archive.source_id(app, bid)
    inbox = 'seenical:inbox:' + source
    with locked(source + ':' + ref):
        db = lanying_redis.get_redis_connection()
        pending = json.loads(db.hget(inbox + ':sending', ref) or 'null')
        if not pending:
            return
        row = wx.get_wechat_chatbot(app, bid) or {}
        uid = row.get('embedding_uuid')
        if (not valid(app, row) or pending['receiver'] != row['im_user_id'] or pending['library'] != uid
                or (uid and intake.library(app, uid).get('collection_im_user_id') != row['im_user_id'])):
            raise ValueError('binding_changed')
        msg = pending['message']
        deliver_receipt(app, row, msg, verified_mid)


def request_sync(app, uid, change):
    for row in wx.list_wechat_chatbots(app):
        if row.get('source_id') == change['source_id']:
            bid = row['wechat_chatbot_id']
            key = wx.get_chatbot_key(app, bid)
            db = lanying_redis.get_redis_connection()
            with db.pipeline() as pipe:
                pipe.watch(key)
                stored = wx.get_wechat_chatbot(app, bid)
                if not stored or not valid(app, stored) or stored.get('embedding_uuid') != uid:
                    break
                intake.track(app)
                pipe.multi()
                pipe.hset(key, mapping={'sync_status': 'pending', 'sync_request': change['request_id']})
                try:
                    pipe.execute()
                except WatchError:
                    raise ValueError('wechat_binding_changed') from None
                return
    raise ValueError('wechat_source_unavailable')


def store(app, uid, name, raw, row, request, *, summary=None, generate_links=False):
    inline = summary is not None
    from lanying_file_storage import put_object
    from lanying_tasks import process_embedding_file
    info = intake.library(app, uid)
    db = lanying_redis.get_redis_stack_connection()
    batch = 'seenical:archive:' + uid + ':' + name
    doc = lanying_redis.redis_hget(db, batch, 'doc')
    if not doc:
        doc = emb.generate_doc_id(uid)
        db.hset(batch, 'doc', doc)
    obj = f'{app}/{uid}/{doc}.md'
    stored = db.hexists(batch, 'stored')
    if not stored:
        if put_object(obj, io.BytesIO(raw), len(raw))['result'] != 'ok':
            raise ValueError('archive_storage_failed')
        if not summary:
            summary = dict(source_id=row['source_id'], merge_period=row['period'], channel='wechat',
                           conversation_id=row['conversation'], window_start=row['start'], window_end=row['end'])
        url = summary.get('url', '')
        fields = dict(source_kind='website' if url else 'im', source_summary=json.dumps(summary))
        if generate_links and emb.is_in_lanying_link_white_list(url):
            link = emb.generate_lanying_links(app, url)
            if link['result'] == 'ok':
                fields['lanying_link'] = link['link']
        emb.create_doc_info(app, uid, name, obj, doc, len(raw), '.md', 'file', url, info['vendor'], {})
        with db.pipeline() as pipe:
            pipe.hset(emb.get_embedding_doc_info_key(uid, doc),
                      mapping=fields)
            pipe.rpush(emb.get_embedding_doc_list_key(uid), doc)
            pipe.hset(batch, 'stored', 1)
            pipe.execute()
    record = emb.get_doc(uid, doc)
    if not record:
        # The stored marker and list insertion commit together. A removed document
        # must not be recreated or keep later receipts behind this frozen batch.
        if doc in emb.get_embedding_doc_id_list(uid, 0, -1):
            raise ValueError('archive_unavailable')
        return True
    if record.get('file_revision'):
        return True
    status = record.get('status')
    if status == 'error' and (not request or request == lanying_redis.redis_hget(db, batch, 'request')):
        raise ValueError('archive_processing_failed')
    # Interrupted before the first revision, possibly before indexing even started.
    if stored and record.get('source_kind') == 'website' and status in ('wait', 'error'):
        if put_object(obj, io.BytesIO(raw), len(raw))['result'] != 'ok':
            raise ValueError('archive_storage_failed')
    if status == 'error':
        with db.pipeline() as pipe:
            pipe.hset(emb.get_embedding_doc_info_key(uid, doc), mapping={'status': 'wait', 'reason': ''})
            pipe.hdel(batch, 'submitted')
            pipe.execute()
    if not db.hexists(batch, 'submitted'):
        db.hset(batch, 'request', request or '')
        if inline:
            from lanying_tasks import process_embedding_file_internal
            process_embedding_file_internal(uuid.uuid4().hex, app, uid, obj, name, doc)
            if not (emb.get_doc(uid, doc) or {}).get('file_revision'):
                raise ValueError('archive_processing_failed')
            return True
        process_embedding_file.delay(uuid.uuid4().hex, app, uid, obj, name, doc, False)
        db.hset(batch, 'submitted', 1)
    return False


def flush(app):
    from lanying_workspace_sync import locked
    for item in wx.list_wechat_chatbots(app):
        if item.get('bind_type') != 'im_user':
            continue
        bid = item['wechat_chatbot_id']
        key = wx.get_chatbot_key(app, bid)
        db = lanying_redis.get_redis_connection()
        try:
            inbox = 'seenical:inbox:' + item['source_id']
            now = int(time.time())
            # Receipt reporting already watches the binding. Idle scans must not block unbind.
            for ref, raw in db.hscan_iter(inbox + ':sending'):
                pending = json.loads(raw)
                if not pending.get('reported') and now - pending.get('queued_at', 0) >= 300:
                    report_receipt(app, bid, inbox, ref.decode(), 'unconfirmed')
            if not item.get('auto_archive') and not any(db.hmget(key, 'sync_request', 'archive_refs')):
                continue
            with locked('collection:' + item['source_id']):
                row = wx.get_wechat_chatbot(app, bid)
                if not row or not row.get('embedding_uuid') or not valid(app, row):
                    continue
                manual = row.get('sync_request')
                if not manual and not lanying_config.seenical_automation_enabled():
                    continue
                if not manual and not row.get('archive_refs') and row.get('auto_archive') != '1':
                    continue
                uid = row['embedding_uuid']
                info = intake.library(app, uid)
                if not intake.collecting(info) or info.get('collection_im_user_id') != row['im_user_id']:
                    continue
                groups = defaultdict(list)
                refs = json.loads(row.get('archive_refs', '[]'))
                for raw in (db.hmget(inbox, refs) if refs else db.hvals(inbox)):
                    msg = json.loads(raw)
                    if refs or manual or msg['end'] <= now or msg['start'] < int(row['period_since']):
                        groups[msg['conversation'], msg['start']].append(msg)
                if groups and not refs:
                    refs = [m['ref'] for messages in groups.values() for m in messages]
                    db.hset(key, mapping={'archive_refs': json.dumps(refs), 'archive_request': manual or ''})
                waiting = False
                for messages in groups.values():
                    for name, raw in archive.render(messages, 48000):
                        if not store(app, uid, name, raw, messages[0], manual):
                            waiting = True
                if waiting:
                    db.hset(key, 'sync_status', 'pending')
                    continue
                with db.pipeline() as pipe:
                    pipe.watch(key)
                    if not pipe.exists(key) or lanying_redis.redis_hget(pipe, key, 'sync_request') != manual:
                        continue
                    follow_up = bool(manual and manual != row.get('archive_request', manual))
                    pipe.multi()
                    if refs:
                        pipe.hset(inbox + ':done', mapping=dict.fromkeys(refs, 1))
                        pipe.hdel(inbox, *refs)
                    pipe.hdel(key, 'archive_refs', 'archive_request', 'last_error')
                    if not follow_up:
                        pipe.hdel(key, 'sync_request')
                    status = 'pending' if follow_up else 'synced'
                    pipe.hset(key, mapping={'last_checked_at': now, 'sync_status': status,
                                            **({'last_archived_at': now, 'last_batch_id': name[:-3]} if groups else {})})
                    pipe.execute()
                monitor.outcome(app, 'wechat', bid, True)
        except Exception as error:
            if str(error) != 'workspace_busy' and db.exists(key):
                monitor.outcome(app, 'wechat', bid, False)
                db.hset(key, mapping={'sync_status': 'failed', 'last_error': 'archive_unavailable'})
            logging.warning('Archive deferred app=%s binding=%s error=%s', app, bid, type(error).__name__)
