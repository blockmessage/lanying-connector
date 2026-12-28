"""Receive text from library-owned bindings only. Archive in the existing slow queue."""
import io
import json
import logging
import time
import uuid
from collections import defaultdict
from redis.exceptions import WatchError

import lanying_embedding as emb
import lanying_intake_library as intake
import lanying_redis
import lanying_wechat_archive as archive
import lanying_wechat_chatbot as wx


def valid(app, row):
    return (intake.enabled(app) and row.get('bind_type') == 'im_user'
            and row.get('deduct_failed', 'no') == 'no'
            and row.get('soft_status') == 'enabled' and row.get('status') == 'online')


def settings(app, data, old=None):
    uid = str(data.get('im_user_id') or (old or {}).get('im_user_id', ''))
    period = data.get('merge_period', (old or {}).get('merge_period', 'day'))
    auto = data.get('auto_archive', (old or {}).get('auto_archive') == '1')
    if (not intake.enabled(app) or not uid.isdigit() or type(auto) is not bool
            or period not in ('hour', 'day', 'month') or data.get('bind_type', 'im_user') != 'im_user'
            or (old and (old['bind_type'] != 'im_user' or uid != old['im_user_id']))):
        raise ValueError('invalid_collection_binding')
    for item in emb.list_embeddings(app):
        if item.get('type', 'text') != 'text':
            continue
        key = item['embedding_uuid']
        if intake.library(app, key).get('collection_im_user_id') == uid:
            return dict(embedding_uuid=key, im_user_id=uid, merge_period=period,
                        auto_archive=int(auto), period_since=int(time.time()) if not old or
                        old['merge_period'] != period else old['period_since'])
    raise ValueError('unknown_collection_account')


def receive(wc_id, data, parsed):
    if not intake.apps() or not data.get('wId'):
        return False
    link = wx.get_global_wid_info(data['wId']) or {}
    app, bid = link.get('app_id'), link.get('wechat_chatbot_id')
    if not bid or not intake.enabled(app):
        return False
    row = wx.get_wechat_chatbot(app, bid) or {}
    if row.get('bind_type') != 'im_user':
        return False
    if not valid(app, row) or row['w_id'] != data['wId'] or row['wc_id'] != wc_id:
        return True
    msg = archive.receipt(app, bid, data, parsed, int(time.time()), row['merge_period'],
                          int(row['period_since']))
    if msg:
        db = lanying_redis.get_redis_connection()
        inbox = 'seenical:inbox:' + msg['source_id']
        with db.pipeline() as pipe:
            pipe.watch(inbox + ':done')
            if not pipe.hexists(inbox + ':done', msg['ref']):
                pipe.multi()
                pipe.hsetnx(inbox, msg['ref'], json.dumps(msg))
                try:
                    pipe.execute()
                except WatchError:
                    if not db.hexists(inbox + ':done', msg['ref']):
                        db.hsetnx(inbox, msg['ref'], json.dumps(msg))
    return True


def request_sync(app, uid, change):
    for row in wx.list_wechat_chatbots(app):
        if row.get('source_id') == change['source_id']:
            bid = row['wechat_chatbot_id']
            stored = wx.get_wechat_chatbot(app, bid)
            if valid(app, stored) and stored['embedding_uuid'] == uid:
                db = lanying_redis.get_redis_connection()
                db.hset(wx.get_chatbot_key(app, bid), mapping={'sync_status': 'pending',
                                                              'sync_request': change['request_id']})
                return
    raise ValueError('wechat_source_unavailable')


def store(app, uid, name, raw, row, request):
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
    if not db.hexists(batch, 'stored'):
        if put_object(obj, io.BytesIO(raw), len(raw))['result'] != 'ok':
            raise ValueError('archive_storage_failed')
        emb.create_doc_info(app, uid, name, obj, doc, len(raw), '.md', 'file', '', info['vendor'], {})
        summary = dict(source_id=row['source_id'], merge_period=row['period'], channel='wechat',
                       conversation_id=row['conversation'], window_start=row['start'], window_end=row['end'])
        with db.pipeline() as pipe:
            pipe.hset(emb.get_embedding_doc_info_key(uid, doc),
                      mapping={'source_kind': 'im', 'source_summary': json.dumps(summary)})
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
    if record.get('status') == 'error':
        if not request or request == lanying_redis.redis_hget(db, batch, 'request'):
            raise ValueError('archive_processing_failed')
        with db.pipeline() as pipe:
            pipe.hset(emb.get_embedding_doc_info_key(uid, doc), mapping={'status': 'wait', 'reason': ''})
            pipe.hdel(batch, 'submitted')
            pipe.execute()
    if not db.hexists(batch, 'submitted'):
        db.hset(batch, 'request', request or '')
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
            with locked('collection:' + item['source_id']):
                row = wx.get_wechat_chatbot(app, bid)
                if not row or not valid(app, row):
                    continue
                manual = row.get('sync_request')
                if not manual and not row.get('archive_refs') and row.get('auto_archive') != '1':
                    continue
                uid = row['embedding_uuid']
                if intake.library(app, uid).get('collection_im_user_id') != row['im_user_id']:
                    continue
                inbox = 'seenical:inbox:' + item['source_id']
                groups = defaultdict(list)
                refs = json.loads(row.get('archive_refs', '[]'))
                now = int(time.time())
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
                    pipe.hset(key, mapping={'last_checked_at': now, 'sync_status': 'pending' if follow_up else 'synced',
                                            **({'last_archived_at': now} if groups else {})})
                    pipe.execute()
        except Exception as error:
            if str(error) != 'workspace_busy' and db.exists(key):
                db.hset(key, mapping={'sync_status': 'failed', 'last_error': 'archive_unavailable'})
            logging.warning('Archive deferred app=%s binding=%s error=%s', app, bid, type(error).__name__)
