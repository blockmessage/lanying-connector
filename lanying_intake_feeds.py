"""Per-library public sources. Redis stores settings, delivery receipts and open archive windows."""
import json
import logging
import re
import tempfile
import time
import uuid
from urllib.parse import urlsplit

import lanying_config
import lanying_embedding as emb
import lanying_feed_reader as reader
import lanying_im_api as im
import lanying_intake_library as intake
import lanying_redis
import lanying_background_usage as monitor
from lanying_wechat_archive import window
import lanying_workspace_sync as sync


def key(app, uid):
    return f'seenical:feeds:{app}:{uid}'


def rows(db, name):
    return [json.loads(data) for data in db.hvals(name)]


def subscriptions(app, uid):
    db = lanying_redis.get_redis_stack_connection()
    return [{k: v for k, v in source.items() if not k.startswith('_')} for source in rows(db, key(app, uid))]


def require(valid):
    if not valid:
        raise ValueError('invalid_source_settings')


def request_id(data):
    rid = data.get('request_id')
    require(isinstance(rid, str) and re.fullmatch('[a-zA-Z0-9_-]{1,128}', rid))
    return rid


def settings(source, change, now):
    kind = source['kind']
    name, enabled = change.get('name'), change.get('enabled')
    poll = change.get('poll_minutes')
    require(isinstance(name, str) and name.strip() and len(name) <= 2048 and type(enabled) is bool and type(poll) is int)
    require(poll in ((60, 360, 1440, 10080) if kind == 'website' else (30, 60, 360, 1440)))
    if kind != 'website':
        period = change.get('merge_period')
        require(period in ('batch', 'day'))
        source['merge_period'] = period
        events = ['rss']
        if kind == 'github':
            events = change.get('events')
            require(isinstance(events, list) and events and
                    all(k in ('release', 'issue', 'pull_request') for k in events))
            source['events'] = sorted(set(events))
        else:
            require(type(change.get('include_summary')) is bool)
            source['include_summary'] = change['include_summary']
        previous = {} if enabled and not source.get('enabled') else source.get('_since', {})
        source['_since'] = {k: previous.get(k, now) for k in events}
        if not previous:
            source['_baseline'] = False
    source.update(name=name.strip(), enabled=enabled, poll_minutes=poll, revision=source['revision'] + 1,
                  next_check_at=now if enabled else None)


def register_site(app, uid, data):
    intake.library(app, uid)
    options = data['register_source']
    require(isinstance(options, dict) and data['type'] in ('url', 'site') and not data.get('tags')
            and not {'replace_doc_id', 'expected_file_revision', 'expected_tags'}.intersection(data))
    scope = options.get('website_scope')
    require(scope in ('page', 'custom', 'site') and (scope == 'page' or data['type'] == 'site'))
    urls = [data.get('url')] if data['type'] == 'url' else data.get('urls')
    filters = data.get('filters') or []
    depth = data.get('max_depth') or 0
    links = data.get('generate_lanying_links', False)
    require(isinstance(urls, list) and 0 < len(urls) <= 100 and isinstance(filters, list)
            and len(filters) <= 100 and type(depth) is int and depth >= 0 and type(links) is bool)
    urls = list(dict.fromkeys(reader.canonical(u) for u in urls))
    filters = [reader.canonical(u) for u in filters]
    if scope == 'page':
        require(not filters and not depth)
    elif scope == 'site':
        require(filters == urls)
    site = dict(website_scope=scope, urls=urls, filters=filters, max_depth=depth, generate_lanying_links=links)
    return configure(app, uid, dict(options, kind='website', target=urls[0], op='create', name=urls[0]), site)


def configure(app, uid, change, site=None):
    require(intake.library(app, uid)['embedding_name'] != '__seenical_session_materials__')
    db = lanying_redis.get_redis_stack_connection()
    name = key(app, uid)
    op, sid = change['op'], change.get('source_id')
    if op in ('create', 'update', 'sync'):
        intake.track(app)
    now = int(time.time())
    if op == 'create':
        rid = request_id(change)
        kind, target = change.get('kind'), change.get('target')
        require(change.get('enabled') is False and not sid and isinstance(target, str))
        if kind == 'rss':
            target = reader.canonical(target)
        elif kind == 'github':
            target = target.lower()
            require(re.fullmatch('[a-z0-9][a-z0-9-]{0,38}/[a-z0-9_.-]{1,100}', target)
                    and target.split('/')[1] not in ('.', '..'))
        else:
            require(kind == 'website' and site)
        sid = 'feed-' + uuid.uuid4().hex
        source = dict(source_id=sid, kind=kind, target=target, revision=0, last_checked_at=None,
                      last_archived_at=None, last_error=None, status='idle', **(site or {}))
        settings(source, change, now)
        if site:
            source.update(_manual=rid, status='syncing')
        else:
            intake.ensure_account(app, uid, 'collection_im_user_id')
        with sync.locked(name):
            saved = lanying_redis.redis_hget(db, name + ':requests', rid)
            if saved:
                previous = json.loads(db.hget(name, saved) or 'null')
                require(previous and previous['kind'] == kind and previous['target'] == target
                        and all(previous.get(k) == v for k, v in (site or {}).items()))
                return saved
            for old in rows(db, name):
                if old['kind'] == kind and (set(old['urls']) == set(site['urls']) if site else old['target'] == target):
                    raise ValueError('duplicate_source')
            with db.pipeline() as pipe:
                pipe.hset(name, sid, json.dumps(source))
                pipe.hset(name + ':requests', rid, sid)
                pipe.execute()
        return sid
    require(isinstance(sid, str) and sid.startswith('feed-'))
    with sync.locked(name + ':' + sid):
        source = json.loads(db.hget(name, sid) or 'null')
        require(source)
        if op == 'sync':
            rid = request_id(change)
            if db.hexists(name + ':requests', rid):
                require(db.hget(name + ':requests', rid) == sid.encode())
                return sid
            require(not source.get('_manual'))
            source.update(_manual=rid, status='syncing', last_error=None)
            with db.pipeline() as pipe:
                pipe.hset(name + ':requests', rid, sid)
                pipe.hset(name, sid, json.dumps(source))
                pipe.execute()
        else:
            if change.get('expected_revision') != source['revision']:
                raise ValueError('source_changed')
            if op == 'remove':
                db.hdel(name, sid)
                prefix = name + ':' + sid
                db.delete(prefix + ':pending', prefix + ':receipts', prefix + ':sending')
            else:
                require(op == 'update')
                settings(source, change, now)
                db.hset(name, sid, json.dumps(source))
    return sid


def due(source, now):
    if source.get('_manual'):
        return True
    if not lanying_config.seenical_automation_enabled():
        return False
    return (source['enabled'] and source['next_check_at'] <= now) or (
        source.get('_flush_at') and source['_flush_at'] <= now)


def schedule(app):
    from lanying_tasks import seenical_feed_check
    db = lanying_redis.get_redis_stack_connection()
    for library in emb.list_embeddings(app):
        uid = library['embedding_uuid']
        for source in rows(db, key(app, uid)):
            if due(source, time.time()) and time.time() >= source.get('_checking_at', 0) + 300:
                seenical_feed_check.delay(app, uid, source['source_id'])


def save_page(app, uid, source, page):
    from lanying_intake_wechat import store
    from lanying_tasks import replace_document
    sid = source['source_id']
    url = page['url']
    name = f"{sid}-{reader.digest(url)[:24]}.md"
    db = lanying_redis.get_redis_stack_connection()
    doc = lanying_redis.redis_hget(db, f'seenical:archive:{uid}:{name}', 'doc')
    record = emb.get_doc(uid, doc) if doc else None
    body = f"# {page['title'] or url}\n\n{page['content']}\n\n{url}\n"
    if record and record.get('file_revision'):
        # Only a successful crawl advances the website baseline. A manual edit must survive polling.
        baseline = record.get('website_sha256')
        if reader.digest(body) in (baseline, record['file_sha256']):
            return
        if baseline != record['file_sha256']:
            return 'website_file_changed'
        with tempfile.NamedTemporaryFile(suffix='.md') as tmp:
            tmp.write(body.encode())
            tmp.flush()
            replace_document(uuid.uuid4().hex, app, uid, dict(doc=doc, revision=int(record['file_revision']), website_sync=True),
                             tmp.name, name, '.md', None)
    else:
        store(app, uid, name, body.encode(), None, source.get('_manual'),
              summary=dict(channel='website', source_id=sid, url=url), generate_links=source['generate_lanying_links'])
    source['last_archived_at'] = int(time.time())


def _wait_for_im_slot(db, app):
    # Share 8 sends/s across feed workers, leaving headroom under the 10/s IM limit.
    key = f'seenical:feed-im:{app}'
    deadline = time.monotonic() + 10
    while not db.set(key, 1, nx=True, px=125):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise im.IntakeRateLimited('feed_im_busy')
        time.sleep(min(remaining, max(1, db.pttl(key)) / 1000))


def collect(app, uid, source, db, prefix, now):
    from services.wechat_service import get_or_register_user
    sid, period = source['source_id'], source['merge_period']
    start, end = window(now, 'day') if period == 'day' else (now, now)
    batch = uuid.uuid4().hex
    sender = None
    seen = prefix + ':receipts'
    fetch = reader.github if source['kind'] == 'github' else reader.rss
    for kind, item in fetch(source):
        ref, date = item['ref'], item['published']
        if date is None and not source['_baseline']:
            db.hsetnx(seen, ref, 'baseline')
            continue
        if date is not None and (date < source['_since'][kind] or date > now):
            continue
        if db.hexists(seen, ref):
            continue
        if db.hexists(prefix + ':sending', ref):
            continue
        if not sender:
            sender = get_or_register_user(app, sid)
            config = lanying_config.get_lanying_connector(app)
            require(sender and config)
        extra = {'ext': dict(source_id=sid, ref=ref, batch=batch)}
        for attempt in range(2):
            _wait_for_im_slot(db, app)
            info = intake.library(app, uid)
            receiver = info['collection_im_user_id']
            pending = dict(text=item['text'], start=start, end=end, period=period, batch=batch, receiver=receiver)
            if kind == 'rss' and item.get('feed_host'):
                pending['feed_host'] = item['feed_host']
            if not intake.collecting(info):
                pending['skip_archive'] = True
            # Only an explicit refusal clears the marker before we have a receipt.
            db.hset(prefix + ':sending', ref, json.dumps(pending))
            try:
                mid = im.send_intake_message(config, app, int(sender), int(receiver), 1, 0, item['text'], extra)
                break
            except im.IntakeRejected as exc:
                db.hdel(prefix + ':sending', ref)
                if attempt or not isinstance(exc, im.IntakeRateLimited):
                    raise
                time.sleep(1)
            except Exception:
                logging.warning('Feed receipt unknown app=%s source=%s ref=%s', app, sid, ref)
                raise
        record_receipt(db, prefix, ref, mid)
        source['last_received_at'] = now
    source['_baseline'] = True


def record_receipt(db, prefix, ref, mid):
    pending = json.loads(db.hget(prefix + ':sending', ref))
    with db.pipeline() as pipe:
        pipe.hset(prefix + ':receipts', ref, json.dumps(dict(mid=mid, batch=pending['batch'],
                                                            receiver=pending['receiver'])))
        if not pending.get('skip_archive'):
            pipe.hset(prefix + ':pending', ref, json.dumps(pending))
        pipe.hdel(prefix + ':sending', ref)
        pipe.execute()


def reconcile_receipt(app, uid, sid, ref, *, verified_mid):
    # As with WeChat, only an operator who checked IM history can supply a receipt.
    require(type(verified_mid) is int and verified_mid >= 0)
    db = lanying_redis.get_redis_stack_connection()
    name = key(app, uid)
    prefix = name + ':' + sid
    with sync.locked(prefix):
        source = json.loads(db.hget(name, sid) or 'null')
        require(source and db.hexists(prefix + ':sending', ref))
        pending = json.loads(db.hget(prefix + ':sending', ref))
        require(intake.library(app, uid)['collection_im_user_id'] == pending['receiver'])
        if verified_mid:
            record_receipt(db, prefix, ref, str(verified_mid))
            source['last_received_at'] = int(time.time())
            source['_flush_at'] = pending['end']
            db.hset(name, sid, json.dumps(source))
        else:
            db.hdel(prefix + ':sending', ref)


def archive(app, uid, source, db, prefix, now, manual):
    from lanying_intake_wechat import store
    if not intake.collecting(intake.library(app, uid)):
        source['_flush_at'] = now + 60 if db.exists(prefix + ':pending') else None
        return
    groups = {}
    pending = prefix + ':pending'
    source['_flush_at'] = None
    for ref, raw in db.hgetall(pending).items():
        item = json.loads(raw)
        end = item['end']
        # Manual checks collect new entries without closing today's digest early.
        if end > now:
            source['_flush_at'] = end
            continue
        group = item['batch'] if item['period'] == 'batch' else item['start']
        groups.setdefault((item['receiver'], group), {})[ref.decode()] = item
    for items in groups.values():
        refs = sorted(items)
        item = items[refs[0]]
        name = source['source_id'] + '-' + reader.digest(','.join(refs))[:24] + '.md'
        summary = dict(source_id=source['source_id'], channel=source['kind'], merge_period=item['period'],
                       window_start=item['start'], window_end=item['end'], conversation_id=item['receiver'])
        if source['kind'] == 'rss':
            # Keep the subscription host even if the feed redirects to a CDN.
            hosts = {row['feed_host'] for row in items.values() if row.get('feed_host')}
            hosts.add(urlsplit(source['target']).hostname.rstrip('.'))
            summary['feed_hosts'] = sorted(hosts)
        body = '\n\n---\n\n'.join(items[k]['text'] for k in refs)
        store(app, uid, name, body.encode(), None, manual, summary=summary)
        db.hdel(pending, *refs)
        source['last_batch_id'] = name[:-3]
        source['last_archived_at'] = int(time.time())


def check(app, uid, sid):
    db = lanying_redis.get_redis_stack_connection()
    name = key(app, uid)
    prefix = name + ':' + sid
    with sync.locked(prefix):
        source = json.loads(db.hget(name, sid) or 'null')
        now = int(time.time())
        if not source or not due(source, now):
            return
        intake.library(app, uid)
        source.pop('_checking_at', None)
        manual = source.get('_manual')
        fetch = manual or (source['enabled'] and source['next_check_at'] <= now)
        retry_soon = False
        db.hset(name, sid, json.dumps(dict(source, status='syncing', _checking_at=now)))
        try:
            if source['kind'] == 'website':
                conflict = None
                for page in reader.website(source):
                    conflict = save_page(app, uid, source, page) or conflict
                if conflict:
                    raise ValueError(conflict)
            else:
                # Retry closed windows with their original receipts before collecting new ones.
                archive(app, uid, source, db, prefix, now, manual)
                if fetch:
                    collect(app, uid, source, db, prefix, now)
                    archive(app, uid, source, db, prefix, now, manual)
            if db.exists(prefix + ':sending'):
                raise ValueError('delivery_unknown')
            if fetch:
                source['last_checked_at'] = now
                # Overlap one poll for late arrivals. Durable receipts handle duplicate rows.
                for kind, start in source.get('_since', {}).items():
                    source['_since'][kind] = max(start, now - source['poll_minutes'] * 60)
            source.update(status='idle', last_error=None)
        except Exception as exc:
            logging.warning('Feed failed app=%s source=%s error=%s', app, sid, type(exc).__name__)
            # Allow one early recheck per failure streak, then respect the configured poll interval.
            retry_soon = isinstance(exc, im.IntakeRateLimited) and source.get('status') != 'failed'
            error = 'source_check_failed'
            if db.exists(prefix + ':sending'):
                error = 'delivery_unknown'
            elif source['kind'] == 'github' and str(exc) == 'github_rate_limited':
                error = 'github_rate_limited'
            elif str(exc).startswith('archive_'):
                error = 'archive_unavailable'
            source.update(status='failed', last_error=error)
            if db.exists(prefix + ':pending'):
                source['_flush_at'] = now + 1800
        monitor.outcome(app, source['kind'], sid, source['status'] == 'idle')
        source.pop('_manual', None)
        if fetch and source['enabled']:
            source['next_check_at'] = int(time.time()) + (60 if retry_soon else source['poll_minutes'] * 60)
        db.hset(name, sid, json.dumps(source))
