"""Translate verified IM deliveries and session originals into LOOP inputs."""
import json
import logging
import os
import re
import tempfile
import time

import lanying_agent_tools_storage as storage
import lanying_im_api as im
import lanying_redis
import lanying_background_usage as monitor
import lanying_seenical_materials as materials


def members(app, session, ids):
    if not ids:
        return
    if (session['conversation_type'] != 'GROUPCHAT' or not all(isinstance(uid, str) for uid in ids)
            or len(set(ids)) != len(ids)
            or session['agent_user_id'] in ids
            or any(not isinstance(uid, str) or not re.fullmatch('[1-9][0-9]{0,18}', uid) for uid in ids)
            or any(lanying_redis.get_redis_stack_connection().hmget('seenical:im-owners:' + app, ids))
            or set(im.filter_group_member_ids(app, session['conversation_id'], ids)) != set(ids)):
        raise ValueError('invalid_session_member')


def validate_collection(app, session, changes):
    ids = changes.get('collectImFileSenderIds', [])
    if (set(changes) - {'collectImFileAdmin', 'collectImFileSenderIds'}
            or type(changes.get('collectImFileAdmin')) is not bool or not isinstance(ids, list)
            or session['bound_im_user_id'] in ids
            or session['conversation_type'] == 'GROUPCHAT' and 'collectImFileSenderIds' not in changes):
        raise ValueError('invalid_collection')
    members(app, session, ids)


def groups(app):
    import lanying_agent_tools as tools
    # Ordinary IM traffic has no Seenical binding and needs no session database lookup.
    if (tools.get_im_binding_projection(app) or {}).get('status') != 'BOUND':
        return []
    return [s for s in storage.list_seenical_conversation_bindings(app) if s['conversation_type'] == 'GROUPCHAT']


def collect_target(msg):
    from lanying_intake_loops import group, session_config
    app, uid = str(msg['appId']), str(msg['from']['uid'])
    if msg.get('ext') and not isinstance(msg['ext'], dict) and not isinstance(json.loads(msg['ext']), dict):
        return None
    if msg['type'] == 'CHAT':
        session = materials.message_conversation(msg)
        if not session:
            return None
    elif msg['type'] == 'GROUPCHAT':
        session = next((s for s in groups(app) if s['conversation_id'] == str(msg['to']['uid'])), None)
        if not session:
            return None
        group(app, session)
    else:
        return None
    config = session_config(dict(session, app_id=app))
    if config.get('collectImFiles') is False:
        return None
    if uid == session['bound_im_user_id']:
        return session if config.get('collectImFileAdmin') is True else None
    if uid in config.get('collectImFileSenderIds', []):
        members(app, session, [uid])
        return session


def rules(trigger):
    session = trigger.get('session', {})
    if 'message_rules' in session:
        return session['message_rules']
    if 'messages' in session:
        chats = {'current': ['group'], 'admin': ['group', 'direct'], 'agent': ['direct', 'group_mention']}
        return [dict(sources=[s], messages=session['messages'], prefix=session.get('prefix', ''), chat_types=chats[s])
                for s in session.get('message_sources', ['current'])]
    return []


def sources(rule):
    return rule.get('sources', [rule.get('source')])


def validate_trigger(trigger):
    if trigger.get('kind') != 'event' or set(trigger) - {'kind', 'session'}:
        raise ValueError('invalid_event')
    session = trigger['session']
    if (not isinstance(session, dict) or ('message_rules' in session and 'messages' in session)
            or set(session) - {'message_rules', 'messages', 'message_sources', 'prefix', 'files', 'start'}):
        raise ValueError('invalid_session')
    files = session.get('files', [])
    if not isinstance(files, list) or set(files) - {'file_added', 'file_updated'}:
        raise ValueError('invalid_session_files')
    if session.get('start', 'from_now') != 'from_now':
        raise ValueError('history_not_supported')
    rows = rules(trigger)
    if not isinstance(rows, list) or not (rows or files):
        raise ValueError('empty_event')
    for rule in rows:
        if not isinstance(rule, dict) or ('source' in rule and 'sources' in rule):
            raise ValueError('invalid_rule')
        types, kinds, selected = rule['chat_types'], rule['messages'], sources(rule)
        if (not all(isinstance(v, list) and v for v in [types, kinds, selected])
                or set(types) - {'group', 'direct', 'group_mention'}
                or set(kinds) - {'text', 'link', 'attachment', 'selected_files'}
                or not isinstance(rule.get('prefix', ''), str)):
            raise ValueError('invalid_rule')
        for source in selected:
            if source in ('admin', 'agent', 'current'):
                continue
            if re.fullmatch('member:[1-9][0-9]{0,18}', source) and set(types) != {'direct'}:
                continue
            if ((source == 'materials' or re.fullmatch('library:[^: ]+', source))
                    and 'group' in types and 'attachment' in kinds and not rule.get('prefix')):
                continue
            raise ValueError('invalid_source')


def check_members(app, session, trigger):
    ids = {s[7:] for r in rules(trigger) for s in sources(r) if s.startswith('member:')}
    members(app, session, list(ids))


def matches(trigger, change):
    if trigger.get('kind') != 'event':
        return False
    if change['origin'] == 'materials' and change['change_type'] in trigger['session'].get('files', []):
        return True
    for rule in rules(trigger):
        if not set(sources(rule)).intersection(change['sources']):
            continue
        if not set(rule['chat_types']).intersection(change['chat_types']):
            continue
        if not set(rule['messages']).intersection(change['messages']):
            continue
        prefix = rule.get('prefix')
        if not prefix or change.get('body') == prefix or change.get('body', '').startswith(prefix + ' '):
            return True
    return False


def verify(app, session, plan, change):
    if (change['session_id'] != session['seenical_session_id']
            or change['group_id'] != session['conversation_id'] or plan['schedule'] != 'on'
            or change['plan_revision'] != plan['revision'] or change['app_id'] != app
            or not matches(plan['task_config']['trigger'], change)):
        raise ValueError('event_expired')
    if change.get('sender'):
        members(app, session, [change['sender']])
        if 'agent' in change['sources']:
            import lanying_chatbot
            if not lanying_chatbot.get_user_chatbot_id(app, change['sender']):
                raise ValueError('agent_unavailable')
        if 'admin' in change['sources'] and change['sender'] != session['bound_im_user_id']:
            raise ValueError('admin_changed')
    if change['origin'] == 'message':
        return
    sid, did = change['session_id'], change['doc_id']
    doc = materials.stored_document_metadata(app, did)
    if (not doc or materials.index_document_id(doc) != change['version']
            or did not in materials.reference_ids(app, 'session', sid)):
        raise ValueError('source_changed')
    return doc


def read(app, change):
    if change['origin'] == 'message':
        return change['body']
    from lanying_workspace_sync import source, read_source
    item = source(dict(source_type='conversation', app_id=app, doc_id=change['doc_id']))
    raw = read_source(item)
    body = raw.decode('utf-8-sig')
    if not body.strip() or len(body) > 60000 or '\x00' in body:
        raise ValueError('unsupported_source')
    return body


def dispatch(app, session, change):
    from lanying_intake_loops import grow, group, enqueue, submit_writing
    if not session.get('task_id'):
        return False
    plan = grow.get_task(app, session['task_id'])
    if (not plan or plan['schedule'] != 'on' or not change['created_at']
            or change['created_at'] < float(plan.get('enabled_since', 0))):
        return False
    trigger = (plan.get('task_config') or {}).get('trigger') or {}
    # A brief can start review or writing, but must not forward itself in a loop.
    if change.get('brief') and (plan.get('task_config') or {}).get('delivery', {}).get('format') == 'file':
        return False
    if (change['origin'] == 'message' and 'attachment' in change['messages']
            and plan.get('task_kind') != 'agent_task'):
        return False  # Never publish an article using only an attachment receipt.
    if not matches(trigger, change):
        return False
    group(app, session, plan)
    sid = session['seenical_session_id']
    change.update(app_id=app, session_id=sid, group_id=session['conversation_id'], plan_revision=plan['revision'])
    verify(app, session, plan, change)
    try:
        if plan.get('task_kind') == 'agent_task':
            enqueue(app, plan, 'notification', change['ready_seq'], change=change)
        else:
            submit_writing(app, plan, sid, change)
    except Exception as error:
        if str(error) not in ('task_changed', 'checklist_busy'):
            monitor.outcome(app, change['origin'], plan['task_id'], False)
        if change['origin'] != 'message':
            raise
        # A verified message belongs to the LOOP even if the queue receipt is lost.
        logging.warning('Message dispatch failed app=%s session=%s type=%s', app, sid, type(error).__name__)
    return True


def message_time(msg):
    # Ratel's timestamp is the log time. Only metaTimestamp dates the original message.
    stamp = str(msg.get('metaTimestamp', ''))
    return int(stamp) / 1000 if re.fullmatch('[0-9]{13}', stamp) else 0


def remember_upload(app, did, sid, msg=None):
    # Only new originals, never existing files reindexed after enabling the feature.
    try:
        context = dict(sid=sid, created_at=message_time(msg) if msg else time.time())
        if msg:
            context['mid'] = str(msg['msgId'])
        if msg and 'seenical' not in materials.message_ext(msg):
            context.update(sender=str(msg['from']['uid']), brief=bool(materials.message_ext(msg).get('ai')),
                           mentions=list(message_mentions(msg)))
        lanying_redis.get_redis_connection().set('seenical:incoming:' + app + ':' + did,
                                                  json.dumps(context), ex=7 * 86400)
    except Exception as error:
        logging.warning('Missing file event context app=%s doc=%s type=%s', app, did, type(error).__name__)


def material_ready(app, did, kind, sid=None):
    try:
        db = lanying_redis.get_redis_connection()
        incoming = {}
        if kind == 'file_added' and sid is None:
            incoming = json.loads(db.get('seenical:incoming:' + app + ':' + did) or '{}')
            sid = incoming.get('sid')
            if not sid:
                return
        doc = materials.stored_document_metadata(app, did)
        version = materials.index_document_id(doc)
        if kind == 'file_added' and version != did:
            return  # Reindexing a replacement is not another upload.
        # A receipt and its indexed attachment are one submission. Replacements
        # have their own physical version. Each task already deduplicates both.
        seq = 'message:' + incoming['mid'] if incoming.get('mid') else 'material:' + version
        targets = groups(app)
    except Exception as error:
        logging.warning('Session event unavailable app=%s doc=%s type=%s', app, did, type(error).__name__)
        return
    for session in targets:
        target = session['seenical_session_id']
        if not session.get('task_id') or (sid and sid != target):
            continue
        try:
            if did not in materials.reference_ids(app, 'session', target):
                continue
            selected = ['materials']
            sender = incoming.get('sender')
            if sender and not incoming.get('brief'):
                selected += message_sources(app, session, sender, False)
            chats = ['group']
            if not incoming.get('brief') and session['agent_user_id'] in incoming.get('mentions', []):
                chats.append('group_mention')
            dispatch(app, session, dict(origin='materials', sources=selected, chat_types=chats,
                     sender=sender, brief=incoming.get('brief', False),
                     messages=['attachment'], doc_id=did, version=version, change_type=kind,
                     filename=doc['filename'], ready_seq=seq, message_id=doc['message_id'],
                     created_at=incoming.get('created_at', time.time())))
        except Exception as error:
            logging.warning('Session dispatch failed app=%s doc=%s session=%s type=%s',
                            app, did, target, type(error).__name__)


def message_mentions(msg):
    import lanying_utils
    config = msg.get('config') or {}
    if not isinstance(config, dict):
        config = lanying_utils.safe_json_loads(config)
    if not isinstance(config, dict):
        return set()
    ids = config.get('mentionList', config.get('mention_list', []))
    return set(map(str, ids)) if isinstance(ids, list) else set()


def message_sources(app, session, uid, direct):
    import lanying_chatbot
    selected = ['admin'] if uid == session['bound_im_user_id'] else []
    if lanying_chatbot.get_user_chatbot_id(app, uid):
        selected.append('agent')
    if not direct:
        selected.extend(['current', 'member:' + uid])
    return selected


def on_message(msg):
    app = str(msg['appId'])
    if msg.get('ctype') not in ('TEXT', 'FILE') or not msg.get('msgId'):
        return False
    ext = materials.message_ext(msg)
    if msg.get('ext') and not isinstance(msg['ext'], dict) and not isinstance(json.loads(msg['ext']), dict):
        return False
    # Console sends workspace context on ordinary chat and mention messages.
    marker = ext.get('seenical', {})
    if (not isinstance(marker, dict)
            or any(k in marker for k in ('notification', 'action_card', 'material_version', 'workflow', 'purpose'))
            or any(k in ext for k in ('seenical_action_card', 'seenical_tool_request', 'seenical_task_run_id', 'ai'))):
        return False
    body = msg.get('content')
    if msg['ctype'] == 'FILE':
        if msg['type'] != 'GROUPCHAT':
            return False
        # Uncollected files never grant read access. Match only the fact of delivery.
        attachment = msg.get('attachment')
        if isinstance(attachment, str):
            attachment = json.loads(attachment)
        if not isinstance(attachment, dict) or not attachment.get('url'):
            return False
        materials.validate_source(attachment['url'], app)
        materials.validate_attachment_identity(attachment['url'], msg)
        body, kind = '收到一个未收录的附件，无权读取原文。', 'attachment'
    elif isinstance(body, str):
        kind = 'link' if re.search(r'https?://', body, re.I) else 'text'
    if not isinstance(body, str) or not body.strip() or len(body) > 60000:
        return False
    uid, target = str(msg['from']['uid']), str(msg['to']['uid'])
    direct = msg['type'] == 'CHAT'
    mentions = message_mentions(msg)
    mid = str(msg['msgId'])
    created_at = message_time(msg)
    if not created_at:
        return False
    matched = False
    for session in groups(app):
        owner = session['agent_user_id']
        if (not session.get('task_id') or uid == owner
                or target != (owner if direct else session['conversation_id'])):
            continue
        try:
            selected = message_sources(app, session, uid, direct)
            if not selected:
                continue
            types = ['direct'] if direct else ['group']
            if not direct and owner in mentions:
                types.append('group_mention')
            if dispatch(app, session, dict(origin='message', sources=selected, chat_types=types,
                    messages=[kind], body=body, sender=uid, message_id=mid, ready_seq='message:' + mid,
                    filename='会话消息', created_at=created_at)):
                matched = True
        except Exception as error:
            logging.warning('Message rule unavailable app=%s session=%s type=%s',
                            app, session['seenical_session_id'], type(error).__name__)
    return matched


def brief_target(app, src, delivery):
    from lanying_intake_loops import group
    dst = next((s for s in groups(app) if s['seenical_session_id'] == delivery['session_id']
                and s['chatbot_id'] == delivery['recipient_chatbot_id']), None)
    if not dst or src['chatbot_id'] == dst['chatbot_id']:
        raise ValueError('invalid_brief_target')
    group(app, dst)
    members(app, dst, [src['agent_user_id']])
    return dst


def validate_targets(app, data, current, config):
    from lanying_intake_loops import bound, group
    import lanying_chatbot
    delivery = config['delivery']
    if delivery.get('format') == 'file':
        agent_id = str(current['chatbot_id'] if current else data['chatbot_id'])
        agent = lanying_chatbot.get_chatbot(app, agent_id)
        if not agent:
            raise ValueError('agent_unavailable')
        brief_target(app, dict(chatbot_id=agent_id, agent_user_id=str(agent['user_id'])), delivery)
    if not delivery.get('mention_uids') and not any(
            s.startswith('member:') for r in rules(config['trigger']) for s in sources(r)):
        return
    if current:
        src = bound(app, current)
    else:
        source_id = data.get('source_session_id') if delivery.get('format') == 'file' else delivery['session_id']
        src = next((s for s in groups(app) if s['seenical_session_id'] == source_id
                    and s['chatbot_id'] == str(data['chatbot_id']) and not s.get('task_id')), None)
        group(app, src)
    if delivery.get('mention_uids'):
        if src['seenical_session_id'] != delivery['session_id']:
            raise ValueError('invalid_destination')
        members(app, src, delivery['mention_uids'])
    check_members(app, src, config['trigger'])


def upload_brief(app, sender, dst, content):
    raw = content.encode('utf-8')
    with tempfile.TemporaryDirectory() as directory:
        path = os.path.join(directory, 'brief.md')
        with open(path, 'wb') as f:
            f.write(raw)
        result = im.upload_chat_file(app, int(sender), 'md', 'text/markdown', 100, 2,
                                     int(dst['conversation_id']), path)
    if result.get('result') != 'ok':
        raise ValueError('upload_failed')
    return dict(url=result['url'], dName='brief.md', fLen=len(raw))
