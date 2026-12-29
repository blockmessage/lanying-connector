"""Test-product only: translate verified IM deliveries and session originals into LOOP inputs."""
import json
import re

import lanying_agent_tools_storage as storage
import lanying_im_api as im
import lanying_redis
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
        return session if config.get('collectImFileAdmin', True) else None
    if uid in config.get('collectImFileSenderIds', []):
        members(app, session, [uid])
        return session
