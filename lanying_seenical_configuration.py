"""Saved Seenical conversation content settings; drafts stay in the browser."""
import json
import logging

from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

import lanying_agent_tools_storage as storage
from lanying_site_languages import LANGUAGES

WRITING_PREFERENCES_CONFLICT = 'Writing preferences changed. Reload and try again.'


def validate_configuration(value):
    strings = {'name': 255, 'prompt': 20000, 'sessionPrompt': 5000,
               'defaultLoopId': 64, 'defaultLoopRoom': 128, 'defaultLoopGroup': 32, 'defaultLoopKind': 16,
               'keywords': 50000, 'contentLanguage': 16}
    if not isinstance(value, dict):
        raise ValueError('Invalid conversation configuration fields')
    value = dict(value)
    collection = {k: value.pop(k) for k in COLLECTION if k in value}
    notifications = value.pop('knowledgeNotifications', None)
    strings['taskPrompt'] = 20000
    numbers = {'articleCount': (1, 1000), 'wordMin': (1, 1000000), 'wordMax': (1, 1000000)}
    if set(value) - (strings.keys() | numbers.keys()):
        raise ValueError('Invalid conversation configuration fields')
    for key, item in value.items():
        if key in strings and (not isinstance(item, str) or len(item) > strings[key]):
            raise ValueError('Invalid conversation configuration text')
        if key in numbers and (type(item) is not int or not numbers[key][0] <= item <= numbers[key][1]):
            raise ValueError('Invalid conversation configuration number')
    if value.get('contentLanguage', 'zh-hans') not in LANGUAGES:
        raise ValueError('Invalid conversation language')
    if value.get('wordMin', 1200) > value.get('wordMax', 2400):
        raise ValueError('Minimum word count exceeds maximum')
    if notifications is not None:
        value['knowledgeNotifications'] = notifications
    value.update(collection)
    return value


COLLECTION = {'collectImFileAdmin', 'collectImFileSenderIds', 'collectImFiles'}


DEFAULT_ACTION = {'defaultLoopId', 'defaultLoopRoom', 'defaultLoopGroup', 'defaultLoopKind'}


def check_default(app, primary, changes, bindings):
    from lanying_intake_loops import grow, bound
    if primary.get('conversation_type') != 'CHAT' or set(changes) != DEFAULT_ACTION:
        raise ValueError('Invalid default action')
    if all(value == '' for value in changes.values()):
        return
    tid = changes['defaultLoopId']
    if not isinstance(tid, str) or not tid.isascii() or not tid.isdigit() or len(tid) > 32:
        raise ValueError('Invalid default action')
    task = grow.get_task(app, tid)
    if (not task or task['chatbot_id'] != primary['chatbot_id']
            or (task.get('task_kind') or 'writing') != changes['defaultLoopKind']
            or (task.get('schedule') != 'on' and (
                task.get('cycle_type') in ('cycle', 'event')
                or ((task.get('task_config') or {}).get('trigger') or {}).get('kind') == 'event'))):
        raise ValueError('Default action unavailable')
    room = bound(app, task)
    if (room['seenical_session_id'] != changes['defaultLoopRoom']
            or str(room['conversation_id']) != changes['defaultLoopGroup']
            or str(bindings.get(room['seenical_session_id'], {}).get('task_id')) != tid
            or str(room['bound_im_user_id']) != str(primary['bound_im_user_id'])):
        raise ValueError('Default action changed')


def locked_configuration(conn, params):
    return conn.execute(text('''SELECT configuration FROM seenical_conversation_configuration
        WHERE app_id=:app_id AND bound_im_user_id=:bound_im_user_id
        AND seenical_session_id=:seenical_session_id FOR UPDATE'''), params).mappings().first()


def handle(app_id, actor, data, save=False):
    import lanying_agent_tools as tools
    try:
        bindings = tools.list_seenical_conversations(app_id, actor)
        if bindings.get('result') != 'ok':
            raise ValueError('Conversation is unavailable')
        by_id = {item['seenical_session_id']: item for item in bindings['data']['list']}
        params = {'app_id': str(app_id), 'bound_im_user_id': str(actor.get('im_user_id', ''))}
        engine = storage.get_engine()
        if engine is None:
            raise RuntimeError('Configuration storage is disabled')
        if save:
            if set(data) - {'seenical_session_id', 'configuration', 'initial_configuration',
                            'create_only', 'expected_session_prompt', 'expected_knowledge_notifications', 'expected_collection'}:
                raise ValueError('Invalid conversation configuration fields')
            create_only = data.get('create_only', False)
            if type(create_only) is not bool or (create_only and 'initial_configuration' in data):
                raise ValueError('Invalid conversation configuration migration')
            session_id = str(data.get('seenical_session_id', ''))
            binding = by_id.get(session_id)
            if not binding or tools._validate_seenical_conversation(app_id, actor, binding).get('result') != 'ok':
                raise ValueError('Conversation is unavailable')
            changes = data.get('configuration')
            initial = data.get('initial_configuration', {})
            if (not isinstance(changes, dict) or not changes or not isinstance(initial, dict)
                    or '_grants' in initial or '_grants' in changes):
                raise ValueError('Invalid conversation configuration fields')
            import lanying_intake_library as intake
            if DEFAULT_ACTION.intersection(initial):
                raise ValueError('Invalid initial default action')
            if DEFAULT_ACTION.intersection(changes):
                if create_only or not intake.collaboration(app_id):
                    raise ValueError('Default action unavailable')
                check_default(app_id, binding, changes, by_id)
            if COLLECTION.intersection(initial):
                raise ValueError('Invalid initial collection settings')
            collecting = bool(COLLECTION.intersection(changes))
            if collecting != ('expected_collection' in data):
                raise ValueError('Reload the collection settings.')
            if collecting:
                from lanying_intake_sessions import validate_collection
                if create_only or not intake.collaboration(app_id):
                    raise ValueError('Collection unavailable')
                validate_collection(app_id, binding, changes)
            subscribed = 'knowledgeNotifications' in changes
            if ('knowledgeNotifications' in initial or subscribed != ('expected_knowledge_notifications' in data)
                    or (subscribed and (create_only or not intake.enabled(app_id)
                                         or binding.get('conversation_type') != 'GROUPCHAT'))):
                raise ValueError('Invalid knowledge subscription')
            expected_prompt = data.get('expected_session_prompt')
            if 'expected_session_prompt' in data and (
                    not isinstance(expected_prompt, str) or len(expected_prompt) > 5000
                    or create_only or 'sessionPrompt' not in changes):
                raise ValueError('Invalid writing preference update')
            params['seenical_session_id'] = session_id
            if create_only:
                try:
                    configuration = validate_configuration(changes)
                except ValueError as error:
                    # Only a validated conversation may open its retained legacy
                    # draft for correction. No invalid settings are persisted.
                    logging.info('Seenical legacy configuration needs correction | app_id:%s | session_id:%s | reason:%s',
                                 app_id, session_id, str(error))
                    return {'result': 'ok', 'data': {'seenical_session_id': session_id,
                                                    'migration_status': 'needs_correction'}}
                params['configuration'] = json.dumps(configuration, ensure_ascii=False)
                with engine.begin() as conn:
                    # The unique key arbitrates first migration across browsers/nodes.
                    # Never replace a saved row, even when the earlier GET was empty.
                    conn.execute(text('''INSERT INTO seenical_conversation_configuration
                        (app_id, seenical_session_id, bound_im_user_id, configuration)
                        VALUES (:app_id, :seenical_session_id, :bound_im_user_id, :configuration)
                        ON DUPLICATE KEY UPDATE configuration=configuration'''), params)
                    row = locked_configuration(conn, params)
                    configuration = json.loads(row['configuration'])
                    configuration.pop('_grants', None)
                logging.info('Seenical legacy configuration synchronized | app_id:%s | session_id:%s', app_id, session_id)
                return {'result': 'ok', 'data': {'seenical_session_id': session_id, 'configuration': configuration}}
            with engine.begin() as conn:
                row = locked_configuration(conn, params)
                # Initial values are only used for the first save. Compare the
                # previous preference before applying any fields in this update.
                current = json.loads(row['configuration']) if row else initial
                if collecting and (current.get('collectImFiles') is False or
                                   data['expected_collection'] != {k: current[k] for k in COLLECTION if k in current}):
                    raise ValueError('Collection settings changed. Reload and try again.')
                if expected_prompt is not None and current.get('sessionPrompt', '') != expected_prompt:
                    raise ValueError(WRITING_PREFERENCES_CONFLICT)
                grants = current.pop('_grants', {})
                configuration = validate_configuration(dict(current, **changes))
                if subscribed:
                    if data['expected_knowledge_notifications'] != current.get('knowledgeNotifications', []):
                        raise ValueError('Knowledge subscriptions changed. Reload and try again.')
                    previous_grants = grants
                    grants = intake.grants_for(app_id, binding['conversation_id'], changes['knowledgeNotifications'], grants)
                stored = dict(configuration, _grants=grants) if grants else configuration
                params['configuration'] = json.dumps(stored, ensure_ascii=False)
                insert = '''INSERT INTO seenical_conversation_configuration
                    (app_id, seenical_session_id, bound_im_user_id, configuration)
                    VALUES (:app_id, :seenical_session_id, :bound_im_user_id, :configuration)'''
                try:
                    if (expected_prompt is None and not subscribed and not collecting) or row is not None:
                        insert += ' ON DUPLICATE KEY UPDATE configuration=VALUES(configuration)'
                    conn.execute(text(insert), params)
                except IntegrityError:
                    if collecting:
                        raise ValueError('Collection settings changed. Reload and try again.')
                    if subscribed:
                        raise ValueError('Knowledge subscriptions changed. Reload and try again.')
                    if expected_prompt is not None:
                        raise ValueError(WRITING_PREFERENCES_CONFLICT)
                    raise
            if subscribed:
                intake.revoke(app_id, session_id, params['bound_im_user_id'], previous_grants, grants)
            return {'result': 'ok', 'data': {'seenical_session_id': session_id, 'configuration': configuration}}
        session_id = data.get('seenical_session_id')
        if set(data) - {'seenical_session_id'} or (session_id is not None and not isinstance(session_id, str)):
            raise ValueError('Invalid conversation configuration fields')
        if session_id is not None:
            binding = by_id.get(session_id)
            if not binding or tools._validate_seenical_conversation(app_id, actor, binding).get('result') != 'ok':
                raise ValueError('Conversation is unavailable')
            params['seenical_session_id'] = session_id
        with engine.connect() as conn:
            rows = conn.execute(text('''SELECT seenical_session_id, configuration
                FROM seenical_conversation_configuration
                WHERE app_id=:app_id AND bound_im_user_id=:bound_im_user_id'''
                + (' AND seenical_session_id=:seenical_session_id' if session_id is not None else '')), params).mappings().all()
        values = []
        unavailable = []
        for row in rows:
            binding = by_id.get(row['seenical_session_id'])
            if not binding:
                continue
            try:
                valid = session_id is not None or tools._validate_seenical_conversation(app_id, actor, binding).get('result') == 'ok'
            except Exception as error:
                logging.warning('Seenical configuration access check failed | app_id:%s | session_id:%s | error_type:%s',
                                app_id, row['seenical_session_id'], type(error).__name__)
                valid = False
            if valid:
                values.append({'seenical_session_id': row['seenical_session_id'],
                               'configuration': json.loads(row['configuration'])})
                config = values[-1]['configuration']
                grants = config.pop('_grants', {})
                if 'knowledgeNotifications' in config:
                    # Preserve the saved identity even after deletion, so it can be removed.
                    values[-1]['notification_accounts'] = [
                        dict(embedding_uuid=uid, im_user_id=g['sender']) for uid, g in grants.items()
                        if uid in config['knowledgeNotifications'] and g['group'] == binding.get('conversation_id')]
            else:
                unavailable.append(row['seenical_session_id'])
        return {'result': 'ok', 'data': {'list': values, 'unavailable_session_ids': unavailable}}
    except ValueError as error:
        if save and isinstance(data, dict) and data.get('create_only') is True:
            logging.warning('Seenical legacy configuration migration rejected | app_id:%s | reason:%s', app_id, str(error))
        return {'result': 'error', 'message': str(error)}
    except Exception as error:
        # Database exceptions can contain prompt text in bound parameters.
        logging.error('Seenical configuration storage failed | app_id:%s | error_type:%s', app_id, type(error).__name__)
        return {'result': 'error', 'message': 'Conversation configuration storage is unavailable'}
