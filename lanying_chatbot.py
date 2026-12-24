import logging
import lanying_redis
import time
import json
import lanying_ai_capsule
import lanying_config
from datetime import datetime
import lanying_im_api
import lanying_utils
import lanying_oss
import lanying_agent_tools_storage
import os
from redis.exceptions import WatchError


def _agent_revision_snapshot(app_id, chatbot_info):
    preset = chatbot_info.get('preset', {})
    if not isinstance(preset, dict):
        try:
            preset = json.loads(preset or '{}')
        except (TypeError, ValueError):
            preset = {}
    system_prompt = ''
    for message in preset.get('messages', []):
        if message.get('role') in ['system', 'developer']:
            system_prompt = str(message.get('content', ''))
            break
    from lanying_ai_plugin import get_ai_plugin_bind_relation
    relation = get_ai_plugin_bind_relation(app_id)
    return {
        'chatbot_id': str(chatbot_info.get('chatbot_id', '')),
        'name': chatbot_info.get('name', ''),
        'model': preset.get('model', ''),
        'vendor': preset.get('vendor', ''),
        'system_prompt': system_prompt,
        'plugin_ids': [
            str(value) for value in relation.get(chatbot_info.get('name', ''), [])
        ],
        'revision': int(chatbot_info.get('agent_tools_revision', 0) or 0),
    }

def _check_im_user_setting_result(action, result):
    if isinstance(result, dict) and result.get('code') == 200:
        return {'result': 'ok'}
    message = ''
    if isinstance(result, dict):
        message = str(result.get('message') or result.get('msg') or result)
    if message == '':
        message = 'bad result'
    return {'result': 'error', 'message': f'{action} failed: {message}'}

def parse_access_list(access_list_str):
    if access_list_str is None:
        return []
    integer_access_list = []
    access_items = str(access_list_str).replace(',', ' ').split()
    for item in access_items:
        item_str = str(item).strip()
        if item_str == '':
            continue
        try:
            integer_access_list.append(int(item_str))
        except Exception:
            logging.info(f"parse_access_list skip invalid user_id: {item}")
    return integer_access_list

def normalize_show_in_support(access_type, show_in_support=None):
    normalized_access_type = str(access_type or 'public')
    if normalized_access_type == 'friend':
        return 'off'
    if show_in_support is None:
        return 'on'
    value = str(show_in_support).strip().lower()
    return 'off' if value == 'off' else 'on'

def init_chatbot_im_user_setting(app_id, old_chatbot_info, chatbot_info):
    chatbot_id = str(chatbot_info.get('chatbot_id', ''))
    user_id = chatbot_info.get('user_id')
    access_type = str(chatbot_info.get('access_type', 'public'))
    access_list = str(chatbot_info.get('access_list', ''))
    old_user_id = ''
    old_access_type = ''
    old_access_list = ''
    if isinstance(old_chatbot_info, dict):
        old_user_id = str(old_chatbot_info.get('user_id', ''))
        old_access_type = str(old_chatbot_info.get('access_type', 'public'))
        old_access_list = str(old_chatbot_info.get('access_list', ''))
    if old_chatbot_info is not None and str(user_id) == old_user_id and access_type == old_access_type and access_list == old_access_list:
        return {'result': 'ok'}
    logging.info(
        f"init_chatbot_im_user_setting start | app_id:{app_id}, chatbot_id:{chatbot_id}, "
        f"user_id:{user_id}, access_type:{access_type}, access_list:{access_list}, "
        f"old_user_id:{old_user_id}, old_access_type:{old_access_type}, old_access_list:{old_access_list}"
    )
    if old_chatbot_info is None or str(user_id) != old_user_id or access_type != old_access_type:
        if access_type == 'friend':
            stranger_chat_result = lanying_im_api.set_user_stranger_chat(app_id, user_id, 2)
            check_result = _check_im_user_setting_result('set_user_stranger_chat', stranger_chat_result)
            if check_result['result'] == 'error':
                logging.info(
                    f"init_chatbot_im_user_setting failed | app_id:{app_id}, chatbot_id:{chatbot_id}, "
                    f"user_id:{user_id}, access_type:{access_type}, action:set_user_stranger_chat, result:{stranger_chat_result}"
                )
                return check_result
            auth_mode_result = lanying_im_api.set_auth_mode(app_id, user_id, 1)
            check_result = _check_im_user_setting_result('set_auth_mode', auth_mode_result)
            if check_result['result'] == 'error':
                logging.info(
                    f"init_chatbot_im_user_setting failed | app_id:{app_id}, chatbot_id:{chatbot_id}, "
                    f"user_id:{user_id}, access_type:{access_type}, action:set_auth_mode, result:{auth_mode_result}"
                )
                return check_result
        else:
            stranger_chat_result = lanying_im_api.set_user_stranger_chat(app_id, user_id, 1)
            check_result = _check_im_user_setting_result('set_user_stranger_chat', stranger_chat_result)
            if check_result['result'] == 'error':
                logging.info(
                    f"init_chatbot_im_user_setting failed | app_id:{app_id}, chatbot_id:{chatbot_id}, "
                    f"user_id:{user_id}, access_type:{access_type}, action:set_user_stranger_chat, result:{stranger_chat_result}"
                )
                return check_result
    if access_type == 'friend' and (access_list != old_access_list or str(user_id) != old_user_id or access_type != old_access_type):
        access_items = parse_access_list(access_list)
        old_access_items = []
        if str(user_id) == old_user_id and access_type == old_access_type:
            old_access_items = parse_access_list(old_access_list)
        access_set = set(access_items)
        old_access_set = set(old_access_items)
        add_access_list = [item for item in access_items if item not in old_access_set]
        remove_access_list = [item for item in old_access_items if item not in access_set]
        logging.info(
            f"init_chatbot_im_user_setting access_list diff | app_id:{app_id}, chatbot_id:{chatbot_id}, "
            f"add_access_list:{add_access_list}, remove_access_list:{remove_access_list}"
        )
        for add_user_id in add_access_list:
            try:
                result = lanying_im_api.admin_add_roster_direct(app_id, user_id, [int(add_user_id)])
                logging.info(
                    f"init_chatbot_im_user_setting admin_add_roster_direct | "
                    f"app_id:{app_id}, user_id:{user_id}, add_user_id:{add_user_id}, result:{result}"
                )
            except Exception:
                logging.exception("admin_add_roster_direct failed")
        for remove_user_id in remove_access_list:
            try:
                result = lanying_im_api.roster_delete(app_id, user_id, remove_user_id)
                logging.info(
                    f"init_chatbot_im_user_setting roster_delete | "
                    f"app_id:{app_id}, user_id:{user_id}, remove_user_id:{remove_user_id}, result:{result}"
                )
            except Exception:
                logging.exception("roster_delete failed")
    return {'result': 'ok'}

def initial_paige_key(app_id):
    return f"lanying-connector:seenical-initial-agent:{app_id}"


def store_initial_paige(redis, app_id, chatbot_id, fields, capsule_id):
    receipt = initial_paige_key(app_id)
    users = user_chatbot_id_key(app_id)
    names = name_chatbot_id_key(app_id)
    with redis.pipeline(transaction=True) as pipe:
        try:
            pipe.watch(receipt, users, names)
            imported_id = lanying_redis.redis_get(pipe, receipt)
            if imported_id:
                return {'result': 'ok', 'data': {'id': imported_id}}
            if pipe.hget(users, fields['user_id']) or pipe.hget(names, fields['name']):
                return {'result': 'error', 'message': 'Agent identity already in use'}
            pipe.multi()
            pipe.hmset(get_chatbot_key(app_id, chatbot_id), fields)
            pipe.hset(users, fields['user_id'], chatbot_id)
            pipe.hset(names, fields['name'], chatbot_id)
            pipe.rpush(get_chatbot_ids_key(app_id), chatbot_id)
            pipe.hset(lanying_ai_capsule.capsule_app_ids_key(capsule_id), chatbot_id, app_id)
            pipe.set(receipt, chatbot_id)
            pipe.execute()
        except WatchError:
            imported_id = lanying_redis.redis_get(redis, receipt)
            if imported_id:
                return {'result': 'ok', 'data': {'id': imported_id}}
            return {'result': 'error', 'message': 'Initial Agent changed; retry'}
    return None


def prepare_initial_paige_im_profile(app_id, user_id, desc, nickname, welcome_message, link_profile, avatar):
    try:
        admin_token = lanying_config.get_lanying_admin_token(app_id, fresh=True)
        if not admin_token:
            return False
        private_info = json.dumps({'welcome_message': welcome_message}, ensure_ascii=False) if welcome_message else ''
        public_info = (json.dumps({'manufacturer': maybe_restore_bad_business_key(dict(link_profile))}, ensure_ascii=False)
                       if link_profile else '')
        profile = lanying_im_api.set_user_profile(app_id, user_id, desc, nickname, private_info, public_info, admin_token=admin_token)
        if not isinstance(profile, dict) or profile.get('code') != 200:
            return False
        if profile.get('data') is not True:
            # Ratel can report zero changed rows when a previous request already wrote the same profile.
            current = lanying_im_api.get_user_profile_with_token(app_id, user_id, admin_token)
            if not isinstance(current, dict) or current.get('code') != 200 or not isinstance(current.get('data'), dict):
                return False
            expected = {'description': desc, 'nick_name': nickname, 'private_info': private_info, 'public_info': public_info}
            if any(value and current['data'].get(key) != value for key, value in expected.items()):
                return False
        if avatar:
            result = lanying_im_api.set_user_avatar(app_id, user_id, avatar, admin_token=admin_token)
            return isinstance(result, dict) and result.get('code') == 200 and result.get('data') is True
        return True
    except Exception as error:
        logging.warning("Initial Paige IM profile failed | app_id:%s user_id:%s error_type:%s",
                        app_id, user_id, type(error).__name__)
        return False


def create_chatbot(app_id, name, nickname, desc,  avatar, user_id, lanying_link,
                   preset, history_msg_count_max, history_msg_count_min, history_msg_size_max,
                   message_per_month_per_user, chatbot_ids, welcome_message, quota_exceed_reply_type,
                   quota_exceed_reply_msg, group_history_use_mode,
                   audio_to_text, image_vision, audio_to_text_model, link_profile, content_security, preset_protect = 'off',
                   access_type='public', access_list='', show_in_support=None, initial_capsule_id=None):
    logging.info(f"start create chatbot: app_id={app_id}, name={name}, user_id={user_id}")
    now = int(time.time())
    conflict = None
    if get_user_chatbot_id(app_id, user_id):
        conflict = 'user id already bind another chatbot'
    elif get_name_chatbot_id(app_id, name):
        conflict = 'name already exist'
    if conflict:
        if initial_capsule_id:
            imported_id = lanying_redis.redis_get(lanying_redis.get_redis_connection(), initial_paige_key(app_id))
            if imported_id:
                return {'result': 'ok', 'data': {'id': imported_id}}
        return {'result': 'error', 'message': conflict}
    if nickname == '':
        nickname = name
    if initial_capsule_id and not prepare_initial_paige_im_profile(
            app_id, user_id, desc, nickname, welcome_message, link_profile, avatar):
        return {'result': 'error', 'message': 'Unable to prepare the initial Agent profile; retry'}
    chatbot_id = generate_chatbot_id()
    capsule_id = lanying_ai_capsule.generate_capsule_id(app_id, chatbot_id)
    show_in_support = normalize_show_in_support(access_type, show_in_support)
    redis = lanying_redis.get_redis_connection()
    fields = {
        "chatbot_id": chatbot_id,
        "create_time": now,
        "app_id": app_id,
        "name": name,
        "nickname": nickname,
        "desc": desc,
        "avatar": avatar,
        "user_id": user_id,
        "lanying_link": lanying_link,
        "preset": json.dumps(preset, ensure_ascii=False),
        "history_msg_count_max": history_msg_count_max,
        "history_msg_count_min": history_msg_count_min,
        "history_msg_size_max": history_msg_size_max,
        "message_per_month_per_user": message_per_month_per_user,
        "chatbot_ids": json.dumps(chatbot_ids, ensure_ascii=False),
        "capsule_id": capsule_id,
        'welcome_message': welcome_message,
        "quota_exceed_reply_type": quota_exceed_reply_type,
        "quota_exceed_reply_msg": quota_exceed_reply_msg,
        "group_history_use_mode": group_history_use_mode,
        "audio_to_text": audio_to_text,
        "image_vision": image_vision,
        "audio_to_text_model": audio_to_text_model,
        "link_profile": json.dumps(link_profile, ensure_ascii=False),
        "content_security": content_security,
        "preset_protect": preset_protect,
        "access_type": access_type,
        "access_list": access_list,
        "show_in_support": show_in_support,
        "agent_tools_revision": 0
    }
    if initial_capsule_id:
        fields.update(linked_capsule_id=initial_capsule_id, cycle_type='month', price=0)
        result = store_initial_paige(redis, app_id, chatbot_id, fields, initial_capsule_id)
        return result or {'result': 'ok', 'data': {'id': chatbot_id}}
    redis.hmset(get_chatbot_key(app_id, chatbot_id), fields)
    redis.rpush(get_chatbot_ids_key(app_id), chatbot_id)
    set_user_chatbot_id(app_id, user_id, chatbot_id)
    set_name_chatbot_id(app_id, name, chatbot_id)
    try:
        private_info = ''
        if len(welcome_message) > 0:
            private_info = json.dumps({"welcome_message":welcome_message},ensure_ascii=False)
        public_info = ''
        if len(link_profile) > 0:
            public_info = json.dumps({'manufacturer': maybe_restore_bad_business_key(link_profile)}, ensure_ascii=False)
        lanying_im_api.set_user_profile(app_id, user_id, desc, nickname, private_info, public_info)
    except Exception as e:
        logging.exception(e)
    try:
        lanying_im_api.set_user_avatar(app_id, user_id, avatar)
    except Exception as e:
        logging.exception(e)
    return {'result':'ok', 'data':{'id':chatbot_id}}

def check_capsule_price(cycle_type, price, capsule):
    if cycle_type not in ["month", "year"]:
        return {'result': 'error', 'message': 'cycle_type must be month or year'}
    if cycle_type == 'month' and price != capsule['month_price']:
        return {'result': 'error', 'message': 'month_price changed'}
    if cycle_type == 'year' and price != capsule['year_price']:
        return {'result': 'error', 'message': 'year_price changed'}
    return {'result': 'ok'}

def check_create_chatbot_from_capsule(app_id, capsule_id, password, cycle_type, price):
    capsule = lanying_ai_capsule.get_capsule(capsule_id)
    if capsule is None:
        return {'result': 'error', 'message': 'capsule not exist'}
    if capsule['status'] != 'normal':
        return {'result': 'error', 'message': 'capsule status not normal'}
    if capsule['password'] != '' and capsule['password'] != password:
        return {'result': 'error', 'message': 'capsule password not right'}
    check_res = check_capsule_price(cycle_type, price, capsule)
    if check_res['result'] == 'error':
        return check_res
    capsule_app_id = capsule['app_id']
    capsule_chatbot_id = capsule['chatbot_id']
    capsule_chatbot = get_chatbot(capsule_app_id, capsule_chatbot_id)
    if capsule_chatbot is None:
        return {'result': 'error', 'message': 'capsule chatbot not exist'}
    return {'result': 'ok', 'data': {'success': True}}

def create_chatbot_from_capsule(app_id, capsule_id, password, cycle_type, price, user_id, lanying_link, initial_paige=False):
    capsule = lanying_ai_capsule.get_capsule(capsule_id)
    if capsule is None:
        return {'result': 'error', 'message': 'capsule not exist'}
    if capsule['status'] != 'normal':
        return {'result': 'error', 'message': 'capsule status not normal'}
    if capsule['password'] != '' and capsule['password'] != password:
        return {'result': 'error', 'message': 'capsule password not right'}
    check_res = check_capsule_price(cycle_type, price, capsule)
    if check_res['result'] == 'error':
        return check_res
    if initial_paige:
        redis = lanying_redis.get_redis_connection()
        imported_id = lanying_redis.redis_get(redis, initial_paige_key(app_id))
        if imported_id:
            return {'result': 'ok', 'data': {'id': imported_id}}
    capsule_app_id = capsule['app_id']
    capsule_chatbot_id = capsule['chatbot_id']
    capsule_chatbot = get_chatbot_with_profile(capsule_app_id, capsule_chatbot_id)
    if capsule_chatbot is None:
        return {'result': 'error', 'message': 'capsule chatbot not exist'}
    # Only Seenical's initial import owns the Paige identity; other imports keep the source names.
    name = 'paige' if initial_paige else capsule_chatbot['name']
    nickname = 'Paige' if initial_paige else capsule_chatbot.get('nickname', name)
    if get_name_chatbot_id(app_id, name):
        timestr = datetime.now().strftime('%Y%m%d%H%M%S')
        name = f"{name}_{timestr}"
    avatar = capsule_chatbot.get('avatar','')
    welcome_message = capsule_chatbot.get('welcome_message','')
    audio_to_text = capsule_chatbot.get('audio_to_text','')
    image_vision = capsule_chatbot.get('image_vision','')
    audio_to_text_model = capsule_chatbot.get('audio_to_text_model', '')
    quota_exceed_reply_type = capsule_chatbot.get('quota_exceed_reply_type', 'capsule')
    quota_exceed_reply_msg = capsule_chatbot.get('quota_exceed_reply_msg', '')
    group_history_use_mode = capsule_chatbot.get('group_history_use_mode', 'all')
    link_profile = capsule_chatbot.get('link_profile', {})
    preset_protect = capsule['preset_protect']
    preset = capsule_chatbot['preset']
    if preset_protect == 'on':
        preset['messages'] = []
    content_security = 'on'
    create_result = create_chatbot(app_id, name, nickname, capsule_chatbot['desc'], avatar, user_id, lanying_link,
                                   preset, capsule_chatbot['history_msg_count_max'],
                                   capsule_chatbot['history_msg_count_min'], capsule_chatbot['history_msg_size_max'],
                                   capsule_chatbot['message_per_month_per_user'], [],
                                   welcome_message, quota_exceed_reply_type, quota_exceed_reply_msg, group_history_use_mode,
                                   audio_to_text, image_vision, audio_to_text_model, link_profile, content_security, preset_protect,
                                   show_in_support='off', initial_capsule_id=capsule_id if initial_paige else None)
    if initial_paige or create_result['result'] != 'ok':
        return create_result
    new_chatbot_id = create_result['data']['id']
    set_chatbot_field(app_id, new_chatbot_id, "linked_capsule_id", capsule_id)
    set_chatbot_field(app_id, new_chatbot_id, "cycle_type", cycle_type)
    set_chatbot_field(app_id, new_chatbot_id, "price", price)
    lanying_ai_capsule.add_capsule_app_id(capsule_id, app_id, new_chatbot_id)
    return create_result

def check_create_chatbot_from_publish_capsule(app_id, capsule_id, cycle_type, price):
    capsule = lanying_ai_capsule.get_publish_capsule(capsule_id)
    if capsule is None:
        return {'result': 'error', 'message': 'capsule not exist'}
    origin_capsule = lanying_ai_capsule.get_capsule(capsule_id)
    if origin_capsule is None:
        return {'result': 'error', 'message': 'capsule not exist'}
    check_res = check_capsule_price(cycle_type, price, origin_capsule)
    if check_res['result'] == 'error':
        return check_res
    capsule_app_id = capsule['app_id']
    capsule_chatbot_id = capsule['chatbot_id']
    capsule_chatbot = get_chatbot(capsule_app_id, capsule_chatbot_id)
    if capsule_chatbot is None:
        return {'result': 'error', 'message': 'capsule chatbot not exist'}
    return {'result': 'ok', 'data': {'success': True}}

def create_chatbot_from_publish_capsule(app_id, capsule_id, cycle_type, price, user_id, lanying_link):
    capsule = lanying_ai_capsule.get_publish_capsule(capsule_id)
    if capsule is None:
        return {'result': 'error', 'message': 'capsule not exist'}
    origin_capsule = lanying_ai_capsule.get_capsule(capsule_id)
    if origin_capsule is None:
        return {'result': 'error', 'message': 'capsule not exist'}
    check_res = check_capsule_price(cycle_type, price, origin_capsule)
    if check_res['result'] == 'error':
        return check_res
    capsule_app_id = capsule['app_id']
    capsule_chatbot_id = capsule['chatbot_id']
    capsule_chatbot = get_chatbot_with_profile(capsule_app_id, capsule_chatbot_id)
    if capsule_chatbot is None:
        return {'result': 'error', 'message': 'capsule chatbot not exist'}
    name = capsule_chatbot['name']
    nickname = capsule_chatbot.get('nickname', '')
    if nickname == '':
        nickname = capsule.get('name', '')
    if nickname == '':
        nickname = name
    desc = capsule_chatbot.get('desc', '')
    if desc == '':
        desc = capsule.get('desc', '')
    if get_name_chatbot_id(app_id, name):
        timestr = datetime.now().strftime('%Y%m%d%H%M%S')
        name = f"{name}_{timestr}"
    avatar = capsule_chatbot.get('avatar','')
    welcome_message = capsule_chatbot.get('welcome_message','')
    quota_exceed_reply_type = capsule_chatbot.get('quota_exceed_reply_type', 'capsule')
    quota_exceed_reply_msg = capsule_chatbot.get('quota_exceed_reply_msg', '')
    group_history_use_mode = capsule_chatbot.get('group_history_use_mode', 'all')
    audio_to_text = capsule_chatbot.get('audio_to_text','')
    image_vision = capsule_chatbot.get('image_vision','')
    audio_to_text_model = capsule_chatbot.get('audio_to_text_model', '')
    link_profile = capsule_chatbot.get('link_profile', {})
    # The shared capsule owns protection. Honor older protected store records too.
    preset_protect = 'on' if capsule.get('preset_protect') == 'on' else origin_capsule['preset_protect']
    preset = capsule_chatbot['preset']
    if preset_protect == 'on':
        preset['messages'] = []
    content_security = 'on'
    create_result = create_chatbot(app_id, name, nickname, capsule_chatbot['desc'], avatar, user_id, lanying_link,
                                   preset, capsule_chatbot['history_msg_count_max'],
                                   capsule_chatbot['history_msg_count_min'], capsule_chatbot['history_msg_size_max'],
                                   capsule_chatbot['message_per_month_per_user'], [],
                                   welcome_message, quota_exceed_reply_type, quota_exceed_reply_msg, group_history_use_mode,
                                   audio_to_text, image_vision, audio_to_text_model, link_profile, content_security, preset_protect,
                                   show_in_support='off')
    if create_result['result'] != 'ok':
        return create_result
    new_chatbot_id = create_result['data']['id']
    set_chatbot_field(app_id, new_chatbot_id, "linked_publish_capsule_id", capsule_id)
    set_chatbot_field(app_id, new_chatbot_id, "cycle_type", cycle_type)
    set_chatbot_field(app_id, new_chatbot_id, "price", price)
    lanying_ai_capsule.add_capsule_app_id(capsule_id, app_id, new_chatbot_id)
    return create_result

def set_chatbot_field(app_id, chatbot_id, field, value):
    redis = lanying_redis.get_redis_connection()
    redis.hset(get_chatbot_key(app_id, chatbot_id), field, value)

def delete_chatbot(app_id, chatbot_id):
    chatbot_info = get_chatbot(app_id, chatbot_id)
    if chatbot_info is None:
        return {'result': 'error', 'message': 'chatbot not exist'}
    redis = lanying_redis.get_redis_connection()
    user_id = chatbot_info.get('user_id')
    name = chatbot_info.get('name')
    del_user_chatbot_id(app_id, user_id)
    del_name_chatbot_id(app_id, name)
    redis.lrem(get_chatbot_ids_key(app_id), 1, chatbot_id)
    return {'result':'ok', 'data':{}}

def delete_chatbots(app_id):
    chatbots = list_chatbots(app_id)
    for chatbot in chatbots:
        chatbot_id = chatbot.get('chatbot_id')
        delete_chatbot(app_id, chatbot_id)
    return {'result':'ok', 'data':{}}

def configure_chatbot(app_id, account_status, account_type, verification_level, chatbot_id, name,nickname, desc, avatar, user_id, lanying_link,
                      preset, history_msg_count_max, history_msg_count_min, history_msg_size_max,
                      message_per_month_per_user, chatbot_ids, welcome_message, quota_exceed_reply_type,
                      quota_exceed_reply_msg, group_history_use_mode,
                      audio_to_text, image_vision, audio_to_text_model, link_profile, content_security, access_type='public', access_list='',
                      show_in_support=None):
    logging.info(f"start configure chatbot: app_id={app_id}, account_status={account_status}, account_type={account_type}, verification_level={verification_level}, chatbot_id={chatbot_id}, name={name}, user_id={user_id}, lanying_link={lanying_link}, preset={preset}, quota_exceed_reply_type={quota_exceed_reply_type}, quota_exceed_reply_msg={quota_exceed_reply_msg}, group_history_use_mode={group_history_use_mode}")
    chatbot_info = get_chatbot(app_id, chatbot_id)
    if not chatbot_info:
        return {'result':'error', 'message': 'chatbot not exist'}
    old_user_id = chatbot_info.get('user_id')
    old_name = chatbot_info.get('name')
    if old_user_id != user_id:
        if get_user_chatbot_id(app_id, user_id):
            return {'result':'error', 'message': 'user id already bind another chatbot'}
    if old_name != name:
        if get_name_chatbot_id(app_id, name):
            return {'result':'error', 'message': 'name already exist'}
    if content_security == 'off':
        if account_status != '1':
            return {'result':'error', 'message': 'content_security closed need account verify'}
        if account_type == 'personal' and verification_level != 'advanced':
            return {'result':'error', 'message': 'content_security closed need account advanced verify'}
    current_revision = int(chatbot_info.get('agent_tools_revision', 0) or 0)
    if lanying_agent_tools_storage.should_save_config_revision(
            app_id, chatbot_id):
        try:
            saved = lanying_agent_tools_storage.save_seenical_config_revision(
                app_id, 'agent', chatbot_id, current_revision,
                _agent_revision_snapshot(app_id, chatbot_info), '')
        except Exception:
            logging.exception('failed to save Seenical Agent revision')
            saved = {'result': 'error'}
        if saved.get('result') != 'ok':
            return {'result': 'error', 'message': 'configuration revision could not be saved'}
    show_in_support = normalize_show_in_support(access_type, show_in_support)
    redis = lanying_redis.get_redis_connection()
    chatbot_key = get_chatbot_key(app_id, chatbot_id)
    pipe = redis.pipeline(transaction=True)
    try:
        pipe.watch(chatbot_key)
        if int(pipe.hget(chatbot_key, 'agent_tools_revision') or 0) != current_revision:
            pipe.unwatch()
            return {'result': 'error', 'message': 'chatbot revision changed'}
    except Exception:
        return {'result': 'error', 'message': 'chatbot revision changed'}
    proposed_chatbot = {
        'chatbot_id': chatbot_id,
        'user_id': user_id,
        'access_type': access_type,
        'access_list': access_list,
    }
    setting_result = init_chatbot_im_user_setting(
        app_id, chatbot_info, proposed_chatbot)
    if setting_result['result'] == 'error':
        pipe.unwatch()
        return setting_result
    fields = {
        "name": name,
        "desc": desc,
        "nickname": nickname,
        "avatar": avatar,
        "user_id": user_id,
        "lanying_link": lanying_link,
        "preset": json.dumps(preset, ensure_ascii=False),
        "history_msg_count_max": history_msg_count_max,
        "history_msg_count_min": history_msg_count_min,
        "history_msg_size_max": history_msg_size_max,
        "message_per_month_per_user": message_per_month_per_user,
        "chatbot_ids": json.dumps(chatbot_ids, ensure_ascii=False),
        'welcome_message': welcome_message,
        "quota_exceed_reply_type": quota_exceed_reply_type,
        "quota_exceed_reply_msg": quota_exceed_reply_msg,
        "group_history_use_mode": group_history_use_mode,
        "audio_to_text": audio_to_text,
        "image_vision": image_vision,
        "audio_to_text_model": audio_to_text_model,
        "link_profile": json.dumps(link_profile, ensure_ascii=False),
        "content_security": content_security,
        "access_type": access_type,
        "access_list": access_list,
        "show_in_support": show_in_support,
    }
    try:
        pipe.multi()
        pipe.hmset(chatbot_key, fields)
        pipe.hset(chatbot_key, 'agent_tools_revision', current_revision + 1)
        pipe.execute()
    except Exception:
        latest = get_chatbot(app_id, chatbot_id)
        if latest:
            init_chatbot_im_user_setting(app_id, proposed_chatbot, latest)
        return {'result': 'error', 'message': 'chatbot revision changed'}
    if old_user_id != user_id:
        if old_user_id:
            del_user_chatbot_id(app_id, old_user_id)
        set_user_chatbot_id(app_id, user_id, chatbot_id)
    if old_name != name:
        del_name_chatbot_id(app_id, old_name)
        set_name_chatbot_id(app_id, name, chatbot_id)
    if desc != chatbot_info.get('desc', '') or nickname != chatbot_info.get('nickname', '') or welcome_message !=  chatbot_info.get('welcome_message', '') or link_profile != chatbot_info['link_profile']:
        try:
            private_info = {}
            public_info = {}
            try:
                profile = lanying_im_api.get_user_profile(app_id, user_id)
                private_info = lanying_utils.safe_json_loads(profile["data"].get('private_info', '{}'))
                public_info = lanying_utils.safe_json_loads(profile["data"].get('public_info', '{}'))
            except Exception as ee:
                logging.exception(ee)
            private_info['welcome_message'] = welcome_message
            private_info_str =  json.dumps(private_info, ensure_ascii=False)
            public_info['manufacturer'] = maybe_restore_bad_business_key(link_profile)
            public_info_str =  json.dumps(public_info, ensure_ascii=False)
            lanying_im_api.set_user_profile(app_id, user_id, desc, nickname, private_info_str, public_info_str)
        except Exception as e:
            logging.exception(e)
            pass
    if avatar != chatbot_info.get('avatar', ''):
        try:
            lanying_im_api.set_user_avatar(app_id, user_id, avatar)
        except Exception as e:
            logging.exception(e)
            pass
    return {'result':'ok', 'data':{'success': True}}

def delete_chatbot(app_id, chatbot_id):
    logging.info(f"start check delete chatbot: app_id={app_id}, chatbot_id={chatbot_id}")
    chatbot_info = get_chatbot(app_id, chatbot_id)
    if not chatbot_info:
        return {'result':'error', 'message': 'chatbot not exist'}
    capsule_id = chatbot_info['capsule_id']
    capsule_info = lanying_ai_capsule.get_capsule(capsule_id)
    if capsule_info:
        return {'result': 'error', 'message': 'shared chatbot cannot be deleted'}
    import lanying_seenical_materials as materials
    if materials.storage.is_enabled():
        # Fail before deleting the Agent if its durable material state cannot
        # be read. A queued reconciliation recovers a later release failure.
        materials.reference_ids(app_id, 'session', 'primary:' + str(chatbot_id))
    logging.info(f"start delete chatbot: app_id={app_id}, chatbot_id={chatbot_id}")
    chatbot_name = chatbot_info['name']
    chatbot_user_id = chatbot_info['user_id']
    redis = lanying_redis.get_redis_connection()
    redis.rename(get_chatbot_key(app_id, chatbot_id), get_deleted_chatbot_key(app_id, chatbot_id))
    redis.lrem(get_chatbot_ids_key(app_id), 0, chatbot_id)
    del_user_chatbot_id(app_id, chatbot_user_id)
    del_name_chatbot_id(app_id, chatbot_name)
    from lanying_ai_plugin import delete_chatbot_plugin_bind_relation
    delete_chatbot_plugin_bind_relation(app_id, chatbot_name)
    try:
        materials.release_chatbot_sessions(app_id, chatbot_id)
    except Exception:
        materials.enqueue(app_id)
        raise
    logging.info(f"finish delete chatbot: app_id={app_id}, chatbot_id={chatbot_id}")
    return {'result': 'ok', 'data':{
        'name': chatbot_name
    }}

def get_default_user_id(app_id):
    chatbot_ids = get_chatbot_ids(app_id)
    if len(chatbot_ids) > 0:
        chatbot = get_chatbot(app_id, chatbot_ids[0])
        return chatbot.get('user_id')
    return None

def get_chatbot_names(app_id):
    chatbot_ids = get_chatbot_ids(app_id)
    result = []
    for chatbot_id in chatbot_ids:
        info = get_chatbot(app_id, chatbot_id)
        if info:
            result.append(info.get('name'))
    return result

def get_chatbot_by_name(app_id, chatbot_ids, name):
    chatbot_id = get_name_chatbot_id(app_id, name)
    if chatbot_id in chatbot_ids:
        chatbot = get_chatbot(app_id, chatbot_id)
        return chatbot
    return None

def get_user_chatbot_id(app_id, user_id):
    redis = lanying_redis.get_redis_connection()
    return lanying_redis.redis_hget(redis, user_chatbot_id_key(app_id), user_id)

def get_chatbot_user_ids(app_id):
    redis = lanying_redis.get_redis_connection()
    return lanying_redis.redis_hkeys(redis, user_chatbot_id_key(app_id))

def set_user_chatbot_id(app_id, user_id, chatbot_id):
    redis = lanying_redis.get_redis_connection()
    redis.hset(user_chatbot_id_key(app_id), user_id, chatbot_id)

def del_user_chatbot_id(app_id, user_id):
    redis = lanying_redis.get_redis_connection()
    redis.hdel(user_chatbot_id_key(app_id), user_id)

def user_chatbot_id_key(app_id):
    return f"lanying-connector:user_chatbot_id:{app_id}"

def get_name_chatbot_id(app_id, name):
    redis = lanying_redis.get_redis_connection()
    return lanying_redis.redis_hget(redis, name_chatbot_id_key(app_id), name)

def set_name_chatbot_id(app_id, name, chatbot_id):
    redis = lanying_redis.get_redis_connection()
    redis.hset(name_chatbot_id_key(app_id), name, chatbot_id)

def del_name_chatbot_id(app_id, name):
    redis = lanying_redis.get_redis_connection()
    redis.hdel(name_chatbot_id_key(app_id), name)

def name_chatbot_id_key(app_id):
    return f"lanying-connector:name_chatbot_id:{app_id}"

def is_chatbot_mode(app_id):
    redis = lanying_redis.get_redis_connection()
    return redis.incrby(chatbot_mode_key(app_id), 0) == 1

def set_chatbot_mode(app_id, mode):
    redis = lanying_redis.get_redis_connection()
    if mode:
        redis.set(chatbot_mode_key(app_id), 1)
    else:
        redis.set(chatbot_mode_key(app_id), 0)
    return True

def chatbot_mode_key(app_id):
    return f"lanying-connector:chatbot-mode:{app_id}"

def list_chatbots(app_id):
    chatbot_ids = get_chatbot_ids(app_id)
    result = []
    for chatbot_id in chatbot_ids:
        info = get_chatbot_with_profile(app_id, chatbot_id)
        if info:
            result.append(info)
    return result

def get_chatbot_dto(app_id, chatbot_id):
    chatbot = get_chatbot_with_profile(app_id, chatbot_id)
    if chatbot:
        return {'result':'ok', 'data':chatbot}
    else:
        return {'result':'error', 'message': 'chatbot not exist'}

def get_chatbot_ids(app_id):
    redis = lanying_redis.get_redis_connection()
    list_key = get_chatbot_ids_key(app_id)
    return lanying_redis.redis_lrange(redis, list_key, 0, -1)

# def bind_embedding(app_id, type, name, value_list):
#     if type == 'embedding_list':
#         chatbot_id = name
#         chatbot_info = get_chatbot(app_id, chatbot_id)
#         if chatbot_info is None:
#             return {'result':'error', 'message': 'chatbot not exist'}
#         relation = get_embedding_bind_relation(app_id)
#         embedding_uuid_list = []
#         for embedding_uuid in value_list:
#             embedding_uuid_info = lanying_embedding.get_app_embedding_uuid_info(app_id, embedding_uuid)
#             if embedding_uuid_info:
#                 embedding_uuid_list.append(embedding_uuid)
#         relation[name] = embedding_uuid_list
#         set_embedding_bind_relation(app_id, relation)
#         return {'result':'ok', 'data':{}}
#     elif type == "chatbot_list":
#         embedding_uuid = name
#         embedding_uuid_info = lanying_embedding.get_app_embedding_uuid_info(app_id, embedding_uuid)
#         if embedding_uuid_info is None:
#             return {'result':'error', 'message':'embedding not exist'}
#         relation = get_embedding_bind_relation(app_id)
#         chatbot_ids = get_chatbot_ids(app_id)
#         for chatbot_id in chatbot_ids:
#             if chatbot_id in value_list:
#                 if chatbot_id in relation:
#                     if embedding_uuid not in relation[chatbot_id]:
#                         relation[chatbot_id].append(embedding_uuid)
#                 else:
#                     relation[chatbot_id] = [embedding_uuid]
#             else:
#                 if chatbot_id in relation:
#                     if embedding_uuid in relation[chatbot_id]:
#                         relation[chatbot_id].remove(embedding_uuid)
#         set_embedding_bind_relation(app_id, relation)
#         return {'result':'ok', 'data':{}}
#     else:
#         return {'result':'error', 'message':'bad argument: type'}

# def get_embedding_bind_relation(app_id):
#     key = embedding_bind_relation_key(app_id)
#     redis = lanying_redis.get_redis_connection()
#     str = lanying_redis.redis_get(redis, key)
#     if str:
#         return json.loads(str)
#     return {}

# def set_embedding_bind_relation(app_id, relation):
#     key = embedding_bind_relation_key(app_id)
#     redis = lanying_redis.get_redis_connection()
#     redis.set(key, json.dumps(relation, ensure_ascii=False))

# def embedding_bind_relation_key(app_id):
#     return f"lanying_connector:embedding_bind_relation:{app_id}"

class OpenClawBindingError(RuntimeError):
    pass


def get_chatbot(app_id, chatbot_id, *, strict_openclaw=False):
    redis = lanying_redis.get_redis_connection()
    key = get_chatbot_key(app_id, chatbot_id)
    info = lanying_redis.redis_hgetall(redis, key)
    if "create_time" in info:
        dto = {}
        for key,value in info.items():
            if key in ["create_time", "user_id", "history_msg_count_max", "history_msg_count_min","history_msg_size_max","message_per_month_per_user", "price"]:
                dto[key] = int(value)
            elif key in ["preset","chatbot_ids", "link_profile"]:
                dto[key] = json.loads(value)
            else:
                dto[key] = value
        if "capsule_id" not in info:
            capsule_id = lanying_ai_capsule.generate_capsule_id(app_id, chatbot_id)
            redis.hsetnx(get_chatbot_key(app_id, chatbot_id), "capsule_id", capsule_id)
            dto["capsule_id"] = capsule_id
        if 'quota_exceed_reply_type' not in dto:
            dto['quota_exceed_reply_type'] = 'capsule'
        if 'quota_exceed_reply_msg' not in dto:
            dto['quota_exceed_reply_msg'] = ''
        if 'cycle_type' not in dto:
            dto['cycle_type'] = 'month'
        if 'price' not in dto:
            dto['price'] = 0
        if 'wechat_chatbot_id' not in dto:
            dto['wechat_chatbot_id'] = ''
        if 'group_history_use_mode' not in dto:
            dto['group_history_use_mode'] = 'all'
        if 'image_vision' not in dto:
            dto['image_vision'] = 'off'
        if 'audio_to_text' not in dto:
            dto['audio_to_text'] = 'off'
        if 'audio_to_text_model' not in dto:
            dto['audio_to_text_model'] = 'whisper-1'
        if 'preset_protect' not in dto:
            dto['preset_protect'] = 'off'
        if 'link_profile' not in dto:
            dto['link_profile'] = get_default_link_profile()
        if 'content_security' not in dto:
            dto['content_security'] = 'on'
        if 'access_type' not in dto:
            dto['access_type'] = 'public'
        if 'access_list' not in dto:
            dto['access_list'] = ''
        if 'show_in_support' not in dto:
            dto['show_in_support'] = normalize_show_in_support(dto.get('access_type', 'public'))
        try:
            import lanying_openclaw
            dto['openclaw_id'] = lanying_openclaw.get_chatbot_node_id(app_id, chatbot_id) or ''
        except Exception as exc:
            if strict_openclaw:
                raise OpenClawBindingError from exc
            dto['openclaw_id'] = ''
        return dto
    return None

def get_chatbot_with_profile(app_id, chatbot_id):
    chatbot = get_chatbot(app_id, chatbot_id)
    if chatbot:
        app_id = chatbot['app_id']
        user_id = chatbot['user_id']
        try:
            result = lanying_im_api.get_user_profile(app_id, user_id)
            if result.get('code') ==  200:
                chatbot['nickname'] = result['data'].get('nick_name', '')
                chatbot['avatar'] = result['data'].get('avatar', '')
                chatbot['desc'] = result['data'].get('description', '')
                public_info = lanying_utils.safe_json_loads(result['data'].get('public_info', '{}'))
                if not isinstance(public_info, dict):
                    public_info = {}
                link_profile = public_info.get('manufacturer', {})
                if len(link_profile) == 0 or not isinstance(link_profile, dict):
                    link_profile = get_default_link_profile()
                chatbot['link_profile'] = maybe_fix_business_key(link_profile)
                if len(chatbot['avatar']) > 0:
                    try:
                        avatar_download_url = lanying_im_api.get_avatar_real_download_url(app_id,user_id, chatbot['avatar'])
                        chatbot['avatar_download_url'] = avatar_download_url
                    except Exception as e:
                        chatbot['avatar_download_url'] = ''
                else:
                    chatbot['avatar_download_url'] = ''
        except Exception as e:
            pass
    return chatbot

def maybe_fix_business_key(link_profile):
    if 'bussiness' in link_profile:
        link_profile['business'] = link_profile['bussiness']
        del link_profile['bussiness']
    return link_profile

def maybe_restore_bad_business_key(link_profile):
    if 'business' in link_profile:
        link_profile['bussiness'] = link_profile['business']
        del link_profile['business']
    return link_profile

def get_default_link_profile():
    return {
        "avatar": "https://www.lanyingim.com/img/logo-single-color-little-shadow.png",
        "hover_avatar": "https://www.lanyingim.com/img/logo-single-color-little-shadow.png",
        "description": {
            "title": "在线咨询",
            "detail_list": ["7*24小时实时在线服务", "解答售前 售后问题"]
        },
        "business": {
            "icon": "https://www.lanyingim.com/img/phone_black.png",
            "hover_icon": "https://www.lanyingim.com/img/phone_blue.png",
            "description": {
                "title": "商务联系",
                "detail_list": ["官方电话", "400-666-0162"]
            },
            "phone_number": "400-666-0162"
        },
        "wechat": {
            "icon": "https://www.lanyingim.com/img/qrcode_black.png",
            "hover_icon": "https://www.lanyingim.com/img/qrcode_blue.png",
            "description": {
                "title": "企业微信",
                "official_account": "https://www.lanyingim.com/img/wecom_qrcode.jpg",
                "detail_title": "添加企业微信",
                "detail_list": ["沟通产品技术和细节，", "进群交流大模型AI等话题"]
            }
        }
    }

def get_chatbot_profile(app_id, user_id):
    try:
        result = lanying_im_api.get_user_profile(app_id, user_id)
        if result.get('code') ==  200:
            return {
                'nickname': result['data'].get('nick_name', ''),
                'avatar':result['data'].get('avatar', ''),
                'desc' : result['data'].get('description', ''),
                'private_info': result['data'].get('private_info', ''),
                'public_info': result['data'].get('public_info', '')
            }
    except Exception as e:
        return {}

def upload_image(app_id, chatbot_id, file_name):
    chatbot = get_chatbot(app_id, chatbot_id)
    if chatbot is None:
        return {'result': 'error', 'message': 'chatbot not exist'}
    _,ext = os.path.splitext(file_name)
    ext = ext.lower()
    if ext not in ['.png', '.jpg', '.jpeg', '.webp']:
        return {'result': 'error', 'message': 'bad image format'}
    timestr = datetime.now().strftime('%Y%m%d%H%M%S%f')
    object_name = f'image/{app_id}/{chatbot_id}/{timestr}{ext}'
    result = lanying_oss.sign_upload(object_name)
    if result['result'] == 'error':
        return result
    return {
        'result': 'ok',
        'data': result['data']
    }

def generate_chatbot_id():
    redis = lanying_redis.get_redis_connection()
    return str(redis.incrby("lanying_connector:chatbot_id_generator", 1))

def get_chatbot_key(app_id, chatbot_id):
    return f"lanying_connector:chatbot:{app_id}:{chatbot_id}"

def get_deleted_chatbot_key(app_id, chatbot_id):
    return f"lanying_connector:deleted_chatbot:{app_id}:{chatbot_id}"

def get_chatbot_ids_key(app_id):
    return f"lanying_connector:chatbot_ids:{app_id}"
