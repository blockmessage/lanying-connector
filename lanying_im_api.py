import lanying_config
import requests
import logging
import time
import lanying_file_storage
import json
from lanying_async import executor
import uuid
import os
import lanying_utils
import lanying_redis
from urllib.parse import parse_qs, urlencode, urlsplit

import lanying_webpage


def summarize_conversation_result_for_log(result):
    if not isinstance(result, dict):
        return {'result_type': type(result).__name__}
    summary = {
        'code': result.get('code'),
    }
    data = result.get('data')
    if not isinstance(data, dict):
        if 'message' in result:
            summary['message'] = result.get('message')
        return summary
    messages = data.get('messages')
    summary['is_last'] = data.get('is_last')
    summary['next_msg_id'] = data.get('next_msg_id')
    if isinstance(messages, list):
        summary['message_count'] = len(messages)
        if len(messages) > 0:
            summary['first_msg_id'] = messages[0].get('msg_id')
            summary['last_msg_id'] = messages[-1].get('msg_id')
            summary['last_timestamp'] = messages[-1].get('timestamp')
    else:
        summary['message_count'] = 0
    return summary

def get_user_profile(app_id, user_id):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config['lanying_admin_token']
        return get_user_profile_with_token(app_id, user_id, adminToken)

def get_user_profile_with_token(app_id, user_id, adminToken):
    apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
    response = requests.get(apiEndpoint + '/user/profile',
                                headers={'app_id': app_id, 'access-token': adminToken, 'user_id': str(user_id)},
                                params={})
    result = response.json()
    logging.info(f"get user profile, app_id={app_id} user_id={user_id}, result:{result}")
    return result

def register(app_id, username, password, *, timeout=None):
    apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
    body = {
        'username': username,
        'password': password
    }
    response = requests.post(apiEndpoint + '/user/register/v2',
                                headers={'app_id': app_id},
                                json=body, timeout=timeout)
    result = response.json()
    logging.info("IM registration app=%s code=%s", app_id, result.get("code"))
    return result

def registered_user(app_id, username):
    """Recover only a previously reserved random registration name."""
    config = lanying_config.get_lanying_connector(app_id)
    result = requests.get(lanying_config.get_lanying_api_endpoint(app_id) + '/roster/name',
                          headers={'app_id': str(app_id), 'access-token': config['lanying_admin_token']},
                          params={'username': username}, timeout=10).json()
    if result.get('code') == 200:
        return (result.get('data') or {}).get('user_id')


def disable_notification_user(app_id, user_id):
    config = lanying_config.get_lanying_connector(app_id)
    result = requests.put(lanying_config.get_lanying_api_endpoint(app_id) + '/user/disable',
                          headers={'app_id': str(app_id), 'access-token': config['lanying_admin_token']},
                          json={'list': [int(user_id)]}, timeout=10).json()
    if result.get('code') != 200:
        raise ValueError('notification_disable_failed')


def create_group(app_id, owner_user_id, name, group_type=0, user_list=None):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config.get('lanying_admin_token', '')
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        body = {
            'name': name,
            'type': group_type,
        }
        normalized_user_list = []
        for user_id in user_list or []:
            try:
                normalized_user_list.append(int(user_id))
            except Exception:
                logging.info(f"create_group skip invalid invitee user_id: {user_id}")
        if len(normalized_user_list) > 0:
            body['user_list'] = normalized_user_list
        response = requests.post(
            apiEndpoint + '/group/create',
            headers={'app_id': app_id, 'access-token': adminToken, 'user_id': str(owner_user_id)},
            json=body
        )
        try:
            result = response.json()
        except Exception as e:
            logging.exception(e)
            result = {}
        logging.info(f"create_group, app_id={app_id} owner_user_id={owner_user_id}, body={body}, result:{result}")
        return result

def set_user_profile(app_id, user_id, description, nick_name, private_info, public_info='', admin_token=None):
    if admin_token is None:
        config = lanying_config.get_lanying_connector(app_id)
        if not config:
            return None
        admin_token = config['lanying_admin_token']
    api_endpoint = lanying_config.get_lanying_api_endpoint(app_id)
    body = {}
    if description and len(description) > 0:
        body['description'] = description
    if nick_name and len(nick_name) > 0:
        body['nick_name'] = nick_name
    if private_info and len(private_info) > 0:
        body['private_info'] = private_info
    if public_info and len(public_info) > 0:
        body['public_info'] = public_info
    if len(body) == 0:
        return None
    response = requests.post(api_endpoint + '/user/profile',
                             headers={'app_id': app_id, 'access-token': admin_token, 'user_id': str(user_id)},
                             json=body)
    result = response.json()
    logging.info(f"set user profile, app_id={app_id} user_id={user_id}, result:{result}")
    return result

def set_user_avatar(app_id, user_id, avatar_url, admin_token=None):
    if not avatar_url or len(avatar_url) == 0:
        return None
    if admin_token is None:
        config = lanying_config.get_lanying_connector(app_id)
        if not config:
            return None
        admin_token = config['lanying_admin_token']
    api_endpoint = lanying_config.get_lanying_api_endpoint(app_id)
    response = requests.post(api_endpoint + '/user/avatar',
                             headers={'app_id': app_id, 'access-token': admin_token, 'user_id': str(user_id)},
                             json={'avatar': avatar_url})
    result = response.json()
    logging.info(f"set_user_avatar, app_id={app_id} user_id={user_id}, avatar={avatar_url}, result:{result}")
    return result

def set_user_stranger_chat(app_id, user_id, value, *, timeout=None):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config['lanying_admin_token']
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        response = requests.post(apiEndpoint + '/user/stranger_chat',
                                    headers={'app_id': app_id, 'access-token': adminToken, 'user_id': str(user_id)},
                                    params={'value': value}, timeout=timeout)
        try:
            result = response.json()
        except Exception as e:
            logging.exception(e)
            result = {}
        logging.info(f"set_user_stranger_chat, app_id={app_id} user_id={user_id}, value={value}, result:{result}")
        return result

def set_auth_mode(app_id, user_id, value, *, timeout=None):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config.get('lanying_admin_token', '')
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        headers = {'app_id': app_id, 'user_id': str(user_id)}
        if adminToken:
            headers['access-token'] = adminToken
        response = requests.post(apiEndpoint + '/user/authmode',
                                    headers=headers,
                                    params={'value': value}, timeout=timeout)
        try:
            result = response.json()
        except Exception as e:
            logging.exception(e)
            result = {}
        logging.info(f"set_auth_mode, app_id={app_id} user_id={user_id}, value={value}, result:{result}")
        return result

def generate_secret_info(app_id, user_id, expire_seconds, secret_text):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config.get('lanying_admin_token', '')
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        headers = {'app_id': app_id, 'user_id': str(user_id)}
        if adminToken:
            headers['access-token'] = adminToken
        body = {
            'expire_seconds': expire_seconds,
            'secret_text': secret_text,
        }
        response = requests.post(apiEndpoint + '/app/secret_info',
                                    headers=headers,
                                    json=body)
        try:
            result = response.json()
        except Exception as e:
            logging.exception(e)
            result = {}
        logging.info(f"generate_secret_info, app_id={app_id} user_id={user_id}, expire_seconds={expire_seconds}, result:{result}")
        return result

def roster_apply(app_id, user_id, roster_user_id, reason=''):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config.get('lanying_admin_token', '')
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        headers = {'app_id': app_id, 'user_id': str(user_id)}
        if adminToken:
            headers['access-token'] = adminToken
        body = {
            'user_id': roster_user_id,
            'reason': reason if reason is not None else ''
        }
        response = requests.post(apiEndpoint + '/roster/apply',
                                    headers=headers,
                                    json=body)
        try:
            result = response.json()
        except Exception as e:
            logging.exception(e)
            result = {}
        logging.info(f"roster_apply, app_id={app_id} user_id={user_id}, body={body}, result:{result}")
        return result

def admin_add_roster_direct(app_id, user_id, roster_user_ids):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config.get('lanying_admin_token', '')
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        headers = {'app_id': app_id, 'user_id': str(user_id)}
        if adminToken:
            headers['access-token'] = adminToken
        body = {
            'list': roster_user_ids
        }
        response = requests.post(apiEndpoint + '/roster/admin/add_direct',
                                    headers=headers,
                                    json=body)
        try:
            result = response.json()
        except Exception as e:
            logging.exception(e)
            result = {}
        logging.info(f"admin_add_roster_direct, app_id={app_id} user_id={user_id}, body={body}, result:{result}")
        return result

def roster_accept(app_id, user_id, roster_user_id):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config.get('lanying_admin_token', '')
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        headers = {'app_id': app_id, 'user_id': str(user_id)}
        if adminToken:
            headers['access-token'] = adminToken
        params = {'user_id': roster_user_id}
        response = requests.post(apiEndpoint + '/roster/accept',
                                    headers=headers,
                                    params=params)
        try:
            result = response.json()
        except Exception as e:
            logging.exception(e)
            result = {}
        logging.info(f"roster_accept, app_id={app_id} user_id={user_id}, params={params}, result:{result}")
        return result

def roster_delete(app_id, user_id, roster_user_id):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config.get('lanying_admin_token', '')
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        headers = {'app_id': app_id, 'user_id': str(user_id)}
        if adminToken:
            headers['access-token'] = adminToken
        params = {'user_id': roster_user_id}
        response = requests.post(apiEndpoint + '/roster/delete',
                                    headers=headers,
                                    params=params)
        try:
            result = response.json()
        except Exception as e:
            logging.exception(e)
            result = {}
        logging.info(f"roster_delete, app_id={app_id} user_id={user_id}, params={params}, result:{result}")
        return result

def get_user_avatar_upload_url(app_id, user_id):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config['lanying_admin_token']
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        response = requests.get(apiEndpoint + '/file/upload/avatar/user',
                                    headers={'app_id': app_id, 'access-token': adminToken, 'user_id': str(user_id)},
                                    params={})
        result = response.json()
        logging.info(f"get_user_avatar_upload_url, app_id={app_id} user_id={user_id}, result:{result}")
        return result

def get_avatar_real_download_url(app_id, user_id, avatar_url):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config['lanying_admin_token']
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        if avatar_url.startswith(apiEndpoint):
            response = requests.get(avatar_url,
                                    headers={'app_id': app_id, 'access-token': adminToken, 'user_id': str(user_id)},
                                    params={'image_type':"2"}, allow_redirects=False)
            if response.status_code == 302:
                # 处理重定向逻辑，获取重定向的地址等信息
                redirected_url = response.headers['Location']
                logging.info(f"get_user_avatar_upload_url, app_id={app_id} user_id={user_id}, redirected_url:{redirected_url}")
                return redirected_url
        else:
            return avatar_url

# extra = {'image_type': , 'format': amr/mp3}
def get_attachment_real_download_url(config, app_id, user_id, attachment_url, extra):
    adminToken = config['lanying_admin_token']
    if lanying_utils.is_lanying_url(attachment_url):
        response = requests.get(attachment_url,
                                headers={'app_id': app_id, 'access-token': adminToken, 'user_id': str(user_id)},
                                params=extra, allow_redirects=False)
        if response.status_code == 302:
            # 处理重定向逻辑，获取重定向的地址等信息
            redirected_url = response.headers['Location']
            logging.info(f"get_attachment_real_download_url, app_id={app_id} user_id={user_id}, redirected_url:{redirected_url}")
            return redirected_url
    return attachment_url

def get_attachment_real_download_url_with_cache(config, app_id, user_id, attachment_url, extra):
    redis = lanying_redis.get_redis_connection()
    cache_key = f"get_attachment_real_download_url_with_cache:{app_id}:{user_id}:{attachment_url}"
    info = lanying_redis.redis_get(redis, cache_key)
    if info is None:
        result = get_attachment_real_download_url(config, app_id, user_id, attachment_url, extra)
        redis.setex(cache_key, 25 * 60, result)
        return result
    return info

def get_card_image_download_url(config, app_id, user_id, attachment_url):
    """Accept public images; resolve IM attachments only through the fixed API."""
    try:
        endpoint = lanying_config.get_lanying_api_endpoint(app_id).rstrip('/')
        if (not isinstance(attachment_url, str)
                or any(ord(char) <= 32 or ord(char) == 127 for char in attachment_url)
                or '\\' in attachment_url):
            raise ValueError('invalid attachment URL')
        parsed = urlsplit(attachment_url)
        api = urlsplit(endpoint)
        same_origin = (parsed.scheme, parsed.hostname, parsed.port or
                       (443 if parsed.scheme == 'https' else 80)) == (
                           api.scheme, api.hostname, api.port or
                           (443 if api.scheme == 'https' else 80))
        is_im_attachment = (parsed.path == api.path + '/file/download/chat'
                            and (same_origin or lanying_utils.is_lanying_url(attachment_url)))
        if not is_im_attachment:
            # Public images need no IM credentials or attachment cache. The
            # dimension probe revalidates DNS and pins its actual connection.
            lanying_webpage._target(attachment_url)
            return attachment_url
        if parsed.username is not None or parsed.password is not None or parsed.fragment:
            raise ValueError('invalid IM attachment')
        signatures = parse_qs(parsed.query).get('file_sign', [])
        if len(signatures) != 1 or not signatures[0]:
            raise ValueError('missing or ambiguous file signature')
        # Discard the supplied host and all other query parameters. The IM API
        # verifies the signature and attachment access before issuing a URL.
        url = endpoint + '/file/download/chat?' + urlencode({'file_sign': signatures[0]})
        redis = lanying_redis.get_redis_connection()
        key = f"get_attachment_real_download_url_with_cache:{app_id}:{user_id}:{url}"
        download_url = lanying_redis.redis_get(redis, key)
        # The older resolver cached the input URL when authentication failed.
        if download_url == url:
            download_url = None
        if download_url is None:
            with requests.get(
                    url, headers={'app_id': app_id, 'access-token': config['lanying_admin_token'],
                                  'user_id': str(user_id)},
                    params={'image_type': '1'}, allow_redirects=False, timeout=(3, 5)) as response:
                if response.status_code != 302:
                    raise ValueError('attachment resolution failed')
                download_url = response.headers.get('Location')
            # Check the destination before caching; cache hits are checked below too.
            lanying_webpage._target(download_url)
            if redis:
                redis.setex(key, 25 * 60, download_url)
        else:
            lanying_webpage._target(download_url)
        return download_url
    except (ValueError, OSError, requests.RequestException, lanying_webpage.WebpageError) as error:
        logging.warning("Card image unavailable | app_id:%s, error_type:%s", app_id, type(error).__name__)
        return None

def set_group_name(app_id, group_id, name):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config['lanying_admin_token']
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        body = {
            'group_id': group_id,
            'value': name
        }
        response = requests.post(apiEndpoint + '/group/info/name',
                                    headers={'app_id': app_id, 'access-token': adminToken, 'group_id': str(group_id)},
                                    json=body)
        result = response.json()
        logging.info(f"set_group_name, app_id={app_id} group_id={group_id}, result:{result}")
        return result

def set_group_ext(app_id, group_id, value):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config['lanying_admin_token']
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        body = {
            'group_id': group_id,
            'value': value
        }
        response = requests.post(apiEndpoint + '/group/info/ext',
                                    headers={'app_id': app_id, 'access-token': adminToken, 'group_id': str(group_id)},
                                    json=body)
        result = response.json()
        logging.info(f"set_group_ext, app_id={app_id} group_id={group_id}, result:{result}")
        return result

def get_group_info(app_id, group_id):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config.get('lanying_admin_token', '')
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        headers = {'app_id': app_id, 'group_id': str(group_id)}
        if adminToken:
            headers['access-token'] = adminToken
        response = requests.get(
            apiEndpoint + '/group/info',
            headers=headers,
            params={'group_id': str(group_id)},
            timeout=(3.0, 5.0),
        )
        try:
            result = response.json()
        except Exception as e:
            logging.exception(e)
            result = {}
        logging.info(f"get_group_info, app_id={app_id} group_id={group_id}, result:{result}")
        return result

def destroy_seenical_group(app_id, group_id):
    """Only called for a persisted, verified Seenical deletion binding."""
    config = lanying_config.get_lanying_connector(app_id) or {}
    token = config.get('lanying_admin_token', '')
    if not token:
        return False
    response = requests.post(
        lanying_config.get_lanying_api_endpoint(app_id) + '/group/destroy',
        headers={'app_id': app_id, 'group_id': str(group_id), 'access-token': token},
        params={'group_id': int(group_id)}, timeout=(3.0, 10.0))
    code = response.json().get('code')
    if code not in (200, 20001):
        logging.warning('Seenical group cleanup rejected | app_id:%s group_id:%s code:%s', app_id, group_id, code)
    # GROUP_NOT_EXIST is safe on retries after a lost successful response.
    return code in (200, 20001)


def group_member_join_time(app_id, group_id, user_id):
    """Distinguish a new membership from an unchanged UID. Lookup failures are not absence."""
    config = lanying_config.get_lanying_connector(app_id)
    response = requests.post(
        lanying_config.get_lanying_api_endpoint(app_id) + '/group/members/info',
        headers={'app_id': app_id, 'access-token': config['lanying_admin_token'], 'group_id': str(group_id)},
        json={'group_id': int(group_id), 'user_list': [int(user_id)]}, timeout=(3, 5))
    result = response.json()
    rows = result.get('data')
    if response.status_code != 200 or result.get('code') != 200 or not isinstance(rows, list):
        raise ValueError('membership_unavailable')
    if not rows:
        return None
    joined = rows[0].get('join_time')
    if len(rows) != 1 or str(rows[0].get('user_id')) != str(user_id) or type(joined) is not int or joined <= 0:
        raise ValueError('membership_unavailable')
    return joined


def filter_group_member_ids(app_id, group_id, user_id_list):
    config = lanying_config.get_lanying_connector(app_id)
    if not config or not user_id_list:
        return []
    admin_token = config.get('lanying_admin_token', '')
    api_endpoint = lanying_config.get_lanying_api_endpoint(app_id)
    try:
        response = requests.post(
            api_endpoint + '/group/members/ids',
            headers={'app_id': app_id, 'access-token': admin_token, 'group_id': str(group_id)},
            json={'group_id': int(group_id), 'user_id_list': [int(user_id) for user_id in user_id_list]},
            timeout=(3.0, 5.0),
        )
    except Exception:
        logging.exception(
            f"filter_group_member_ids request failed | app_id:{app_id}, group_id:{group_id}, "
            f"candidate_count:{len(user_id_list)}"
        )
        return []
    try:
        result = response.json()
    except Exception as e:
        logging.exception(e)
        result = {}
    if response.status_code != 200 or result.get('code') != 200 or not isinstance(result.get('data'), list):
        logging.warning(
            f"filter_group_member_ids failed | app_id:{app_id}, group_id:{group_id}, "
            f"candidate_count:{len(user_id_list)}, status_code:{response.status_code}, code:{result.get('code')}"
        )
        return []
    return [str(user_id) for user_id in result['data']]

def admin_join_group_direct(app_id, group_id, user_ids):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config.get('lanying_admin_token', '')
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        headers = {'app_id': app_id, 'group_id': str(group_id)}
        if adminToken:
            headers['access-token'] = adminToken
        body = {
            'group_id': group_id,
            'user_list': user_ids
        }
        response = requests.post(apiEndpoint + '/group/admin/member_join',
                                    headers=headers,
                                    json=body)
        try:
            result = response.json()
        except Exception as e:
            logging.exception(e)
            result = {}
        logging.info(f"admin_join_group_direct, app_id={app_id} group_id={group_id}, body={body}, result:{result}")
        return result

def admin_add_group_admin(app_id, group_id, user_ids):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config.get('lanying_admin_token', '')
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        headers = {'app_id': app_id, 'group_id': str(group_id)}
        if adminToken:
            headers['access-token'] = adminToken
        body = {
            'group_id': group_id,
            'user_list': user_ids
        }
        response = requests.post(apiEndpoint + '/group/admin/add',
                                    headers=headers,
                                    json=body)
        try:
            result = response.json()
        except Exception as e:
            logging.exception(e)
            result = {}
        logging.info(f"admin_add_group_admin, app_id={app_id} group_id={group_id}, body={body}, result:{result}")
        return result

def group_owner_transfer(app_id, group_id, current_owner_user_id, new_owner_user_id):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config.get('lanying_admin_token', '')
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        headers = {'app_id': app_id, 'group_id': str(group_id), 'user_id': str(current_owner_user_id)}
        if adminToken:
            headers['access-token'] = adminToken
        body = {
            'group_id': group_id,
            'new_owner': int(new_owner_user_id),
        }
        response = requests.post(apiEndpoint + '/group/transfer',
                                    headers=headers,
                                    json=body)
        try:
            result = response.json()
        except Exception as e:
            logging.exception(e)
            result = {}
        logging.info(f"group_owner_transfer, app_id={app_id} group_id={group_id}, current_owner_user_id={current_owner_user_id}, new_owner_user_id={new_owner_user_id}, body={body}, result:{result}")
        return result

def admin_kick_group_member(app_id, group_id, user_ids):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config.get('lanying_admin_token', '')
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        headers = {'app_id': app_id, 'group_id': str(group_id)}
        if adminToken:
            headers['access-token'] = adminToken
        body = {
            'group_id': group_id,
            'user_list': user_ids
        }
        response = requests.post(apiEndpoint + '/group/kick',
                                    headers=headers,
                                    json=body)
        try:
            result = response.json()
        except Exception as e:
            logging.exception(e)
            result = {}
        logging.info(f"admin_kick_group_member, app_id={app_id} group_id={group_id}, body={body}, result:{result}")
        return result

def get_user_file_upload_url(app_id, user_id, file_type, to_type, to_id):
    config = lanying_config.get_lanying_connector(app_id)
    if config:
        adminToken = config['lanying_admin_token']
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        params = {
            'file_type': file_type,
            'to_type': to_type,
            'to_id': to_id
        }
        response = requests.get(apiEndpoint + '/file/upload/chat',
                                    headers={'app_id': app_id, 'access-token': adminToken, 'user_id': str(user_id)},
                                    params=params, timeout=(3, 10))
        result = response.json()
        logging.info(f"get_user_file_upload_url, app_id={app_id} user_id={user_id}, params={params}, code:{result.get('code')}")
        return result

def download_url(config, app_id, user_id, url, filename, extra = {}):
    headers = {'app_id': app_id,
            'access-token': config['lanying_admin_token'],
            'user_id': str(user_id)}
    return lanying_file_storage.download_file_url(url, headers, filename, extra)

def download_url_and_upload_to_im(app_id, user_id, url, file_suffix, file_type, to_type, to_id):
    temp_filename = f"/tmp/{app_id}_{user_id}_{int(time.time())}_{uuid.uuid4()}.{file_suffix}"
    download_result = lanying_file_storage.download_file_url(url, {}, temp_filename)
    if download_result['result'] == 'ok':
        file_size = os.path.getsize(temp_filename)
        upload_info = get_user_file_upload_url(app_id, user_id, file_type, to_type, to_id)
        if upload_info and upload_info['code'] == 200:
            upload_info_data = upload_info.get('data', {})
            upload_url = upload_info_data.get('upload_url', '')
            download_url = upload_info_data.get('download_url', '')
            oss_body_param = upload_info_data.get('oss_body_param', {})
            files = {
                'file': (f'file.{file_suffix}', open(temp_filename, 'rb'), 'image/png'),
            }
            data = {
                'OSSAccessKeyId': oss_body_param.get('OSSAccessKeyId', ''),
                'policy': oss_body_param.get('policy', ''),
                'signature': oss_body_param.get('signature', ''),
                'callback': oss_body_param.get('callback', ''),
                'key': oss_body_param.get('key', ''),
            }
            response = requests.post(upload_url, headers={}, files=files, data=data)
            logging.info(f"upload to oss result | app_id:{app_id}, user_id:{user_id}, response.status_code:{response.status_code}, response_text:{response.text}")
            if response.status_code == 200:
                return {'result': 'ok', 'url': download_url, "file_size": file_size}
            else:
                return {'result': 'error', 'message': 'fail to upload'}
        else:
            return {'result': 'error', 'message': 'fail to get upload url'}
    return {'result': 'error', 'message': 'fail to download from url'}

def upload_chat_file(app_id, user_id, file_suffix, file_content_type, file_type, to_type, to_id, filename):
    upload_info = get_user_file_upload_url(app_id, user_id, file_type, to_type, to_id)
    if upload_info and upload_info['code'] == 200:
        upload_info_data = upload_info.get('data', {})
        upload_url = upload_info_data.get('upload_url', '')
        download_url = upload_info_data.get('download_url', '')
        oss_body_param = upload_info_data.get('oss_body_param', {})
        data = {
            'OSSAccessKeyId': oss_body_param.get('OSSAccessKeyId', ''),
            'policy': oss_body_param.get('policy', ''),
            'signature': oss_body_param.get('signature', ''),
            'callback': oss_body_param.get('callback', ''),
            'key': oss_body_param.get('key', ''),
        }
        with open(filename, 'rb') as upload_file:
            files = {'file': (f'file.{file_suffix}', upload_file, file_content_type)}
            response = requests.post(upload_url, headers={}, files=files, data=data, timeout=(3, 60))
        logging.info(f"upload to oss result | app_id:{app_id}, user_id:{user_id}, response.status_code:{response.status_code}")
        if response.status_code == 200:
            return {'result': 'ok', 'url': download_url}
        else:
            return {'result': 'error', 'message': 'fail to upload'}
    else:
        return {'result': 'error', 'message': 'fail to get upload url'}
    

def send_message_async(config, app_id, from_user_id, to_user_id, type, content_type, content, extra = {}):
    executor.submit(send_message_sync, config, app_id, from_user_id, to_user_id, type, content_type, content, extra)

def build_send_message_body(from_user_id, to_user_id, type, content_type, content, extra = {}):
    ext = extra.get('ext', {})
    attachment = extra.get('attachment', {})
    msg_config = extra.get('msg_config', {})
    online_only = extra.get('online_only', False)
    related_mid = extra.get('related_mid', 0)
    return {
        'type': type,
        'from_user_id': from_user_id,
        'targets': [to_user_id],
        'content_type': content_type,
        'content': content,
        'attachment': json.dumps(attachment, ensure_ascii=False) if attachment else '',
        'config': json.dumps(msg_config, ensure_ascii=False),
        'ext': json.dumps(ext, ensure_ascii=False) if ext else '',
        'online_only': online_only,
        'related_mid': related_mid,
    }

def post_send_message(config, app_id, from_user_id, to_user_id, type, content_type, content, extra = {}, timeout=None):
    attachment = extra.get('attachment', {})
    msg_config = extra.get('msg_config', {})
    adminToken = config['lanying_admin_token']
    apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
    message_antispam = lanying_config.get_message_antispam(app_id)
    if 'download_args' in extra:
        download_args = extra['download_args']
        upload_res = download_url_and_upload_to_im(*download_args)
        logging.info(f"send_message_sync download url upload_res:{upload_res}")
        if upload_res['result'] == 'ok':
            download_url = upload_res['url']
            attachment['fLen'] = upload_res['file_size']
            attachment['url'] = download_url
    if not ('skip_antispam_prompt' in extra and extra['skip_antispam_prompt'] == True):
        msg_config['antispam_prompt'] = message_antispam
    logging.info(f"Send message start post, from={from_user_id} to={to_user_id} type={type}, content_type={content_type}")
    return requests.post(
        apiEndpoint + '/message/send',
        headers={'app_id': app_id, 'access-token': adminToken},
        json=build_send_message_body(from_user_id, to_user_id, type, content_type, content, dict(extra, attachment=attachment, msg_config=msg_config)),
        timeout=timeout,
    )

class IntakeRejected(ValueError):
    """An explicit refusal is safe to retry. Timeouts and missing receipts are not."""


class IntakeRateLimited(IntakeRejected):
    """Local pacing or Ratel throttled the message before acceptance."""


def send_intake_message(config, app, sender, target, kind, content_type, content, extra):
    if not config or not config.get('lanying_admin_token'):
        raise IntakeRejected('im_unavailable')
    response = post_send_message(config, app, sender, target, kind, content_type, content, extra, timeout=(3, 10))
    if response.status_code == 429:
        raise IntakeRateLimited('im_rate_limited')
    result = response.json()
    if result.get('msg_ids') and result['msg_ids'][0]:
        return str(result['msg_ids'][0])
    if response.status_code in (400, 401, 403, 422) or (response.status_code == 200 and
            isinstance(result.get('code'), int) and result['code'] not in (0, 200)):
        raise IntakeRejected('delivery_rejected')
    raise ValueError('delivery_unknown')


def send_message_sync(config, app_id, from_user_id, to_user_id, type, content_type, content, extra = {}):
    adminToken = config['lanying_admin_token']
    if adminToken:
        sendResponse = post_send_message(config, app_id, from_user_id, to_user_id, type, content_type, content, extra)
        logging.info(sendResponse)
        try:
            res = sendResponse.json()
            if 'msg_ids' in res:
                msg_ids = res['msg_ids']
                if len(msg_ids) > 0:
                    logging.info(f"Send message response msg_ids:{msg_ids}")
                    return msg_ids[0]
        except Exception as e:
            pass
    return 0

def fetch_conversation_messages(config, app_id, acting_user_id, opposite_id, limit=20, msg_id_start=0):
    adminToken = config['lanying_admin_token']
    apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
    response = requests.get(
        apiEndpoint + '/message/conversation',
        headers={'app_id': app_id, 'access-token': adminToken, 'user_id': str(acting_user_id)},
        params={'limit': limit, 'msg_id_start': msg_id_start, 'opposite_id': opposite_id},
    )
    try:
        result = response.json()
    except Exception as e:
        logging.exception(e)
        result = {'code': response.status_code, 'message': 'invalid_json'}
    result_summary = summarize_conversation_result_for_log(result)
    logging.info(
        f"fetch_conversation_messages, app_id={app_id} acting_user_id={acting_user_id}, "
        f"opposite_id={opposite_id}, limit={limit}, msg_id_start={msg_id_start}, result_summary:{result_summary}"
    )
    return result

def get_wechat_official_account_access_token(config, app_id):
    wechat_app_id = config['wechat_app_id']
    wechat_app_secret = config['wechat_app_secret']
    if wechat_app_id and wechat_app_secret:
        adminToken = config['lanying_admin_token']
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        signature = lanying_utils.sha256(wechat_app_id + ":" + wechat_app_secret)
        params = {
            'signature': signature
        }
        response = requests.get(apiEndpoint + '/app/official_account/access_token',
                                    headers={'app_id': app_id, 'access-token': adminToken},
                                    params=params)
        result = response.json()
        logging.info(f"get_wechat_official_account_access_token, app_id={app_id}, status_code:{response.status_code}")
        return result
    else:
        logging.info(f"get_wechat_official_account_access_token cannot get wechat app_id or secret:app_id:{app_id}")
    return {}

def official_account_login_with_open_id(config, app_id, open_id):
    wechat_app_id = config['wechat_app_id']
    if wechat_app_id:
        adminToken = config['lanying_admin_token']
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        params = {
            'open_id': open_id
        }
        response = requests.get(apiEndpoint + '/app/official_account/login_with_open_id',
                                    headers={'app_id': app_id, 'access-token': adminToken},
                                    params=params)
        try:
            result = response.json()
        except Exception as e:
            logging.exception(e)
            result = {}
        logging.info(f"official_account_login_with_open_id | app_id={app_id}, result:{result}")
        return result
    else:
        logging.info(f"official_account_login_with_open_id failed | app_id:{app_id}")
    return {}

def official_account_bind(config, app_id, user_id, bind_token):
    wechat_app_id = config['wechat_app_id']
    if wechat_app_id:
        adminToken = config['lanying_admin_token']
        apiEndpoint = lanying_config.get_lanying_api_endpoint(app_id)
        params = {
            'type': 3,
            'open_id': bind_token
        }
        response = requests.post(apiEndpoint + '/app/wechat/bind',
                                    headers={'app_id': app_id, 'access-token': adminToken, 'user_id': str(user_id)},
                                    json=params)
        try:
            result = response.json()
        except Exception as e:
            logging.exception(e)
            result = {}
        logging.info(f"official_account_bind | app_id={app_id}, result:{result}")
        return result
    else:
        logging.info(f"official_account_bind failed | app_id:{app_id}")
    return {}
