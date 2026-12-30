import etcd3
import logging
import json
import os
import threading
import time
import lanying_redis

prefix = os.getenv('LANYING_CONNECTOR_APP_CONFIG_PREFIX')
AI_ASSIST_AUTH = 'lanying_connector.ai_assist_auth'
MESSAGE_PLAN_ENABLED = 'lanying_connector.enable_ai_assist'
MESSAGE_ASSIST_MODELS = 'lanying_connector.ai_assist_models'
configs = {}
mode = 'env'
etcd = None

# Each snapshot has its own loss signal, so a late callback cannot revalidate stale keys.
_watch_lost = threading.Event()

def _load_watch(client):
    global configs, _watch_lost
    snapshot = client.get_prefix_response(prefix)
    values = {kv.key.decode(): parse_value(kv.value) for kv in snapshot.kvs}
    lost = threading.Event()

    def on_change(response):
        if isinstance(response, Exception):
            lost.set()
            return
        for event in response.events:
            key = event.key.decode()
            if isinstance(event, etcd3.events.PutEvent):
                values[key] = parse_value(event.value)
            elif isinstance(event, etcd3.events.DeleteEvent):
                values.pop(key, None)

    client.add_watch_prefix_callback(prefix, on_change, start_revision=snapshot.header.revision + 1)
    configs = values
    _watch_lost = lost
    return lost

def _recover_watch(client, lost):
    while lost.wait():
        logging.warning('Connector config watch interrupted; reloading snapshot')
        try:
            lost = _load_watch(client)
        except Exception as error:
            logging.warning('Connector config reload failed | error_type:%s', type(error).__name__)
            time.sleep(3)

def init():
    global mode, etcd
    host = os.getenv('LANYING_CONNECTOR_ETCD_SERVER')
    port = os.getenv('LANYING_CONNECTOR_ETCD_PORT')
    if host is not None and port is not None and etcd is None:
        if not prefix:
            raise ValueError('LANYING_CONNECTOR_APP_CONFIG_PREFIX is required')
        client = etcd3.client(host=host, port=port, timeout=5)
        lost = _load_watch(client)
        etcd = client
        mode = 'etcd'
        threading.Thread(target=_recover_watch, args=(client, lost), daemon=True).start()

def parse_value(value):
    try:
        return json.loads(value)
    except Exception as e:
        return None

def get_config(appId, key, default):
    if key == AI_ASSIST_AUTH and _watch_lost.is_set():
        return default
    return configs.get(prefix + appId + '.'+key, default)

def save_config(appId, key, value):
    global etcd
    if key in (AI_ASSIST_AUTH, MESSAGE_PLAN_ENABLED, MESSAGE_ASSIST_MODELS) and etcd is None:
        raise RuntimeError('Connector etcd is unavailable')
    if etcd is not None:
        etcd.put(prefix + appId + '.'+key, value)

def get_message_assist_models(app_id, fresh=False):
    if mode != 'etcd':
        return {}
    if fresh or _watch_lost.is_set():
        raw, _ = etcd.get(prefix + app_id + '.' + MESSAGE_ASSIST_MODELS)
        return json.loads(raw) if raw is not None else {}
    return get_config(app_id, MESSAGE_ASSIST_MODELS, {})


def update_message_assist_models(app_id, changes):
    if etcd is None:
        raise RuntimeError('Connector etcd is unavailable')
    key = prefix + app_id + '.' + MESSAGE_ASSIST_MODELS
    raw, metadata = etcd.get(key)
    models = json.loads(raw) if raw is not None else {}
    for kind, choice in changes.items():
        if choice is None:
            models.pop(kind, None)
        else:
            models[kind] = choice
    revision = metadata.mod_revision if metadata is not None else 0
    saved, _ = etcd.transaction(compare=[etcd.transactions.mod(key) == revision],
                                success=[etcd.transactions.put(key, json.dumps(models))],
                                failure=[])
    return models if saved else None


def get_config_field(appId, key, field, default):
    value = configs.get(prefix + appId + '.'+key)
    if value:
        return value.get(field, default)
    return default

def get_all_config(app_id = None):
    if app_id is None:
        return configs
    app_prefix = prefix + app_id + '.'
    ret = {}
    for k,v in configs.items():
        if k.startswith(app_prefix):
            ret[k] = v
    return ret

def parse_key(key):
    key_without_prefix = key[len(prefix):]
    app_id = key_without_prefix.split('.')[0]
    short_key = key_without_prefix[(len(app_id)+1):]
    return (app_id, short_key)

def get_lanying_user_id(appId):
    if mode == 'etcd':
        return get_config_field(appId, 'lanying_connector', 'lanying_user_id', None)
    return os.getenv('LANYING_USER_ID')

def get_lanying_connector_service(appId):
    if mode == 'etcd':
        return get_config_field(appId, 'lanying_connector', 'lanying_connector_service', None)
    return os.getenv('LANYING_CONNECTOR_SERVICE')

def get_message_404(appId):
    if mode == 'etcd':
        message = get_config_field(appId, 'lanying_connector', 'lanying_connector_message_404', None)
    else:
        message = os.getenv('LANYING_CONNECTOR_MESSAGE_404')
    if isinstance(message, str) and message.strip():
        return message
    return "抱歉，因为某些无法说明的原因，我暂时无法回答你的问题。"

def get_message_no_quota(appId):
    if mode == 'etcd':
        return get_config_field(appId, 'lanying_connector', 'lanying_connector_message_no_quota', "抱歉，当前应用的本月消息配额已经用完，请联系管理员或者下月重试。")
    return os.getenv('LANYING_CONNECTOR_MESSAGE_NO_QUOTA')

def get_message_quota_not_enough(appId):
    if mode == 'etcd':
        return get_config_field(appId, 'lanying_connector', 'lanying_connector_message_quota_not_enough', "抱歉，当前应用的本月消息配额已经不足，请联系管理员或者下月重试。")
    return os.getenv('LANYING_CONNECTOR_MESSAGE_QUOTA_NOT_ENOUGH')

def get_message_daily_quota_limit_reached(appId):
    default = "抱歉，当前应用今日智能消息额度已达上限，请联系管理员或稍后再试。"
    if mode == 'etcd':
        return get_config_field(appId, 'lanying_connector', 'lanying_connector_message_daily_quota_limit_reached', default)
    return os.getenv('LANYING_CONNECTOR_MESSAGE_DAILY_QUOTA_LIMIT_REACHED', default)

def get_message_reach_user_message_limit(appId):
    if mode == 'etcd':
        return get_config_field(appId, 'lanying_connector', 'lanying_connector_message_reach_user_message_limit', "抱歉，您本月消息配额已经用完，请联系管理员或者下月重试。")
    return os.getenv('LANYING_CONNECTOR_MESSAGE_REACH_USER_MESSAGE_LIMIT')

def get_message_deduct_failed(appId):
    if mode == 'etcd':
        return get_config_field(appId, 'lanying_connector', 'lanying_connector_message_deduct_failed', "抱歉，当前应用已欠费，请联系管理员或者稍后重试。")
    return os.getenv('LANYING_CONNECTOR_MESSAGE_DEDUCT_FAILED')

def get_message_too_long(appId):
    default = "抱歉，当前消息长度超过限制，建议分段处理。"
    if mode == 'etcd':
        return get_config_field(appId, 'lanying_connector', 'lanying_connector_message_too_long', default)
    return os.getenv('LANYING_CONNECTOR_MESSAGE_TOO_LONG', default)

def get_message_antispam(appId):
    if mode == 'etcd':
        return get_config_field(appId, 'lanying_connector', 'lanying_connector_message_antispam', "对不起，因为系统设定的原因，这个问题我无法回答，请您谅解。")
    return os.getenv('LANYING_CONNECTOR_MESSAGE_ANTISPAM')

def get_lanying_admin_token(appId, fresh=False):
    if mode == 'etcd':
        if fresh:
            value, _ = etcd.get(prefix + appId + '.lanying_connector')
            return (parse_value(value) or {}).get('lanying_admin_token')
        return get_config_field(appId, 'lanying_connector', 'lanying_admin_token', None)
    if fresh:
        return (get_lanying_connector(appId) or {}).get('lanying_admin_token')
    return os.getenv('LANYING_ADMIN_TOKEN')

def get_lanying_callback_signature(appId):
    if mode == 'etcd':
         return get_config_field(appId, 'lanying_connector', 'lanying_callback_signature', None)
    return os.getenv('LANYING_CALLBACK_SIGNATURE')

def get_lanying_connector_rate_limit(appId):
    if mode == 'etcd':
        rate_limit = get_config(appId, 'lanying_connector.rate_limit', None)
        if rate_limit and rate_limit >= 0:
            return rate_limit
        return get_config("global", 'lanying_connector.rate_limit', 30)
    return int(os.getenv('LANYING_RATE_LIMIT', "30"))

def get_lanying_connector_function_num_limit(appId):
    if mode == 'etcd':
        function_num = get_config(appId, 'lanying_connector.function_num', None)
        if function_num and function_num >= 0:
            return function_num
        return get_config("global", 'lanying_connector.function_num', 0)
    return int(os.getenv('LANYING_CONNECTOR_AI_PLUGIN_FUNCTION_NUM_LIMIT', "10"))

def seenical_automation_enabled():
    if mode == 'etcd':
        return get_config('global', 'lanying_connector.seenical_automation_enabled', True) is True
    return os.getenv('LANYING_CONNECTOR_SEENICAL_AUTOMATION_ENABLED', 'true').strip().lower() in ('true', '1', 'yes', 'on')

def message_plan_closed(app_id):
    return mode == 'etcd' and get_config(app_id, MESSAGE_PLAN_ENABLED, True) is False

def get_lanying_connector_deduct_failed(appId):
    if mode == 'etcd':
        # Legacy paid routes share this guard. Closing a plan leaves both debt flags intact.
        return (message_plan_closed(appId) or get_config(appId, 'lanying_connector.deduct_failed', False)
                or get_config(appId, 'lanying_connector.new_deduct_failed', False))
    return False

def get_lanying_connector_daily_quota_fuse_percent(appId):
    default_percent = 10
    if mode == 'etcd':
        percent = get_config_field(appId, 'lanying_connector', 'daily_quota_fuse_percent', default_percent)
    else:
        percent = os.getenv('LANYING_CONNECTOR_DAILY_QUOTA_FUSE_PERCENT', default_percent)
    try:
        percent = int(percent)
    except Exception:
        return default_percent
    if percent < 1:
        return default_percent
    if percent > 10000:
        return 10000
    return percent

def get_lanying_connector(appId):
    if mode == 'etcd':
        import lanying_stripe_entitlements
        return lanying_stripe_entitlements.overlay(appId, get_config(appId, 'lanying_connector', None))
    service = get_lanying_connector_service(appId)
    if service == 'openai':
        with open(f"configs/{service}.json", "r") as f:
            config = json.load(f)
            openaiAPIKey = os.getenv('OPENAI_API_KEY')
            if openaiAPIKey:
                config['openai_api_key'] = openaiAPIKey
            return config

def get_lanying_connector_default_api_key(vendor):
    return os.getenv(f'{vendor.upper()}_API_KEY')

def get_lanying_connector_default_api_group_id(vendor):
    return os.getenv(f'{vendor.upper()}_API_GROUP_ID', '')

def get_lanying_connector_default_secret_key(vendor):
    return os.getenv(f'{vendor.upper()}_SECRET_KEY', '')

def get_lanying_connector_share_auth_info(vendor):
    DefaultApiKey = get_lanying_connector_default_api_key(vendor)
    DefaultApiGroupId = get_lanying_connector_default_api_group_id(vendor)
    DefaultSecretKey = get_lanying_connector_default_secret_key(vendor)
    if DefaultApiKey:
        return {
            'api_key':DefaultApiKey,
            'secret_key':DefaultSecretKey,
            'api_group_id':DefaultApiGroupId
        }
    return None

def get_service_config(app_id, service):
    if mode == 'etcd':
        config = get_config(app_id, f"lanying_connector.service.{service}", None)
        if service == 'openai' and config is None:
            config = get_config(app_id, 'lanying_connector', None)
        if config and 'enable' in config and config['enable'] == True:
            if service == 'openai':
                import lanying_stripe_entitlements
                return lanying_stripe_entitlements.overlay(app_id, config)
            return config
        return None
    with open(f"configs/{service}.json", "r") as f:
        config = json.load(f)
        if service == 'openai':
            openaiAPIKey = os.getenv('OPENAI_API_KEY')
            if openaiAPIKey:
                config['openai_api_key'] = openaiAPIKey
        return config

def get_lanying_api_endpoint(appId):
    return os.getenv('LANYING_API_ENDPOINT', 'https://s-1-3-api.maximtop.cn')

def get_service_list():
    return os.getenv('LANYING_CONNECTOR_SERVICE_LIST', 'openai,wechat_official_account,wechat').split(',')

def is_show_info_page():
    if mode == 'etcd':
        return False
    return True

def get_embedding_auth_secret():
    return os.getenv('EMBEDDING_AUTH_SECRET')

def get_app_config_int_from_redis(app_id, key):
    import lanying_stripe_entitlements
    stripe_limit = lanying_stripe_entitlements.config_limit(app_id, key)
    if stripe_limit is not None:
        return stripe_limit
    redis = lanying_redis.get_redis_stack_connection()
    name = get_redis_app_config_key(app_id)
    return redis.hincrby(name, key, 0)

def get_app_config_boolean_from_redis(app_id, field, default):
    redis = lanying_redis.get_redis_stack_connection()
    key = get_redis_app_config_key(app_id)
    value = lanying_redis.redis_hget(redis, key, field)
    if value == 'true' or value == 'True' :
        return True
    elif value == 'false' or value == 'False' :
        return False
    else:
        return default

def get_redis_app_config_key(app_id):
    return f"embedding:app_config:{app_id}"
