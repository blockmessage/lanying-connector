import requests
import logging
import tiktoken
import json
import lanying_redis
import hashlib
import time
import lanying_openai_compat

ACCESS_TOKEN_REFRESH_TIME = 86400
ASSISTANT_MESSAGE_DEFAULT = '好的'
USER_MESSAGE_DEFAULT = '继续'
SUPPORT_NATIVE_TOOLS = True

def model_configs():
    return [
        {
            "model": 'ERNIE-3.5-8K',
            "is_origin_vendor": True,
            "service": 'ernie',
            "type": "chat",
            "is_prefix": False,
            "quota": 1.11,
            "token_limit": 8000,
            "token_limit_type": "prompt",
            'order': 1,
            "max_output_tokens": 2048,
            "url": 'https://aip.baidubce.com/rpc/2.0/ai_custom/v1/wenxinworkshop/chat/completions',
            'function_call': True
        },
        {
            "model": 'ERNIE-3.5-128K',
            "is_origin_vendor": True,
            "service": 'ernie',
            "type": "chat",
            "is_prefix": False,
            "quota": 2.00,
            "token_limit": 128000,
            "token_limit_type": "prompt",
            'order': 2,
            "max_output_tokens": 4096,
            "url": 'https://aip.baidubce.com/rpc/2.0/ai_custom/v1/wenxinworkshop/chat/ernie-3.5-128k',
            'function_call': True
        },
        {
            "model": 'ERNIE-4.0-Turbo-8K',
            "is_origin_vendor": True,
            "service": 'ernie',
            "type": "chat",
            "is_prefix": False,
            "quota": 5.78,
            "token_limit": 8000,
            "token_limit_type": "prompt",
            'order': 3,
            "max_output_tokens": 2048,
            "url": 'https://aip.baidubce.com/rpc/2.0/ai_custom/v1/wenxinworkshop/chat/ernie-4.0-turbo-8k',
            'function_call': True
        },
        {
            "model": 'ERNIE-4.0-8K',
            "is_origin_vendor": True,
            "service": 'ernie',
            "type": "chat",
            "is_prefix": False,
            "quota": 9.11,
            "token_limit": 8000,
            "token_limit_type": "prompt",
            'order': 4,
            "max_output_tokens": 2048,
            "url": 'https://aip.baidubce.com/rpc/2.0/ai_custom/v1/wenxinworkshop/chat/completions_pro',
            'function_call': True
        },
        {
            "model": 'ERNIE-Lite-8K',
            "is_origin_vendor": True,
            "service": 'ernie',
            "type": "chat",
            "is_prefix": False,
            "quota": 0.22,
            "token_limit": 8000,
            "token_limit_type": "prompt",
            'order': 5,
            "max_output_tokens": 2048,
            "url": 'https://aip.baidubce.com/rpc/2.0/ai_custom/v1/wenxinworkshop/chat/ernie-lite-8k',
            'function_call': True
        },
        {
            "model": 'ERNIE-Speed-8K',
            "is_origin_vendor": True,
            "service": 'ernie',
            "type": "chat",
            "is_prefix": False,
            "quota": 0.22,
            "token_limit": 8000,
            "token_limit_type": "prompt",
            'order': 6,
            "max_output_tokens": 2048,
            "url": 'https://aip.baidubce.com/rpc/2.0/ai_custom/v1/wenxinworkshop/chat/ernie_speed',
            'function_call': True
        },
        {
            "model": 'ERNIE-Speed-128K',
            "is_origin_vendor": True,
            "service": 'ernie',
            "type": "chat",
            "is_prefix": False,
            "quota": 0.22,
            "token_limit": 128000,
            "token_limit_type": "prompt",
            'order': 7,
            "max_output_tokens": 4096,
            "url": 'https://aip.baidubce.com/rpc/2.0/ai_custom/v1/wenxinworkshop/chat/ernie-speed-128k',
            'function_call': True
        },
        {
            "model": 'ERNIE-3.5-4K-0205',
            "is_origin_vendor": True,
            "service": 'ernie',
            "type": "chat",
            "is_prefix": False,
            "quota": 2.00,
            "token_limit": 4000,
            'order': 99,
            'hidden': True,
            "max_output_tokens": 2048,
            "url": 'https://aip.baidubce.com/rpc/2.0/ai_custom/v1/wenxinworkshop/chat/ernie-3.5-4k-0205',
            'function_call': True
        },
        {
            "model": 'ERNIE-3.5-8K-0205',
            "is_origin_vendor": True,
            "service": 'ernie',
            "type": "chat",
            "is_prefix": False,
            "quota": 4,
            "token_limit": 8000,
            'order': 3,
            'hidden': True,
            "max_output_tokens": 2048,
            "url": 'https://aip.baidubce.com/rpc/2.0/ai_custom/v1/wenxinworkshop/chat/ernie-3.5-8k-0205',
            'function_call': True
        },
        {
            "model": 'ERNIE-Bot',
            "is_origin_vendor": True,
            "service": 'ernie',
            "type": "chat",
            "is_prefix": False,
            "quota": 2.00,
            "token_limit": 8000,
            "token_limit_type": "prompt",
            'order': 5,
            'hidden': True,
            "max_output_tokens": 2048,
            "url": 'https://aip.baidubce.com/rpc/2.0/ai_custom/v1/wenxinworkshop/chat/completions',
            'function_call': True
        },
        {
            "model": 'ERNIE-Bot-8K',
            "is_origin_vendor": True,
            "service": 'ernie',
            "type": "chat",
            "is_prefix": False,
            "quota": 4.67,
            "token_limit": 8000,
            "token_limit_type": "prompt",
            'order': 6,
            'hidden': True,
            "max_output_tokens": 2048,
            "url": 'https://aip.baidubce.com/rpc/2.0/ai_custom/v1/wenxinworkshop/chat/completions',
            'function_call': True
        },
        {
            "model": 'ERNIE-Bot-4',
            "is_origin_vendor": True,
            "service": 'ernie',
            "type": "chat",
            "is_prefix": False,
            "quota": 18.00,
            "token_limit": 8000,
            "token_limit_type": "prompt",
            'order': 7,
            'hidden': True,
            "max_output_tokens": 2048,
            "url": 'https://aip.baidubce.com/rpc/2.0/ai_custom/v1/wenxinworkshop/chat/completions_pro',
            'function_call': True
        },
        {
            "model": 'ERNIE-Bot-turbo',
            "is_origin_vendor": True,
            "service": 'ernie',
            "type": "chat",
            "is_prefix": False,
            "quota": 1.41,
            "token_limit": 10000,
            'order': 4,
            'hidden': True,
            "max_output_tokens": 1024,
            "url": 'https://aip.baidubce.com/rpc/2.0/ai_custom/v1/wenxinworkshop/chat/eb-instant',
            'function_call': True
        },
        {
            "model": 'Embedding-V1',
            "is_origin_vendor": True,
            "service": 'ernie',
            "type": "embedding",
            "is_prefix": False,
            "quota": 0.15,
            'order': 1000,
            "token_limit": 10000,
            'dim': 1536,
            'dim_origin': 1536
        }
    ]

def prepare_chat(auth_info, preset):
    return {
        'api_key': auth_info['api_key'],
        'secret_key': auth_info['secret_key']
    }

class _InvalidBaiduClient(Exception):
    """OAuth rejected the credentials, distinct from cache and transport failures."""


def get_access_token(api_key, secret_key, *, loop_generation=False, **request_options):
    key = access_token_key(api_key, secret_key)
    redis = lanying_redis.get_redis_connection()
    access_token = lanying_redis.redis_get(redis, key)
    if access_token:
        return access_token
    url = f"https://aip.baidubce.com/oauth/2.0/token?grant_type=client_credentials&client_id={api_key}&client_secret={secret_key}"
    payload = json.dumps("")
    headers = {
        'Content-Type': 'application/json',
        'Accept': 'application/json'
    }
    try:
        response = requests.request("POST", url, headers=headers, data=payload, **request_options)
        rejected = loop_generation and response.status_code == 401
        data = {} if rejected else response.json()
        access_token = data.get("access_token")
        if access_token:
            redis.setex(key, ACCESS_TOKEN_REFRESH_TIME, access_token)
            logging.info("refresh baidu access_token: success")
            return access_token
    except Exception as exc:
        # The OAuth request URL contains both credentials.
        logging.warning("refresh baidu access_token failed | error_type:%s", type(exc).__name__)
        return None
    if rejected or (loop_generation and response.status_code in (200, 400, 403)
                    and data.get('error') == 'invalid_client'):
        raise _InvalidBaiduClient
    logging.info("refresh baidu access_token: fail")
    return None

def chat_model_url(model):
    return next((config['url'] for config in model_configs()
                 if config['type'] == 'chat' and config['model'] == model), None)


def chat(prepare_info, preset, model_config):
    model_url = model_config.get('url')
    if model_config.get('is_custom_vendor') or not model_url:
        model_url = chat_model_url(preset.get('model'))
    if not model_url:
        return {'result': 'error', 'reason': 'model_not_configured'}

    api_key = prepare_info['api_key']
    secret_key = prepare_info['secret_key']
    auth = prepare_info.get('auth_info') or {}
    timeout = auth.get('request_timeout_seconds') or auth.get('validation_timeout_seconds')
    deadline = time.monotonic() + timeout if timeout else None
    request_options = {'timeout': timeout} if timeout else {}
    try:
        access_token = get_access_token(
            api_key, secret_key, loop_generation=prepare_info.get('loop_generation', False), **request_options)
    except _InvalidBaiduClient:
        return {'result': 'error', 'code': 'invalid_vendor_auth', 'msg': 'Baidu authentication failed'}
    if access_token is None:
        logging.info("baidu chat_completion | failed to get access_token")
        return {
            'result': 'error',
            'reason': 'fail_to_get_access_token'
        }
    url = f"{model_url}?access_token={access_token}"
    final_preset = format_preset(prepare_info, preset)
    output_tokens = lanying_openai_compat.limit_completion_tokens(preset, model_config).get('max_tokens')
    if type(output_tokens) is int and output_tokens > 0:
        final_preset['max_output_tokens'] = max(2, output_tokens)
    headers = {"Content-Type": "application/json"}
    if deadline is not None:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return {'result': 'error', 'reason': 'request_timeout'}
        request_options['timeout'] = remaining
    response = None
    try:
        logging.info("baidu chat request | model:%s, stream:%s", preset.get("model"), preset.get("stream", False))
        stream = final_preset.get("stream", False)
        if stream:
            response = requests.request("POST", url, headers=headers, json=final_preset, stream=True, **request_options)
            if error := lanying_openai_compat.loop_model_http_error(prepare_info, response):
                return error
            logging.info(f"baidu chat_completion finish | code={response.status_code}, stream={stream}")
            if response.status_code == 200:
                def generator():
                    for fields, payload in lanying_openai_compat.iter_sse_events(response):
                        if payload.strip() == '[DONE]':
                            yield {'stream_done': True}
                            return
                        # Baidu may also return a plain JSON error on a streaming request.
                        if not payload and not (fields and fields[0].lstrip().startswith('{')):
                            continue
                        data = json.loads(payload or '\n'.join(fields))
                        if 'error_code' in data and 'error_msg' in data:
                            chunk_info = {'error': {'code': data['error_code'], 'message': data['error_msg']}}
                        elif payload:
                            chunk_info = {'content': data.get('result', '')}
                            if 'function_call' in data:
                                chunk_info['tool_calls'] = lanying_openai_compat.function_call_to_tool_calls(data['function_call'])
                            if 'finish_reason' in data:
                                chunk_info['finish_reason'] = data['finish_reason']
                        else:
                            continue
                        if 'usage' in data:
                            chunk_info['usage'] = data['usage']
                        yield chunk_info
                        if data.get('is_end'):
                            yield {'stream_done': True}
                            return
                return {
                    'result': 'ok',
                    'reply' : '',
                    'reply_generator': generator(),
                    'usage' : {
                        'completion_tokens': 0,
                        'prompt_tokens': 0,
                        'total_tokens': 0
                    }
                }
            else:
                logging.warning("chat stream request failed | status:%s", response.status_code)
                response_json = {}
                try:
                    response_json = response.json()
                except Exception as e:
                    pass
                return {
                    'result': 'error',
                    'reason': 'bad_status_code',
                    'response': response_json
                }
        else:
            response = requests.request("POST", url, headers=headers, json=final_preset, **request_options)
            if error := lanying_openai_compat.loop_model_http_error(prepare_info, response):
                return error
            logging.info(f"baidu chat_completion finish | code={response.status_code}")
            res = response.json()
            error_code = res.get('error_code')
            error_msg = res.get('error_msg')
            if error_code:
                return {
                    'result': 'error',
                    'reason': error_msg,
                    'code': error_code
                }
            usage = res.get('usage',{})
            tool_calls = []
            if 'function_call' in res:
                tool_calls = lanying_openai_compat.function_call_to_tool_calls({
                    'name': res['function_call'].get('name'),
                    'arguments': res['function_call'].get('arguments'),
                })
            return {
                'result': 'ok',
                'reply': res['result'],
                'tool_calls': tool_calls,
                'finish_reason': res.get('finish_reason', ''),
                'usage': lanying_openai_compat.normalize_usage(usage)
            }
    except Exception as e:
        logging.error("chat adapter error | error_type:%s", type(e).__name__)

        return {'result': 'error', 'reason': str(response.status_code) if response is not None else 'request_failed',
                'response': response}

def prepare_embedding(auth_info, type):
    return {
        'api_key': auth_info['api_key'],
        'secret_key': auth_info['secret_key']
    }

def embedding(prepare_info, model, text, model_config):
    api_key = prepare_info['api_key']
    secret_key = prepare_info['secret_key']
    access_token = get_access_token(api_key, secret_key)
    model = "Embedding-V1"
    if access_token is None:
        logging.info("baidu embedding | failed to get access_token")
        return {
            'result': 'error',
            'reason': 'fail_to_get_access_token'
        }
    url = f"https://aip.baidubce.com/rpc/2.0/ai_custom/v1/wenxinworkshop/embeddings/embedding-v1?access_token={access_token}"
    headers = {"Content-Type": "application/json"}
    body = {
        "input": [
            text
        ]
    }
    logging.info(f"baidu embedding start | access_token_len={len(access_token)}")
    response = requests.post(url, headers=headers, json = body)
    logging.info(f"baidu embedding finish | code={response.status_code}, response={response.text}")
    try:
        res = response.json()
        error_code = res.get('error_code')
        error_msg = res.get('error_msg')
        if error_code:
            return {
                'result': 'error',
                'reason': error_msg,
                'code': error_code
            }
        embedding = res['data'][0]['embedding']
        if len(embedding) < 1536:
            embedding = embedding + [0.0 for i in range(1536-len(embedding))]
        usage = res.get('usage',{})
        return {
            'result': 'ok',
            'model': model,
            'embedding': embedding,
            'usage': lanying_openai_compat.normalize_usage(usage)
        }
    except Exception as e:
        logging.exception(e)
        logging.info(f"fail to transform response:{response}")
        return {
            'result': 'error',
            'reason': 'unknown',
            'model': model,
            'response': response
        }

def encoding_for_model(model): # for temp
    if model == "Embedding-V1":
        return tiktoken.get_encoding("cl100k_base")
    else:
        return tiktoken.encoding_for_model("gpt-3.5-turbo")

def format_preset(prepare_info, preset):
    support_fields = ["messages", "temperature", "top_p", "penalty_score", "user_id", "stream", "stop", "disable_search", "enable_citation", "functions", "tool_choice", "tools"]
    if 'functions' not in preset and 'tools' in preset:
        preset = dict(preset)
        preset['functions'] = lanying_openai_compat.tools_to_functions(preset.get('tools', []))
    ret = dict()
    for key in support_fields:
        if key in preset:
            if key == "messages":
                messages = []
                last_tool_call_id = ''
                for message in preset['messages']:
                    normalized_message, last_tool_call_id = lanying_openai_compat.normalize_chat_message(message, last_tool_call_id)
                    if normalized_message is not None and 'role' in normalized_message and 'content' in normalized_message:
                        role = normalized_message['role']
                        content = lanying_openai_compat.extract_text_from_content(normalized_message['content'])
                        legacy_function_call = lanying_openai_compat.tool_calls_to_function_call(normalized_message.get('tool_calls', []))
                        if len(content) > 0 or legacy_function_call is not None:
                            if role == "system":
                                messages.append({'role':'user', 'content':content})
                                messages.append({'role':'assistant', 'content':ASSISTANT_MESSAGE_DEFAULT})
                            elif role == "user":
                                if len(messages) > 0 and messages[-1]['role'] == 'user':
                                    messages.append({'role':'assistant', 'content':ASSISTANT_MESSAGE_DEFAULT})
                                messages.append({'role':'user', 'content':content})
                            elif role == 'assistant':
                                if len(messages) > 0 and messages[-1]['role'] in ['user','function']:
                                    if legacy_function_call is not None:
                                        messages.append({'role':'assistant', 'content':content, 'function_call': legacy_function_call})
                                    else:
                                        messages.append({'role':'assistant', 'content':content})
                            elif role == 'tool':
                                function_message = {
                                    'role': 'function',
                                    'name': normalized_message.get('name', ''),
                                    'content': normalized_message.get('content', '')
                                }
                                messages.append(function_message)
                ret[key] = messages
            elif key == "functions":
                functions = []
                for function in preset['functions']:
                    function_obj = {}
                    for k,v in function.items():
                        if k in ["name", "description", "parameters"]:
                            function_obj[k] = v
                    functions.append(function_obj)
                ret[key] = functions
            elif key == "tool_choice":
                function_call = lanying_openai_compat.tool_choice_to_function_call(preset.get('tool_choice'))
                if function_call is not None:
                    ret['function_call'] = function_call
            else:
                ret[key] = preset[key]
    return ret

def access_token_key(api_key, secret_key):
    sha_value = hashlib.sha256((api_key+secret_key).encode('utf-8')).hexdigest()
    return f"lanying-connector:baidu:access-token:{api_key}:{sha_value}"
