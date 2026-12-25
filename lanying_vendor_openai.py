import logging
import tiktoken
import os
import types
import time
import json
import requests
from urllib.parse import urlparse
import lanying_openai_compat
import lanying_utils
from lanying_logging import log_assist_chat_input

SUPPORT_NATIVE_TOOLS = True
PROXY_API_ENDPOINT_HEADER = 'X-Lanying-Proxy-Api-Endpoint'


def get_request_timeout(prepare_info):
    configured = lanying_openai_compat.chat_timeout_options(prepare_info)
    if configured:
        return configured['timeout']
    auth_info = prepare_info.get('auth_info', {}) or {}
    try:
        timeout_seconds = int(auth_info.get('validation_timeout_seconds', 0))
        if timeout_seconds > 0:
            return timeout_seconds
    except Exception:
        pass
    return None


def _chat_model_config(model, quota, token_limit, max_output_tokens, **kwargs):
    config = {
        "model": model,
        "is_origin_vendor": True,
        "service": 'chatgpt',
        "type": "chat",
        "is_prefix": False,
        "quota": quota,
        "token_limit": token_limit,
        'max_output_tokens': max_output_tokens
    }
    config.update(kwargs)
    return config


def _priced_chat_model_config(model, quota, input_price, output_price, token_limit, max_output_tokens, currency='USD', **kwargs):
    config = _chat_model_config(model, quota, token_limit, max_output_tokens, **kwargs)
    config['input_price'] = float(input_price)
    config['output_price'] = float(output_price)
    config['currency'] = str(currency or 'USD').upper()
    return config


def _is_modern_reasoning_model(model):
    model = str(model or '')
    if model.startswith("o1"):
        return True
    if model.startswith("o3-"):
        return True
    if model.startswith(("gpt-5", "gpt-6")):
        return True
    return model in ['o3', 'o4-mini']


def _is_gpt5_family_model(model):
    model = str(model or '')
    return model.startswith("gpt-5")


def _is_sampling_restricted_reasoning_model(model):
    model = str(model or '')
    return _is_modern_reasoning_model(model) or _is_gpt5_family_model(model)


def _strip_keys(data, keys):
    if not isinstance(data, dict):
        return data
    ret = dict(data)
    removed_keys = []
    for key in keys:
        if key in ret:
            removed_keys.append(key)
            ret.pop(key, None)
    if removed_keys:
        logging.info(f"strip unsupported openai chat params | keys:{removed_keys}, model:{ret.get('model', '')}")
    return ret


def _normalize_reasoning_messages(messages):
    normalized_messages = []
    for message in messages:
        if not isinstance(message, dict) or 'role' not in message:
            continue
        item = dict(message)
        if item['role'] == 'system':
            item['role'] = 'developer'
        normalized_messages.append(item)
    return normalized_messages


def _sort_openai_model_configs(configs):
    chat_models = []
    other_models = []
    for config in configs:
        if config.get('type') == 'chat':
            chat_models.append(config)
        else:
            other_models.append(config)
    if len(chat_models) > 1:
        default_models = []
        gpt_models = []
        o_models = []
        other_chat_models = []
        for item in chat_models:
            model = str(item.get('model', ''))
            if item.get('is_default', False):
                default_models.append(item)
            elif model.startswith('gpt'):
                gpt_models.append(item)
            elif model.startswith('o'):
                o_models.append(item)
            else:
                other_chat_models.append(item)
        default_models.sort(key=lambda item: str(item.get('model', '')), reverse=True)
        gpt_models.sort(key=lambda item: str(item.get('model', '')), reverse=True)
        o_models.sort(key=lambda item: str(item.get('model', '')), reverse=True)
        other_chat_models.sort(key=lambda item: str(item.get('model', '')), reverse=True)
        chat_models = default_models + gpt_models + o_models + other_chat_models
    return chat_models + other_models

# https://developers.openai.com/api/docs/pricing

def model_configs():
    return _sort_openai_model_configs([
        _priced_chat_model_config(
            'gpt-6-luna', 0.43, 0.10, 0.50, 1050000, 128000,
            is_default=True, support_vision=True, function_call=True, reasoning=True,
            message_assist_reasoning_effort='none'
        ),
        _priced_chat_model_config(
            'gpt-6.1-terra', 2.30, 1.00, 5.00, 1050000, 128000,
            support_vision=True, function_call=True, reasoning=True,
            message_assist_reasoning_effort='none'
        ),
        _priced_chat_model_config(
            'gpt-6.2-sol', 4.37, 2.00, 10.00, 1050000, 128000,
            input_token_limit=922000, support_vision=True, function_call=True, reasoning=True
        ),
        _priced_chat_model_config(
            'gpt-5-mini',
            0.94,
            0.25,
            2.0,
            400000,
            128000,
            support_vision=True,
            function_call=True,
            reasoning=True,
            message_assist_reasoning_effort='minimal'
        ),
        _priced_chat_model_config(
            'gpt-5.4-mini',
            1.97,
            0.75,
            4.5,
            400000,
            128000,
            support_vision=True,
            function_call=True,
            reasoning=True,
            message_assist_reasoning_effort='none'
        ),
        _priced_chat_model_config(
            'gpt-5.4',
            6.06,
            2.5,
            15.0,
            1050000,
            128000,
            support_vision=True,
            function_call=True,
            reasoning=True,
            message_assist_reasoning_effort='none'
        ),
        _priced_chat_model_config(
            'gpt-4.1-mini',
            0.95,
            0.4,
            1.6,
            1047576,
            32768,
            support_vision=True,
            function_call=True
        ),
        _priced_chat_model_config(
            'gpt-5',
            3.79,
            1.25,
            10.0,
            400000,
            128000,
            support_vision=True,
            function_call=True,
            reasoning=True,
            message_assist_reasoning_effort='minimal'
        ),
        _priced_chat_model_config(
            'gpt-5.2',
            5.21,
            1.75,
            14.0,
            400000,
            128000,
            support_vision=True,
            function_call=True,
            reasoning=True,
            message_assist_reasoning_effort='none'
        ),
        _priced_chat_model_config(
            'gpt-4.1',
            3.85,
            2.0,
            8.0,
            1047576,
            32768,
            support_vision=True,
            function_call=True
        ),
        _priced_chat_model_config(
            'o4-mini',
            2.22,
            1.1,
            4.4,
            200000,
            100000,
            support_vision=True,
            function_call=True,
            reasoning=True,
            message_assist_reasoning_effort='low'
        ),
        _priced_chat_model_config(
            'gpt-4o-mini',
            0.49,
            0.15,
            0.6,
            128000,
            16384,
            support_vision=False,
            function_call=True
        ),
        _priced_chat_model_config(
            'gpt-5.1',
            3.79,
            1.25,
            10.0,
            400000,
            128000,
            support_vision=True,
            function_call=True,
            reasoning=True,
            message_assist_reasoning_effort='none'
        ),
        _priced_chat_model_config(
            'gpt-5.4-nano',
            0.70,
            0.2,
            1.25,
            400000,
            128000,
            support_vision=True,
            function_call=True,
            reasoning=True,
            message_assist_reasoning_effort='none'
        ),
        _priced_chat_model_config(
            'gpt-5-nano',
            0.36,
            0.05,
            0.4,
            400000,
            128000,
            support_vision=True,
            function_call=True,
            reasoning=True,
            message_assist_reasoning_effort='minimal'
        ),
        _priced_chat_model_config(
            'gpt-4.1-nano',
            0.40,
            0.1,
            0.4,
            1047576,
            32768,
            support_vision=True,
            function_call=True
        ),
        _priced_chat_model_config(
            'o3',
            3.85,
            2.0,
            8.0,
            200000,
            100000,
            support_vision=True,
            function_call=True,
            reasoning=True,
            message_assist_reasoning_effort='low'
        ),
        _priced_chat_model_config(
            'gpt-3.5-turbo',
            1.00,
            0.5,
            1.5,
            16385,
            4096,
            function_call=True
        ),
        _priced_chat_model_config(
            'gpt-4o',
            8.00,
            5.0,
            15.0,
            128000,
            16384,
            support_vision=False,
            function_call=True
        ),
        _priced_chat_model_config(
            'o1',
            27.44,
            15.0,
            60.0,
            200000,
            100000,
            support_vision=True,
            function_call=True,
            reasoning=True,
            message_assist_reasoning_effort='low'
        ),
        _priced_chat_model_config(
            'gpt-4-turbo',
            15.78,
            10.0,
            30.0,
            128000,
            4096,
            support_vision=True,
            function_call=True
        ),
        _priced_chat_model_config(
            'gpt-4',
            39.11,
            30.0,
            60.0,
            8192,
            8192,
            function_call=True
        ),
        _priced_chat_model_config(
            'gpt-3.5-turbo-0125',
            1.00,
            0.5,
            1.5,
            16385,
            4096,
            function_call=True
        ),
        _priced_chat_model_config(
            'gpt-3.5-turbo-1106',
            1.52,
            1.0,
            2.0,
            16385,
            4096,
            function_call=True
        ),
        _priced_chat_model_config(
            'gpt-4o-2024-05-13',
            8.00,
            5.0,
            15.0,
            128000,
            16384,
            support_vision=False,
            function_call=True
        ),
        _priced_chat_model_config(
            'gpt-4-turbo-2024-04-09',
            15.78,
            10.0,
            30.0,
            128000,
            4096,
            support_vision=True,
            function_call=True
        ),
        _priced_chat_model_config(
            'gpt-4o-mini-2024-07-18',
            0.49,
            0.15,
            0.6,
            128000,
            16384,
            support_vision=False,
            function_call=True
        ),
        _priced_chat_model_config(
            'gpt-3.5-turbo-16k',
            3.59,
            3.0,
            4.0,
            16385,
            4096,
            hidden=True,
            function_call=True
        ),
        _priced_chat_model_config(
            'gpt-4-32k',
            78.00,
            60.0,
            120.0,
            32768,
            8192,
            hidden=True,
            function_call=True
        ),
        {
            "model": 'text-embedding-ada-002',
            "is_origin_vendor": True,
            "service": 'chatgpt',
            "type": "embedding",
            "is_prefix": False,
            "quota": 0.13,
            "token_limit": 8191,
            'dim': 1536,
            'dim_origin': 1536
        },
        {
            "model": 'text-embedding-3-small',
            "is_origin_vendor": True,
            "service": 'chatgpt',
            "type": "embedding",
            "is_prefix": False,
            "quota": 0.03,
            "token_limit": 8191,
            'dim': 1536,
            'dim_origin': 1536
        },
        {
            "model": 'text-embedding-3-large',
            "is_origin_vendor": True,
            "service": 'chatgpt',
            "type": "embedding",
            "is_prefix": False,
            "quota": 0.17,
            "token_limit": 8191,
            'dim': 1536,
            'dim_origin': 3072
        },
        {
            "model": 'dall-e-3',
            "is_origin_vendor": True,
            "service": 'chatgpt',
            "type": "image",
            "is_prefix": False,
            "quota": 100,
            "image_quota":{
                "standard_1024x1024": 53.33,
                "standard_1024x1792": 106.67,
                "standard_1792x1024": 106.67,
                "hd_1024x1024": 106.67,
                "hd_1024x1792": 160.00,
                "hd_1792x1024": 160.00
            },
            "token_limit": 16000,
            'hidden': True
        },
        {
            "model": 'dall-e-2',
            "is_origin_vendor": True,
            "service": 'chatgpt',
            "type": "image",
            "is_prefix": False,
            "quota": 100,
            "image_quota":{
                "standard_1024x1024": 15,
                "standard_512x512": 14,
                "standard_256x256": 12
            },
            "token_limit": 16000,
            'hidden': True
        },
        {
            "model": 'whisper-1',
            "is_origin_vendor": True,
            "service": 'chatgpt',
            "type": "speech_to_text",
            "is_prefix": False,
            "quota": 1,
            "quota_count_type": "audio_duration_second",
            "quota_count_value": 10,
            "token_limit": 16000,
            'hidden': True
        },
        {
            "model": 'tts-1',
            "is_origin_vendor": True,
            "service": 'chatgpt',
            "type": "text_to_speech",
            "is_prefix": False,
            "quota": 1.5,
            "quota_count_type": "chat_count",
            "quota_count_value": 100,
            "token_limit": 16000,
            'hidden': True
        },
        {
            "model": 'tts-1-hd',
            "is_origin_vendor": True,
            "service": 'chatgpt',
            "type": "text_to_speech",
            "is_prefix": False,
            "quota": 3,
            "quota_count_type": "chat_count",
            "quota_count_value": 100,
            "token_limit": 16000,
            'hidden': True
        }
    ])

def prepare_chat(auth_info, preset):
    if 'messages' in preset:
        messages = []
        for message in preset['messages']:
            if 'role' in message and 'content' in message:
                msg = {}
                for k,v in message.items():
                    if k in ['role', 'content', 'name', 'function_call', 'tool_calls', 'tool_call_id']:
                        msg[k] = v
                messages.append(msg)
        preset['messages'] = messages
    return {
        'api_key' : auth_info['api_key'],
        'api_endpoint': auth_info.get('api_endpoint', ''),
        'api_endpoint_server_location': auth_info.get('api_endpoint_server_location', 'overseas')
    }

def record_reasoning_usage(result, usage):
    details = usage.get('completion_tokens_details') if isinstance(usage, dict) else None
    if isinstance(details, dict) and type(details.get('reasoning_tokens')) is int:
        result['_reasoning_tokens'] = details['reasoning_tokens']


def format_chat_request(prepare_info, preset, model_config):
    final_preset = format_preset(preset, model_config)
    if 'assist_input_trace' in prepare_info:
        trace = prepare_info['assist_input_trace']
        if trace.get('source') == 'chatbot':
            trace['model'] = final_preset.get('model', trace['model'])
        log_assist_chat_input(trace, final_preset)
    return final_preset


def chat_http_error(prepare_info, response):
    if error := lanying_openai_compat.loop_model_http_error(prepare_info, response):
        return error
    try:
        body = response.json()
    except Exception:
        body = {}
    result = {'result': 'error', 'reason': 'bad_status_code',
              'status_code': response.status_code, 'response': body}
    if 'assist_input_trace' in prepare_info:
        result['upstream_request_id'] = response.headers.get('x-request-id')
    return result


def chat_exception_result(prepare_info, error):
    logging.error("chat adapter error | error_type:%s", type(error).__name__)
    result = {'result': 'error', 'reason': 'exception'}
    if 'assist_input_trace' in prepare_info:
        if isinstance(error, requests.exceptions.Timeout):
            result['error_type'] = 'timeout'
        elif isinstance(error, requests.exceptions.ConnectionError):
            result['error_type'] = 'connection'
        else:
            result['error_type'] = 'adapter_error'
    return result


def chat(prepare_info, preset, model_config):
    api_base, headers = get_api_base_and_headers(prepare_info)
    url = api_base + '/chat/completions'
    final_preset = format_chat_request(prepare_info, preset, model_config)
    logging.info("openai chat request | model:%s, stream:%s", final_preset.get("model"), final_preset.get("stream", False))
    try:
        stream = final_preset.get("stream", False)
        request_timeout = get_request_timeout(prepare_info)
        if stream:
            response = requests.request("POST", url, headers=headers, json=final_preset, stream=True, timeout=request_timeout)
            logging.info(f"openai chat_completion finish | code={response.status_code}, stream:{stream}")
            if response.status_code == 200:
                def generator():
                    got_stream_usage = False
                    for delta in lanying_openai_compat.iter_chat_sse_deltas(response):
                        if 'usage' in delta:
                            got_stream_usage = True
                            record_reasoning_usage(result, delta['usage'])
                        yield delta
                    if got_stream_usage:
                        logging.info(f"openai stream usage chunk received | model:{final_preset.get('model', '')}")
                    else:
                        logging.info(f"openai stream usage chunk missing | model:{final_preset.get('model', '')}")
                result = {
                    'result': 'ok',
                    'reply' : '',
                    'reply_generator': generator(),
                    'usage' : {
                        'completion_tokens': 0,
                        'prompt_tokens': 0,
                        'total_tokens': 0
                    }
                }
                return result
            return chat_http_error(prepare_info, response)
        else:
            response = requests.request("POST", url, headers=headers, json=final_preset, timeout=request_timeout)
            logging.info(f"openai chat_completion finish | code={response.status_code}")
            if response.status_code == 200:
                res = response.json()
                usage = res.get('usage',{})
                response_message = res['choices'][0]['message']
                reply = response_message.get('content', '')
                reply = lanying_openai_compat.vendor_reply_text(reply, model_config)
                if 'audio' in response_message and isinstance(response_message['audio'], dict):
                    audio = response_message['audio']
                    if 'transcript' in audio:
                        reply = audio['transcript']
                else:
                    audio = None
                tool_calls = response_message.get('tool_calls', [])
                finish_reason = ''
                try:
                    finish_reason = res['choices'][0]['finish_reason']
                except Exception as e:
                    pass
                result = {
                    'result': 'ok',
                    'reply' : reply,
                    'audio': audio,
                    'finish_reason': finish_reason,
                    'tool_calls': tool_calls,
                    'usage': lanying_openai_compat.normalize_usage(usage)
                }
                if len(res['choices']) > 1 or response_message.get('refusal'):
                    result['choices'] = res['choices']
                record_reasoning_usage(result, usage)
                return result
            else:
                return chat_http_error(prepare_info, response)
    except Exception as e:
        return chat_exception_result(prepare_info, e)

def prepare_embedding(auth_info, _):
    return {
        'api_key' : auth_info['api_key'],
        'api_endpoint': auth_info.get('api_endpoint', '')
    }

def embedding(prepare_info, model, text, model_config):
    api_base, headers = get_api_base_and_headers(prepare_info)
    url = api_base + '/embeddings'
    type = prepare_info.get('type', '')
    if model == '':
        model = 'text-embedding-ada-002'
    json_body = {"input":text, "model":model}
    if model == 'text-embedding-3-large':
        json_body['dimensions'] = 1536
    try:
        logging.info(f"openai embedding start | type={type}")
        response = requests.request("POST", url, headers=headers, json=json_body)
        logging.info(f"openai embedding finish: response:{response}")
        res = response.json()
        if 'data' not in res:
            logging.info(f"openai embedding finish with error:{res}")
        #logging.info(f"openai embedding detail | res={res}")
        embedding = res['data'][0]['embedding']
        usage = res.get('usage',{})
        return {
            'result':'ok',
            'embedding': embedding,
            'model': model,
            'usage': lanying_openai_compat.normalize_usage(usage)
        }
    except Exception as e:
        logging.exception(e)
        return {
            'result': 'error',
            'reason': 'unknown',
            'model': model
        }

def encoding_for_model(model):
    try:
        return tiktoken.encoding_for_model(model)
    except KeyError:
        logging.info(f"fallback to cl100k_base encoding for unknown openai-compatible model: {model}")
        return tiktoken.get_encoding("cl100k_base")

def format_preset(preset, model_config):
    preset = lanying_openai_compat.limit_completion_tokens(preset, model_config)
    # Use the effective model before selecting token, role and sampling parameters.
    if model_config.get('is_origin_vendor') and model_config.get('requested_model'):
        preset['model'] = model_config['model']
    model = preset.get('model', '')
    is_modern_reasoning_model = _is_modern_reasoning_model(model)
    support_fields = ['model', "messages", "tools", "tool_choice", "temperature", "top_p", "n", "stop", "presence_penalty", "frequency_penalty", "logit_bias", "user", "stream"]
    if is_modern_reasoning_model:
        support_fields.append("max_completion_tokens")
        support_fields.append("reasoning_effort")
    else:
        support_fields.append("max_tokens")
    if 'tools' not in preset and 'functions' in preset:
        preset = dict(preset)
        preset['tools'] = lanying_openai_compat.functions_to_tools(preset.get('functions', []))
    if 'tool_choice' not in preset and 'function_call' in preset:
        preset = dict(preset)
        preset['tool_choice'] = lanying_openai_compat.function_call_to_tool_choice(preset.get('function_call'))
    if is_modern_reasoning_model and 'max_completion_tokens' not in preset and 'max_tokens' in preset:
        preset = dict(preset)
        preset['max_completion_tokens'] = preset.get('max_tokens')
    if is_modern_reasoning_model and 'messages' in preset:
        preset = dict(preset)
        preset['messages'] = _normalize_reasoning_messages(preset.get('messages', []))
    ret = dict()
    for key in support_fields:
        if key in preset:
            ret[key] = preset[key]
    if is_modern_reasoning_model:
        ret = _strip_keys(ret, ['stop'])
    if _is_sampling_restricted_reasoning_model(model):
        ret = _strip_keys(ret, ['temperature', 'top_p', 'presence_penalty', 'frequency_penalty'])
    if not model_config.get('function_call', True):
        ret.pop('tools', None)
        ret.pop('tool_choice', None)
    if model_config.get('is_origin_vendor') and model_config.get('model') in ('gpt-6-luna', 'gpt-6.2-sol'):
        ret = lanying_openai_compat.apply_openai_chat_model(ret, model_config['model'])
    if 'stream' in ret and ret['stream'] == True:
        ret['stream_options'] = {
            'include_usage': True
        }
    if model_config.get('support_audio', False) == True:
        if 'modalities' not in ret:
            ret['modalities'] = ["text", "audio"]
        if 'audio' not in ret:
            ret['audio'] = {"voice": "alloy", "format": "mp3"}
        if 'stream' in ret:
            del ret['stream']
        if 'stream_options' in ret:
            del ret['stream_options']
    return ret

def is_official_openai_endpoint(api_endpoint):
    endpoint = str(api_endpoint or '').strip()
    if endpoint == '':
        return False
    try:
        parsed = urlparse(endpoint)
        host = (parsed.hostname or '').lower()
        return host == 'api.openai.com'
    except Exception:
        return False


def get_default_api_base(prepare_info):
    auth_info = prepare_info.get('auth_info', {}) or {}
    vendor_type = str(auth_info.get('vendor_type', '') or '').strip().lower()
    if vendor_type == 'openrouter':
        return 'https://openrouter.ai/api/v1'
    return 'https://api.openai.com/v1'


def get_api_endpoint_server_location(prepare_info):
    auth_info = prepare_info.get('auth_info', {}) or {}
    location = prepare_info.get('api_endpoint_server_location', auth_info.get('api_endpoint_server_location', 'overseas'))
    return str(location or 'overseas').strip().lower()


def should_use_proxy_for_custom_endpoint(prepare_info):
    return get_api_endpoint_server_location(prepare_info) != 'domestic'


def validate_custom_api_endpoint(api_endpoint):
    endpoint = str(api_endpoint or '').strip()
    if endpoint == '':
        return
    if not lanying_utils.is_valid_public_url(endpoint):
        raise ValueError('api_endpoint_not_valid')


def get_api_base_and_headers(prepare_info):
    proxy_api_base = os.getenv("LANYING_CONNECTOR_OPENAI_PROXY_API_BASE", '')
    proxy_api_key = os.getenv("LANYING_CONNECTOR_OPENAI_PROXY_API_KEY", '')
    api_key = prepare_info['api_key']
    api_endpoint = str(prepare_info.get('api_endpoint', '') or '').strip()
    default_api_base = get_default_api_base(prepare_info)
    target_api_base = default_api_base
    use_proxy = len(proxy_api_base) > 0
    if api_endpoint != '':
        if not is_official_openai_endpoint(api_endpoint):
            validate_custom_api_endpoint(api_endpoint)
            use_proxy = len(proxy_api_base) > 0 and should_use_proxy_for_custom_endpoint(prepare_info)
        target_api_base = api_endpoint.rstrip('/')
    if use_proxy:
        api_base = proxy_api_base
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Basic {proxy_api_key}",
            "Authorization-Next": f"Bearer {api_key}"
        }
        headers[PROXY_API_ENDPOINT_HEADER] = target_api_base
    else:
        api_base = target_api_base
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}",
        }
    return (api_base, headers)


def list_remote_models(auth_info):
    prepare_info = {
        'api_key': str(auth_info.get('api_key', '') or '').strip(),
        'api_endpoint': str(auth_info.get('api_endpoint', '') or '').strip(),
        'api_endpoint_server_location': str(auth_info.get('api_endpoint_server_location', 'overseas') or 'overseas').strip(),
        'auth_info': auth_info,
    }
    api_base, headers = get_api_base_and_headers(prepare_info)
    url = api_base.rstrip('/') + '/models'
    request_timeout = get_request_timeout(prepare_info)
    response = requests.request("GET", url, headers=headers, timeout=request_timeout)
    response_data = response.text
    try:
        response_data = response.json()
    except Exception:
        pass
    return {
        'result': 'ok',
        'status_code': response.status_code,
        'response': response_data
    }
