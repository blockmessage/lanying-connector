import logging
import tiktoken
import requests
import json
import copy
import lanying_openai_compat

SUPPORT_NATIVE_TOOLS = True

def model_configs():
    return [
        {
            "model": 'Doubao-1.5-pro-32k',
            "is_origin_vendor": True,
            "service": 'doubao',
            'real_model': 'doubao-1-5-pro-32k-250115',
            "type": "chat",
            "is_prefix": False,
            "quota": 0.39,
            "token_limit": 128000,
            "max_output_tokens": 12000,
            'order': 1.1,
            'function_call': True
        },
        {
            "model": 'Doubao-1.5-lite-32k',
            "is_origin_vendor": True,
            "service": 'doubao',
            'real_model': 'doubao-1-5-lite-32k-250115',
            "type": "chat",
            "is_prefix": False,
            "quota": 0.28,
            "token_limit": 32000,
            "output_token_limit": 12000,
            "max_output_tokens": 12000,
            'order': 1.2,
            'function_call': True
        },
        {
            "model": 'DeepSeek-V3.2',
            "service": 'deepseek',
            'real_model': 'deepseek-v3-2-251201',
            "type": "chat",
            "is_prefix": False,
            "quota": 0.89,
            "token_limit": 128000,
            "input_token_limit": 96000,
            "output_token_limit": 32000,
            "max_output_tokens": 32000,
            'order': 2.1,
            'function_call': True
        },
        {
            "model": 'DeepSeek-R1',
            "service": 'deepseek',
            'real_model': 'deepseek-r1-250528',
            "type": "chat",
            "is_prefix": False,
            "quota": 1.26,
            "token_limit": 128000,
            "input_token_limit": 96000,
            "output_token_limit": 32000,
            "max_output_tokens": 32000,
            'order': 2.2,
            'function_call': False
        },
        {
            "model": 'DeepSeek-V3.1',
            "service": 'deepseek',
            'real_model': 'deepseek-v3-1-terminus',
            "type": "chat",
            "is_prefix": False,
            "quota": 1.11,
            "token_limit": 128000,
            "input_token_limit": 96000,
            "output_token_limit": 32000,
            "max_output_tokens": 32000,
            'order': 2.3,
            'function_call': True
        },
        {
            "model": 'DeepSeek-V3',
            "service": 'deepseek',
            'real_model': 'deepseek-v3-250324',
            "type": "chat",
            "is_prefix": False,
            "quota": 0.74,
            "token_limit": 128000,
            "input_token_limit": 128000,
            "output_token_limit": 16000,
            "max_output_tokens": 16000,
            'order': 2.4,
            'function_call': True
        },
        {
            "model": 'Doubao-lite-32k',
            "is_origin_vendor": True,
            "service": 'doubao',
            'real_model': 'doubao-lite-32k-character-250228',
            "type": "chat",
            "is_prefix": False,
            "quota": 0.28,
            "token_limit": 32000,
            "max_output_tokens": 12000,
            'order': 3.1,
            'function_call': False
        },
        {
            "model": 'Kimi-K2',
            "service": 'kimi',
            'real_model': 'kimi-k2-thinking-251104',
            "type": "chat",
            "is_prefix": False,
            "quota": 1.26,
            "token_limit": 256000,
            "input_token_limit": 224000,
            "output_token_limit": 32000,
            "max_output_tokens": 32000,
            'order': 4,
            'function_call': True
        }
    ]

def prepare_chat(auth_info, preset):
    return {
        'api_key' : auth_info['api_key']
    }

def chat(prepare_info, preset, model_config):
    real_model = model_config.get('real_model', None)
    url = 'https://ark.cn-beijing.volces.com/api/v3/chat/completions'
    final_preset = format_preset(preset, model_config)
    if real_model:
        final_preset['model'] = real_model
    api_key = prepare_info["api_key"]
    headers = {"Content-Type": "application/json", "Authorization": f'Bearer {api_key}'}
    try:
        logging.info("volcengine chat request | model:%s, stream:%s", final_preset.get("model"), final_preset.get("stream", False))
        stream = final_preset.get("stream", False)
        if stream:
            response = requests.request("POST", url, headers=headers, json=final_preset, stream=True,
                                        **lanying_openai_compat.chat_timeout_options(prepare_info))
            if error := lanying_openai_compat.loop_model_http_error(prepare_info, response):
                return error
            # logging.info(f"volcengine chat_completion finish | code={response.status_code}, stream:{stream}")
            if response.status_code == 200:
                return {
                    'result': 'ok',
                    'reply' : '',
                    'reply_generator': lanying_openai_compat.iter_chat_sse_deltas(response),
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
            response = requests.request("POST", url, headers=headers, json=final_preset,
                                        **lanying_openai_compat.chat_timeout_options(prepare_info))
            if error := lanying_openai_compat.loop_model_http_error(prepare_info, response):
                return error
            logging.info(f"volcengine chat_completion finish | code={response.status_code}")
            res = response.json()
            usage = res.get('usage',{})
            response_message = res['choices'][0]['message']
            reply = response_message.get('content', "")
            reply = lanying_openai_compat.vendor_reply_text(reply, model_config)
            tool_calls = response_message.get('tool_calls', [])
            finish_reason = ''
            try:
                finish_reason = res['choices'][0]['finish_reason']
            except Exception as e:
                pass
            return {
                'result': 'ok',
                'reply' : reply,
                'finish_reason': finish_reason,
                'tool_calls': tool_calls,
                'usage': lanying_openai_compat.normalize_usage(usage)
            }
    except Exception as e:
        logging.error("chat adapter error | error_type:%s", type(e).__name__)
        return {
            'result': 'error',
            'reason': 'exception'
        }

def format_preset(preset, model_config):
    support_fields = ['model', 'messages', 'frequency_penalty', 'max_tokens', 'presence_penalty', 'stop', 'stream', 'temperature', 'top_p', 'logprobs', 'top_logprobs', 'logit_bias', 'tools', 'tool_choice']
    function_call_support = model_config.get('function_call', False)
    logging.info(f"function_call_support: {function_call_support}")
    if 'tools' not in preset and 'functions' in preset:
        preset = dict(preset)
        preset['tools'] = lanying_openai_compat.functions_to_tools(preset.get('functions', []))
    if 'tool_choice' not in preset and 'function_call' in preset:
        preset = dict(preset)
        preset['tool_choice'] = lanying_openai_compat.function_call_to_tool_choice(preset.get('function_call'))
    ret = dict()
    for key in support_fields:
        if key in preset:
            if key == "messages":
                messages = []
                for message in preset['messages']:
                    item, _ = lanying_openai_compat.normalize_chat_message(message)
                    if item is not None:
                        messages.append(item)
                ret['messages'] = messages
            elif key == 'top_p':
                if preset[key] >= 1:
                    ret[key] = 0.9
                elif preset[key] <= 0:
                    ret[key] = 0.1
                else:
                    ret[key] = preset[key]
            elif key == 'stream' and preset[key] == True:
                ret['stream_options'] = {'include_usage':True}
                ret[key] = preset[key]
            else:
                if key in ['tools', 'tool_choice'] and not function_call_support:
                    continue
                ret[key] = preset[key]
    return ret

def encoding_for_model(model):
    return tiktoken.encoding_for_model("gpt-3.5-turbo")
