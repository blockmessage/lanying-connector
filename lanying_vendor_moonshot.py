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
            "model": 'moonshot-v1-8k',
            "is_origin_vendor": True,
            "service": 'kimi',
            "type": "chat",
            "is_prefix": False,
            "quota": 2.00,
            "token_limit": 8000,
            'order': 1,
            'max_output_tokens': 8192,
            'function_call': True
        },
        {
            "model": 'moonshot-v1-32k',
            "is_origin_vendor": True,
            "service": 'kimi',
            "type": "chat",
            "is_prefix": False,
            "quota": 3.78,
            "token_limit": 32000,
            'order': 2,
            'max_output_tokens': 8192,
            'function_call': True
        },
        {
            "model": 'moonshot-v1-128k',
            "is_origin_vendor": True,
            "service": 'kimi',
            "type": "chat",
            "is_prefix": False,
            "quota": 9.11,
            "token_limit": 128000,
            'order': 3,
            'max_output_tokens': 8192,
            'function_call': True
        }
    ]

def prepare_chat(auth_info, preset):
    return {
        'api_key' : auth_info['api_key']
    }

def chat(prepare_info, preset, model_config):
    url = 'https://api.moonshot.cn/v1/chat/completions'
    final_preset = format_preset(preset, model_config)
    api_key = prepare_info["api_key"]
    headers = {"Content-Type": "application/json", "Authorization": f'Bearer {api_key}'}
    try:
        logging.info("moonshot chat request | model:%s, stream:%s", preset.get("model"), preset.get("stream", False))
        stream = final_preset.get("stream", False)
        if stream:
            response = requests.request("POST", url, headers=headers, json=final_preset, stream=True,
                                        **lanying_openai_compat.chat_timeout_options(prepare_info))
            if error := lanying_openai_compat.loop_model_http_error(prepare_info, response):
                return error
            logging.info(f"moonshot chat_completion finish | code={response.status_code}, stream:{stream}")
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
                    return {
                        'result': 'error',
                        'reason': response_json['error']['message'],
                        'code': response_json['error']['type']
                    }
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
            logging.info(f"moonshot chat_completion finish | code={response.status_code}")
            res = response.json()
            if response.status_code != 200:
                return {
                    'result': 'error',
                    'reason': res['error']['message'],
                    'code': res['error']['type']
                }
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
    function_call_support = model_config['function_call']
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
