import copy
import json
import logging
from datetime import date, datetime, timezone


# Only built-in OpenAI chat IDs. Never rewrite saved presets or custom provider IDs.
_RETIRED_CHAT = {
    'gpt-5-mini', 'gpt-5-nano', 'gpt-4.1-nano',
    'gpt-3.5-turbo', 'gpt-3.5-turbo-0125', 'gpt-3.5-turbo-1106',
    'gpt-4o-2024-05-13', 'gpt-4', 'gpt-4-turbo', 'gpt-4-turbo-2024-04-09',
    'gpt-5', 'o1', 'o3', 'o4-mini',
}
# https://developers.openai.com/api/docs/deprecations
_CHAT_CUTOFFS = {
    **dict.fromkeys(('gpt-4o', 'gpt-4o-mini', 'gpt-4o-mini-2024-07-18', 'gpt-4.1', 'gpt-4.1-mini'), date(2027, 1, 14)),
    **dict.fromkeys(('gpt-5.4-nano', 'gpt-5.1'), date(2027, 4, 1)),
}


def resolve_chat_model(vendor, model):
    if vendor != 'openai' or not isinstance(model, str):
        return model
    cutoff = _CHAT_CUTOFFS.get(model)
    if model in _RETIRED_CHAT or (cutoff and datetime.now(timezone.utc).date() >= cutoff):
        # Keep tool calls available on the same Chat Completions endpoint.
        return 'gpt-6-luna'
    return model


def inherited_loop_model(preset):
    # Pin the effective model on new LOOPs without editing the Agent's saved preset.
    vendor = preset.get('vendor')
    return {'vendor': vendor, 'model': resolve_chat_model(vendor, preset.get('model'))}


def apply_openai_chat_model(preset, model):
    # Keep saved presets unchanged, including the retired model's minimal effort.
    preset = dict(preset, model=model)
    if model == 'gpt-6-luna' and (preset.get('tools') or preset.get('reasoning_effort') == 'minimal'):
        preset['reasoning_effort'] = 'none'
    elif model == 'gpt-6.2-sol' and preset.get('reasoning_effort') == 'none':
        # A chatbot switched from Luna may still carry its saved effort.
        del preset['reasoning_effort']
    return preset


def loop_model_http_error(prepare_info, response):
    """Keep a definite model failure across retries without forwarding the provider body."""
    if not prepare_info.get('loop_generation'):
        return None
    status = getattr(response, 'status_code', None)
    if status == 401:
        code = 'invalid_vendor_auth'
    elif status in (400, 403, 404):
        try:
            body = response.json()
        except ValueError:
            return None
        error = body.get('error') if isinstance(body, dict) else None
        provider_code = error.get('code') if isinstance(error, dict) else None
        if provider_code == 'invalid_api_key':
            code = 'invalid_vendor_auth'
        elif provider_code == 'model_not_found':
            code = 'model_not_support'
        else:
            return None
    else:
        return None
    # The IM reply sender also needs a non-empty message after a tool call.
    return {'result': 'error', 'status_code': status, 'code': code, 'msg': 'bad_status_code',
            'reason': 'bad_status_code'}


def chat_timeout_options(prepare_info):
    timeout = (prepare_info.get('auth_info') or {}).get('request_timeout_seconds')
    return {'timeout': timeout} if timeout else {}


def chat_sdk_options(prepare_info):
    options = chat_timeout_options(prepare_info)
    if (prepare_info.get('auth_info') or {}).get('single_attempt'):
        options['max_retries'] = 0
    return options


def limit_completion_tokens(preset, model_config):
    """Limit output and reserve input space without changing the saved preset.

    Keep max_tokens available to legacy vendor adapters when a preset copied
    from a reasoning model contains only max_completion_tokens.
    If output alone fills the context, fall back to half the window so prompts,
    knowledge and history have room. Preserve otherwise valid output budgets.
    The history loader still rejects inputs that exceed the remaining space.
    """
    result = dict(preset)
    budget = preset.get('max_completion_tokens')
    if budget is None:
        budget = preset.get('max_tokens')
    if budget is None:
        return result
    try:
        value = int(budget)
    except (TypeError, ValueError, OverflowError):
        return result
    if isinstance(budget, bool) or value <= 0:
        return result
    limit = (model_config or {}).get('max_output_tokens')
    try:
        limit = int(limit)
    except (TypeError, ValueError, OverflowError):
        limit = 0
    if limit > 0:
        value = min(value, limit)
    context_limit = (model_config or {}).get('token_limit')
    try:
        context_limit = int(context_limit)
    except (TypeError, ValueError, OverflowError):
        context_limit = 0
    if context_limit > 1 and value >= context_limit:
        value = context_limit // 2
    result['max_tokens'] = value
    if preset.get('max_completion_tokens') is not None:
        result['max_completion_tokens'] = value
    return result


def normalize_finish_reason(finish_reason):
    if finish_reason is None:
        return None
    if not isinstance(finish_reason, str):
        return finish_reason
    if finish_reason == "function_call":
        return "tool_calls"
    if finish_reason == "tool_use":
        return "tool_calls"
    if finish_reason == "end_turn":
        return "stop"
    if finish_reason == "max_tokens":
        return "length"
    if finish_reason == "stop_sequence":
        return "stop"
    if finish_reason in ["stop", "length", "tool_calls", "content_filter"]:
        return finish_reason
    if finish_reason == "":
        return ""
    return "stop"


def _safe_json_dumps(value):
    if isinstance(value, str):
        return value
    try:
        return json.dumps(value, ensure_ascii=False)
    except Exception:
        return "{}"


def _ensure_content(value):
    if isinstance(value, list):
        return value
    if value is None:
        return ""
    return str(value)


def reported_usage(usage):
    if not isinstance(usage, dict):
        return None
    counts = {}
    for key, alias in (("prompt_tokens", "input_tokens"), ("completion_tokens", "output_tokens"),
                       ("total_tokens", "total_tokens")):
        value = usage.get(key)
        if value is None:
            value = usage.get(alias)
        if value is not None:
            counts[key] = int(value)
    return counts or None


def merge_stream_usage(usage, counts):
    if not counts:
        return
    if "total_tokens" in counts:
        # A total and one side describe the same snapshot. Preserve both sides
        # before a later delta replaces the cumulative output count.
        counts = normalize_usage(counts)
        if len(counts) == 1 and "prompt_tokens" in usage:
            usage.pop("completion_tokens", None)
    usage.update(counts)
    if "total_tokens" not in counts and "total_tokens" in usage:
        # A later component can already exceed the whole earlier snapshot.
        if ({"prompt_tokens", "completion_tokens"} <= usage.keys()
                or max(counts.values()) > usage["total_tokens"]):
            del usage["total_tokens"]
    usage.update(normalize_usage(usage))


def normalize_usage(usage):
    counts = reported_usage(usage)
    if not counts:
        return counts
    # Derive missing counts only when the provider supplied enough information.
    if "total_tokens" in counts:
        for key, other in (("prompt_tokens", "completion_tokens"), ("completion_tokens", "prompt_tokens")):
            if key not in counts and other in counts:
                counts[key] = max(0, counts["total_tokens"] - counts[other])
    elif "prompt_tokens" in counts and "completion_tokens" in counts:
        counts["total_tokens"] = counts["prompt_tokens"] + counts["completion_tokens"]
    return counts or None


def normalize_tool_calls(tool_calls, keep_index=False):
    if isinstance(tool_calls, dict):
        tool_calls = [tool_calls]
    if not isinstance(tool_calls, list):
        return []
    normalized = copy.deepcopy(tool_calls)
    if not keep_index:
        for call in normalized:
            if isinstance(call, dict):
                call.pop("index", None)
    return normalized


def tools_to_functions(tools):
    functions = []
    if not isinstance(tools, list):
        return functions
    for tool in tools:
        if not isinstance(tool, dict):
            continue
        if tool.get("type") != "function":
            continue
        function = tool.get("function", {})
        if not isinstance(function, dict):
            continue
        item = {}
        for key in ["name", "description", "parameters"]:
            if key in function:
                item[key] = function[key]
        if item.get("name"):
            functions.append(item)
    return functions


def functions_to_tools(functions):
    tools = []
    if not isinstance(functions, list):
        return tools
    for function in functions:
        if not isinstance(function, dict):
            continue
        item = {"type": "function", "function": {}}
        for key in ["name", "description", "parameters"]:
            if key in function:
                item["function"][key] = function[key]
        if item["function"].get("name"):
            tools.append(item)
    return tools


def function_call_to_tool_calls(function_call, allow_empty_name=False):
    if not isinstance(function_call, dict):
        return []
    name = function_call.get("name", "")
    if name == "" and not allow_empty_name:
        return []
    arguments = function_call.get("arguments", "{}")
    if not isinstance(arguments, str):
        arguments = _safe_json_dumps(arguments)
    tool_call_id = function_call.get("id", "")
    return [{
        "id": tool_call_id,
        "type": "function",
        "function": {
            "name": name,
            "arguments": arguments
        }
    }]


def tool_calls_to_function_call(tool_calls):
    if not isinstance(tool_calls, list) or len(tool_calls) == 0:
        return None
    first = tool_calls[0]
    if not isinstance(first, dict):
        return None
    function = first.get("function", {})
    if not isinstance(function, dict):
        return None
    name = function.get("name", "")
    if name == "":
        return None
    arguments = function.get("arguments", "{}")
    if not isinstance(arguments, str):
        arguments = _safe_json_dumps(arguments)
    ret = {
        "name": name,
        "arguments": arguments
    }
    if "id" in first and first.get("id") is not None:
        ret["id"] = first.get("id")
    return ret


def function_call_to_tool_choice(function_call):
    if function_call is None:
        return None
    if isinstance(function_call, str):
        if function_call in ["none", "auto", "required"]:
            return function_call
        return "auto"
    if isinstance(function_call, dict):
        name = function_call.get("name", "")
        if name:
            return {
                "type": "function",
                "function": {
                    "name": name
                }
            }
    return None


def tool_choice_to_function_call(tool_choice):
    if tool_choice is None:
        return None
    if isinstance(tool_choice, str):
        if tool_choice in ["none", "auto"]:
            return tool_choice
        if tool_choice == "required":
            return "auto"
        return "auto"
    if isinstance(tool_choice, dict):
        function = tool_choice.get("function", {})
        if isinstance(function, dict) and function.get("name"):
            return {"name": function.get("name")}
    return None


def normalize_chat_message(message, last_tool_call_id=""):
    if not isinstance(message, dict):
        return None, last_tool_call_id
    role = message.get("role", "")
    if role == "":
        return None, last_tool_call_id
    new_message = copy.deepcopy(message)
    new_message["role"] = role
    new_message["content"] = _ensure_content(new_message.get("content", ""))

    if role == "assistant":
        if "tool_calls" not in new_message and "function_call" in new_message:
            tool_calls = function_call_to_tool_calls(new_message.get("function_call"))
            if len(tool_calls) > 0:
                new_message["tool_calls"] = tool_calls
        if "tool_calls" in new_message and isinstance(new_message["tool_calls"], list):
            for tool_call in new_message["tool_calls"]:
                if isinstance(tool_call, dict) and tool_call.get("id"):
                    last_tool_call_id = tool_call.get("id")
        if "function_call" in new_message:
            del new_message["function_call"]
    elif role == "function":
        new_message["role"] = "tool"
        if not new_message.get("tool_call_id"):
            new_message["tool_call_id"] = last_tool_call_id
    elif role == "tool":
        if not new_message.get("tool_call_id"):
            new_message["tool_call_id"] = last_tool_call_id

    return new_message, last_tool_call_id


def normalize_chat_preset(preset):
    if not isinstance(preset, dict):
        return preset
    new_preset = copy.deepcopy(preset)

    if "tools" not in new_preset and "functions" in new_preset:
        new_preset["tools"] = functions_to_tools(new_preset.get("functions"))
    if "tool_choice" not in new_preset and "function_call" in new_preset:
        tc = function_call_to_tool_choice(new_preset.get("function_call"))
        if tc is not None:
            new_preset["tool_choice"] = tc

    last_tool_call_id = ""
    messages = []
    for message in new_preset.get("messages", []):
        item, last_tool_call_id = normalize_chat_message(message, last_tool_call_id)
        if item is not None:
            messages.append(item)
    if len(messages) > 0 or "messages" in new_preset:
        new_preset["messages"] = messages

    return new_preset


def to_legacy_vendor_preset(preset):
    if not isinstance(preset, dict):
        return preset
    new_preset = copy.deepcopy(preset)

    if "functions" not in new_preset and "tools" in new_preset:
        functions = tools_to_functions(new_preset.get("tools"))
        if len(functions) > 0:
            new_preset["functions"] = functions
    if "function_call" not in new_preset and "tool_choice" in new_preset:
        fc = tool_choice_to_function_call(new_preset.get("tool_choice"))
        if fc is not None:
            new_preset["function_call"] = fc

    id_to_name = {}
    messages = []
    for message in new_preset.get("messages", []):
        if not isinstance(message, dict):
            continue
        role = message.get("role", "")
        content = _ensure_content(message.get("content", ""))
        if role == "assistant" and isinstance(message.get("tool_calls"), list) and len(message.get("tool_calls")) > 0:
            appended = False
            tool_calls = message.get("tool_calls")
            for idx, tool_call in enumerate(tool_calls):
                function_call = tool_calls_to_function_call([tool_call])
                legacy_msg = {
                    "role": "assistant",
                    "content": content if idx == 0 else ""
                }
                if function_call is not None:
                    legacy_msg["function_call"] = function_call
                    if tool_call.get("id"):
                        id_to_name[tool_call.get("id")] = function_call.get("name", "")
                messages.append(legacy_msg)
                appended = True
            if not appended:
                messages.append({
                    "role": "assistant",
                    "content": content
                })
        elif role == "tool":
            tool_call_id = message.get("tool_call_id", "")
            legacy_msg = {
                "role": "function",
                "content": content
            }
            if tool_call_id and id_to_name.get(tool_call_id):
                legacy_msg["name"] = id_to_name.get(tool_call_id)
            elif message.get("name"):
                legacy_msg["name"] = message.get("name")
            messages.append(legacy_msg)
        else:
            legacy_msg = copy.deepcopy(message)
            legacy_msg["content"] = content
            messages.append(legacy_msg)

    if len(messages) > 0 or "messages" in new_preset:
        new_preset["messages"] = messages

    return new_preset


def vendor_reply_text(reply, model_config):
    if not reply:
        return ''
    return reply if model_config.get('preserve_reply_whitespace') else reply.strip()


def normalize_vendor_response(response, *, preserve_finish_reason=False):
    if not isinstance(response, dict):
        return response
    new_resp = response
    if "tool_calls" in new_resp:
        new_resp["tool_calls"] = normalize_tool_calls(new_resp.get("tool_calls"))
    elif "function_call" in new_resp and new_resp.get("function_call") is not None:
        new_resp["tool_calls"] = function_call_to_tool_calls(new_resp.get("function_call"))
    if "usage" in new_resp:
        new_resp["usage"] = normalize_usage(new_resp.get("usage"))
    if "reply" in new_resp:
        new_resp["reply"] = _ensure_content(new_resp.get("reply"))
    if not preserve_finish_reason:
        new_resp["finish_reason"] = normalize_finish_reason(new_resp.get("finish_reason"))
    return new_resp


def _iter_sse_lines(response):
    pending = bytearray()
    ended_with_cr = False
    for chunk in response.iter_content(chunk_size=512):
        if not chunk:
            continue
        # A CR already terminated the line, even if its paired LF arrives later.
        if ended_with_cr:
            chunk = chunk.removeprefix(b'\n')
        ended_with_cr = chunk.endswith(b'\r')
        for part in chunk.splitlines(keepends=True):
            pending.extend(part)
            if part.endswith((b'\r', b'\n')):
                yield pending.rstrip(b'\r\n')
                pending.clear()
    if pending:
        yield pending


def iter_sse_events(response):
    """Separate SSE fields from data so locally generated events always have a boundary."""
    fields, data = [], []
    try:
        for index, raw_line in enumerate(_iter_sse_lines(response)):
            line = raw_line.decode('utf-8-sig' if index == 0 else 'utf-8')
            if line.startswith('data:'):
                data.append(line[5:].removeprefix(' '))
            elif line:
                fields.append(line)
            elif fields or data:
                yield fields, '\n'.join(data)
                fields, data = [], []
    except OSError:
        if data:
            yield fields, '\n'.join(data)
        raise
    if fields or data:
        yield fields, '\n'.join(data)


def iter_chat_sse_deltas(response):
    for _, payload in iter_sse_events(response):
        if not payload:
            continue
        if payload.strip() == '[DONE]':
            yield {'stream_done': True}
            return
        chunk = json.loads(payload)
        delta = chat_chunk_delta(chunk)
        if delta:
            yield delta


def incomplete_stream_error():
    return {'code': 'stream_error', 'message': 'Upstream stream ended before completion'}


def _read_vendor_stream(deltas):
    try:
        yield from deltas
    except Exception as error:
        # Vendor SDKs and HTTP transports expose different read exceptions.
        logging.warning("Vendor stream interrupted | error_type:%s", type(error).__name__)
        yield {'error': incomplete_stream_error()}


def checked_chat_chunks(deltas, choice_count):
    """Keep each provider frame atomic, including its cumulative usage."""
    finished = set()
    for frame in _read_vendor_stream(deltas):
        if frame.get('stream_done'):
            return
        choices = []
        if 'choices' in frame:
            for position, choice in enumerate(frame['choices']):
                delta = dict(choice.get('delta') or {}, finish_reason=choice.get('finish_reason'))
                choices.append((choice.get('index', position), normalize_stream_delta(delta)))
        elif any(key not in ('usage', 'error', 'finish_reason') for key in frame) or frame.get('finish_reason'):
            choices.append((0, normalize_stream_delta(frame)))
        for index, delta in choices:
            if delta.get('finish_reason'):
                finished.add(index)
        error = frame.get('error')
        yield choices, reported_usage(frame.get('usage')), error
        if error:
            return
    if len(finished) != choice_count:
        yield [], None, incomplete_stream_error()


def chat_chunk_delta(data):
    choices = data.get("choices") or []
    choice = choices[0] if choices else {}
    if len(choices) > 1 or choice.get("index", 0) != 0:
        delta = {"choices": choices}
    else:
        delta = dict(choice.get("delta") or {})
        if choice.get("finish_reason") is not None:
            delta["finish_reason"] = choice["finish_reason"]
    if data.get("error"):
        delta["error"] = data["error"]
    usage = data.get("usage")
    if not isinstance(usage, dict):
        usage = choice.get("usage")
    if isinstance(usage, dict):
        delta["usage"] = usage
    return delta


def normalize_stream_delta(delta):
    if not isinstance(delta, dict):
        return delta
    new_delta = delta
    if "tool_calls" in new_delta:
        new_delta["tool_calls"] = normalize_tool_calls(new_delta.get("tool_calls"), keep_index=True)
    elif "function_call" in new_delta:
        tool_calls = function_call_to_tool_calls(new_delta.get("function_call"), allow_empty_name=True)
        if len(tool_calls) > 0:
            new_delta["tool_calls"] = tool_calls
    if "usage" in new_delta:
        new_delta["usage"] = reported_usage(new_delta.get("usage"))
    if "content" in new_delta and new_delta.get("content") is None:
        new_delta["content"] = ""
    new_delta["finish_reason"] = normalize_finish_reason(new_delta.get("finish_reason"))
    return new_delta


def merge_stream_tool_calls(cache, delta_tool_calls, arguments_merge_type="append"):
    if not isinstance(delta_tool_calls, list):
        return
    for idx, tool_call in enumerate(delta_tool_calls):
        if not isinstance(tool_call, dict):
            continue
        tool_index = tool_call.get("index", idx)
        if tool_index not in cache:
            cache[tool_index] = {
                "id": "",
                "type": "function",
                "function": {
                    "name": "",
                    "arguments": ""
                }
            }
        cache_item = cache[tool_index]
        if tool_call.get("id"):
            cache_item["id"] = tool_call.get("id")
        if tool_call.get("type"):
            cache_item["type"] = tool_call.get("type")
        function = tool_call.get("function", {})
        if isinstance(function, dict):
            if function.get("name"):
                cache_item["function"]["name"] = function.get("name")
            if "arguments" in function and function.get("arguments") is not None:
                if arguments_merge_type == "replace":
                    cache_item["function"]["arguments"] = str(function.get("arguments"))
                else:
                    cache_item["function"]["arguments"] += str(function.get("arguments"))


def sorted_stream_tool_calls(cache):
    if not isinstance(cache, dict):
        return []
    result = []
    for idx in sorted(cache.keys()):
        item = copy.deepcopy(cache[idx])
        if not item.get("id"):
            item["id"] = f"call_{idx}"
        result.append(item)
    return result


def extract_text_from_content(content):
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        texts = []
        for item in content:
            if isinstance(item, dict) and item.get("type") == "text":
                texts.append(str(item.get("text", "")))
        return "".join(texts)
    if content is None:
        return ""
    return str(content)


def get_tools_as_functions(preset):
    if not isinstance(preset, dict):
        return []
    if isinstance(preset.get("functions"), list):
        return preset.get("functions")
    return tools_to_functions(preset.get("tools", []))
