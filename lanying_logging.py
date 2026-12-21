import logging
from contextlib import contextmanager
from contextvars import ContextVar
from concurrent_log_handler import ConcurrentTimedRotatingFileHandler
import json
import os
import re
import socket
import time
import uuid


_SENSITIVE_KEYS = {
    'authorization',
    'access_token',
    'access-token',
    'article_prompt',
    'expected_article_prompt',
    'expected_keywords',
    'keywords',
    'api_key',
    'api-key',
    'client_secret',
    'client-secret',
    'secret_key',
    'secret-key',
    'password',
    'x-oss-credential',
    'x-oss-signature',
}
_SENSITIVE_CONTAINERS = {
    'auth',
    'body',
    'envs',
    'headers',
    'params',
}
_FILE_SIGNATURE_KEY = r'(?:sig|(?:file|ceph|sdk)[_-]?sign)'
_SENSITIVE_QUERY_PATTERN = re.compile(
    r'(?i)(authorization|access[_-]?token|refresh[_-]?token|'
    r'(?:[a-z0-9]+[_-])*token|api[_-]?key|client[_-]?secret|secret[_-]?key|'
    r'password|credential|private[_-]?key|signature|'
    + _FILE_SIGNATURE_KEY + r'|x-oss-credential|x-oss-signature)=([^&\s]+)'
)
_AUTH_VALUE_PATTERN = re.compile(r'(?i)\b(Bearer|Basic)\s+[^\s,}\]]+')
_SENSITIVE_KEY_PATTERN = re.compile(
    r'(?i)(^|[_-])(access[_-]?token|refresh[_-]?token|token|'
    r'api[_-]?key|client[_-]?secret|secret|secret[_-]?key|password|credential|'
    r'private[_-]?key|signature|cookie|' + _FILE_SIGNATURE_KEY + r')$')

HTTP_LOG_MAX_CHARS = 20000
HTTP_LOG_MAX_BODY_BYTES = 128 * 1024
HTTP_LOG_FILE_BACKUP_COUNT = 365
_GROW_AI_TASK_PATHS = {
    '/service/grow_ai/create_task',
    '/service/grow_ai/configure_task',
    '/service/grow_ai/get_task_list',
    '/service/grow_ai/get_task_run_list',
}


def _is_sensitive_key(key):
    normalized = str(key).lower()
    return normalized in _SENSITIVE_KEYS or bool(
        _SENSITIVE_KEY_PATTERN.search(normalized))


def redact_sensitive_log_value(value):
    if isinstance(value, dict):
        return {
            key: (
                redact_log_container(item)
                if str(key).lower() in _SENSITIVE_CONTAINERS
                else ('[REDACTED]'
                      if _is_sensitive_key(key)
                      else redact_sensitive_log_value(item)))
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [redact_sensitive_log_value(item) for item in value]
    if isinstance(value, tuple):
        return tuple(redact_sensitive_log_value(item) for item in value)
    if isinstance(value, str):
        stripped = value.strip()
        if stripped.startswith(('{', '[')):
            try:
                parsed = json.loads(stripped)
                if isinstance(parsed, (dict, list)):
                    return json.dumps(
                        redact_sensitive_log_value(parsed),
                        ensure_ascii=False, separators=(',', ':'))
            except (TypeError, ValueError):
                pass
        value = _SENSITIVE_QUERY_PATTERN.sub(r'\1=[REDACTED]', value)
        return _AUTH_VALUE_PATTERN.sub(r'\1 [REDACTED]', value)
    return value


def redact_log_container(value):
    if isinstance(value, dict):
        return {key: '[REDACTED]' for key in value}
    if isinstance(value, (list, tuple)):
        return ['[REDACTED]'] if value else []
    return '[REDACTED]'


def format_log_value(value, max_chars=HTTP_LOG_MAX_CHARS):
    """Serialize a value for logs after recursively removing credentials."""
    try:
        text = json.dumps(
            redact_sensitive_log_value(value), ensure_ascii=False,
            separators=(',', ':'), default=str)
    except Exception:
        text = str(redact_sensitive_log_value(value))
    limit = max(256, int(max_chars or HTTP_LOG_MAX_CHARS))
    if len(text) <= limit:
        return text
    omitted = len(text) - limit
    return f'{text[:limit]}... [truncated {omitted} chars]'


def _omitted_body_for_log(path):
    if path.startswith('/grow_ai/mcp/') or path == '/service/grow_ai/site_mcp':
        return {'_omitted': 'MCP query and evidence'}
    if path == '/v1/webpages/read':
        return {'_omitted': 'webpage URL and content'}
    if path in _GROW_AI_TASK_PATHS:
        return {'_omitted': 'Grow AI task content'}
    if path in ('/messages', '/service/openai/sync_messages', '/v1/chat/completions', '/service/ai/message/assist') or path.startswith((
            '/service/agent_tools/seenical/conversations/history',
            '/service/agent_tools/seenical/conversations/configuration',
            '/service/agent_tools/seenical/conversations/writing_preferences')):
        return {'_omitted': 'conversation content'}
    return None


def _request_body_for_log(request):
    content_length = request.content_length
    if content_length is not None and content_length > HTTP_LOG_MAX_BODY_BYTES:
        return {
            '_omitted': 'request body exceeds log limit',
            'content_length': content_length,
        }
    if request.is_json:
        value = request.get_json(silent=True)
        if value is not None:
            return value
        raw = request.get_data(cache=True)
        return raw.decode('utf-8', errors='replace') if raw else None
    mimetype = str(request.mimetype or '')
    if mimetype.startswith('multipart/'):
        return {
            '_omitted': 'multipart request body',
            'content_length': content_length,
        }
    if request.form:
        return {'form': request.form.to_dict(flat=False)}
    raw = request.get_data(cache=True)
    if not raw:
        return None
    if mimetype.startswith('text/') or mimetype in {
            'application/xml', 'application/x-www-form-urlencoded'}:
        charset = request.mimetype_params.get('charset', 'utf-8')
        return raw.decode(charset, errors='replace')
    return {'_omitted': 'non-text request body', 'content_length': len(raw)}


def _response_body_for_log(response):
    if response.is_streamed or response.direct_passthrough:
        return {'_omitted': 'streaming response'}
    content_length = response.content_length
    if content_length is not None and content_length > HTTP_LOG_MAX_BODY_BYTES:
        return {
            '_omitted': 'response body exceeds log limit',
            'content_length': content_length,
        }
    mimetype = str(response.mimetype or '')
    if mimetype == 'application/json' or mimetype.endswith('+json'):
        value = response.get_json(silent=True)
        return value if value is not None else response.get_data(as_text=True)
    if mimetype.startswith('text/'):
        return response.get_data(as_text=True)
    data = response.get_data()
    if not data:
        return None
    return {'_omitted': 'non-text response body', 'content_length': len(data)}


def _request_path_for_log(request):
    view_args = request.view_args or {}
    if request.url_rule is not None and any(
            _is_sensitive_key(key) for key in view_args):
        return request.url_rule.rule
    return request.path


def _is_root_health_check(request):
    return (request.method in ['GET', 'HEAD'] and request.path == '/'
            and not request.query_string)


def _write_http_request_log(request, request_id):
    omitted = _omitted_body_for_log(request.path)
    logging.info(
        'connector http request | request_id:%s | method:%s | path:%s '
        '| remote:%s | content_type:%s | query:%s | body:%s',
        request_id,
        request.method,
        _request_path_for_log(request),
        request.remote_addr or '',
        request.content_type or '',
        format_log_value({} if omitted else request.args.to_dict(flat=False)),
        format_log_value(omitted or _request_body_for_log(request)))


def register_http_logging(app):
    """Log Flask API request/response pairs without exposing credentials."""
    if app.extensions.get('lanying_http_logging'):
        return
    app.extensions['lanying_http_logging'] = True

    from flask import g, request

    @app.before_request
    def log_connector_http_request():
        g.connector_http_request_id = uuid.uuid4().hex[:16]
        g.connector_http_started_at = time.monotonic()
        g.connector_http_quiet_health_check = _is_root_health_check(request)
        if g.connector_http_quiet_health_check:
            return
        try:
            _write_http_request_log(request, g.connector_http_request_id)
        except Exception:
            logging.warning('failed to log connector http request', exc_info=True)

    @app.after_request
    def log_connector_http_response(response):
        request_id = getattr(g, 'connector_http_request_id', '')
        started_at = getattr(g, 'connector_http_started_at', None)
        duration_ms = ((time.monotonic() - started_at) * 1000
                       if started_at is not None else -1)
        quiet_health_check = getattr(
            g, 'connector_http_quiet_health_check', False)
        if quiet_health_check and response.status_code < 400:
            return response
        if quiet_health_check:
            try:
                _write_http_request_log(request, request_id)
            except Exception:
                logging.warning(
                    'failed to log connector http request | request_id:%s',
                    request_id, exc_info=True)
        try:
            logging.info(
                'connector http response | request_id:%s | method:%s | path:%s '
                '| status:%s | duration_ms:%.1f | content_type:%s | body:%s',
                request_id,
                request.method,
                _request_path_for_log(request),
                response.status_code,
                duration_ms,
                response.content_type or '',
                format_log_value(_omitted_body_for_log(request.path) or _response_body_for_log(response)))
        except Exception:
            logging.warning(
                'failed to log connector http response | request_id:%s',
                request_id, exc_info=True)
        return response


_omit_model_log_content = ContextVar('omit_model_log_content', default=False)


@contextmanager
def omit_model_log_content():
    token = _omit_model_log_content.set(True)
    try:
        yield
    finally:
        _omit_model_log_content.reset(token)


class RedactingFormatter(logging.Formatter):
    def format(self, record):
        # Already sanitized before JSON serialization. Rewriting the serialized
        # line can corrupt JSON or hide ordinary text such as "Basic English".
        if record.name == _ai_io.name:
            return super().format(record)
        if _omit_model_log_content.get():
            return f'{record.levelname} {record.pathname}:{record.lineno} (model request content omitted)'
        return redact_sensitive_log_value(super().format(record))

_ai_io = logging.getLogger('lanying.ai_io')


# These rules apply to diagnostic text, not to arbitrary SDK log arguments.
_DATA_URL = r'data:(?:[\w.+-]+/[\w.+-]+)?(?:;[\w.+-]+(?:=[\w.+-]+)?)*,'
_QUOTED_MEDIA = re.compile(r"""((["'])[ \t\r\n\f]*)""" + _DATA_URL + r'.*?\2',
                           re.IGNORECASE | re.DOTALL)
_INLINE_MEDIA = re.compile(r'(?<![a-z0-9_])' + _DATA_URL + r"""[^\s<>"'\x60)\]]*""", re.IGNORECASE)
_PEM_PRIVATE_KEY = re.compile(
    r'-----BEGIN ((?:[A-Z0-9]+ )*PRIVATE KEY(?: BLOCK)?)-----.*?-----END \1-----',
    re.DOTALL)
_INLINE_CREDENTIAL = re.compile(
    r"""(?ix)(?<![\w-])((?:[\w-]+[-_])?(?:authorization(?:-next)?|access[-_]token|refresh[-_]token|token|"""
    r"""api[-_]key|password|client[-_]secret|secret[-_]key|private[-_]key|credential|signature|"""
    + _FILE_SIGNATURE_KEY + r"""|(?:media|audio)_base64|b64_json|file_data)["']?[ \t]*[:=][ \t]*)"""
    r"""(?:"[^"\r\n]*"|'[^'\r\n]*'|(?:(?:bearer|basic)[ \t]+)?[^\s&"'\x60,;}\])]+)""")
_JSON_STRING = re.compile(r'"(?:[^"\\]|\\.)*"')
_JSON_COLON = re.compile(r'\s*:\s*')
_MARKDOWN_FENCE = re.compile(
    r'(?P<opening>^[ \t]*(?P<fence>(?P<marker>[\x60~])(?P=marker){2,})(?!(?P=marker))[^\r\n]*\r?\n)'
    r'(?P<body>[\s\S]*?)(?P<closing>^[ \t]*(?P=fence)(?P=marker)*[ \t]*(?=\r?$)|\Z)',
    re.MULTILINE)
_CURL_COMMAND = re.compile(r'\bcurl(?:\.exe)?(?=[ \t]|\\\r?\n)(?:\\\r?\n|[^\r\n\x60])*', re.IGNORECASE)
_SHELL_SPACE = r'(?:[ \t]|\\\r?\n)'
_SHELL_WORD = r"""(?:"(?:\\[\s\S]|[^"\\])*"|'[^']*'|\\(?:\r?\n|[^\r\n])|[^\s"'\\\x60;&|<>()])+"""
# Consume other shell words whole so an option written inside a quoted payload stays intact.
_CURL_CREDENTIAL = re.compile(
    rf'(?<!\S)(?P<option>--(?:cookie|user|proxy-user)(?:=|{_SHELL_SPACE}+)|-[buU]{_SHELL_SPACE}*)'
    rf'(?P<value>{_SHELL_WORD})|{_SHELL_WORD}')
_COOKIE_HEADER = r'\b(?:set-)?cookie[ \t]*:[ \t]*'
_MARKDOWN_CODE_OR_COOKIE = re.compile(
    r'(?<!\x60)(?P<ticks>\x60+)(?!\x60)(?P<code>[\s\S]*?)(?<!\x60)(?P=ticks)(?!\x60)'
    + rf'|(?P<header>{_COOKIE_HEADER})[^\r\n]+', re.IGNORECASE)
_COOKIE_IN_CODE = re.compile(
    rf"""(?P<quote>["'])(?P<quoted_header>{_COOKIE_HEADER})"""
    r"""(?:\\[^\r\n]|(?!(?P=quote))[^\r\n\\])*(?P=quote)(?=\s|$)"""
    + rf'|(?P<header>{_COOKIE_HEADER})[^\r\n]+', re.IGNORECASE)
_OPENAI_KEY = re.compile(r'(?<![\w-])sk-[a-zA-Z0-9_-]{16,}')
_URL_PASSWORD = re.compile(r'(?i)(https?://[^/@\s:]+:)[^/@\s]+@')
_DIAGNOSTIC_PRIVATE_FIELDS = {
    'authorization-next', 'proxy-authorization', 'media_base64', 'audio_base64',
    'b64_json', 'file_data', 'input_audio', 'image_url',
}


def _diagnostic_private_key(key):
    return key.lower() in _DIAGNOSTIC_PRIVATE_FIELDS or _is_sensitive_key(key)


def _redact_cookie(match):
    if match['code'] is None:
        return match['header'] + '[REDACTED]'
    # Process the contents of the code span separately from the surrounding prose.
    code = _COOKIE_IN_CODE.sub(r'\g<quote>\g<quoted_header>\g<header>[REDACTED]\g<quote>', match['code'])
    return match['ticks'] + code + match['ticks']


def _diagnostic_json(text):
    # Redact decoded values while preserving the original JSON spelling and whitespace.
    if not text.lstrip().startswith(('{', '[')):
        return None
    try:
        json.loads(text)
    except (ValueError, RecursionError):
        return None
    parts, pos = [], 0
    for token in _JSON_STRING.finditer(text):
        if token.start() < pos:
            continue
        string = json.loads(token.group())
        colon = _JSON_COLON.match(text, token.end())
        if colon:
            if _diagnostic_private_key(string):
                _, end = json.JSONDecoder().raw_decode(text, colon.end())
                parts.extend((text[pos:colon.end()], '"[REDACTED]"'))
                pos = end
        else:
            clean = _diagnostic_text(string)
            if clean != string:
                parts.extend((text[pos:token.start()], json.dumps(clean, ensure_ascii=False)))
                pos = token.end()
    return ''.join(parts) + text[pos:]


def _redact_fenced_json(match):
    clean = _diagnostic_json(match['body'])
    if clean is None:
        return match[0]
    return match['opening'] + clean + match['closing']


def _redact_curl_credential(match):
    value = match['value']
    # With no equals sign curl reads a cookie file.
    if value is None or (match['option'].startswith(('-b', '--cookie')) and '=' not in value):
        return match[0]
    quote = value[0] if value[0] in "'\"" and value[-1] == value[0] else ''
    return match['option'] + quote + '[REDACTED]' + quote


def _diagnostic_text(text):
    clean = _diagnostic_json(text)
    if clean is not None:
        return clean
    if '\x60\x60\x60' in text or '~~~' in text:
        text = _MARKDOWN_FENCE.sub(_redact_fenced_json, text)
    if 'curl' in text.lower():
        text = _CURL_COMMAND.sub(lambda cmd: _CURL_CREDENTIAL.sub(_redact_curl_credential, cmd[0]), text)
    text = _PEM_PRIVATE_KEY.sub('[REDACTED]', text)
    text = _QUOTED_MEDIA.sub(r'\1[REDACTED]\2', text)
    text = _INLINE_MEDIA.sub('[REDACTED]', text)
    text = _OPENAI_KEY.sub('[REDACTED]', text)
    if 'cookie' in text.lower():
        text = _MARKDOWN_CODE_OR_COOKIE.sub(_redact_cookie, text)
    text = _URL_PASSWORD.sub(r'\1[REDACTED]@', text)
    return _INLINE_CREDENTIAL.sub(r'\1[REDACTED]', text)


def _diagnostic_value(value):
    if isinstance(value, dict):
        return {key: '[REDACTED]' if _diagnostic_private_key(key) else _diagnostic_value(item)
                for key, item in value.items()}
    if isinstance(value, list):
        return [_diagnostic_value(item) for item in value]
    return _diagnostic_text(value) if isinstance(value, str) else value


def _rotate_info_log(source, dest):
    # concurrent-log-handler opens dest.gz with "wb" after rotating. Reserve
    # that file with owner-only permissions before it can receive any bytes.
    if os.path.exists(source):
        os.rename(source, dest)
        os.close(os.open(dest + '.gz', os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))


def log_ai_io(event, **fields):
    try:
        record = _diagnostic_value(dict(event=event, **fields))
        _ai_io.info('%s', json.dumps(record, ensure_ascii=False, separators=(',', ':')))
    except Exception:
        logging.warning('Failed to write AI message diagnostic | event:%s', event)


def _model_error_details(body, api_key, upstream_id=None):
    # Only record bounded diagnostic fields, never headers or the full response.
    details = {}
    secrets = (api_key, os.getenv('LANYING_CONNECTOR_OPENAI_PROXY_API_KEY'))
    if isinstance(upstream_id, str) and re.fullmatch(r'[a-zA-Z0-9._:-]{1,128}', upstream_id):
        details['upstream_request_id'] = upstream_id
    error = body.get('error') if isinstance(body, dict) else None
    if isinstance(error, dict):
        for key in ('code', 'type', 'message'):
            value = error.get(key)
            if type(value) is int or (isinstance(value, str) and 0 < len(value) <= 1024):
                details['upstream_error_' + key] = value
    for field, value in details.items():
        if isinstance(value, str):
            # Providers may echo a private attachment URL in an error.
            details[field] = re.sub(r'https?://\S+', '[REDACTED]', value, flags=re.I)
            for secret in secrets:
                if isinstance(secret, str) and secret:
                    details[field] = details[field].replace(secret, '[REDACTED]')
    return details


def trace_chat_stream(deltas, trace, api_key):
    # Keep the provider error on this attempt for the single end-of-stream log.
    for delta in deltas:
        if isinstance(delta, dict) and delta.get('error'):
            trace.update(_model_error_details(delta, api_key))
        yield delta


def log_model_error(trace, status=None, error_type=None, *, body=None, upstream_id=None, api_key=None):
    if type(status) is int and 100 <= status <= 599:
        details = _model_error_details(body, api_key, upstream_id)
        log_ai_io('model_error', **trace, error_type='upstream_http_error', status_code=status, **details)
    else:
        if error_type not in ('timeout', 'connection', 'adapter_error'):
            error_type = 'provider_error'
        log_ai_io('model_error', **trace, error_type=error_type)


def log_im_text(event, app_id, message, **fields):
    if isinstance(message, dict) and message.get('ctype') == 'TEXT' and isinstance(message.get('content'), str):
        log_ai_io(event, app_id=app_id, message_id=message.get('msgId', message.get('msg_id')),
                  text=message['content'], **fields)


def log_assist_chat_input(trace, preset):
    fields = {key: preset[key] for key in
              ('messages', 'stream', 'reasoning_effort', 'max_tokens', 'max_completion_tokens')
              if key in preset}
    if isinstance(preset.get('response_format'), dict) and preset['response_format'].get('type') == 'json_schema':
        fields['response_format'] = 'json_schema'
    if preset.get('tools'):
        fields['tools'] = preset['tools']
    elif preset.get('functions'):
        # Legacy definitions can also carry private HTTP execution settings.
        fields['functions'] = [{k: f[k] for k in ('name', 'description', 'parameters') if k in f}
                               for f in preset['functions'] if isinstance(f, dict)]
    log_ai_io('model_input', **trace, **fields)


def _info_handler(logdir):
    handler = ConcurrentTimedRotatingFileHandler(
        filename=f'{logdir}/info.log', when='midnight', interval=1,
        backupCount=HTTP_LOG_FILE_BACKUP_COUNT, use_gzip=True, encoding='utf-8', chmod=0o600)
    handler.rotator = _rotate_info_log
    return handler


def init_logging():
    logdir = f"log/{socket.gethostname()}"
    os.makedirs(logdir, exist_ok=True)
    logger = logging.getLogger()
    logger.setLevel(logging.DEBUG)
    fh = _info_handler(logdir)
    fh.setLevel(logging.DEBUG)
    _ai_io.setLevel(logging.INFO)
    ch = logging.StreamHandler()
    ch.setLevel(logging.DEBUG)
    formatter = RedactingFormatter(
        '%(asctime)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S')
    ch.setFormatter(formatter)
    fh.setFormatter(formatter)
    logger.addHandler(ch)
    logger.addHandler(fh)
    # urllib3 includes full request URLs in DEBUG logs. Some vendor APIs carry
    # credentials in their query string, so those lines must never be emitted.
    # Model SDK debug traces can also contain complete request and response data.
    for name in ('urllib3.connectionpool', 'anthropic', 'openai'):
        logging.getLogger(name).setLevel(logging.INFO)

def debug():
    logger = logging.getLogger()
    logger.setLevel(logging.DEBUG)
