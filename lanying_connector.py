import os
from flask import Flask, Response, request, render_template, send_file
from werkzeug.datastructures import Headers
from werkzeug.http import remove_hop_by_hop_headers
import requests
import logging
import json
import importlib
import sys
import lanying_config
import copy
import time
import lanying_redis
import uuid
import lanying_embedding
from lanying_async import executor
import lanying_logging
import lanying_im_sender

lanying_logging.init_logging()
sys.path.append("services")
lanying_config.init()
accessToken = os.getenv('LANYING_CONNECTOR_ACCESS_TOKEN')
def create_app():
    app = Flask(__name__)
    app_upload_dir = '/data/upload/'
    os.makedirs(app_upload_dir, exist_ok=True)
    app.config['UPLOAD_FOLDER'] = app_upload_dir
    app.config['MAX_CONTENT_LENGTH'] = 100 * 1024 * 1024
    app.config["timeout"] = 120
    if os.environ.get("FLASK_DEBUG"):
        app.debug = True
    return app
app = create_app()
lanying_logging.register_http_logging(app)


@app.before_request
def protect_internal_material_library():
    # Private material management does not accept a client-selected library.
    # Generic KB APIs must not enumerate, modify, publish or bind the internal
    # whole-App store. Download is separately authorized/ticketed by Butler.
    if not request.path.startswith('/service/') or '/agent_tools/' in request.path:
        return None
    # Message assist has no knowledge-library input. Its own handler bounds the body
    # before parsing it or looking up the App credential.
    if request.path == '/service/ai/message/assist':
        return None
    if request.path.endswith(('/download_embedding_doc', '/prepare_embedding_doc_download')):
        return None
    def contains_internal(value, embedding_reference=False):
        if isinstance(value, dict):
            return any(contains_internal(item, embedding_reference or key in {'embeddings', 'embedding_uuid', 'embedding_ids'})
                       for key, item in value.items())
        if isinstance(value, list):
            return any(contains_internal(item, embedding_reference) for item in value)
        if embedding_reference and str(value).isdigit():
            import lanying_embedding
            if (lanying_embedding.get_embedding_uuid_info(str(value)) or {}).get('type') == 'seenical_session':
                return True
        return value == '__seenical_session_materials__'
    data = request.get_json(silent=True) or {}
    if contains_internal(data) or contains_internal(request.args.to_dict()):
        return app.make_response({'code': 400, 'message': 'internal knowledge library is private'})

import wechat_official_account_service
app.register_blueprint(wechat_official_account_service.bp)
import openai_service
app.register_blueprint(openai_service.bp)
import wechat_service
app.register_blueprint(wechat_service.bp)
import grow_ai_service
app.register_blueprint(grow_ai_service.bp)
import bing_search_service
app.register_blueprint(bing_search_service.bp)
import tavily_service
app.register_blueprint(tavily_service.bp)
import openclaw_service
app.register_blueprint(openclaw_service.bp)
import agent_tools_service
app.register_blueprint(agent_tools_service.bp)

def to_openai_error_response(res):
    internal_code = str(res.get('code', 'invalid_request'))
    message = res.get('msg', res.get('message', 'Request failed'))
    message = str(message)
    status_code = 400
    error_type = "invalid_request_error"
    error_code = internal_code

    if internal_code in ['deduct_failed', 'message_per_month_per_user_limit_reached', 'service_is_expired', 'daily_quota_fuse_limit_reached']:
        # Map quota/billing errors to OpenAI-compatible code for better client compatibility.
        status_code = 429
        error_type = "insufficient_quota"
        error_code = "insufficient_quota"
    elif internal_code in ['rate_limit_reached', 'rate_limit_reached_error', 'engine_overloaded_error']:
        status_code = 429
        error_type = "rate_limit_error"
        error_code = "rate_limit_exceeded"
    elif internal_code in ['bad_authorization', 'invalid_api_key']:
        status_code = 401
        error_type = "authentication_error"
        error_code = "invalid_api_key"
    elif internal_code in ['invalid_model', 'model_not_support']:
        status_code = 404
        error_type = "invalid_request_error"
        error_code = "model_not_found"

    payload = {
        "error": {
            "type": error_type,
            "code": error_code,
            "message": message,
            "internal_code": internal_code
        },
        "data": []
    }
    resp = app.make_response(payload)
    resp.status_code = status_code
    return resp


def _mock_openai_response_id(prefix):
    return f"{prefix}-{uuid.uuid4().hex[:24]}"


def _mock_openai_model_list():
    now = int(time.time())
    return {
        "object": "list",
        "data": [
            {
                "id": "gpt-4o-mini",
                "object": "model",
                "created": now,
                "owned_by": "lanying-mock"
            },
            {
                "id": "mock-gpt",
                "object": "model",
                "created": now,
                "owned_by": "lanying-mock"
            }
        ]
    }


def _mock_openai_reply_text(body):
    model = str(body.get("model", "mock-gpt") or "mock-gpt")
    messages = body.get("messages", [])
    last_user_content = ""
    if isinstance(messages, list):
        for message in reversed(messages):
            if not isinstance(message, dict) or message.get("role") != "user":
                continue
            content = message.get("content", "")
            if isinstance(content, list):
                text_parts = []
                for item in content:
                    if isinstance(item, dict) and item.get("type") == "text":
                        text_parts.append(str(item.get("text", "")))
                content = " ".join([x for x in text_parts if x != ""])
            last_user_content = str(content or "").strip()
            break
    if last_user_content == "":
        last_user_content = "hello"
    return f"[mock-openai] model={model}; echo={last_user_content}"


def _mock_openai_unauthorized_response():
    payload = {
        "error": {
            "message": "Incorrect API key provided.",
            "type": "invalid_request_error",
            "param": None,
            "code": "invalid_api_key"
        }
    }
    return Response(json.dumps(payload, ensure_ascii=False), status=401, content_type="application/json; charset=utf-8")


@app.route("/mock/openai/v1/models", methods=["GET"])
def mock_openai_models():
    return Response(json.dumps(_mock_openai_model_list(), ensure_ascii=False), content_type="application/json; charset=utf-8")


@app.route("/mock/openai/v1/chat/completions", methods=["POST"])
def mock_openai_chat_completions():
    auth_header = str(request.headers.get("Authorization", "") or "")
    body = request.get_json(silent=True) or {}
    if auth_header.startswith("Bearer "):
        api_key = auth_header[7:].strip()
        if api_key in ["bad", "invalid", "invalid_api_key", "test-invalid-key"]:
            return _mock_openai_unauthorized_response()
    reply_text = _mock_openai_reply_text(body)
    model = str(body.get("model", "mock-gpt") or "mock-gpt")
    created = int(time.time())
    if body.get("stream") is True:
        def generate():
            first_payload = {
                "id": _mock_openai_response_id("chatcmpl"),
                "object": "chat.completion.chunk",
                "created": created,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "delta": {
                            "role": "assistant",
                            "content": reply_text
                        },
                        "finish_reason": None
                    }
                ]
            }
            yield f"data: {json.dumps(first_payload, ensure_ascii=False)}\n\n"
            final_payload = {
                "id": _mock_openai_response_id("chatcmpl"),
                "object": "chat.completion.chunk",
                "created": created,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "delta": {},
                        "finish_reason": "stop"
                    }
                ],
                "usage": {
                    "prompt_tokens": 5,
                    "completion_tokens": 6,
                    "total_tokens": 11
                }
            }
            yield f"data: {json.dumps(final_payload, ensure_ascii=False)}\n\n"
            yield "data: [DONE]\n\n"

        headers = {
            "Content-Type": "text/event-stream; charset=utf-8",
            "Cache-Control": "no-cache",
            "Connection": "keep-alive"
        }
        return Response(generate(), status=200, headers=headers)

    payload = {
        "id": _mock_openai_response_id("chatcmpl"),
        "object": "chat.completion",
        "created": created,
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": reply_text
                },
                "finish_reason": "stop"
            }
        ],
        "usage": {
            "prompt_tokens": 5,
            "completion_tokens": 6,
            "total_tokens": 11
        }
    }
    return Response(json.dumps(payload, ensure_ascii=False), content_type="application/json; charset=utf-8")

@app.route("/", methods=["GET"])
def index():
    if lanying_config.is_show_info_page():
        service = lanying_config.get_lanying_connector_service('')
        return render_template("index.html", msgReceivedCnt=getMsgReceivedCnt(), msgSentCnt=getMsgSentCnt(), service=service)
    else:
        resp = app.make_response('')
        return resp

@app.route("/messages", methods=["POST"])
def messages():
    addMsgReceivedCnt(1)
    text = request.get_data(as_text=True)
    data = json.loads(text)
    appId = data['appId']
    logging.info("IM callback received | app_id:%s msg_id:%s type:%s", appId, data.get("msgId"), data.get("type"))
    headSignature = request.headers.get('signature','')
    service_list = lanying_config.get_service_list()
    logged = False
    for service in service_list:
        config = lanying_config.get_service_config(appId, service)
        if config:
            callbackSignature = config.get('lanying_callback_signature','')
            if callbackSignature == '' or callbackSignature == headSignature:
                logging.info(f'callback signature match: appId={appId}, service={service}')
                if not logged:
                    lanying_logging.log_im_text('im_input', appId, data)
                    logged = True
                executor.submit(handle_lanying_messages, (config, service, data))
            else:
                logging.info(f'callback signature not match: appId={appId}, service={service}')
    resp = app.make_response('')
    return resp

@app.route("/config", methods=["POST"])
def saveConfig():
    headerToken = request.headers.get('access-token', "")
    if accessToken and accessToken == headerToken:
        text = request.get_data(as_text=True)
        data = json.loads(text)
        appId = data['app_id']
        key = data.get('key', 'lanying_connector')
        value = data['value']
        if key.startswith('lanying_connector'):
            logging.info(f"update config:appId:{appId}, key:{key}")
            lanying_config.save_config(appId, key, value)
            if key in (lanying_config.AI_ASSIST_AUTH, lanying_config.MESSAGE_PLAN_ENABLED):
                return app.make_response('success')
            lanying_embedding.save_app_config(appId, key, value)
            maybeSyncConfig(appId, key, value, accessToken, data.get('sync_all', False))
            resp = app.make_response('success')
            return resp
        else:
            resp = app.make_response('not_allowed')
            return resp
    resp = app.make_response('fail')
    return resp

def maybeSyncConfig(appId, key, value, accessToken, syncAll):
    server = os.getenv("SYNC_ETCD_CONFIG_TO_SERVER", '')
    if len(server) > 0:
        if syncAll:
            for k,v in lanying_config.get_all_config().items():
                now_app_id,now_key = lanying_config.parse_key(k)
                if now_key == lanying_config.AI_ASSIST_AUTH:
                    continue
                now_value = json.dumps(v, ensure_ascii=False)
                syncConfig(server, now_app_id, now_key, now_value, accessToken)
        syncConfig(server, appId, key, value, accessToken)

def syncConfig(server, appId, key, value, accessToken):
    headers = {
        'access-token': accessToken
    }
    body = {
        'app_id': appId,
        'key': key,
        'value': value
    }
    logging.info(f"sync config to server start: server:{server}, app_id:{appId}, key:{key}")
    url = server + "/config"
    response = requests.post(url, headers=headers, json=body)
    logging.info(f"sync config to server finish: server:{server}, app_id:{appId}, key:{key}, response:{response.text}")

@app.route("/list_models", methods=["POST"])
def list_models():
    headerToken = request.headers.get('access-token', "")
    if accessToken and accessToken == headerToken:
        service = "openai"
        service_module = get_service_module(service)
        text = request.get_data(as_text=True)
        data = json.loads(text)
        app_id = str(data.get('app_id', ''))
        result = service_module.list_models(app_id)
        resp = app.make_response({'code':200, 'data':result})
        return resp
    resp = app.make_response({'code':401, 'message':'bad authorization'})
    return resp

@app.route("/service/<string:service>/buy_message_quota", methods=["POST"])
def buy_message_quota(service):
    headerToken = request.headers.get('access-token', "")
    if accessToken and accessToken == headerToken:
        text = request.get_data(as_text=True)
        data = json.loads(text)
        app_id = data['app_id']
        value = data['value']
        service_module = get_service_module(service)
        result = service_module.buy_message_quota(app_id, value)
        if result > 0:
            resp = app.make_response({'code':200, 'data':result})
            return resp
        else:
            resp = app.make_response({'code':400, 'message':'bad request'})
            return resp
    resp = app.make_response({'code':401, 'message':'bad authorization'})
    return resp


@app.route("/service/openai/gift_quota/<operation>", methods=["POST"])
def gift_quota(operation):
    import lanying_gift_quota
    if not accessToken or request.headers.get('access-token', '') != accessToken:
        return {'code': 401, 'message': 'bad authorization'}, 401
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return {'code': 400, 'message': 'bad request'}, 400
    try:
        app_id = str(data.get('app_id', '')).strip()
        if not app_id:
            return {'code': 400, 'message': 'bad request'}, 400
        if operation == 'grant' and set(data) == {'business_id', 'app_id', 'points'}:
            config = lanying_config.get_lanying_connector(app_id)
            if not config or not int(config.get('product_id', 0)):
                return {'code': 400, 'message': 'AI service is inactive'}, 400
            result = lanying_gift_quota.grant(data['business_id'], app_id, data['points'])
        elif operation == 'welcome' and set(data) == {'app_id'}:
            result = lanying_gift_quota.grant_welcome(app_id)
        elif operation == 'status' and set(data) == {'app_id'}:
            result = lanying_gift_quota.status(app_id, include_welcome=False)
        else:
            return {'code': 400, 'message': 'bad request'}, 400
        return {'code': 200, 'data': result}
    except (ValueError, TypeError):
        return {'code': 400, 'message': 'invalid quota grant'}, 400
    except Exception:
        logging.warning('gift quota request unavailable | operation=%s', operation)
        return {'code': 503, 'message': 'gift quota temporarily unavailable'}, 503

@app.route('/service/grow_ai/site_access', methods=['POST'])
def stripe_site_access():
    if not accessToken or request.headers.get('access-token', '') != accessToken:
        return {'code': 401, 'message': 'bad authorization'}, 401
    import lanying_stripe_entitlements
    data = request.get_json(silent=True)
    if not isinstance(data, dict) or set(data) != {'site_id', 'hostname'}:
        return {'code': 400, 'message': 'invalid site'}, 400
    try:
        return {'code': 200, 'data': lanying_stripe_entitlements.site_access(data['site_id'], data['hostname'])}
    except ValueError:
        return {'code': 400, 'message': 'invalid site'}, 400


@app.route('/service/openai/stripe_entitlements', methods=['POST'])
def stripe_entitlements():
    if not accessToken or request.headers.get('access-token', '') != accessToken:
        return {'code': 401, 'message': 'bad authorization'}, 401
    import lanying_stripe_entitlements
    try:
        return {'code': 200, 'data': lanying_stripe_entitlements.apply(request.get_json(silent=True))}
    except (ValueError, TypeError):
        return {'code': 400, 'message': 'invalid entitlement'}, 400
    except Exception:
        logging.warning('stripe entitlement projection unavailable')
        return {'code': 503, 'message': 'entitlement temporarily unavailable'}, 503


@app.route('/service/openai/stripe_credits/<operation>', methods=['POST'])
def stripe_credits(operation):
    import lanying_gift_quota
    if not accessToken or request.headers.get('access-token', '') != accessToken:
        return {'code': 401, 'message': 'bad authorization'}, 401
    import lanying_stripe_credits
    import lanying_stripe_entitlements
    data = request.get_json(silent=True)
    if not isinstance(data, dict) or not isinstance(data.get('app_id'), str) or not data['app_id']:
        return {'code': 400, 'message': 'invalid request'}, 400
    try:
        app_id = data['app_id']
        if operation == 'settings' and set(data) == {'app_id', 'environment', 'revision', 'auto_recharge'}:
            result = lanying_stripe_credits.set_preference(app_id, data['environment'], data['revision'], data['auto_recharge'])
        elif operation == 'grant' and set(data) == {'app_id', 'business_id', 'points', 'source'}:
            result = lanying_stripe_credits.grant(data['business_id'], app_id, data['points'], data['source'])
        elif operation == 'inspect' and set(data) == {'app_id', 'business_id'}:
            result = lanying_stripe_credits.inspect(data['business_id'], app_id)
        elif operation == 'state' and set(data) == {'app_id'}:
            config = lanying_config.get_lanying_connector(app_id) or {}
            result = get_service_module('openai').get_message_limit_state(app_id)
            purchased = result.get('purchased_credit_remaining') or 0
            result['available'] = (max(0, config.get('message_per_month', 0)
                + result.get('message_count_quota_buy', 0) - int(purchased)
                - result.get('message_count_quota', 0)) + (result.get('gift_quota_remaining') or 0) + purchased)
            if 'message_count_available' in result:
                result['available'] = result['message_count_available']
            result['purchase_enabled'] = (lanying_gift_quota.purchases_enabled() and bool(config.get('product_id'))
                and config.get('enabled', True) and not lanying_stripe_entitlements.paused(config)
                and not lanying_stripe_entitlements.renewal_pending(config))
        else:
            return {'code': 400, 'message': 'invalid request'}, 400
        return {'code': 200, 'data': result}
    except (ValueError, TypeError):
        return {'code': 400, 'message': 'invalid Stripe credits'}, 400
    except Exception:
        logging.warning('Stripe credits unavailable | operation=%s app=%s', operation, data['app_id'])
        return {'code': 503, 'message': 'Stripe credits temporarily unavailable'}, 503


@app.route('/service/openai/message_credits/<operation>', methods=['POST'])
def message_credits(operation):
    import lanying_gift_quota
    import lanying_message_credits
    if not accessToken or request.headers.get('access-token', '') != accessToken:
        return {'code': 401, 'message': 'bad authorization'}, 401
    data = request.get_json(silent=True)
    if not isinstance(data, dict) or not isinstance(data.get('app_id'), str) or not data['app_id']:
        return {'code': 400, 'message': 'invalid request'}, 400
    try:
        app_id = data['app_id']
        if operation == 'settings' and set(data) == {'app_id', 'auto_recharge'}:
            result = lanying_message_credits.set_preference(app_id, data['auto_recharge'])
        elif operation == 'state' and set(data) == {'app_id'}:
            import lanying_stripe_entitlements
            config = lanying_config.get_lanying_connector(app_id) or {}
            if not config.get('product_id'):
                return {'code': 400, 'message': 'AI service is inactive'}, 400
            module = get_service_module('openai')
            result = module.get_message_limit_state(app_id)
            result['auto_recharge'] = lanying_message_credits.auto_recharge(app_id, config)
            result['purchase_enabled'] = lanying_gift_quota.purchases_enabled() and not lanying_stripe_entitlements.paused(config)
        elif operation == 'grant' and set(data) == {'app_id', 'business_id', 'points', 'expires_epoch', 'source'}:
            result = lanying_gift_quota.grant_purchase(data['business_id'], app_id, data['points'],
                                                   data['expires_epoch'], data['source'])
        else:
            return {'code': 400, 'message': 'invalid request'}, 400
        return {'code': 200, 'data': result}
    except lanying_gift_quota.PurchaseExpired:
        # Internal callers use the existing JSON-envelope protocol. Keep the
        # business error readable by Butler's HttpProxy (which rejects HTTP 4xx).
        return {'code': 400, 'message': 'purchase expired before delivery', 'error_code': 'MESSAGE_CREDIT_EXPIRED'}
    except (ValueError, TypeError):
        return {'code': 400, 'message': 'invalid credits'}, 400
    except Exception:
        logging.warning('message credits unavailable | operation=%s', operation)
        return {'code': 503, 'message': 'message credits unavailable'}, 503

@app.route("/service/<string:service>/get_message_limit_state", methods=["POST"])
def get_message_limit_state(service):
    headerToken = request.headers.get('access-token', "")
    if accessToken and accessToken == headerToken:
        text = request.get_data(as_text=True)
        data = json.loads(text)
        app_id = data['app_id']
        service_module = get_service_module(service)
        result = service_module.get_message_limit_state(app_id)
        resp = app.make_response({'code':200, 'data':result})
        return resp
    resp = app.make_response({'code':401, 'message':'bad authorization'})
    return resp


def rewritten_openai_headers(upstream):
    headers = Headers(getattr(upstream, 'headers', {}).items())
    # The connector emits a new response body. Keep upstream request IDs and rate limits.
    connection_headers = headers.get('Connection', '').split(',')
    remove_hop_by_hop_headers(headers)
    body_headers = ['Content-Length', 'Content-Encoding', 'Content-Range', 'ETag', 'Content-MD5',
                    'Last-Modified', 'Digest', 'Content-Digest', 'Repr-Digest']
    for name in connection_headers + body_headers:
        headers.remove(name.strip())
    return headers


def openai_stream_response(upstream, generate):
    headers = rewritten_openai_headers(upstream)
    headers['Cache-Control'] = 'no-cache'
    return Response(generate(), status=getattr(upstream, 'status_code', 200), headers=headers,
                    content_type='text/event-stream; charset=utf-8')


@app.route("/v1/chat/completions", methods=["POST"])
@app.route("/v1/models", methods=["GET"])
@app.route("/v1/embeddings", methods=["POST"])
@app.route("/v1/engines/text-embedding-ada-002/embeddings", methods=["POST"])
@app.route("/v1/images/generations", methods=["POST"])
@app.route("/v1/audio/speech", methods=["POST"])
def openai_request():
    try:
        service = "openai"
        service_module = get_service_module(service)
        if request.path == "/v1/models":
            res = service_module.list_models_openai_api(request)
        else:
            res = service_module.handle_request(request, "json")
        if res['result'] == 'error':
            return to_openai_error_response(res)
        else:
            response = res['response']
            iter = res.get('iter')
            if 'json_body' in res:
                return Response(res['json_body'], status=response.status_code, headers=rewritten_openai_headers(response),
                                content_type='application/json; charset=utf-8')
            if iter:
                return openai_stream_response(response, iter)
            else:
                if isinstance(response, dict):
                    response_json = json.dumps(response, ensure_ascii=False, separators=(",", ":"))
                    new_response = Response(response_json, content_type="application/json; charset=utf-8")
                    resp = app.make_response(new_response)
                else:
                    response.headers['Content-Encoding'] = 'identity'
                    resp = Response(response.content, status=response.status_code, headers=response.headers.items())
                return resp
    except Exception as e:
        logging.exception(e)
        resp = app.make_response({"error":{"type": "internal_server_error","code":500, "message":"Internal Server Error"}})
        return resp
    
@app.route("/v1/images/edits", methods=["POST"])
@app.route("/v1/images/variations", methods=["POST"])
@app.route("/v1/audio/transcriptions", methods=["POST"])
def openai_form_request():
    try:
        service = "openai"
        service_module = get_service_module(service)
        res = service_module.handle_request(request, "form")
        if res['result'] == 'error':
            return to_openai_error_response(res)
        else:
            response = res['response']
            iter = res.get('iter')
            if iter:
                return openai_stream_response(response, iter)
            else:
                response.headers['Content-Encoding'] = 'identity'
                resp = Response(response.content, status=response.status_code, headers=response.headers.items())
                return resp
    except Exception as e:
        logging.exception(e)
        resp = app.make_response({"error":{"type": "internal_server_error","code":500, "message":"Internal Server Error"}})
        return resp

@app.route("/fetch_embeddings", methods=["POST"])
def embedding_request():
    try:
        service = "openai"
        service_module = get_service_module(service)
        res = service_module.handle_embedding_request(request)
        resp = app.make_response(res)
        return resp
    except Exception as e:
        logging.exception(e)
        resp = app.make_response({"result":"error", "reason":"exception"})
        return resp

@app.route("/trace_finish", methods=["POST"])
def trace_finish():
    try:
        service = "openai"
        service_module = get_service_module(service)
        service_module.trace_finish(request)
        resp = app.make_response({'code':200, 'data':True})
        return resp
    except Exception as e:
        logging.exception(e)
        resp = app.make_response({"result":"error", "reason":"exception"})
        return resp

@app.route("/service/<string:service>/create_embedding", methods=["POST"])
def create_embedding(service):
    headerToken = request.headers.get('access-token', "")
    if accessToken and accessToken == headerToken:
        text = request.get_data(as_text=True)
        data = json.loads(text)
        app_id = data['app_id']
        embedding_name = data['embedding_name']
        algo = data.get('algo', "COSINE")
        admin_user_ids = data.get('admin_user_ids',[])
        max_block_size = data.get('max_block_size', 500)
        preset_name = data.get('preset_name', '')
        overlapping_size = data.get('overlapping_size', 0)
        vendor = data.get('vendor', 'openai')
        model = data.get('model', '')
        service_module = get_service_module(service)
        import lanying_intake_library as intake
        if 'source_change' in data:
            return app.make_response({'code': 400, 'message': 'Create a library before adding sources.'})
        if intake.OPTIONS.intersection(data):
            try:
                intake.validate(app_id, data)
            except ValueError as exc:
                return app.make_response({'code': 400, 'message': str(exc)})
        result = service_module.create_embedding(app_id, embedding_name, max_block_size, algo, admin_user_ids, preset_name, overlapping_size, vendor, model)
        if result['result'] == 'error':
            resp = app.make_response({'code':400, 'message':result['message']})
        else:
            if intake.enabled(app_id):
                try:
                    if embedding_name != '__seenical_session_materials__':
                        data.setdefault('notification_account', {'ensure_user': True})
                    intake.configure(app_id, result["embedding_uuid"], data)
                except Exception as exc:
                    # Creation already succeeded. Missing accounts are repairable via configure.
                    logging.warning('Knowledge provisioning incomplete app=%s error=%s', app_id, type(exc).__name__)
            resp = app.make_response({'code':200, 'data':result["embedding_uuid"]})
        return resp
    resp = app.make_response({'code':401, 'message':'bad authorization'})
    return resp

@app.route("/service/<string:service>/configure_embedding", methods=["POST"])
def configure_embedding(service):
    logging.info(f"configure_embedding | start")
    headerToken = request.headers.get('access-token', "")
    if accessToken and accessToken == headerToken:
        text = request.get_data(as_text=True)
        data = json.loads(text)
        app_id = data['app_id']
        import lanying_intake_library as intake
        options = {key: data.pop(key) for key in intake.OPTIONS.intersection(data)}
        uid = data.pop('embedding_uuid', None)
        embedding_name = data.get('embedding_name')
        if options or uid:
            try:
                intake.validate(app_id, dict(data, **options))
                uid = uid or (lanying_embedding.get_embedding_name_info(app_id, embedding_name) or {}).get('embedding_uuid')
                actual = intake.library(app_id, uid)['embedding_name']
                if embedding_name and embedding_name != actual:
                    raise ValueError('knowledge_changed')
                embedding_name = actual
                if set(data) <= {'app_id', 'embedding_name'} and options:
                    intake.configure(app_id, uid, options)
                    return app.make_response({'code': 200, 'data': {'id': uid}})
            except ValueError as exc:
                return app.make_response({'code': 400, 'message': str(exc)})
        allowed = {
            'app_id', 'embedding_name', 'admin_user_ids', 'preset_name',
            'embedding_max_tokens', 'embedding_max_blocks', 'embedding_content',
            'new_embedding_name', 'max_block_size', 'overlapping_size',
            'vendor', 'model', 'tags'
        }
        unknown = set(data) - allowed
        changed_fields = set(data) - {'app_id', 'embedding_name'}
        if unknown or not changed_fields or any(data[key] is None for key in changed_fields):
            return app.make_response({'code': 400, 'message': 'invalid knowledge base update fields'})
        current = lanying_embedding.get_embedding_name_info(app_id, embedding_name)
        if current is None:
            return app.make_response({'code': 400, 'message': 'embedding_name not exist'})
        current_uuid = lanying_embedding.get_embedding_uuid_info(current['embedding_uuid']) or {}
        current_admins = current.get('admin_user_ids', '')
        if isinstance(current_admins, str):
            current_admins = [int(value) for value in current_admins.split(',') if value]
        admin_user_ids = data.get('admin_user_ids', current_admins)
        preset_name = data.get('preset_name', current.get('preset_name', ''))
        embedding_max_tokens = data.get('embedding_max_tokens', current.get('embedding_max_tokens', '2048'))
        embedding_max_blocks = data.get('embedding_max_blocks', current.get('embedding_max_blocks', '5'))
        embedding_content = data.get('embedding_content', current.get('embedding_content', ''))
        new_embedding_name = data.get('new_embedding_name', embedding_name)
        max_block_size = data.get('max_block_size', int(current_uuid.get('max_block_size', 500)))
        overlapping_size = data.get('overlapping_size', int(current_uuid.get('overlapping_size', 0)))
        vendor = str(data.get('vendor', current_uuid.get('vendor', 'openai')))
        model = str(data.get('model', current_uuid.get('model', '')))
        tags = data.get('tags', current_uuid.get('tags', []))
        logging.info("configure_embedding | app_id:%s, embedding_name:%s, changed_fields:%s",
                     app_id, embedding_name, sorted(changed_fields))
        service_module = get_service_module(service)
        result = service_module.configure_embedding(app_id, embedding_name, admin_user_ids, preset_name, embedding_max_tokens, embedding_max_blocks, embedding_content, new_embedding_name, max_block_size, overlapping_size, vendor, model, tags)
        if result['result'] == 'error':
            resp = app.make_response({'code':400, 'message':result['message']})
        else:
            if options:
                intake.configure(app_id, uid, options)
            resource = lanying_embedding.get_embedding_name_info(
                app_id, new_embedding_name or embedding_name) or {}
            resp = app.make_response({'code':200, 'data': {
                'id': str(resource.get('embedding_uuid', '')),
                'changed_fields': sorted(changed_fields),
                'resource': resource
            }})
        return resp
    resp = app.make_response({'code':401, 'message':'bad authorization'})
    return resp

@app.route("/service/<string:service>/list_embeddings", methods=["POST"])
def list_embeddings(service):
    headerToken = request.headers.get('access-token', "")
    if accessToken and accessToken == headerToken:
        text = request.get_data(as_text=True)
        data = json.loads(text)
        app_id = data['app_id']
        service_module = get_service_module(service)
        result = service_module.list_embeddings(app_id)
        import lanying_intake_library as intake
        resp = app.make_response({'code':200, 'data':{'total':len(result), 'list':result,
                                                       **intake.describe(app_id, result)}})
        return resp
    resp = app.make_response({'code':401, 'message':'bad authorization'})
    return resp

@app.route("/service/<string:service>/list_embedding_docs", methods=["POST"])
def list_embedding_docs(service):
    headerToken = request.headers.get('access-token', "")
    if accessToken and accessToken == headerToken:
        text = request.get_data(as_text=True)
        data = json.loads(text)
        app_id = data['app_id']
        embedding_name = data['embedding_name']
        start = data.get('start', 0)
        end = data.get('end', 20)
        service_module = get_service_module(service)
        total, doc_list = service_module.get_embedding_doc_info_list(app_id, embedding_name, start, end)
        resp = app.make_response({'code':200, 'data':{'total':total, 'list':doc_list}})
        return resp
    resp = app.make_response({'code':401, 'message':'bad authorization'})
    return resp

@app.route("/service/<string:service>/list_embedding_files", methods=["POST"])
def list_embedding_files(service):
    if not accessToken or request.headers.get('access-token', '') != accessToken:
        return app.make_response({'code': 401, 'message': 'bad authorization'}), 401
    data = request.get_json(silent=True) or {}
    if not isinstance(data, dict) or not isinstance(data.get('app_id'), str) or not data['app_id'] or \
            not isinstance(data.get('embedding_name'), str) or not data['embedding_name']:
        return app.make_response({'code': 400, 'message': 'missing library scope'}), 400
    try:
        result = get_service_module(service).list_embedding_files(
            data['app_id'], data['embedding_name'], data.get('page', 1), data.get('page_size', 20),
            **({'documents_only': True} if data.get('documents_only') is True else {}))
    except ValueError:
        return app.make_response({'code': 400, 'message': 'invalid library or pagination'}), 400
    return app.make_response({'code': 200, 'data': result})

@app.route("/service/<string:service>/download_embedding_doc", methods=["POST"])
def download_embedding_doc(service):
    headerToken = request.headers.get('access-token', "")
    if not accessToken or accessToken != headerToken:
        return app.make_response({'code':401, 'message':'bad authorization'}), 401
    data = request.get_json(silent=True) or {}
    app_id = data.get('app_id')
    embedding_name = data.get('embedding_name')
    doc_id = data.get('doc_id')
    if not app_id or not embedding_name or not doc_id:
        return app.make_response({'code':400, 'message':'missing download parameters'}), 400
    service_module = get_service_module(service)
    result = service_module.download_embedding_doc(str(app_id), str(embedding_name), str(doc_id))
    if not result:
        return app.make_response({'code':404, 'message':'embedding document not found'}), 404
    if result.get('error'):
        return app.make_response({'code':502, 'message':'embedding document storage unavailable'}), 502
    response = send_file(
        result['stream'],
        mimetype=result['content_type'],
        as_attachment=True,
        download_name=result['filename'],
        conditional=False,
        etag=False
    )
    response.content_length = result['content_length']
    response.headers['Cache-Control'] = 'private, no-store'
    return response


@app.route("/service/<string:service>/prepare_embedding_doc_download", methods=["POST"])
def prepare_embedding_doc_download(service):
    headerToken = request.headers.get('access-token', "")
    if not accessToken or accessToken != headerToken:
        return app.make_response({'code':401, 'message':'bad authorization'}), 401
    data = request.get_json(silent=True) or {}
    app_id = data.get('app_id')
    embedding_name = data.get('embedding_name')
    doc_id = data.get('doc_id')
    if not app_id or not embedding_name or not doc_id:
        return app.make_response({'code':400, 'message':'missing download parameters'}), 400
    service_module = get_service_module(service)
    result = service_module.prepare_embedding_doc_download(
        str(app_id), str(embedding_name), str(doc_id))
    if not result:
        return app.make_response({'code':404, 'message':'embedding document not found'}), 404
    if result.get('error'):
        return app.make_response({'code':502, 'message':'embedding document storage unavailable'}), 502
    return app.make_response({'code':200, 'data':result})

@app.route("/service/<string:service>/list_embedding_tasks", methods=["POST"])
def list_embedding_tasks(service):
    headerToken = request.headers.get('access-token', "")
    if accessToken and accessToken == headerToken:
        text = request.get_data(as_text=True)
        data = json.loads(text)
        app_id = data['app_id']
        embedding_name = data['embedding_name']
        logging.info(f"list_embedding_tasks | data:{data}")
        service_module = get_service_module(service)
        task_list = service_module.list_embedding_tasks(app_id, embedding_name)
        resp = app.make_response({'code':200, 'data':{'list':task_list}})
        return resp
    resp = app.make_response({'code':401, 'message':'bad authorization'})
    return resp


@app.route("/service/<string:service>/continue_embedding_task", methods=["POST"])
def continue_embedding_task(service):
    logging.info(f"continue_embedding_task | start")
    headerToken = request.headers.get('access-token', "")
    if accessToken and accessToken == headerToken:
        text = request.get_data(as_text=True)
        data = json.loads(text)
        app_id = data['app_id']
        embedding_name = data['embedding_name']
        task_id = data['task_id']
        logging.info(f"continue_embedding_task | data:{data}")
        service_module = get_service_module(service)
        result = service_module.continue_embedding_task(app_id, embedding_name, task_id)
        if result['result'] == 'error':
            code = 503 if result['message'] == 'index_queue_failed' else 409
            return app.make_response({'code': code, 'message': result['message']})
        resp = app.make_response({'code':200, 'data':True})
        return resp
    resp = app.make_response({'code':401, 'message':'bad authorization'})
    return resp

@app.route("/service/<string:service>/delete_embedding_task", methods=["POST"])
def delete_embedding_task(service):
    logging.info(f"delete_embedding_task | start")
    headerToken = request.headers.get('access-token', "")
    if accessToken and accessToken == headerToken:
        text = request.get_data(as_text=True)
        data = json.loads(text)
        app_id = data['app_id']
        embedding_name = data['embedding_name']
        task_id = data['task_id']
        logging.info(f"delete_embedding_task | data:{data}")
        service_module = get_service_module(service)
        try:
            result = service_module.delete_embedding_task(app_id, embedding_name, task_id)
        except ValueError:
            return app.make_response({'code': 400, 'message': 'upload is still processing'}), 400
        if result['result'] == 'error':
            return app.make_response({'code': 409, 'message': result['message']})
        resp = app.make_response({'code':200, 'data':True})
        return resp
    resp = app.make_response({'code':401, 'message':'bad authorization'})
    return resp

@app.route("/service/<string:service>/add_doc_to_embedding", methods=["POST"])
def add_doc_to_embedding(service):
    logging.info(f"add_doc_to_embedding | start")
    headerToken = request.headers.get('access-token', "")
    if accessToken and accessToken == headerToken:
        text = request.get_data(as_text=True)
        data = json.loads(text)
        app_id = data['app_id']
        embedding_name = data['embedding_name']
        type = data.get('type', 'file')
        raw_tags = data.get('tags', {})
        tags = {}
        if isinstance(raw_tags, dict):
            for tag_name,tag_value in raw_tags.items():
                if isinstance(tag_name, str) and isinstance(tag_value, str):
                    tags[tag_name] = tag_value
                else:
                    resp = app.make_response({'code':400, 'message':'tag name and value must be string'})
                    return resp
        else:
            resp = app.make_response({'code':400, 'message':'tags must be string dict'})
            return resp
        generate_lanying_links = data.get('generate_lanying_links', False)
        if 'register_source' in data:
            from lanying_intake_feeds import register_site
            try:
                uid = (lanying_embedding.get_embedding_name_info(app_id, embedding_name) or {}).get('embedding_uuid')
                sid = register_site(app_id, uid, data)
            except ValueError:
                return app.make_response({'code': 400, 'message': 'Check the website settings and refresh the sources.'})
            receipt = {'source_id': sid}
            if type == 'url' and data.get('return_task_id') is True:
                receipt['task_id'] = data['register_source']['request_id']
            return app.make_response({'code': 200, 'data': receipt})
        replacement = {}
        if 'replace_doc_id' in data or 'expected_file_revision' in data or 'expected_tags' in data:
            import lanying_intake_library as intake
            uid = (lanying_embedding.get_embedding_name_info(app_id, embedding_name) or {}).get('embedding_uuid')
            doc_id, revision = data.get('replace_doc_id'), data.get('expected_file_revision')
            expected_tags = data.get('expected_tags')
            if (type != 'file' or not data.get('file_url') or not uid
                    or lanying_embedding.parse_file_ext(data.get('file_name') or '') not in lanying_embedding.allow_exts()
                    or not intake.can_replace(app_id, uid, doc_id, revision, expected_tags, tags)):
                return app.make_response({'code': 400, 'message': 'File changed or unavailable. Refresh before updating.'})
            replacement = dict(replacement=dict(doc=doc_id, revision=revision, uid=uid, expected_tags=expected_tags))
        if type in ["file", "url", "site"]:
            limit = data.get('limit', -1)
            urls = data.get('urls', [])
            max_depth = data.get('max_depth', 0)
            filters = data.get('filters', [])
            if type == 'url':
                content = data.get('url', '')
                name = 'url.html'
            elif type == 'site':
                content = data.get('url', '')
                name = 'site.html'
                if len(urls) == 0 and len(filters) == 0 : # for old
                    urls.append(content)
                    filters.append(filters)
                    max_depth = 100000000
            else:
                name = data.get('file_name','')
                content = data.get('file_url','')
            logging.info("add_doc_to_embedding app=%s type=%s replacement=%s", app_id, type, bool(replacement))
            service_module = get_service_module(service)
            task_id = service_module.add_doc_to_embedding(app_id, embedding_name, name, content, type, limit, max_depth, filters, urls, generate_lanying_links, tags, **replacement)
            if replacement and not task_id:
                return app.make_response({'code': 400, 'message': 'Could not submit file update'})
            if type == 'url' and data.get('return_task_id') is True:
                if not task_id:
                    return app.make_response({'code': 400, 'message': 'Could not submit the webpage for indexing'})
                return app.make_response({'code': 200, 'data': {'task_id': task_id}})
        resp = app.make_response({'code':200, 'data':True})
        return resp
    resp = app.make_response({'code':401, 'message':'bad authorization'})
    return resp

@app.route("/service/<string:service>/delete_doc_from_embedding", methods=["POST"])
def delete_doc_from_embedding(service):
    logging.info(f"delete_doc_from_embedding | start")
    headerToken = request.headers.get('access-token', "")
    if accessToken and accessToken == headerToken:
        text = request.get_data(as_text=True)
        data = json.loads(text)
        app_id = data['app_id']
        embedding_name = data['embedding_name']
        doc_id = data['doc_id']
        logging.info(f"delete_doc_from_embedding | {data}")
        service_module = get_service_module(service)
        service_module.delete_doc_from_embedding(app_id, embedding_name, doc_id)
        resp = app.make_response({'code':200, 'data':True})
        return resp
    resp = app.make_response({'code':401, 'message':'bad authorization'})
    return resp

@app.route("/service/<string:service>/re_run_doc_to_embedding", methods=["POST"])
def re_run_doc_to_embedding(service):
    logging.info(f"re_run_doc_to_embedding | start")
    headerToken = request.headers.get('access-token', "")
    if accessToken and accessToken == headerToken:
        text = request.get_data(as_text=True)
        data = json.loads(text)
        app_id = data['app_id']
        embedding_name = data['embedding_name']
        doc_id = data['doc_id']
        logging.info(f"re_run_doc_to_embedding | {data}")
        service_module = get_service_module(service)
        result = service_module.re_run_doc_to_embedding(app_id, embedding_name, doc_id)
        if result['result'] == 'error':
            resp = app.make_response({'code':400, 'message':result['message']})
        else:
            resp = app.make_response({'code':200, 'data':True})
        return resp
    resp = app.make_response({'code':401, 'message':'bad authorization'})
    return resp

@app.route("/service/<string:service>/re_run_all_doc_to_embedding", methods=["POST"])
def re_run_all_doc_to_embedding(service):
    logging.info(f"re_run_all_doc_to_embedding | start")
    headerToken = request.headers.get('access-token', "")
    if accessToken and accessToken == headerToken:
        text = request.get_data(as_text=True)
        data = json.loads(text)
        app_id = data['app_id']
        embedding_name = data['embedding_name']
        logging.info(f"re_run_all_doc_to_embedding | {data}")
        service_module = get_service_module(service)
        result = service_module.re_run_all_doc_to_embedding(app_id, embedding_name)
        if result['result'] == 'error':
            resp = app.make_response({'code':400, 'message':result['message']})
        else:
            resp = app.make_response({'code':200, 'data':True})
        return resp
    resp = app.make_response({'code':401, 'message':'bad authorization'})
    return resp

@app.route("/service/<string:service>/get_embedding_usage", methods=["POST"])
def get_embedding_usage(service):
    logging.info(f"get_embedding_usage | start")
    headerToken = request.headers.get('access-token', "")
    if accessToken and accessToken == headerToken:
        text = request.get_data(as_text=True)
        data = json.loads(text)
        app_id = data['app_id']
        logging.info(f"get_embedding_usage | {data}")
        service_module = get_service_module(service)
        data = service_module.get_embedding_usage(app_id)
        resp = app.make_response({'code':200, 'data':data})
        return resp
    resp = app.make_response({'code':401, 'message':'bad authorization'})
    return resp


@app.route("/service/<string:service>/set_embedding_usage", methods=["POST"])
def set_embedding_usage(service):
    logging.info(f"set_embedding_usage | start")
    headerToken = request.headers.get('access-token', "")
    if accessToken and accessToken == headerToken:
        text = request.get_data(as_text=True)
        data = json.loads(text)
        app_id = data['app_id']
        storage_file_size_max = data['storage_file_size_max']
        logging.info(f"set_embedding_usage | {data}")
        service_module = get_service_module(service)
        data = service_module.set_embedding_usage(app_id, storage_file_size_max)
        resp = app.make_response({'code':200, 'data':data})
        return resp
    resp = app.make_response({'code':401, 'message':'bad authorization'})
    return resp

def handle_lanying_messages(data):
    config, service, message = data
    appId = message['appId']
    fromUserId = message['from']['uid']
    toUserId = message['to']['uid']
    try:
        service_module = get_service_module(service)
        newConfig = copy.deepcopy(config)
        newConfig['from_user_id'] = fromUserId
        newConfig['to_user_id'] = toUserId
        newConfig['ext'] = message['ext']
        newConfig['app_id'] = message['appId']
        newConfig['msg_id'] = message['msgId']
        service_module.handle_chat_message(newConfig, message)
        addMsgSentCnt(1)
    except Exception as e:
        logging.exception(e)

def sendMessageAsync(appId, fromUserId, toUserId, content, ext = {}):
    return lanying_im_sender.send_message_async(
        appId, fromUserId, toUserId, content, ext)
def sendMessageAsyncInternal(data):
    appId, fromUserId, toUserId, content, ext = data
    return lanying_im_sender.send_message(
        appId, fromUserId, toUserId, content, ext)

def sendMessage(appId, fromUserId, toUserId, content, ext = {}):
    return lanying_im_sender.send_message(
        appId, fromUserId, toUserId, content, ext)

def sendReadAckAsync(appId, fromUserId, toUserId, relatedMid):
    return lanying_im_sender.send_read_ack_async(
        appId, fromUserId, toUserId, relatedMid)

def sendReadAckAsyncInternal(data):
    appId, fromUserId, toUserId, relatedMid = data
    return lanying_im_sender.send_read_ack(
        appId, fromUserId, toUserId, relatedMid)

def sendReadAck(appId, fromUserId, toUserId, relatedMid):
    return lanying_im_sender.send_read_ack(
        appId, fromUserId, toUserId, relatedMid)

def sendMessageOperAsync(appId, fromUserId, toUserId, relatedMid, ctype, content, ext = {}, msg_config = {}, online_only = False):
    return lanying_im_sender.send_message_oper_async(
        appId, fromUserId, toUserId, relatedMid, ctype, content, ext,
        msg_config, online_only)

def sendMessageOperAsyncInternal(data):
    appId, fromUserId, toUserId, relatedMid, ctype, content, ext, msg_config, online_only = data
    return lanying_im_sender.send_message_oper(
        appId, fromUserId, toUserId, relatedMid, ctype, content, ext,
        msg_config, online_only)

def sendMessageOper(appId, fromUserId, toUserId, relatedMid, ctype, content, ext = {}, msg_config = {}, online_only = False):
    return lanying_im_sender.send_message_oper(
        appId, fromUserId, toUserId, relatedMid, ctype, content, ext,
        msg_config, online_only)

def addMsgSentCnt(num):
    redis = lanying_redis.get_redis_connection()
    if redis:
        redis.incrby(msgSentCntKey(), num)

def addMsgReceivedCnt(num):
    redis = lanying_redis.get_redis_connection()
    if redis:
        redis.incrby(msgReceivedCntKey(), num)

def getMsgSentCnt():
    redis = lanying_redis.get_redis_connection()
    if redis:
        str = redis.get(msgSentCntKey())
        if str:
            return int(str)
    return 0

def getMsgReceivedCnt():
    redis = lanying_redis.get_redis_connection()
    if redis:
        str = redis.get(msgReceivedCntKey())
        if str:
            return int(str)
    return 0

def msgSentCntKey():
    return "lanying:connector:msg:sent:cnt"

def msgReceivedCntKey():
    return "lanying:connector:msg:received:cnt"

def get_service_module(service):
    return importlib.import_module(f"{service}_service")
