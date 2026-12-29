import requests
from flask import Blueprint, request, make_response, send_file, abort
import logging
import os
import json
import lanying_grow_ai
import lanying_agent_tools
import lanying_cert
from datetime import date as datetime_date
from datetime import timedelta as datetime_timedelta
service = 'grow_ai'
bp = Blueprint(service, __name__)

GROW_AI_DOWNLOAD_ALLOWED_ORIGINS = {
    'https://console.seenical.ai',
    'https://console.seenical.cn',
    'https://localhost:1024',
    'http://localhost:1024'
}


def add_download_cors_headers(resp):
    origin = request.headers.get('Origin', '')
    resp.vary.add('Origin')
    if origin in GROW_AI_DOWNLOAD_ALLOWED_ORIGINS:
        resp.headers['Access-Control-Allow-Origin'] = origin
        resp.headers['Access-Control-Allow-Methods'] = 'GET, HEAD, OPTIONS'
        resp.headers['Access-Control-Allow-Headers'] = 'Range'
        resp.headers['Access-Control-Expose-Headers'] = (
            'Content-Disposition, Content-Length, Content-Range, Accept-Ranges'
        )
        resp.headers['Access-Control-Max-Age'] = '3600'
    return resp


@bp.route("/.well-known/acme-challenge/<string:key>", methods=["GET"])
def acme_challenge(key):
    logging.info(f"acme_challenge got challenge | {key}")
    result = lanying_cert.get_acme_challenge_value(key)
    logging.info(f"acme_challenge challenge result | key:{key}, result:{result}")
    if result['result'] == 'ok':
        resp = make_response(result['value'])
        return resp
    else:
        abort(404)

@bp.route("/service/grow_ai/generate_ssl_cert", methods=["POST"])
def generate_ssl_cert():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    domain = str(data['domain'])
    result = lanying_grow_ai.generate_ssl_cert(app_id, domain)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/service/grow_ai/open_service", methods=["POST"])
def open_service():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    product_id = int(data['product_id'])
    price = int(data['price'])
    website_storage_limit = int(data.get('website_storage_limit', '0'))
    website_traffic_limit = float(data.get('website_traffic_limit', '0'))
    result = lanying_grow_ai.open_service(app_id, product_id, price, website_storage_limit, website_traffic_limit)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/service/grow_ai/close_service", methods=["POST"])
def close_service():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    product_id = int(data['product_id'])
    result = lanying_grow_ai.close_service(app_id, product_id)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/service/grow_ai/get_service_usage", methods=["POST"])
def get_service_usage():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    result = lanying_grow_ai.get_service_usage(app_id)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

def agent_request(op, app_id, data):
    from lanying_intake_library import enabled
    import lanying_redis
    agent = data.get('task_kind') == 'agent_task' or 'title_action' in data or 'switch_kind' in data
    if not agent and op != 'create' and enabled(app_id):
        db = lanying_redis.get_redis_connection()
        key = lanying_grow_ai.get_task_key(app_id, str(data['task_id']))
        agent = lanying_redis.redis_hget(db, key, 'task_kind') == 'agent_task'
    if not agent:
        return None
    from lanying_intake_loops import api
    from lanying_workspace_github import SyncError
    from redis.exceptions import WatchError
    try:
        return make_response({'code': 200, 'data': api(op, app_id, data)})
    except (KeyError, TypeError, ValueError, SyncError, WatchError):
        return make_response({'code': 400, 'message': 'Task or permissions changed. Reload and try again.'})


@bp.route("/service/grow_ai/create_task", methods=["POST"])
def create_task():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    agent_response = agent_request('create', str(data['app_id']), data)
    if agent_response is not None:
        return agent_response
    app_id = str(data['app_id'])
    name = str(data['name'])
    if 'reference_document_ids' in data and not isinstance(data['reference_document_ids'], list):
        return make_response({'code': 400, 'message': 'invalid_reference_document_ids'})
    chatbot_id = str(data['chatbot_id'])
    prompt = str(data['prompt'])
    note = str(data.get('note', prompt))
    article_prompt = str(data.get('article_prompt', ''))
    article_language = str(data.get('article_language', 'auto'))
    publish_language = data.get('publish_language')
    if 'publish_language' in data and (not isinstance(publish_language, str) or publish_language not in lanying_grow_ai.ARTICLE_LANGUAGE_VALUES):
        return make_response({'code': 400, 'message': 'invalid publish_language'})
    conversation_language = data.get('conversation_language')
    if 'conversation_language' in data and (not isinstance(conversation_language, str) or conversation_language not in lanying_grow_ai.ARTICLE_LANGUAGE_VALUES):
        return make_response({'code': 400, 'message': 'invalid conversation_language'})
    keywords = str(data.get('keywords', ''))
    word_count_min = int(data.get('word_count_min', 800))
    word_count_max = int(data.get('word_count_max', 1200))
    image_count = int(data.get('image_count', 0))
    article_count = int(data.get('article_count', 1))
    article_count = max(1, article_count)
    article_count = min(100000, article_count)
    cycle_type = str(data.get('cycle_type', 'none'))
    cycle_interval = int(data.get('cycle_interval', 86400))
    cycle_interval = max(3600, cycle_interval)
    file_list = list(data.get('file_list', []))
    deploy = dict(data.get('deploy', {'type': 'none'}))
    title_reuse = str(data.get('title_reuse', 'off'))
    site_id_list = list(data.get('site_id_list', []))
    seenical = data.get('site_template') == 'seenical'
    if 'auto_deploy' in data:
        auto_deploy = 'on' if data['auto_deploy'] == 'on' else 'off'
    else:
        # Seenical chooses the default after checking the target language.
        auto_deploy = None if seenical else ('on' if site_id_list else 'off')
    if 'target_dir' in data:
        target_dir = str(data.get('target_dir')).strip()
    else:
        target_dir = deploy.get('gitbook_target_dir', '/articles').strip()
    if 'commit_type' in data:
        commit_type = str(data.get('commit_type')).strip()
    else:
        commit_type = deploy.get('gitbook_commit_type', 'branch').strip()
    target_summary_dir = str(data.get('target_summary_dir', ''))
    embedding_condition = dict(data.get('embedding_condition', {}))
    task_setting = lanying_grow_ai.TaskSetting(
        app_id = app_id,
        name = name,
        reference_document_ids = data.get('reference_document_ids'),
        loop_model = data.get('loop_model'),
        conversation_language = conversation_language,
        publish_language = publish_language,
        note = note,
        chatbot_id = chatbot_id,
        prompt = prompt,
        article_prompt = article_prompt,
        article_language = article_language,
        keywords = keywords,
        word_count_min = word_count_min,
        word_count_max = word_count_max,
        image_count = image_count,
        article_count = article_count,
        cycle_type = cycle_type,
        cycle_interval = cycle_interval,
        file_list = file_list,
        deploy = deploy,
        title_reuse = title_reuse,
        site_id_list = site_id_list,
        target_dir = target_dir,
        commit_type = commit_type,
        target_summary_dir = target_summary_dir,
        embedding_condition = embedding_condition,
        auto_deploy = auto_deploy
    )
    # Keep the historical API behavior for existing clients: creating a
    # one-shot task starts it immediately unless the caller explicitly opts
    # out. Seenical and conversational tools send false because they expose a
    # separate, confirmed run action.
    run_immediately = data.get('run_immediately', True) is True
    options = {}
    if 'task_config' in data:
        from lanying_intake_loops import writing_config_valid
        if (not seenical or data.get('schedule') != 'off' or cycle_type != 'none' or run_immediately
                or keywords or file_list or not writing_config_valid(app_id, data['task_config'])):
            return make_response({'code': 400, 'message': 'Choose knowledge notifications and save paused.'})
        options['writing_config'] = data['task_config']
    result = lanying_grow_ai.create_task(task_setting, run_immediately=run_immediately, adopt_seenical=seenical, **options)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/service/grow_ai/configure_task", methods=["POST"])
def configure_task():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    agent_response = agent_request('edit', str(data['app_id']), data)
    if agent_response is not None:
        return agent_response
    adopt_seenical = data.pop('site_template', None) == 'seenical'
    app_id = str(data['app_id'])
    task_id = str(data['task_id'])
    null_fields = sorted(
        key for key, value in data.items()
        if key not in ['app_id', 'task_id'] and value is None)
    if null_fields:
        return make_response({
            'code': 400,
            'message': 'task fields cannot be null: ' + ','.join(null_fields)
        })
    legacy_required = {
        'name', 'note', 'chatbot_id', 'prompt', 'keywords',
        'word_count_min', 'word_count_max', 'image_count', 'article_count',
        'cycle_type', 'cycle_interval', 'file_list', 'title_reuse',
        'auto_deploy', 'site_id_list', 'target_dir', 'target_summary_dir',
        'commit_type', 'embedding_condition'
    }
    guard_fields = ('expected_article_prompt', 'expected_keywords', 'expected_publication', 'expected_plan_revision')
    guards = {key: data.pop(key) for key in guard_fields if key in data}
    if ('task_config' in data or not legacy_required.issubset(data) or 'reference_document_ids' in data or 'loop_model' in data
            or guards or 'conversation_language' in data or 'publish_language' in data):
        changes = {key: value for key, value in data.items() if key not in ('app_id', 'task_id')}
        result = lanying_grow_ai.patch_task(app_id, task_id, changes, adopt_seenical=adopt_seenical, **guards)
        if result['result'] == 'error':
            return make_response({
                'code': 400,
                'message': result['message'],
                'error_code': result.get('code', ''),
                'data': result.get('data', {})
            })
        return make_response({'code': 200, 'data': result['data']})
    name = str(data['name'])
    note = str(data['note'])
    chatbot_id = str(data['chatbot_id'])
    prompt = str(data['prompt'])
    task = lanying_grow_ai.get_task(app_id, task_id)
    article_prompt = str(data.get('article_prompt', task.get('article_prompt', '') if task else ''))
    article_language = str(data.get('article_language', task.get('article_language', 'auto') if task else 'auto'))
    keywords = str(data['keywords'])
    word_count_min = int(data['word_count_min'])
    word_count_max = int(data['word_count_max'])
    image_count = int(data['image_count'])
    article_count = int(data['article_count'])
    article_count = max(1, article_count)
    article_count = min(100000, article_count)
    cycle_type = str(data['cycle_type'])
    cycle_interval = int(data['cycle_interval'])
    cycle_interval = max(3600, cycle_interval)
    file_list = list(data.get('file_list', []))
    deploy = dict(data.get('deploy', {'type': 'none'}))
    title_reuse = str(data.get('title_reuse', 'off'))
    site_id_list = list(data.get('site_id_list', []))
    if 'auto_deploy' in data:
        auto_deploy = 'on' if str(data['auto_deploy']) == 'on' else 'off'
    else:
        auto_deploy = task.get('auto_deploy', 'on' if site_id_list else 'off') if task else ('on' if site_id_list else 'off')
    if 'target_dir' in data:
        target_dir = str(data.get('target_dir')).strip()
    else:
        target_dir = deploy.get('gitbook_target_dir', '/articles').strip()
    if 'commit_type' in data:
        commit_type = str(data.get('commit_type')).strip()
    else:
        commit_type = deploy.get('gitbook_commit_type', 'branch').strip()
    target_summary_dir = str(data.get('target_summary_dir', ''))
    embedding_condition = dict(data.get('embedding_condition', {}))
    task_setting = lanying_grow_ai.TaskSetting(
        app_id = app_id,
        name = name,
        note = note,
        chatbot_id = chatbot_id,
        prompt = prompt,
        article_prompt = article_prompt,
        article_language = article_language,
        publish_language = (task or {}).get('publish_language'),
        keywords = keywords,
        word_count_min = word_count_min,
        word_count_max = word_count_max,
        image_count = image_count,
        article_count = article_count,
        cycle_type = cycle_type,
        cycle_interval = cycle_interval,
        file_list = file_list,
        deploy = deploy,
        title_reuse = title_reuse,
        site_id_list = site_id_list,
        target_dir = target_dir,
        commit_type = commit_type,
        target_summary_dir = target_summary_dir,
        embedding_condition = embedding_condition,
        auto_deploy = auto_deploy
    )
    result = lanying_grow_ai.configure_task(task_id, task_setting, adopt_seenical=adopt_seenical)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/service/grow_ai/run_task", methods=["POST"])
def run_task():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    agent_response = agent_request('run', str(data['app_id']), data)
    if agent_response is not None:
        return agent_response
    app_id = str(data['app_id'])
    task_id = str(data['task_id'])
    result = lanying_grow_ai.run_task(
        app_id, task_id, adopt_seenical=data.get('site_template') == 'seenical',
        expected_run_revision=data.get('expected_run_revision'),
        expected_reference_document_ids=data.get('expected_reference_document_ids'))
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/service/grow_ai/set_task_schedule", methods=["POST"])
def set_task_schedule():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    agent_response = agent_request('schedule', str(data['app_id']), data)
    if agent_response is not None:
        return agent_response
    app_id = str(data['app_id'])
    task_id = str(data['task_id'])
    schedule = str(data['schedule'])
    revision = data.get('expected_revision')
    if 'expected_revision' in data and (schedule != 'on' or type(revision) is not int or revision < 0):
        return make_response({'code': 400, 'message': 'Invalid resume revision.'})
    result = lanying_grow_ai.set_task_schedule(
        app_id, task_id, schedule, adopt_seenical=data.get('site_template') == 'seenical',
        expected_revision=revision)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/service/grow_ai/delete_task", methods=["POST"])
def delete_task():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    task_id = str(data['task_id'])
    result = lanying_grow_ai.delete_task(app_id, task_id)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/service/grow_ai/get_task_list", methods=["POST"])
def get_task_list():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    result = lanying_grow_ai.get_task_list(app_id)
    from lanying_intake_library import enabled
    if enabled(app_id) and result['result'] == 'ok':
        result['data']['capabilities'] = dict(agent_task=1, task_prompt=1, session_notifications=1, title_action=1,
                                              knowledge_files=1, im_collection=1, wechat_source_sync=1, product_git=1,
                                              rss_source=1, github_source=1, website_source=1,
                                              writing_event=1, writing_library_only=1)
        from lanying_intake_library import collaboration
        if collaboration(app_id):
            from lanying_intake_switch import compatible
            for row in result['data']['list']:
                row['can_switch_kind'] = compatible(row)
            result['data']['capabilities'].update(default_action=1, session_collection=1, task_checklist=1, task_delivery_mentions=1,
                                                  writing_library_only=0)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/service/grow_ai/get_task_run_list", methods=["POST"])
def get_task_run_list():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    task_id = str(data['task_id'])
    result = lanying_grow_ai.get_task_run_list(app_id, task_id)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/service/grow_ai/task_run_retry", methods=["POST"])
def task_run_retry():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    task_run_id = str(data['task_run_id'])
    result = lanying_grow_ai.task_run_retry(app_id, task_run_id)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/service/grow_ai/deploy_task_run", methods=["POST"])
def deploy_task_run():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    task_run_id = str(data['task_run_id'])
    result = lanying_grow_ai.deploy_task_run(app_id, task_run_id, adopt_seenical=data.get('site_template') == 'seenical')
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/service/grow_ai/task_run_preview", methods=["POST"])
def task_run_preview():
    if not check_access_token_valid():
        return make_response({'code':401, 'message':'bad authorization'})
    data = json.loads(request.get_data(as_text=True))
    result = lanying_grow_ai.task_run_preview(str(data['app_id']), str(data['task_run_id']),
                                           adopt_seenical=data.get('site_template') == 'seenical')
    return make_response({'code':400, 'message':result['message']}) if result['result'] == 'error' else make_response({'code':200, 'data':result['data']})

@bp.route("/service/grow_ai/preview_retry", methods=["POST"])
def preview_retry():
    if not check_access_token_valid():
        return make_response({'code':401, 'message':'bad authorization'})
    data = json.loads(request.get_data(as_text=True))
    result = lanying_grow_ai.preview_retry(str(data['app_id']), str(data['preview_id']))
    return make_response({'code':400, 'message':result['message']}) if result['result'] == 'error' else make_response({'code':200, 'data':result['data']})

@bp.route("/service/grow_ai/preview_publish", methods=["POST"])
def preview_publish():
    if not check_access_token_valid():
        return make_response({'code':401, 'message':'bad authorization'})
    data = json.loads(request.get_data(as_text=True))
    result = lanying_grow_ai.preview_publish(str(data['app_id']), str(data['preview_id']),
                                               adopt_seenical=data.get('site_template') == 'seenical')
    return make_response({'code':400, 'message':result['message']}) if result['result'] == 'error' else make_response({'code':200, 'data':result['data']})

@bp.route("/service/grow_ai/preview_discard", methods=["POST"])
def preview_discard():
    if not check_access_token_valid():
        return make_response({'code':401, 'message':'bad authorization'})
    data = json.loads(request.get_data(as_text=True))
    result = lanying_grow_ai.preview_discard(str(data['app_id']), str(data['preview_id']))
    return make_response({'code':400, 'message':result['message']}) if result['result'] == 'error' else make_response({'code':200, 'data':result['data']})

@bp.route("/service/grow_ai/delete_task_run", methods=["POST"])
def delete_task_run():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    task_run_id = str(data['task_run_id'])
    result = lanying_grow_ai.delete_task_run(app_id, task_run_id)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/service/grow_ai/get_task_run_result_list", methods=["POST"])
def get_task_run_result_list():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    task_run_id = str(data['task_run_id'])
    result = lanying_grow_ai.get_task_run_result_list(app_id, task_run_id)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/service/grow_ai/get_task_result_list", methods=["POST"])
def get_task_result_list():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    task_id = str(data['task_id'])
    limit = data.get('limit', 50)
    cursor = data.get('cursor', '')
    result = lanying_grow_ai.get_task_result_list(app_id, task_id, limit, cursor)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route('/service/grow_ai/file/download', methods=['GET', 'OPTIONS'])
def download_file():
    if request.method == 'OPTIONS':
        return add_download_cors_headers(make_response('', 204))
    file_sign = request.args.get('file_sign')
    result = lanying_grow_ai.get_download_file(file_sign)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
        return add_download_cors_headers(resp)
    else:
        file_path = result['data']['file_path']
        object_name = result['data']['object_name']
        resp = send_file(file_path, as_attachment=True, download_name=object_name)
        return add_download_cors_headers(resp)

@bp.route("/service/grow_ai/download_task_run_result", methods=["POST"])
def download_task_run_result():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    task_run_id = str(data['task_run_id'])
    result = lanying_grow_ai.download_task_run_result(app_id, task_run_id)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp


@bp.route("/service/grow_ai/site_mcp", methods=["POST"])
def site_mcp():
    if not check_access_token_valid():
        abort(401)
    import lanying_site_mcp as mcp
    data = request.get_json()
    app_id, site_id = str(data['app_id']), str(data['site_id'])
    if not site_id.isascii() or not site_id.isdigit():
        abort(400)
    try:
        site = mcp.Published(lanying_grow_ai, mcp.lanying_redis.get_redis_connection(), app_id, site_id)
        result = site.configure(data)
    except Exception as error:
        logging.warning('Site MCP unavailable for %s/%s (%s)', app_id, site_id, type(error).__name__)
        result = {'status': 'unavailable'}
    return make_response({'code': 200, 'data': result})


@bp.route("/grow_ai/mcp/<name>", methods=["POST"])
def public_site_mcp(name):
    import lanying_site_mcp as mcp
    return mcp.endpoint(lanying_grow_ai, name)


@bp.route("/grow_ai/site_build", methods=["POST"])
def site_build():
    data = request.get_json(silent=True) or {}
    if not isinstance(data, dict) or not isinstance(data.get('repository'), str):
        return make_response({'code': 400, 'message': 'Invalid build notification.'}, 400)
    try:
        lanying_grow_ai.site_build_started(data['repository'], data.get('run_id'))
    except (requests.RequestException, ValueError):
        return make_response({'code': 503, 'message': 'Build could not be verified.'}, 503)
    return make_response({'code': 200})


@bp.route("/grow_ai/release_finish", methods=["POST"])
def release_finish():
    text = request.get_data(as_text=True)
    data = json.loads(text)
    repository = str(data['repository'])
    release = str(data['release'])
    result = lanying_grow_ai.release_finish(repository, release,
                                           return_run_details=data.get('return_run_details') is True,
                                           return_deployment_id=data.get('return_deployment_id') is True)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/grow_ai/deployment_status/<deployment_id>", methods=["GET"])
def deployment_status(deployment_id):
    try:
        status = lanying_grow_ai.get_deployment_status(deployment_id)
    except (requests.RequestException, ValueError):
        resp = make_response({'code': 503, 'message': 'Deployment status is temporarily unavailable.'}, 503)
        resp.headers['Cache-Control'] = 'no-store'
        return resp
    if status is None:
        resp = make_response({'code': 404, 'message': 'Unknown or expired deployment ID.'}, 404)
    elif status == 'superseded':
        # Older polling workflows only recognize failed and succeeded as terminal.
        resp = make_response({'code': 200, 'data': {'status': 'failed', 'outcome': status,
                                                     'message': '已被更新的部署替代'}})
    else:
        resp = make_response({'code': 200, 'data': {'status': status}})
    resp.headers['Cache-Control'] = 'no-store'
    return resp


@bp.route("/grow_ai/check_deploy", methods=["GET"])
def check_deploy_refresh_targets():
    code, url = request.args.get('code'), request.args.get('refresh_url')
    if not code or not (url or request.args.get('refresh_targets') == '1'):
        return make_response({'code': 400, 'message': 'Missing deployment code or refresh target query.'}, 400)
    result = lanying_grow_ai.check_deploy_refresh_targets(code, url)
    if result['result'] == 'error':
        resp = make_response({'code': 400, 'message': result['message']}, 400)
    else:
        resp = make_response({'code': 200, 'data': result['data']})
    resp.headers['Cache-Control'] = 'no-store'
    return resp


@bp.route("/grow_ai/check_deploy", methods=["POST"])
def check_deploy():
    text = request.get_data(as_text=True)
    data = json.loads(text)
    code = request.args.get('code')
    release_size = int(data['release_size'])
    result = lanying_grow_ai.check_deploy(code, release_size)
    if result['result'] == 'retry':
        return make_response({'code': 503, 'message': result['message']}, 503)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/grow_ai/deploy_finish", methods=["POST"])
def deploy_finish():
    text = request.get_data(as_text=True)
    data = json.loads(text)
    code = request.args.get('code')
    deploy_result = str(data['status'])
    result = lanying_grow_ai.deploy_finish(code, deploy_result)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/grow_ai/check_preview_deploy", methods=["POST"])
def check_preview_deploy():
    data = json.loads(request.get_data(as_text=True))
    result = lanying_grow_ai.check_preview_deploy(request.args.get('code'), int(data['release_size']))
    return make_response({'code':400, 'message':result['message']}) if result['result'] == 'error' else make_response({'code':200, 'data':result['data']})

@bp.route("/grow_ai/preview_deploy_finish", methods=["POST"])
def preview_deploy_finish():
    data = json.loads(request.get_data(as_text=True))
    result = lanying_grow_ai.preview_deploy_finish(request.args.get('code'), str(data['status']))
    return make_response({'code':400, 'message':result['message']}) if result['result'] == 'error' else make_response({'code':200, 'data':result['data']})

@bp.route("/grow_ai/preview_clear_finish", methods=["POST"])
def preview_clear_finish():
    data = json.loads(request.get_data(as_text=True))
    result = lanying_grow_ai.preview_clear_finish(request.args.get('code'), str(data['status']))
    return make_response({'code':400, 'message':result['message']}) if result['result'] == 'error' else make_response({'code':200, 'data':result['data']})


@bp.route("/service/grow_ai/create_site", methods=["POST"])
def create_site():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    tenement_id = str(data.get('tenement_id', ''))
    name = str(data['name'])
    type = str(data.get('type', 'gitbook'))
    github_url = str(data.get('github_url', ''))
    github_token = str(data.get('github_token', ''))
    github_base_branch = str(data.get('github_base_branch', 'master'))
    github_base_dir = str(data.get('github_base_dir', '/'))
    site_template = data.get('site_template', 'growai')
    if site_template not in ('growai', 'seenical'):
        return make_response({'code': 400, 'message': 'Unsupported site template.'})
    footer_note = str(data.get(
        'footer_note',
        '' if site_template == 'seenical' else '内容由 Seenical AI Agent 基于企业知识库生成，发布前请检查关键信息与引用来源。'))
    lanying_link = maybe_add_https_prefix(str(data.get('lanying_link', '')))
    title = str(data.get('title', name))
    copyright = str(data.get('copyright', ''))
    canonical_link = maybe_add_https_prefix(str(data.get('canonical_link', '')))
    meta_keywords = str(data.get('meta_keywords', ''))
    baidu_token = str(data.get('baidu_token', ''))
    official_website_url = maybe_add_https_prefix(str(data.get('official_website_url', '')))
    google_token = str(data.get('google_token', ''))
    max_latest_num = int(data.get('max_latest_num', '10'))
    language = str(data.get('language', 'zh-hans'))
    commit_type = str(data.get('commit_type','branch')).strip()
    icp_number = str(data.get('icp_number','')).strip()
    hook_sentence_slogan = str(data.get('hook_sentence_slogan', ''))
    hook_sentence_image = str(data.get('hook_sentence_image', '')).strip()
    github_hosting = ensure_value_on_off(str(data.get('github_hosting', 'on')))
    collaborator = str(data.get('collaborator', '')).strip()
    site_setting = lanying_grow_ai.SiteSetting(
        app_id = app_id,
        tenement_id = tenement_id,
        name = name,
        type = type,
        github_url = github_url,
        github_token = github_token,
        github_base_branch = github_base_branch,
        github_base_dir = github_base_dir,
        footer_note = footer_note,
        lanying_link = lanying_link,
        title = title,
        copyright = copyright,
        canonical_link = canonical_link,
        meta_keywords = meta_keywords,
        baidu_token = baidu_token,
        official_website_url = official_website_url,
        google_token = google_token,
        max_latest_num = max_latest_num,
        language = language,
        commit_type = commit_type,
        icp_number = icp_number,
        hook_sentence_slogan = hook_sentence_slogan,
        hook_sentence_image = hook_sentence_image,
        github_hosting = github_hosting,
        collaborator = collaborator
    )
    result = lanying_grow_ai.create_site(site_setting, site_template)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/service/grow_ai/configure_site", methods=["POST"])
def configure_site():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    tenement_id = str(data.get('tenement_id', ''))
    site_id = str(data['site_id'])
    adopt = data.pop('site_template', None) == 'seenical'
    if 'kb_template_action' in data or 'kb_template_revision' in data:
        action = data.pop('kb_template_action', None)
        revision = data.pop('kb_template_revision', None) if action != 'check' else None
        if (not adopt or action not in ('check', 'upgrade', 'migrate') or set(data) - {'app_id', 'site_id', 'tenement_id'}
                or (action != 'check' and (not isinstance(revision, str) or len(revision) != 64))):
            return make_response({'code': 400, 'message': 'Check the template separately before upgrading.'})
        try:
            if action == 'migrate':
                result = lanying_grow_ai.configure_site_template(app_id, site_id, migration_revision=revision)
            else:
                result = lanying_grow_ai.configure_site_template(app_id, site_id, revision)
        except Exception as error:
            logging.warning('Site template %s failed for %s/%s (%s)', action, app_id, site_id, type(error).__name__)
            result = {'status': 'unconfirmed'}
        return make_response({'code': 200, 'data': result})
    if 'retry_collaborator_invite' in data:
        if data['retry_collaborator_invite'] is not True or set(data) - {'site_id', 'app_id', 'tenement_id', 'retry_collaborator_invite'}:
            return make_response({'code': 400, 'message': 'Retry the invitation separately from saving site settings.'})
        result = lanying_grow_ai.retry_collaborator_invite(app_id, site_id)
        if result['result'] == 'error':
            return make_response({'code': 400, 'message': result['message']})
        return make_response({'code': 200, 'data': result['data']})
    if 'retry_language_sync' in data:
        if data['retry_language_sync'] is not True or set(data) - {'site_id', 'app_id', 'tenement_id', 'retry_language_sync'}:
            return make_response({'code': 400, 'message': 'Retry sync separately from saving site settings.'})
        result = lanying_grow_ai.retry_site_language_sync(app_id, site_id, adopt_seenical=adopt)
        if result['result'] == 'error':
            return make_response({'code': 400, 'message': result['message']})
        return make_response({'code': 200, 'data': result['data']})
    if set(data) <= {'site_id', 'app_id', 'tenement_id'}:
        existing = lanying_grow_ai.get_site(app_id, site_id)
        if existing and existing.get('site_template') == 'seenical' and existing.get('github_hosting') == 'on':
            result = lanying_grow_ai.retry_site_initialization(app_id, site_id)
            if result['result'] == 'error':
                return make_response({'code': 400, 'message': result['message']})
            return make_response({'code': 200, 'data': result['data']})
    null_fields = sorted(
        key for key, value in data.items()
        if key not in ['app_id', 'site_id', 'tenement_id'] and value is None)
    if null_fields:
        return make_response({
            'code': 400,
            'message': 'site fields cannot be null: ' + ','.join(null_fields)
        })
    legacy_required = {
        'name', 'type', 'github_url', 'github_token', 'github_base_branch',
        'github_base_dir', 'footer_note', 'lanying_link', 'title', 'copyright',
        'canonical_link', 'meta_keywords', 'baidu_token', 'google_token',
        'max_latest_num', 'language', 'official_website_url', 'commit_type',
        'icp_number', 'hook_sentence_slogan', 'hook_sentence_image',
        'github_hosting', 'collaborator'
    }
    if data.get('github_hosting') == 'on':
        # Hosted forms can omit credentials that were not returned to the browser.
        legacy_required -= {'github_token', 'baidu_token'}
    if 'site_languages' in data and not legacy_required.issubset(data):
        return make_response({'code': 400, 'message': 'Full site settings are required to update languages.'})
    if not legacy_required.issubset(data):
        changes = {
            key: value for key, value in data.items()
            if key not in ['app_id', 'site_id', 'tenement_id']
        }
        result = lanying_agent_tools.patch_site(app_id, {
            'site_id': site_id,
            'changes': changes
        }, {'adopt_seenical': adopt})
        if result['result'] == 'error':
            return make_response({
                'code': 400,
                'message': result['message'],
                'error_code': result.get('code', ''),
                'data': result.get('data', {})
            })
        return make_response({'code': 200, 'data': result['data']})
    name = str(data['name'])
    type = str(data['type'])
    github_url = str(data.get('github_url', ''))
    github_token = str(data.get('github_token', ''))
    github_base_branch = str(data.get('github_base_branch', 'master'))
    github_base_dir = str(data.get('github_base_dir', '/'))
    footer_note = str(data['footer_note'])
    lanying_link = maybe_add_https_prefix(str(data['lanying_link']))
    title = str(data.get('title', ''))
    copyright = str(data.get('copyright', ''))
    canonical_link = maybe_add_https_prefix(str(data.get('canonical_link', '')))
    meta_keywords = str(data.get('meta_keywords', ''))
    baidu_token = str(data['baidu_token']) if 'baidu_token' in data else None
    official_website_url = maybe_add_https_prefix(str(data.get('official_website_url', '')))
    google_token = str(data.get('google_token', ''))
    max_latest_num = int(data.get('max_latest_num', '10'))
    language = str(data.get('language', 'zh-hans'))
    commit_type = str(data.get('commit_type','branch')).strip()
    icp_number = str(data.get('icp_number','')).strip()
    hook_sentence_slogan = str(data.get('hook_sentence_slogan', ''))
    hook_sentence_image = str(data.get('hook_sentence_image', '')).strip()
    github_hosting = ensure_value_on_off(str(data.get('github_hosting', 'off')))
    collaborator = str(data.get('collaborator', '')).strip()
    site_setting = lanying_grow_ai.SiteSetting(
        app_id = app_id,
        tenement_id = tenement_id,
        name = name,
        type = type,
        github_url = github_url,
        github_token = github_token,
        github_base_branch = github_base_branch,
        github_base_dir = github_base_dir,
        footer_note = footer_note,
        lanying_link = lanying_link,
        title = title,
        copyright = copyright,
        canonical_link = canonical_link,
        meta_keywords = meta_keywords,
        baidu_token = baidu_token,
        official_website_url = official_website_url,
        google_token = google_token,
        max_latest_num = max_latest_num,
        language = language,
        commit_type = commit_type,
        icp_number = icp_number,
        hook_sentence_slogan = hook_sentence_slogan,
        hook_sentence_image = hook_sentence_image,
        github_hosting = github_hosting,
        collaborator = collaborator
    )
    result = lanying_grow_ai.configure_site(site_id, site_setting, data.get('site_languages'), adopt_seenical=adopt)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/service/grow_ai/get_site_list", methods=["POST"])
def get_site_list():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    result = lanying_grow_ai.get_site_list(app_id)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

@bp.route("/service/grow_ai/create_custom_domain", methods=["POST"])
def create_custom_domain():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    site_id = str(data['site_id'])
    tenement_id = str(data['tenement_id'])
    max_domain_num = int(data['max_domain_num'])
    if data.get('sync_cdn_quota') is True:
        result = lanying_grow_ai.retry_bound_domain_quota(app_id, site_id, str(data['domain_id']), max_domain_num)
    else:
        domain_name = str(data['domain_name']).strip()
        scope = str(data.get('scope', 'global'))
        check_verify_owner = str(data.get('check_verify_owner', 'off'))
        result = lanying_grow_ai.create_custum_domain(app_id, site_id, domain_name, scope, tenement_id, check_verify_owner, max_domain_num, data.get("domain_id"))
    pending = result.get('data', {})
    if not data.get('include_pending') and pending.get('state') == 'verify_domain_owner' and not pending.get('records'):
        return make_response({'code': 400, 'message': pending.get('notice') or 'domain_verification_query_retry'})
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result.get("data",{})})
    return resp

@bp.route("/service/grow_ai/get_site_custom_domain_info", methods=["POST"])
def get_site_custom_domain_info():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    site_id = str(data['site_id'])
    result = lanying_grow_ai.get_site_custom_domain_info(app_id, site_id, data.get("domain_id"))
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result.get("data",{})})
    return resp

@bp.route("/service/grow_ai/get_site_custom_domain_info_list", methods=["POST"])
def get_site_custom_domain_info_list():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    result = lanying_grow_ai.get_site_custom_domain_info_list(app_id, data.get("max_domain_num"), data.get("tenement_id"))
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result.get("data",{})})
    return resp

@bp.route("/service/grow_ai/check_domain_cname", methods=["POST"])
def check_domain_cname():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    site_id = str(data['site_id'])
    tenement_id = str(data['tenement_id'])
    result = lanying_grow_ai.check_domain_cname(app_id, site_id, tenement_id, data.get("domain_id"))
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result.get("data",{})})
    return resp

@bp.route("/service/grow_ai/remove_custom_domain", methods=["POST"])
def remove_custom_domain():
    if not check_access_token_valid():
        return make_response({'code': 401, 'message': 'bad authorization'})
    data = json.loads(request.get_data(as_text=True))
    if not data or not all(data.get(key) for key in ('app_id', 'site_id', 'domain_id')):
        return make_response({'code': 400, 'message': 'domain_parameters_invalid'})
    result = lanying_grow_ai.remove_custom_domain(str(data['app_id']), str(data['site_id']), str(data['domain_id']))
    if result['result'] != 'ok':
        return make_response({'code': 400, 'message': result['message']})
    return make_response({'code': 200, 'data': result['data']})


@bp.route("/service/grow_ai/set_primary_custom_domain", methods=["POST"])
def set_primary_custom_domain():
    if not check_access_token_valid():
        return make_response({'code': 401, 'message': 'bad authorization'})
    data = json.loads(request.get_data(as_text=True))
    if not data or not all(data.get(key) for key in ('app_id', 'site_id', 'domain_id')):
        return make_response({'code': 400, 'message': 'domain_parameters_invalid'})
    result = lanying_grow_ai.set_primary_custom_domain(str(data['app_id']), str(data['site_id']), str(data['domain_id']))
    if result['result'] != 'ok':
        return make_response({'code': 400, 'message': result['message']})
    return make_response({'code': 200, 'data': result['data']})


@bp.route("/service/grow_ai/domain_num_limit_changed", methods=["POST"])
def domain_num_limit_changed():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    max_domain_num = int(data['max_domain_num'])
    tenement_id = str(data['tenement_id'])
    result = lanying_grow_ai.domain_num_limit_changed(app_id, max_domain_num, tenement_id)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result.get("data",{})})
    return resp

@bp.route("/service/grow_ai/site_statistics", methods=["POST"])
def site_statistics():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    site_id = str(data['site_id'])
    default_end_date = datetime_date.today()
    default_start_date = default_end_date - datetime_timedelta(14)
    start_date = str(data.get('start_date', default_start_date))
    end_date = str(data.get('end_date', default_end_date))
    targets = list(data['targets'])
    result = lanying_grow_ai.get_site_statistics(app_id, site_id, start_date, end_date, targets)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result.get("data",{})})
    return resp

@bp.route("/service/grow_ai/site_index_info_list", methods=["POST"])
def site_index_info_list():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    result = lanying_grow_ai.get_site_index_info_list()
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result.get("data",{})})
    return resp

@bp.route("/service/grow_ai/upload_image", methods=["POST"])
def upload_image():
    if not check_access_token_valid():
        resp = make_response({'code':401, 'message':'bad authorization'})
        return resp
    text = request.get_data(as_text=True)
    data = json.loads(text)
    app_id = str(data['app_id'])
    site_id = str(data['site_id'])
    file_name = str(data['file_name'])
    result = lanying_grow_ai.upload_image(app_id, site_id, file_name)
    if result['result'] == 'error':
        resp = make_response({'code':400, 'message':result['message']})
    else:
        resp = make_response({'code':200, 'data':result["data"]})
    return resp

def check_access_token_valid():
    headerToken = request.headers.get('access-token', "")
    accessToken = os.getenv('LANYING_CONNECTOR_ACCESS_TOKEN')
    if accessToken and accessToken == headerToken:
        return True
    else:
        return False

def maybe_add_https_prefix(url):
    url = url.strip(' ')
    if url == '':
        return url
    if url.startswith('http'):
        return url
    return f'https://{url}'

def ensure_value_on_off(value):
    if value == 'on':
        return 'on'
    else:
        return 'off'
