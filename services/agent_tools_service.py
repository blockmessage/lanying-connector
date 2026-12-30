import json
import os

from flask import Blueprint, make_response, request

import lanying_agent_tools


service = 'agent_tools'
bp = Blueprint(service, __name__)


def _authorized():
    configured = os.getenv('LANYING_CONNECTOR_ACCESS_TOKEN')
    return bool(configured and configured == request.headers.get('access-token', ''))


def _body():
    try:
        value = json.loads(request.get_data(as_text=True) or '{}')
        return value if isinstance(value, dict) else {}
    except Exception:
        return {}


def _actor(data):
    # These fields are overwritten by Butler after it validates the Console
    # access token.  Connector's endpoint is protected by the shared service
    # token and is not exposed as an end-user authentication boundary.
    return {
        'subject_id': str(data.get('actor_subject_id', '')),
        'tenement_id': str(data.get('actor_tenement_id', '')),
        'role': str(data.get('actor_role', '')),
        'im_user_id': str(data.get('im_user_id', '')),
        'client_instance_id': str(data.get('client_instance_id', '')),
    }


def _response(result):
    if result.get('result') == 'ok':
        return make_response({'code': 200, 'data': result.get('data', {})})
    status = 404 if result.get('message') in [
        'tool request not found', 'Skill revision not found',
        'public Skill not found'] else 400
    return make_response({
        'code': status,
        'message': result.get('message', 'request failed'),
        'error_code': result.get('code', '')
    })


@bp.route('/service/agent_tools/public_catalog/notify', methods=['POST'])
def notify_public_catalog():
    if len(request.get_data(cache=True)) > lanying_agent_tools.MAX_NOTIFY_BYTES:
        return make_response({'code': 413, 'message': 'notification is too large'}, 413)
    try:
        body = json.loads(request.get_data(as_text=True) or '{}')
        if not isinstance(body, dict):
            raise ValueError('body must be an object')
    except (TypeError, ValueError, json.JSONDecodeError):
        return make_response({'code': 400, 'message': 'invalid notification'}, 400)
    try:
        result = lanying_agent_tools.enqueue_public_catalog_sync(
            request.remote_addr or '')
    except Exception:
        return make_response({'code': 503, 'message': 'failed to queue catalog sync'}, 503)
    if result.get('code') == 'rate_limited':
        return make_response({'code': 429, 'message': result.get('message')}, 429)
    return make_response({'code': 202, 'data': result.get('data', {})}, 202)


@bp.route('/service/agent_tools/public_catalog', methods=['POST'])
def list_public_catalog():
    denied = _require_auth()
    if denied:
        return denied
    catalog = lanying_agent_tools.get_public_catalog()
    if not catalog:
        return make_response({'code': 503, 'message': 'public Skill catalog is unavailable'}, 503)
    return make_response({'code': 200, 'data': lanying_agent_tools.public_catalog_view(catalog)})


@bp.route('/service/agent_tools/public_catalog/detail', methods=['POST'])
def get_public_skill_detail():
    denied = _require_auth()
    if denied:
        return denied
    return _response(lanying_agent_tools.public_skill_detail(
        str(_body().get('skill_id', ''))))


@bp.route('/service/agent_tools/public_catalog/refresh', methods=['POST'])
def refresh_public_catalog():
    denied = _require_auth()
    if denied:
        return denied
    return _response(lanying_agent_tools.sync_public_catalog())


@bp.route('/service/agent_tools/im_binding/sync', methods=['POST'])
def sync_im_binding():
    denied = _require_auth()
    if denied:
        return denied
    data = _body()
    return _response(lanying_agent_tools.sync_im_binding_projection(
        str(data.get('app_id', '')), data))


@bp.route('/service/agent_tools/loop_conversation_binding', methods=['POST'])
def bind_loop_conversation():
    denied = _require_auth()
    if denied:
        return denied
    data = _body()
    return _response(lanying_agent_tools.bind_loop_conversation(
        str(data.get('app_id', '')), _actor(data), data))


@bp.route('/service/agent_tools/seenical/conversations', methods=['POST'])
def list_seenical_conversations():
    denied = _require_auth()
    if denied:
        return denied
    data = _body()
    return _response(lanying_agent_tools.list_seenical_conversations(
        str(data.get('app_id', '')), _actor(data)))


@bp.route('/service/agent_tools/seenical/conversations/register', methods=['POST'])
def register_seenical_conversation():
    denied = _require_auth()
    if denied:
        return denied
    data = _body()
    return _response(lanying_agent_tools.register_seenical_conversation(
        str(data.get('app_id', '')), _actor(data), data))


@bp.route('/service/agent_tools/seenical/conversations/delete', methods=['POST'])
def delete_seenical_conversation():
    denied = _require_auth()
    if denied:
        return denied
    import lanying_seenical_deletion
    data = _body()
    return _response(lanying_seenical_deletion.request(
        str(data.get('app_id', '')), _actor(data), data))


@bp.route('/service/agent_tools/seenical/conversations/unregister', methods=['POST'])
def unregister_seenical_conversation():
    denied = _require_auth()
    if denied:
        return denied
    data = _body()
    return _response(lanying_agent_tools.unregister_seenical_conversation(
        str(data.get('app_id', '')), _actor(data), data))


@bp.route('/service/agent_tools/seenical/conversations/history', defaults={'operation': 'read'}, methods=['POST'])
@bp.route('/service/agent_tools/seenical/conversations/history/inherit', defaults={'operation': 'inherit'}, methods=['POST'])
def seenical_inherited_history(operation):
    denied = _require_auth()
    if denied:
        return denied
    import lanying_seenical_history
    if len(request.get_data(cache=True)) > lanying_seenical_history.MAX_BYTES + 65536:
        return _response({'result': 'error', 'message': 'Inherited history exceeds the supported size'})
    data = _body()
    return _response(lanying_seenical_history.handle(
        str(data.get('app_id', '')), _actor(data), data, save=operation == 'inherit'))


@bp.route('/service/agent_tools/seenical/conversations/configurations', defaults={'save': False}, methods=['POST'])
@bp.route('/service/agent_tools/seenical/conversations/configuration', defaults={'save': True}, methods=['POST'])
def seenical_conversation_configuration(save):
    denied = _require_auth()
    if denied:
        return denied
    import lanying_seenical_configuration
    if len(request.get_data(cache=True)) > 512 * 1024:
        return _response({'result': 'error', 'message': 'Conversation configuration is too large'})
    data = _body()
    payload = {key: value for key, value in data.items()
               if key not in ('app_id', 'actor_subject_id', 'actor_tenement_id', 'actor_role', 'im_user_id', 'client_instance_id')}
    return _response(lanying_seenical_configuration.handle(
        str(data.get('app_id', '')), _actor(data), payload, save=save))


@bp.route('/service/agent_tools/seenical/conversations/writing_preferences', methods=['POST'])
def extract_seenical_writing_preferences():
    denied = _require_auth()
    if denied:
        return denied
    import lanying_seenical_writing_preferences as preferences
    if len(request.get_data(cache=True)) > preferences.MAX_BODY_BYTES:
        return _response({'result': 'error', 'message': 'Writing preference input is too large'})
    data = _body()
    return _response(preferences.handle(str(data.get('app_id', '')), _actor(data), data))


def _require_auth():
    if _authorized():
        return None
    return make_response({'code': 401, 'message': 'bad authorization'})


@bp.route('/service/agent_tools/seenical/conversations/materials', defaults={'operation': 'list'}, methods=['POST'])
@bp.route('/service/agent_tools/seenical/conversations/materials/<operation>', methods=['POST'])
def seenical_materials(operation):
    denied = _require_auth()
    if denied:
        return denied
    import lanying_seenical_materials as materials
    data = _body()
    try:
        result = materials.material_api(str(data.get('app_id', '')), _actor(data), operation, data)
        return _response({'result': 'ok', 'data': result})
    except materials.MaterialError as exc:
        return _response({'result': 'error', 'message': str(exc)})


@bp.route('/service/agent_tools/writing_materials/<operation>', methods=['POST'])
def writing_materials(operation):
    denied = _require_auth()
    if denied:
        return denied
    import lanying_writing_materials
    import lanying_seenical_materials as materials
    data = _body()
    handler = {'identity': lanying_writing_materials.identity,
               'manifest': lanying_writing_materials.manifest,
               'download': lanying_writing_materials.download}.get(operation)
    if handler is None:
        return _response({'result': 'error', 'message': 'material_operation_invalid'})
    try:
        return _response({'result': 'ok', 'data': handler(
            str(data.get('app_id', '')), _actor(data), data)})
    except materials.MaterialError as exc:
        return _response({'result': 'error', 'message': str(exc)})


@bp.route('/service/agent_tools/capabilities', methods=['POST'])
def capabilities():
    denied = _require_auth()
    if denied:
        return denied
    data = _body()
    return _response(lanying_agent_tools.register_capabilities(
        str(data.get('app_id', '')), _actor(data), data))


@bp.route('/service/agent_tools/workspace/<operation>', methods=['POST'])
def writing_workspace(operation):
    denied = _require_auth()
    if denied:
        return denied
    import lanying_workspace_sync as workspace
    from lanying_seenical_materials import MaterialError
    data = _body()
    try:
        if operation == 'candidates':
            result = workspace.scheduled_candidates(data.get('after', ''))
        elif operation == 'notify':
            result = workspace.notify(data.get('workspace_id', ''))
        else:
            actor = _actor(data)
            result = workspace.operation(str(data.get('app_id', '')), actor, operation, data)
        return _response({'result': 'ok', 'data': result})
    except (workspace.SyncError, MaterialError) as exc:
        return _response({'result': 'error', 'message': str(exc)})


@bp.route('/service/agent_tools/configure', methods=['POST'])
def configure():
    denied = _require_auth()
    if denied:
        return denied
    data = _body()
    return _response(lanying_agent_tools.configure_feature(
        str(data.get('app_id', '')), data.get('enabled', False),
        str(data.get('chatbot_id', '*'))))


@bp.route('/service/agent_tools/request', methods=['POST'])
def get_tool_request():
    denied = _require_auth()
    if denied:
        return denied
    data = _body()
    return _response(lanying_agent_tools.get_request_for_actor(
        str(data.get('app_id', '')), str(data.get('request_id', '')), _actor(data)))


def _resume_async(result):
    if not result.get('resume'):
        return
    request_info = result.get('request')
    if not request_info:
        return

    request_id = str(request_info.get('request_id', ''))
    app_id = str(request_info.get('app_id', ''))
    lanying_agent_tools.record_resume_status(app_id, request_id, 'queued')
    try:
        from lanying_tasks import resume_agent_tool_request_task
        resume_agent_tool_request_task.apply_async(args=[app_id, request_id])
    except Exception as error:
        lanying_agent_tools.record_resume_status(
            app_id, request_id, 'failed', str(error))


@bp.route('/service/agent_tools/decision', methods=['POST'])
def decide_tool_request():
    denied = _require_auth()
    if denied:
        return denied
    data = _body()
    result = lanying_agent_tools.decide_request(
        str(data.get('app_id', '')), str(data.get('request_id', '')),
        _actor(data), str(data.get('decision', 'reject')),
        data.get('authorization_revision'), expected_plan=data.get('expected_plan'))
    if result.get('result') == 'ok':
        _resume_async(result)
        return make_response({'code': 200, 'data': result.get('data', {})})
    return _response(result)


@bp.route('/service/agent_tools/target', methods=['POST'])
def retarget_tool_request():
    denied = _require_auth()
    if denied:
        return denied
    data = _body()
    return _response(lanying_agent_tools.retarget_request(
        str(data.get('app_id', '')), str(data.get('request_id', '')),
        _actor(data), str(data.get('target_id', ''))))


@bp.route('/service/agent_tools/result', methods=['POST'])
def submit_tool_result():
    denied = _require_auth()
    if denied:
        return denied
    data = _body()
    result = lanying_agent_tools.submit_local_result(
        str(data.get('app_id', '')), str(data.get('request_id', '')),
        _actor(data), data.get('result', {}))
    if result.get('result') == 'ok':
        _resume_async(result)
        return make_response({'code': 200, 'data': result.get('data', {})})
    return _response(result)
