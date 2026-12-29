"""Explicit, paused-only transitions. No new plan, binding, scheduler or run."""
import json
import time

import lanying_grow_ai as grow
import lanying_intake_library as library
import lanying_intake_loops as loops
import lanying_redis
import lanying_seenical_deletion as deletion

# Writing-only fields (including titles, deployment and cursors) stay in place.
# Only the fields shared by both editors need a second value.
SHARED = ('name', 'prompt', 'cycle_type', 'cycle_interval', 'loop_model', 'task_config')
MODES = ('writing', 'agent_task')


def compatible(plan):
    legacy = 'seenical_task' in (plan.get('deploy') or {})
    manual = (not legacy and plan.get('task_kind') != 'agent_task' and plan.get('cycle_type') == 'none'
              and not grow.writing_event(plan))
    return ((plan.get('schedule') == 'off' or manual) and plan.get('status') != 'archived'
            and not plan.get('checklist_run_id') and not plan.get('openclaw_id')
            and (legacy or plan.get('schedule_template') == 'seenical')
            and (plan.get('task_kind') or 'writing') in MODES)


def legacy_settings(plan, session):
    marker = plan['deploy']['seenical_task']
    if (plan.get('task_kind') or plan['deploy'].get('type') != 'none'
            or marker['version'] != 1 or str(marker['seenical_session_id']) != session
            or plan['cycle_type'] != 'none' or plan['auto_deploy'] != 'off'
            or any(plan.get(k) for k in ('schedule_id', 'keywords', 'article_prompt', 'file_list',
                                         'site_id_list', 'reference_document_ids'))
            or 'checklist' in marker['task_config']):
        raise ValueError('invalid_legacy_task')
    config = marker['task_config']
    return dict(name=plan['name'], prompt=plan['prompt'], task_config=config,
                cycle_type='cycle' if config['trigger']['kind'] == 'interval' else 'none',
                cycle_interval=plan['cycle_interval'], loop_model=marker.get('loop_model', {}))


def switch(app, tid, data):
    if (not library.collaboration(app) or data.get('site_template') != 'seenical'
            or set(data) - {'app_id', 'task_id', 'site_template', 'switch_kind', 'expected_revision',
                            'seenical_session_id', 'group_id', 'prompt', 'migrate_legacy'}
            or type(data.get('expected_revision')) is not int or data['switch_kind'] not in MODES):
        raise ValueError('invalid_switch')
    db = lanying_redis.get_redis_connection()
    key = grow.get_task_key(app, tid)
    history = grow.get_task_run_list_key(app, tid)
    with deletion.operation_lock(app, 'task', tid) as acquired, db.pipeline() as pipe:
        if not acquired or tid in deletion.deleting_task_ids(app):
            raise ValueError('task_busy')
        pipe.watch(key, history)
        plan = grow.get_task(app, tid)
        if not plan or not compatible(plan) or plan['revision'] != data['expected_revision']:
            raise ValueError('reload_task')
        room = loops.bound(app, plan)
        sid = room['seenical_session_id']
        if data['seenical_session_id'] != sid or str(room['conversation_id']) != data['group_id']:
            raise ValueError('binding_changed')
        target = data['switch_kind']
        current = plan.get('task_kind') or 'writing'
        legacy = 'seenical_task' in plan['deploy']
        if current == target or legacy != (data.get('migrate_legacy') is True):
            raise ValueError('wrong_kind')
        # Watch run state as well as the list. A manual retry may start while checking.
        runs = [grow.get_task_run_key(app, rid) for rid in grow.get_task_run_id_list(app, tid)]
        if runs:
            pipe.watch(*runs)
            with db.pipeline(transaction=False) as reads:
                for run in runs:
                    reads.hmget(run, 'status', 'deploy_status')
                for state, publication in reads.execute():
                    if (state in (b'wait', b'running', b'retry', b'continue')
                            or publication in (b'pending', b'running', b'retry')):
                        raise ValueError('task_busy')
        saved = plan.get('inactive_config')
        if legacy:
            settings = legacy_settings(plan, sid)
        elif saved:
            settings = json.loads(saved)
        else:
            settings = dict(name=plan['name'], prompt=data['prompt'], cycle_type='none',
                            cycle_interval=86400, loop_model={}, task_config={})
            if target == 'agent_task':
                settings['task_config'] = dict(trigger=dict(kind='manual'), input=dict(kind='none'),
                                               delivery=dict(mode='notify', session_id=sid), allowed_actions=[])
        prompt = settings['prompt']
        restoring_writing = target == 'writing' and bool(saved)
        if not isinstance(prompt, str) or len(prompt) > 20000 or (not restoring_writing and not prompt.strip()):
            raise ValueError('invalid_prompt')
        if target == 'agent_task':
            loops.validate(settings['task_config'], app)
            loops.destination(app, dict(plan, **settings, task_kind=target))
        if (not grow.valid_loop_model(app, settings['loop_model'], saved=settings['loop_model'])
                or grow.validate_task_chatbot(app, grow._task_setting_from_info(app, plan),
                                              loop_model=settings['loop_model'])['result'] != 'ok'):
            raise ValueError('invalid_loop_model')
        fields = dict(settings, task_kind=target, kind_revision=plan['revision'] + 1,
                      schedule='off', schedule_template='seenical', update_time=int(time.time()),
                      task_config=json.dumps(settings['task_config']), loop_model=json.dumps(settings['loop_model']))
        if target == 'agent_task':
            fields['task_prompt'] = settings['prompt']
        if legacy:
            fields['deploy'] = json.dumps({'type': 'none'})
        else:
            previous = {k: plan.get(k, {} if k in ('loop_model', 'task_config') else '') for k in SHARED}
            fields['inactive_config'] = json.dumps(previous)
        pipe.multi()
        pipe.hset(key, mapping=fields)
        pipe.hincrby(key, 'revision', 1)
        pipe.execute()
    return dict(task_id=tid, task_kind=target, schedule='off', revision=plan['revision'] + 1)
