"""Best-effort operational alerts. Never settle quota or change a task from here."""
import json
import logging
import re
from functools import wraps

import lanying_redis

PREFIX = 'seenical:monitor:'
CHANNELS = ('wechat', 'rss', 'github', 'website', 'session', 'library', 'message', 'materials')


def best_effort(fn):
    @wraps(fn)
    def guarded(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except Exception as exc:
            logging.warning('Background monitor unavailable operation=%s error=%s', fn.__name__, type(exc).__name__)
    return guarded


def channel(doc):
    try:
        name = json.loads(doc.get('source_summary') or '{}').get('channel')
        if name in CHANNELS:
            return name
    except (ValueError, TypeError, AttributeError):
        pass
    return 'website' if doc.get('type') == 'site' else 'library'


@best_effort
def attach_run(config, run, snapshot):
    # Called only after verifying the sender, recipient and server-side snapshot.
    agent = run.get('task_kind') == 'agent_task'
    trigger = run.get('trigger_kind') or snapshot.get('usage_trigger', 'unknown')
    source = snapshot.get('usage_source', '')
    if not agent and snapshot.get('writing_change'):
        change = snapshot['writing_change']
        trigger = 'notification'
        source = change.get('origin') or change.get('usage_source', 'library')
    info = dict(kind='agent' if agent else 'writing', task_id=str(run['task_id']),
                run_id=str(run['task_run_id']), trigger=trigger)
    if source in CHANNELS:
        info['source'] = source
    if 'checklist_end' in run:
        info['kind'] = 'checklist'
    config['_background_usage'] = info


@best_effort
def attach_image(config, msg, chatbot, run_id):
    import lanying_seenical_materials as materials
    attach_run(config, *materials.verified_run_inputs(msg, chatbot, run_id))


@best_effort
def trace(config, app, trace_id, *, save=False):
    # Tool calls can re-enter on another node. The trace header alone is not attribution.
    if not re.fullmatch(r'[a-f0-9-]{36}-[0-9]+', str(trace_id)):
        return
    key = PREFIX + f'trace:{app}:{trace_id}'
    if save:
        if config.get('_background_usage'):
            lanying_redis.get_redis_connection().setex(key, 3600, json.dumps(config['_background_usage']))
    else:
        raw = lanying_redis.get_redis_connection().get(key)
        if raw:
            config['_background_usage'] = json.loads(raw)
