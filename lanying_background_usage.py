"""Best-effort operational alerts. Never settle quota or change a task from here."""
import json
import logging
import math
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from functools import wraps

import lanying_redis
import lanying_slack
from lanying_async import executor

PREFIX = 'seenical:monitor:'
CHANNELS = ('wechat', 'rss', 'github', 'website', 'session', 'library', 'message', 'materials')
HEARTBEAT = PREFIX + 'intake:last'
# Celery's prefork parent must not start threads in the pool used by children.
heartbeat_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix='intake-heartbeat')


def best_effort(fn):
    @wraps(fn)
    def guarded(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except Exception as exc:
            logging.warning('Background monitor unavailable operation=%s error=%s', fn.__name__, type(exc).__name__)
    return guarded


def label(value):
    # Do not put custom model names, message bodies, URLs or Slack markup in alerts.
    return str(value) if re.fullmatch(r'[a-zA-Z0-9_.-]{1,96}', str(value)) else '-'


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


def notify(db, scope, text, level=0, *, pool=None, ttl=600):
    channel = 'LANYING_CONNECTOR_SLACK_GRAFANA_NOTIFY_URL'
    if not os.getenv(channel):
        channel = 'LANYING_CONNECTOR_SLACK_NOTIFY_URL'
    key = f'{PREFIX}sent:{scope}:{level}'
    if not os.getenv(channel) or not db.set(key, 1, nx=True, ex=60):
        return

    @best_effort
    def delivered():
        db.set(key, 1, ex=ttl)

    lanying_slack.submit_alert(text, channel, delivered, pool)


@best_effort
def region_alert(app, reason):
    # Redis deduplication must not hold up CDN recovery or the workspace lock.
    executor.submit(_notify_region, app, reason)


@best_effort
def _notify_region(app, reason):
    detail = {
        'domain_mainland_restricted': '区域或认证限制，未恢复大陆 CDN',
        'domain_region_unavailable': '区域查询失败，未恢复大陆 CDN',
        'workspace_region_unavailable': 'raw 通知配置重试后仍无法查询区域，请检查工作流',
    }[reason]
    app = label(app)
    notify(lanying_redis.get_redis_connection(), f'region:{reason}:{app}',
           f'【Seenical】{detail} | appId={app}')


@best_effort
def github_quota(source, headers, limited, scope):
    def number(name):
        value = headers.get(name)
        return value if isinstance(value, str) and re.fullmatch(r'[0-9]{1,12}', value) else '-'

    remaining = number('X-RateLimit-Remaining')
    urgent = limited or remaining == '0'
    state = '已限流' if limited else '额度已耗尽' if urgent else '额度不足'
    text = (f'GitHub API {state} source={source} credential={scope.partition(":")[0]} '
            f'remaining={remaining}/{number("X-RateLimit-Limit")} '
            f'reset_epoch={number("X-RateLimit-Reset")} retry_after_seconds={number("Retry-After")}')
    notify(lanying_redis.get_redis_connection(), f'github:{source}:{scope}', text, int(urgent))


def windows(scopes, amount, tokens, context, *, daily_app=None):
    """Current minute and previous nine. Buckets expire even for one-off tasks."""
    db = lanying_redis.get_redis_connection()
    now = time.time()
    minute = int(now // 60)
    fields = [('value', amount)]
    if tokens is not None:
        fields.append(('tokens', tokens))
    with db.pipeline(transaction=False) as pipe:
        for scope, _, _ in scopes:
            key = PREFIX + scope
            for field, value in fields:
                keys = [f'{key}:{field}:{minute-i}' for i in range(10)]
                pipe.incrbyfloat(keys[0], value)
                pipe.expire(keys[0], 660)
                pipe.mget(keys)
        if daily_app:
            day = datetime.fromtimestamp(now, timezone(timedelta(hours=8))).date()
            daily = f'daily:{daily_app}:{day}'
            pipe.incrbyfloat(PREFIX + daily, amount)
            pipe.expire(PREFIX + daily, 2 * 86400)
        replies = pipe.execute()
    # Only sum the MGET replies, skipping the increment and TTL acknowledgements.
    totals = iter(sum(float(v or 0) for v in values) for values in replies[2::3])
    for scope, name, threshold in scopes:
        total = round(next(totals), 6)
        used = int(next(totals)) if tokens is not None else None
        if total <= threshold:
            continue
        detail = f'{total:.4f} 点，{used} Token' if used is not None else f'{int(total)} 次'
        notify(db, scope, f'【Seenical】{name} 近 10 分钟 {detail}，阈值 {threshold}。'
                          f'本次触发 {context}', int(math.log2(total / threshold)))
    if daily_app:
        total = round(replies[-2], 6)
        if total > 200:
            notify(db, daily, f'【Seenical】APP {daily_app} 北京时间 {day} 后台累计 {total} 点，'
                              f'超过 200 点。本次触发 {context}', ttl=2 * 86400)


@best_effort
def event_paused(app, task):
    notify(lanying_redis.get_redis_connection(), f'paused:{app}:{task}',
           f'【Seenical】APP {label(app)} LOOP {label(task)} 10 分钟内已触发 20 次，'
           '已暂停事件触发。请检查来源后手动恢复。')


@best_effort
def usage(entry):
    info = entry['extra_metadata']['background']
    app = label(entry['app_id'])
    task = label(info.get('task_id', ''))
    scopes = [('all', '全平台后台用量', 200), (f'app:{app}', f'APP {app} 后台用量', 50)]
    if task != '-':
        scopes.append((f'loop:{app}:{task}', f'APP {app} LOOP {task} 用量', 20))
    if entry['model_type'] == 'embedding':
        scopes.append((f'index:{app}', f'APP {app} 后台向量用量', 30))
    model = label(entry['model']) if entry['api_key_type'] == 'share' else '自有密钥'
    context = (f"APP {app}，LOOP {task}，运行 {label(info.get('run_id', ''))}，"
               f"{label(info['kind'])}/{label(info.get('trigger', ''))}/{label(info.get('source', ''))}，"
               f"模型 {model}")
    windows(scopes, entry['quota'], entry['total_tokens'], context, daily_app=app)


@best_effort
def triggered(app, task, run_id):
    app = label(app)
    windows([(f'runs:{app}', f'APP {app} 自动触发', 50)], 1, None,
            f'LOOP {label(task)}，运行 {label(run_id)}')


@best_effort
def outcome(app, kind, identifier, success):
    db = lanying_redis.get_redis_connection()
    scope = f'failed:{app}:{kind}:{identifier}'
    key = PREFIX + scope
    if success:
        db.delete(key)
        return
    with db.pipeline() as pipe:
        pipe.incr(key)
        pipe.expire(key, 7 * 86400)
        count = pipe.execute()[0]
    if count >= 3:
        notify(db, scope, f'【Seenical】APP {label(app)} {kind} {label(identifier)} 连续失败 {count} 次')


@best_effort
def heartbeat():
    lanying_redis.get_redis_connection().set(HEARTBEAT, int(time.time()))


@best_effort
def check_heartbeat():
    db = lanying_redis.get_redis_connection()
    now = int(time.time())
    last = db.get(HEARTBEAT)
    if last is None:
        db.set(HEARTBEAT, now, nx=True)  # Allow five minutes for first deployment.
    elif now - int(last) > 300:
        notify(db, 'intake', f'【Seenical】资料巡检已 {now - int(last)} 秒未完成，请检查 Beat 和慢队列', pool=heartbeat_pool)
