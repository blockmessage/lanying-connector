from lanying_async import executor
import requests
import os
import logging
import lanying_redis
from datetime import datetime


def _send_message(text, retry_times, webhook_env, pool=None, on_success=None):
    url = os.getenv(webhook_env)
    if not url:
        return
    try:
        response = requests.post(url, headers={"Content-Type": "application/json"},
                                 json={'text': text}, timeout=10)
    except Exception as error:
        reason = type(error).__name__
        retryable = isinstance(error, requests.RequestException)
    else:
        if response.status_code == 200:
            if on_success:
                on_success()
            return
        reason = f'HTTP {response.status_code}'
        # Do not immediately retry 429 or block the shared executor waiting for it.
        retryable = 500 <= response.status_code < 600

    if retryable and retry_times > 0:
        logging.info('Slack send retry | channel=%s reason=%s retries_left=%s', webhook_env, reason, retry_times)
        (pool or executor).submit(_send_message, text, retry_times - 1, webhook_env, pool, on_success)
    else:
        logging.warning('Slack send failed | channel=%s reason=%s', webhook_env, reason)


def submit_alert(text, webhook_env, on_success, pool=None):
    (pool or executor).submit(_send_message, text, 3, webhook_env, pool, on_success)


def send_message(text, retry_times):
    _send_message(text, retry_times, 'LANYING_CONNECTOR_SLACK_NOTIFY_URL')


def async_send_message(text):
    executor.submit(send_message, text, 3)


def send_grafana_message(text, retry_times):
    _send_message(text, retry_times, 'LANYING_CONNECTOR_SLACK_GRAFANA_NOTIFY_URL')


def async_send_grafana_message(text):
    executor.submit(send_grafana_message, text, 3)

def async_send_grafana_message_with_filter(text, filter_name):
    executor.submit(send_grafana_message_with_filter, text, filter_name)

def async_send_message_with_filter(text, filter_name):
    executor.submit(send_message_with_filter, text, filter_name)

def send_message_with_filter(text, filter_name):
    date_str = datetime.now().strftime('%Y%m%d')
    redis = lanying_redis.get_redis_connection()
    key = f"lanying_connector:slack_notify:{date_str}:{filter_name}"
    count = redis.incr(key)
    text = f"{text} [count: {count}]"
    if count == 1:
        redis.expire(key, 86400 * 3)
    if count < 20:
        async_send_message(text)
    elif count < 1000:
        if count % 10 == 0:
            async_send_message(text)
    else:
        if count % 100 == 0:
            async_send_message(text)

def send_grafana_message_with_filter(text, filter_name):
    date_str = datetime.now().strftime('%Y%m%d')
    redis = lanying_redis.get_redis_connection()
    key = f"lanying_connector:slack_notify:{date_str}:{filter_name}"
    count = redis.incr(key)
    text = f"{text} [count: {count}]"
    if count == 1:
        redis.expire(key, 86400 * 3)
    if count < 20:
        async_send_grafana_message(text)
    elif count < 1000:
        if count % 10 == 0:
            async_send_grafana_message(text)
    else:
        if count % 100 == 0:
            async_send_grafana_message(text)
