import random
import time
import os
import sys

_SERVICES_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'services')
if _SERVICES_DIR not in sys.path:
    sys.path.append(_SERVICES_DIR)

from flask import Flask
import lanying_config
import time
import lanying_redis
import lanying_background_usage as monitor
import lanying_github_hosting as hosting
from celery import Celery
from celery.signals import worker_process_init, heartbeat_sent
import logging
import lanying_file_storage
import lanying_embedding
import uuid
import zipfile
import lanying_url_loader
import io
import json
import lanying_ai_plugin
import lanying_grow_ai
import lanying_schedule
import lanying_utils
import lanying_agent_tools
import lanying_slack
from celery.schedules import crontab
from redis.exceptions import ConnectionError as RedisConnectionError, TimeoutError as RedisTimeoutError, WatchError

download_dir = os.getenv("EMBEDDING_DOWNLOAD_DIR", "/data/download")
embedding_doc_dir = os.getenv("EMBEDDING_DOC_DIR", "embedding-doc")
os.makedirs(download_dir, exist_ok=True)

normal_queue = Celery('normal_queue',
             backend=lanying_redis.get_task_redis_server(),
             broker=lanying_redis.get_task_redis_server())
slow_queue = Celery('slow_queue',
             backend=lanying_redis.get_slow_task_redis_server(),
             broker=lanying_redis.get_slow_task_redis_server())
slow_queue.conf.timezone = 'Asia/Shanghai'
slow_queue.conf.beat_schedule = {
    'seenical_intake_tick': {'task': 'lanying_tasks.seenical_intake_tick', 'schedule': 60.0},
    'verify_notified_site_deployments': {
        'task': 'lanying_tasks.verify_notified_site_deployments',
        'schedule': 10.0
    },
    'seenical_conversation_cleanup_sweep': {
        'task': 'lanying_tasks.seenical_conversation_cleanup_sweep',
        'schedule': crontab(minute='*')
    },
    'gift_quota_settlement_retry': {
        'task': 'lanying_tasks.gift_quota_settlement_retry',
        'schedule': crontab(minute='*')
    },
    'lanying_schedule_task': {
        'task': 'lanying_tasks.lanying_schedule_task',
        'schedule': crontab(minute='*/10')
    },
    'lanying_custom_domain_schedule_task': {
        'task': 'lanying_tasks.lanying_custom_domain_schedule_task',
        'schedule': crontab(hour=11, minute=0)
    },
    'lanying_daily_task': {
        'task': 'lanying_tasks.lanying_daily_task',
        'schedule': crontab(hour=2, minute=0)
    },
    'grow_ai_preview_reconcile_task': {
        'task': 'lanying_tasks.grow_ai_preview_reconcile_task',
        'schedule': crontab(minute='*/10')
    }
}


@heartbeat_sent.connect
def watch_intake(sender=None, **kwargs):
    # Independent of Beat and the slow queue. Only throttle this worker's probe locally.
    now = time.monotonic()
    if now >= getattr(sender, '_intake_probe_at', 0):
        sender._intake_probe_at = now + 60
        monitor.heartbeat_pool.submit(monitor.check_heartbeat)


@worker_process_init.connect
def initialize_worker_process(**_kwargs):
    """Load App configuration and its etcd watch in each Celery child.

    Initializing after fork avoids sharing the etcd gRPC client between worker
    processes and makes background task configuration independent of Flask app
    imports.
    """
    lanying_config.init()
    redis = lanying_redis.get_redis_connection()
    redis.ping()
    logging.info(
        'Celery worker runtime initialized | config_mode=%s | prefix=%s | '
        'app_config_count=%s | connector_mysql=%s | pgvector=%s | '
        'openai_proxy=%s | azure_proxy=%s | aws_proxy=%s | claude_proxy=%s',
        lanying_config.mode, lanying_config.prefix or '',
        len(lanying_config.configs),
        bool(os.getenv('LANYING_AGENT_TOOLS_MYSQL_HOST')),
        bool(os.getenv('LANYING_CONNECTOR_SQL_POOL_HOST')),
        bool(os.getenv('LANYING_CONNECTOR_OPENAI_PROXY_API_BASE')),
        bool(os.getenv('LANYING_CONNECTOR_AZURE_PROXY_DOMAIN')),
        bool(os.getenv('LANYING_CONNECTOR_AWS_PROXY_API_BASE')),
        bool(os.getenv('LANYING_CONNECTOR_CLAUDE_PROXY_API_BASE')))


@slow_queue.task
def gift_quota_settlement_retry():
    import lanying_gift_quota
    if lanying_gift_quota.enabled():
        try:
            def notify_recovered(app_id):
                from services import openai_service
                import requests
                data = openai_service.get_message_limit_state(app_id)
                if data.get('message_count_quota', 0) > 100 or lanying_gift_quota.purchases_enabled():
                    endpoint = os.getenv('LANYING_BUTLER_ENDPOINT', 'https://butler.lanyingim.com')
                    requests.post(endpoint + '/app/lanying_connector_event', headers={'app_id': app_id},
                                  json={'app_id': app_id, 'event': 'message_count_quota_reached', 'data': data}, timeout=10)
            lanying_gift_quota.retry_pending(lanying_redis.get_redis_connection(), on_applied=notify_recovered)
        except Exception:
            logging.warning('gift quota settlement remains pending')
# normal_queue.conf.update(
#     task_acks_late=True,
# )


def _notify_public_skill_sync_failure(self, exc, task_id, args, kwargs, einfo):
    # Celery calls on_failure only on terminal failure. Keep raw errors out of Slack.
    try:
        error = str(exc)
        if error in ('failed to load active public Skill catalog', 'failed to save public Skill catalog',
                     'Agent Tools MySQL disabled'):
            reason = 'MySQL 目录读写失败'
        elif error.startswith(('repository revision is unavailable', 'repository tree is unavailable',
                               'repository file unavailable:', 'failed to read public Skill repository')):
            reason = 'GitHub 仓库读取失败，请检查访问权限和限流'
        elif error == 'public Skill repository is not configured':
            reason = '未配置公共 Skill 仓库'
        elif error.startswith(('writing template missing', 'invalid writing template',
                               'untrusted writing template', 'incomplete or unsupported writing template')):
            reason = '写作模板缺失或校验失败'
        else:
            reason = '请按任务 ID 查看 Worker 日志'
        lanying_slack.async_send_grafana_message(
            f'【Seenical】公共 Skill 同步失败，已重试 {self.request.retries} 次。'
            f'{reason}。'
            f'任务 {self.name}，ID {task_id}，异常类型 {type(exc).__name__}')
    except Exception:
        logging.warning('Could not queue public Skill sync alert | task_id=%s', task_id)


@normal_queue.task(bind=True, max_retries=3, default_retry_delay=30,
                   on_failure=_notify_public_skill_sync_failure)
def public_skill_catalog_sync_task(self, lock_value):
    result = lanying_agent_tools.run_public_catalog_sync(
        lock_value, release_lock=False)
    if result.get('result') != 'ok':
        logging.warning('public Skill catalog sync failed: %s',
                        str(result.get('message', 'unknown error'))[:300])
        if self.request.retries >= self.max_retries:
            lanying_agent_tools._release_catalog_lock(lock_value)
            raise RuntimeError(result.get('message', 'catalog sync failed'))
        raise self.retry(exc=RuntimeError(result.get('message', 'catalog sync failed')))
    lanying_agent_tools._release_catalog_lock(lock_value)
    if result.get('dirty'):
        redis = lanying_redis.get_redis_connection()
        next_lock = uuid.uuid4().hex
        if redis.set(lanying_agent_tools.PUBLIC_CATALOG_SYNC_LOCK_KEY,
                     next_lock, ex=600, nx=True):
            public_skill_catalog_sync_task.apply_async(
                args=[next_lock], countdown=5)
    return result


@normal_queue.task(on_failure=_notify_public_skill_sync_failure)
def public_skill_catalog_recovery_task():
    redis = lanying_redis.get_redis_connection()
    if not redis.get(lanying_agent_tools.PUBLIC_CATALOG_DIRTY_KEY):
        return {'result': 'ok', 'data': {'status': 'clean'}}
    next_lock = uuid.uuid4().hex
    if not redis.set(lanying_agent_tools.PUBLIC_CATALOG_SYNC_LOCK_KEY,
                     next_lock, ex=600, nx=True):
        return {'result': 'ok', 'data': {'status': 'running'}}
    try:
        public_skill_catalog_sync_task.apply_async(args=[next_lock])
    except Exception:
        lanying_agent_tools._release_catalog_lock(next_lock)
        raise
    return {'result': 'ok', 'data': {'status': 'requeued'}}


@slow_queue.task(bind=True, acks_late=True, reject_on_worker_lost=True, max_retries=3)
def seenical_materials_task(self, app_id):
    import lanying_seenical_materials
    try:
        lanying_seenical_materials.process_pending(app_id, str(self.request.id))
    except Exception as exc:
        lanying_seenical_materials.mark_worker_interrupted(app_id, str(self.request.id))
        raise self.retry(exc=exc, countdown=15)


@slow_queue.task
def seenical_agent_run(app, run_id, *_legacy_input):
    import lanying_intake_loops
    lanying_intake_loops.execute(app, run_id)


@slow_queue.task
def seenical_intake_tick():
    import lanying_intake_library
    lanying_intake_library.tick()
    monitor.heartbeat()


@slow_queue.task
def seenical_feed_check(app, uid, source_id):
    import lanying_intake_feeds
    lanying_intake_feeds.check(app, uid, source_id)


@slow_queue.task
def provision_product_raw(app_id):
    import lanying_product_raw
    lanying_product_raw.provision(app_id)


@slow_queue.task(acks_late=True, reject_on_worker_lost=True)
def seenical_workspace_sync_task(app_id, actor, authorized_at, workspace_id):
    import lanying_workspace_sync
    lanying_workspace_sync.run(app_id, actor, authorized_at, workspace_id)


@normal_queue.task(acks_late=True)
def resume_agent_tool_request_task(app_id, request_id):
    redis = lanying_redis.get_redis_connection()
    request_info = lanying_agent_tools._load(
        redis.get(lanying_agent_tools.request_key(request_id)), None)
    result = lanying_agent_tools._load(
        redis.get(lanying_agent_tools.result_key(request_id)), None)
    if request_info is None or str(request_info.get('app_id', '')) != str(app_id):
        return {'result': 'error', 'message': 'tool request not found'}
    if result is None:
        lanying_agent_tools.record_resume_status(
            app_id, request_id, 'failed', 'tool result not found')
        return {'result': 'error', 'message': 'tool result not found'}
    from services import openai_service
    openai_service.resume_client_tool_request(
        request_info, lanying_agent_tools.tool_result_for_model(result, request_info))
    return {'result': 'ok'}

@normal_queue.task
def add_embedding_file(trace_id, app_id, embedding_name, url, headers, origin_filename, openai_secret_key, type='file', limit=-1, opts = {}):
    task_id = opts.get('submission_task_id')
    embedding_uuid = opts.get('submission_embedding_uuid')
    # Only documents whose indexing has not been dispatched are marked failed
    # if preparation stops. Already queued documents continue normally.
    pending_docs = []
    try:
        if task_id:
            if not lanying_embedding.get_task(embedding_uuid, task_id):
                return  # The queued submission was cancelled through the existing task API.
            lanying_embedding.update_task_field(embedding_uuid, task_id, 'status', 'processing')
        return prepare_embedding_file(trace_id, app_id, embedding_name, url, headers,
                                      origin_filename, openai_secret_key, type, limit, opts, pending_docs)
    except Exception:
        if task_id:
            for doc_id in pending_docs:
                lanying_embedding.update_doc_field(embedding_uuid, doc_id, 'reason', 'preparation_failed')
                lanying_embedding.update_doc_field(embedding_uuid, doc_id, 'status', 'error')
            task = lanying_embedding.get_task(embedding_uuid, task_id)
            if task:
                if task.get('status') == 'adding' and str(task.get('result_in_documents')) == '1':
                    # Every result is already in the file list. Previously queued
                    # files continue; undispatched files are terminal failures.
                    lanying_embedding.increase_task_field(embedding_uuid, task_id, 'processing_fail_num', len(pending_docs))
                    maybe_task_finish(embedding_uuid, task_id)
                else:
                    lanying_embedding.update_task_field(embedding_uuid, task_id, 'reason', 'preparation_failed')
                    lanying_embedding.update_task_field(embedding_uuid, task_id, 'status', 'error')
        raise


def reset_document_index(app_id, embedding_uuid, doc_id, doc_info, embedding_uuid_info):
    redis = lanying_redis.get_redis_stack_connection()
    lanying_embedding.update_doc_field(embedding_uuid, doc_id, "block_id_seq", 0)
    for field in ('embedding_count', 'embedding_size', 'text_size', 'token_cnt', 'char_cnt'):
        delta = -int(doc_info.get(field, '0'))
        lanying_embedding.increase_embedding_uuid_field(redis, embedding_uuid, field, delta)
        lanying_embedding.increase_embedding_doc_field(redis, embedding_uuid, doc_id, field, delta)
    embedding_name = embedding_uuid_info["embedding_name"]
    embedding_index = lanying_embedding.get_embedding_index(app_id, embedding_name)
    if embedding_index:
        logging.info(f"start clean old doc data | app_id={app_id}, doc_id:{doc_id}")
        db_type = embedding_uuid_info.get('db_type', 'redis')
        db_table_name = embedding_uuid_info.get('db_table_name', '')
        delete_doc_data(app_id, embedding_name, doc_id, embedding_index, 0, db_type, db_table_name)
        logging.info(f"finish clean old doc data | app_id={app_id}, doc_id:{doc_id}")


def replace_document(trace_id, app, uid, replacement, path, filename, ext, task_id):
    import lanying_intake_library as intake
    doc = replacement['doc']
    if (ext not in lanying_embedding.allow_exts() or not intake.can_replace(app, uid, doc, replacement['revision'])):
        raise ValueError('file_changed')
    obj = f'{embedding_doc_dir}/{app}/{uid}/{doc}-{uuid.uuid4().hex}{ext}'
    if (lanying_file_storage.upload(obj, path)['result'] != 'ok'
            or lanying_file_storage.stat_object(obj).get('content_length') != os.path.getsize(path)):
        raise ValueError('replacement_upload_failed')
    old = lanying_embedding.get_doc(uid, doc)
    if task_id is not None and not lanying_embedding.get_task(uid, task_id):
        return
    changed = intake.ready(app, uid, doc, filename, path, replacement=dict(replacement, object_name=obj))
    if changed:
        try:
            info = lanying_embedding.get_embedding_uuid_info(uid)
            reset_document_index(app, uid, doc, old, info)
            if info.get('vector_enabled') == '0':
                lanying_embedding.update_doc_field(uid, doc, 'status', 'finish')
            else:
                lanying_embedding.process_embedding_file(trace_id, app, uid, path, filename, doc, ext)
        except Exception:
            # The original is already committed. Re-indexing can be retried without a new version.
            lanying_embedding.update_doc_field(uid, doc, 'status', 'error')
            lanying_embedding.update_doc_field(uid, doc, 'reason', 'indexing_failed')
            logging.warning('Replacement indexing failed app=%s doc=%s', app, doc)
    if task_id is not None:
        lanying_embedding.update_task_field(uid, task_id, 'status', 'add_finish')


def prepare_embedding_file(trace_id, app_id, embedding_name, url, headers, origin_filename,
                           openai_secret_key, type, limit, opts, pending_docs):
    storage_limit = lanying_embedding.get_app_config_int(app_id, "lanying_connector.storage_limit")
    storage_payg = lanying_embedding.get_app_config_int(app_id, "lanying_connector.storage_payg")
    logging.info(f"limit info:storage_limit:{storage_limit}, storage_payg:{storage_payg}")
    lanying_embedding.update_trace_field(trace_id, "status", "start")
    lanying_embedding.clear_trace_doc_id(trace_id)
    ext = lanying_embedding.parse_file_ext(origin_filename)
    embedding_info = lanying_embedding.get_embedding_name_info(app_id, embedding_name)
    if opts.get('submission_task_id') and (not embedding_info or
            embedding_info['embedding_uuid'] != opts.get('submission_embedding_uuid')):
        raise ValueError('embedding changed before upload processing')
    if embedding_info is None:
        logging.info(f"embedding_name not exist: trace_id={trace_id}, app_id={app_id}, embedding_name={embedding_name}")
        lanying_embedding.update_trace_field(trace_id, "status", "error")
        lanying_embedding.update_trace_field(trace_id, "message", "embedding_name not exist")
        return
    embedding_uuid = embedding_info["embedding_uuid"]
    tasks = []
    task_id = opts.get('submission_task_id')
    registered_docs = []

    def cancelled():
        if not task_id or lanying_embedding.get_task(embedding_uuid, task_id):
            return False
        # Raw files may already have been stored, but no indexing or quota
        # allocation should start after cancellation. Do not recreate the receipt.
        for doc_id in pending_docs:
            lanying_embedding.update_doc_field(embedding_uuid, doc_id, 'reason', 'submission_cancelled')
            lanying_embedding.update_doc_field(embedding_uuid, doc_id, 'status', 'error')
        return True

    def create_doc(filename, object_name, doc_id, file_size, doc_ext):
        lanying_embedding.create_doc_info(app_id, embedding_uuid, filename, object_name,
                                          doc_id, file_size, doc_ext, type, url, vendor, opts)
        registered_docs.append(doc_id)
        pending_docs.append(doc_id)
        if task_id:
            lanying_embedding.update_doc_field(embedding_uuid, doc_id, 'task_id', task_id)

    embedding_uuid_info = lanying_embedding.get_embedding_uuid_info(embedding_uuid)
    vendor = embedding_uuid_info.get('vendor', 'openai')
    lanying_embedding.update_embedding_uuid_info(embedding_uuid, "openai_secret_key", openai_secret_key)
    if type not in  ['site', 'task']:
        temp_filename = os.path.join(f"{download_dir}/{app_id}-{embedding_uuid}-{uuid.uuid4()}{ext}")
        download_result = lanying_file_storage.download_url(url, {} if type == 'url' else headers, temp_filename)
        if cancelled():
            return
        if opts.get('replacement'):
            if download_result['result'] != 'ok':
                raise ValueError('replacement_download_failed')
            return replace_document(trace_id, app_id, embedding_uuid,
                                    dict(opts['replacement'], tags=opts.get('tags')),
                                    temp_filename, origin_filename, ext, task_id)
        if download_result["result"] == "error":
            lanying_embedding.update_trace_field(trace_id, "status", "error")
            lanying_embedding.update_trace_field(trace_id, "message", "download embedding file error")
            doc_id = lanying_embedding.generate_doc_id(embedding_uuid)
            create_doc(url if type == 'url' else origin_filename, '', doc_id, 0, ext)
            lanying_embedding.add_doc_to_embedding(embedding_uuid, doc_id)
            lanying_embedding.update_doc_field(embedding_uuid, doc_id, "status", "error")
            lanying_embedding.update_doc_field(embedding_uuid, doc_id, "reason", "download_failed")
            logging.error(f"fail to download embedding: trace_id={trace_id}, app_id={app_id}, embedding_name={embedding_name}, embedding_uuid={embedding_uuid}, url={url}, message:{download_result['message']}")
            lanying_embedding.trace_finish(trace_id, app_id, "error", "download failed", doc_id, embedding_name)
            if task_id:
                lanying_embedding.update_task_field(embedding_uuid, task_id, 'result_in_documents', '1')
                lanying_embedding.update_task_field(embedding_uuid, task_id, 'reason', 'download_failed')
                lanying_embedding.update_task_field(embedding_uuid, task_id, 'status', 'error')
            return
        if ext in [".zip"]:
            with zipfile.ZipFile(temp_filename, 'r') as zip_ref:
                sub_filenames = zip_ref.namelist()
                logging.info(f"add_embedding_file | got zip filenames: app_id={app_id}, embedding_name={embedding_name}, embedding_uuid={embedding_uuid}, sub_filenames:{sub_filenames}")
                for sub_filename in sub_filenames:
                    if cancelled():
                        return
                    sub_ext = lanying_embedding.parse_file_ext(sub_filename)
                    try:
                        right_filename = sub_filename.encode('cp437').decode('utf-8')
                    except Exception as e:
                        try:
                            right_filename = sub_filename.encode('cp437').decode('gbk')
                        except Exception as ee:
                            right_filename = sub_filename
                    if "__MACOSX" in sub_filename:
                        pass
                    elif "DS_Store" in sub_filename:
                        pass
                    elif sub_ext in lanying_embedding.allow_exts():
                        logging.info(f"add_embedding_file | start process sub file: sub_filename:{sub_filename}, right_filename:{right_filename}")
                        sub_file_info = zip_ref.getinfo(sub_filename)
                        sub_file_size = sub_file_info.file_size
                        doc_id = lanying_embedding.generate_doc_id(embedding_uuid)
                        object_name = os.path.join(f"{embedding_doc_dir}/{app_id}/{embedding_uuid}/{doc_id}{sub_ext}")
                        create_doc(right_filename, object_name, doc_id, sub_file_size, sub_ext)
                        lanying_embedding.add_trace_doc_id(trace_id, doc_id)
                        with zip_ref.open(sub_filename) as sub_file_ref:
                            upload_result = lanying_file_storage.put_object(object_name, sub_file_ref, sub_file_size)
                            if upload_result["result"] == "error":
                                lanying_embedding.update_trace_field(trace_id, "status", "error")
                                lanying_embedding.update_trace_field(trace_id, "message", "upload embedding sub file error")
                                task_error(f"fail to upload sub file : app_id={app_id}, embedding_name={embedding_name}, embedding_uuid={embedding_uuid},object_name:{object_name}")
                            tasks.append((object_name, right_filename, doc_id))
                    else:
                        sub_file_info = zip_ref.getinfo(sub_filename)
                        if sub_file_info.is_dir():
                            pass
                        else:
                            sub_file_size = sub_file_info.file_size
                            logging.info(f"add_embedding_file | skip process sub file: sub_filename:{sub_filename}, right_filename:{right_filename}")
                            doc_id = lanying_embedding.generate_doc_id(embedding_uuid)
                            create_doc(right_filename, '', doc_id, sub_file_size, sub_ext)
                            lanying_embedding.add_doc_to_embedding(embedding_uuid, doc_id)
                            lanying_embedding.update_doc_field(embedding_uuid, doc_id, "status", "error")
                            lanying_embedding.update_doc_field(embedding_uuid, doc_id, "reason", "bad_ext")
                            pending_docs.remove(doc_id)
        elif ext in lanying_embedding.allow_exts():
            file_stat = os.stat(temp_filename)
            file_size = file_stat.st_size
            doc_id = lanying_embedding.generate_doc_id(embedding_uuid)
            object_name = os.path.join(f"{embedding_doc_dir}/{app_id}/{embedding_uuid}/{doc_id}{ext}")
            create_doc(url if type == 'url' else origin_filename, object_name, doc_id, file_size, ext)
            lanying_embedding.add_trace_doc_id(trace_id, doc_id)
            if 'metadata' in opts:
                lanying_embedding.set_doc_metadata(app_id, embedding_name, doc_id, opts['metadata'])
            upload_result = lanying_file_storage.upload(object_name, temp_filename)
            if upload_result["result"] == "error":
                lanying_embedding.update_trace_field(trace_id, "status", "error")
                lanying_embedding.update_trace_field(trace_id, "message", "upload embedding file error")
                lanying_embedding.trace_finish(trace_id, app_id, "error", "upload embedding file error", doc_id, embedding_name)
                task_error(f"fail to upload embedding: app_id={app_id}, embedding_name={embedding_name}, embedding_uuid={embedding_uuid}, url={url}, message:{upload_result['message']}")
            tasks.append((object_name, origin_filename, doc_id))
        else:
            doc_id = lanying_embedding.generate_doc_id(embedding_uuid)
            create_doc(origin_filename, '', doc_id, os.stat(temp_filename).st_size, ext)
            lanying_embedding.add_doc_to_embedding(embedding_uuid, doc_id)
            lanying_embedding.update_doc_field(embedding_uuid, doc_id, 'reason', 'bad_ext')
            lanying_embedding.update_doc_field(embedding_uuid, doc_id, 'status', 'error')
            pending_docs.remove(doc_id)
    if cancelled():
        return
    if task_id:
        lanying_embedding.update_task_field(embedding_uuid, task_id, 'processing_total_num', len(registered_docs))
        lanying_embedding.update_task_field(embedding_uuid, task_id, 'processing_fail_num', len(registered_docs) - len(tasks))
        if not registered_docs:
            lanying_embedding.update_task_field(embedding_uuid, task_id, 'reason', 'empty_archive')
            lanying_embedding.update_task_field(embedding_uuid, task_id, 'status', 'error')
            return
    # Publish all prepared files before dispatch. An enqueue failure can then be
    # shown on each affected file without retaining a duplicate upload row.
    for _, _, now_doc_id in tasks:
        if cancelled():
            return
        lanying_embedding.add_doc_to_embedding(embedding_uuid, now_doc_id)
    if task_id:
        lanying_embedding.update_task_field(embedding_uuid, task_id, 'result_in_documents', '1')
        lanying_embedding.update_task_field(embedding_uuid, task_id, 'status', 'adding')
    for now_object_name, now_origin_filename, now_doc_id in tasks:
        if cancelled():
            return
        process_embedding_file.apply_async(args = [trace_id, app_id, embedding_uuid, now_object_name, now_origin_filename, now_doc_id, False],
                                          kwargs={'submission_task_id': task_id} if task_id else {})
        pending_docs.remove(now_doc_id)
    if task_id:
        maybe_task_finish(embedding_uuid, task_id)

@slow_queue.task
def load_site(trace_id, app_id, embedding_uuid, ext, type, site_task_id, url, doc_cnt, limit):
    tasks = []
    ttl = 50
    is_finish = True
    embedding_uuid_info = lanying_embedding.get_embedding_uuid_info(embedding_uuid)
    if embedding_uuid_info:
        vendor = embedding_uuid_info.get('vendor', 'openai')
        for doc in lanying_url_loader.do_task(site_task_id, url):
            is_finish = False
            if doc:
                try:
                    source = doc.metadata['source']
                    page_bytes = doc.metadata['page_bytes']
                    logging.info(f"load_site found url: app_id={app_id}, embedding_uuid={embedding_uuid},url:{source}, len:{len(page_bytes)}")
                    doc_id = lanying_embedding.generate_doc_id(embedding_uuid)
                    object_name = os.path.join(f"{embedding_doc_dir}/{app_id}/{embedding_uuid}/{doc_id}{ext}")
                    lanying_embedding.create_doc_info(app_id, embedding_uuid, source, object_name, doc_id, len(page_bytes), ext, type, url, vendor,{})
                    lanying_embedding.add_trace_doc_id(trace_id, doc_id)
                    upload_result = lanying_file_storage.put_object(object_name, io.BytesIO(page_bytes), len(page_bytes))
                    if upload_result["result"] == "error":
                        lanying_embedding.update_trace_field(trace_id, "status", "error")
                        lanying_embedding.update_trace_field(trace_id, "message", "upload embedding sub file error")
                        task_error(f"fail to upload sub file : app_id={app_id}, embedding_uuid={embedding_uuid},object_name:{object_name},source:{source}")
                    tasks.append((object_name, source, doc_id))
                    lanying_embedding.add_doc_to_embedding(embedding_uuid, doc_id)
                    process_embedding_file.apply_async(args = [trace_id, app_id, embedding_uuid, object_name, source, doc_id, False])
                except Exception as e:
                    logging.exception(e)
                doc_cnt += 1
            ttl -= 1
            if limit > 0 and doc_cnt > limit:
                is_finish = True
                break
            if ttl < 0:
                break
        if not is_finish:
            load_site.apply_async(args = [trace_id, app_id, embedding_uuid, ext, type, site_task_id, url, doc_cnt, limit])
        else:
            lanying_url_loader.clean_task(site_task_id)

def queue_next_site_batch(job, args, embedding_uuid, task_id, batch_id, failure_reason):
    # A pre-deployment job can still run on either worker version during rollout.
    if batch_id is None:
        job.apply_async(args=args)
        return
    next_batch_id = str(uuid.uuid4())
    if not lanying_embedding.update_site_batch(embedding_uuid, task_id, batch_id, {
            'site_batch_id': next_batch_id, 'site_batch_owner': ''}):
        return
    try:
        job.apply_async(args=args, task_id=next_batch_id)
    except Exception:
        failed = lanying_embedding.update_site_batch(embedding_uuid, task_id, next_batch_id, {
            'status': 'error', 'reason': failure_reason}, only_unclaimed=True)
        if failed:
            raise


@slow_queue.task(bind=True, max_retries=3)
def continue_site_task(self, trace_id, app_id, embedding_uuid, task_id):
    ext = '.html'
    type = 'site'
    batch_id = self.request.id
    owner = str(uuid.uuid4())
    try:
        embedding_uuid_info = lanying_embedding.get_embedding_uuid_info(embedding_uuid)
        task_info = lanying_embedding.get_task(embedding_uuid, task_id) if embedding_uuid_info else None
        if not task_info or task_info.get('status') != 'adding':
            return
        if task_info.get('site_batch_id'):
            admitted = lanying_embedding.take_site_batch(embedding_uuid, task_id, batch_id, owner, ('adding',))
        else:
            batch_id = None
            admitted = True
    except (RedisConnectionError, RedisTimeoutError, WatchError) as error:
        if self.request.retries < self.max_retries:
            raise self.retry(exc=error, countdown=5)
        fields = {'status': 'finish', 'processing_total_num': 0} if batch_id == trace_id else {
            'status': 'error', 'reason': 'site_queue_failed'}
        lanying_embedding.update_site_batch(embedding_uuid, task_id, batch_id, fields, only_unclaimed=True)
        raise
    if admitted:
        vendor = embedding_uuid_info.get('vendor', 'openai')
        if task_info:
            task_url = task_info['url']
            urls = []
            ttl = 20
            is_finish = True
            generate_lanying_links = task_info.get('generate_lanying_links', 'False') == 'True'
            tags = {key: value for key, value in task_info['tags'].items() if key != '_seenical_onboarding_crawl'}
            opts = {
                'generate_lanying_links': generate_lanying_links,
                'tags': tags
            }
            for url,_ in lanying_embedding.get_task_details_iterator(embedding_uuid, task_id):
                if ttl <= 0:
                    is_finish = False
                    break
                ttl -= 1
                urls.append(url)
                logging.info(f"continue_site_task | processing url:{url}, trace_id:{trace_id}, app_id:{app_id}, embedding_uuid:{embedding_uuid}, task_id:{task_id}")
                temp_filename = os.path.join(f"{download_dir}/{app_id}-{embedding_uuid}-{uuid.uuid4()}{ext}")
                download_result = lanying_file_storage.download_url(url, {}, temp_filename)
                if download_result["result"] == "error":
                    lanying_embedding.update_trace_field(trace_id, "status", "error")
                    lanying_embedding.update_trace_field(trace_id, "message", "download embedding file error")
                    doc_id = lanying_embedding.generate_doc_id(embedding_uuid)
                    lanying_embedding.create_doc_info(app_id, embedding_uuid, url, '', doc_id, 0, ext, type, task_url, vendor, opts)
                    lanying_embedding.update_doc_field(embedding_uuid,doc_id, "task_id", task_id)
                    lanying_embedding.add_doc_to_embedding(embedding_uuid, doc_id)
                    lanying_embedding.update_doc_field(embedding_uuid, doc_id, "status", "error")
                    lanying_embedding.update_doc_field(embedding_uuid, doc_id, "reason", "download_failed")
                    lanying_embedding.increase_task_field(embedding_uuid, task_id, "processing_fail_num", 1)
                    logging.error(f"fail to download embedding: trace_id={trace_id}, app_id={app_id}, embedding_uuid={embedding_uuid}, url={url}, task_id:{task_id}, message:{download_result['message']}")
                    continue
                file_stat = os.stat(temp_filename)
                file_size = file_stat.st_size
                doc_id = lanying_embedding.generate_doc_id(embedding_uuid)
                object_name = os.path.join(f"{embedding_doc_dir}/{app_id}/{embedding_uuid}/{doc_id}{ext}")
                lanying_embedding.create_doc_info(app_id, embedding_uuid, url, object_name, doc_id, file_size, ext, type, url, vendor, opts)
                lanying_embedding.update_doc_field(embedding_uuid,doc_id, "task_id", task_id)
                lanying_embedding.add_trace_doc_id(trace_id, doc_id)
                upload_result = lanying_file_storage.upload(object_name, temp_filename)
                if upload_result["result"] == "error":
                    lanying_embedding.update_trace_field(trace_id, "status", "error")
                    lanying_embedding.update_trace_field(trace_id, "message", "upload embedding file error")
                    lanying_embedding.add_doc_to_embedding(embedding_uuid, doc_id)
                    lanying_embedding.update_doc_field(embedding_uuid, doc_id, 'reason', 'upload_failed')
                    lanying_embedding.update_doc_field(embedding_uuid, doc_id, 'status', 'error')
                    lanying_embedding.increase_task_field(embedding_uuid, task_id, "processing_fail_num", 1)
                    logging.error(f"fail to upload embedding: app_id={app_id}, embedding_uuid={embedding_uuid}, url={url}, task_id:{task_id}, message:{upload_result['message']}")
                    continue
                lanying_embedding.add_doc_to_embedding(embedding_uuid, doc_id)
                try:
                    process_embedding_file_slow.apply_async(args=[trace_id, app_id, embedding_uuid, object_name, url, doc_id, False])
                except Exception:
                    logging.exception('Could not queue site page: app_id=%s task_id=%s doc_id=%s', app_id, task_id, doc_id)
                    lanying_embedding.take_pending_site_doc(embedding_uuid, doc_id, failed_task_id=task_id)
            lanying_embedding.delete_task_details_by_fields(embedding_uuid, task_id, urls)
            maybe_task_finish(embedding_uuid, task_id)
            if not is_finish:
                logging.info(f"continue_site_task | schedule continue,  trace_id:{trace_id}, app_id:{app_id}, embedding_uuid:{embedding_uuid}, task_id:{task_id}")
                queue_next_site_batch(continue_site_task, [trace_id, app_id, embedding_uuid, task_id],
                                      embedding_uuid, task_id, batch_id, 'site_queue_failed')
            else:
                logging.info(f"continue_site_task | finish, trace_id:{trace_id}, app_id:{app_id}, embedding_uuid:{embedding_uuid}, task_id:{task_id}")


@slow_queue.task(bind=True, max_retries=3)
def prepare_site(self, trace_id, app_id, embedding_uuid, ext, type, site_task_id, urls, doc_cnt, limit, task_id, max_depth, filters, opts={}):
    batch_id = self.request.id
    owner = str(uuid.uuid4())
    try:
        task_info = lanying_embedding.get_task(embedding_uuid, task_id)
        if not task_info:
            lanying_url_loader.clean_task(site_task_id)
            return
        if task_info.get('site_batch_id'):
            admitted = lanying_embedding.take_site_batch(embedding_uuid, task_id, batch_id, owner, ('wait', 'processing'))
        else:
            batch_id = None
            admitted = task_info.get('status') in ('wait', 'processing')
            if task_info.get('status') == 'wait':
                lanying_embedding.update_task_field(embedding_uuid, task_id, 'status', 'processing')
    except (RedisConnectionError, RedisTimeoutError, WatchError) as error:
        if self.request.retries < self.max_retries:
            raise self.retry(exc=error, countdown=5)
        lanying_embedding.update_site_batch(embedding_uuid, task_id, batch_id, {
            'status': 'error', 'reason': 'queue_failed'}, only_unclaimed=True)
        raise
    if not admitted:
        return
    ttl = 50
    is_finish = True
    for doc in lanying_url_loader.do_task(site_task_id, urls, max_depth, filters):
        is_finish = False
        if doc:
            try:
                task_info = lanying_embedding.get_task(embedding_uuid, task_id)
                if task_info is None:
                    return
                source = doc.metadata['source']
                page_bytes = doc.metadata['page_bytes']
                logging.info(f"prepare_site found url: app_id={app_id}, embedding_uuid={embedding_uuid},url:{source}, len:{len(page_bytes)}, site_task_id:{site_task_id}, task_id:{site_task_id}")
                block_num = lanying_embedding.estimate_html(embedding_uuid, page_bytes.decode("utf-8"))
                file_size = len(page_bytes)
                if block_num > 0 and lanying_embedding.get_task_detail_field(embedding_uuid, task_id, source) is None:
                    field_value = {'file_size':file_size, 'block_num': block_num}
                    lanying_embedding.set_task_detail_field(embedding_uuid,task_id, source, json.dumps(field_value, ensure_ascii=False))
                    lanying_embedding.increase_task_field(embedding_uuid, task_id, "block_num", block_num)
                    lanying_embedding.increase_task_field(embedding_uuid, task_id, "file_size", file_size)
                    lanying_embedding.increase_task_field(embedding_uuid, task_id, "found_num", 1)
            except Exception as e:
                logging.exception(e)
            doc_cnt += 1
        lanying_embedding.increase_task_field(embedding_uuid, task_id, "visited_num", 1)
        ttl -= 1
        if limit > 0 and doc_cnt > limit:
            is_finish = True
            break
        if ttl < 0:
            break
    if not is_finish:
        queue_next_site_batch(prepare_site, [trace_id, app_id, embedding_uuid, ext, type, site_task_id,
                              urls, doc_cnt, limit, task_id, max_depth, filters, opts],
                              embedding_uuid, task_id, batch_id, 'queue_failed')
    elif batch_id is None:
        lanying_embedding.update_task_field(embedding_uuid, task_id, 'status', 'finish')
    else:
        lanying_embedding.update_site_batch(embedding_uuid, task_id, batch_id, {
            'status': 'finish', 'site_batch_id': '', 'site_batch_owner': ''})

@normal_queue.task
def process_embedding_file(trace_id, app_id, embedding_uuid, object_name, origin_filename, doc_id, is_regenerate = False, submission_task_id=None):
    process_embedding_file_internal(trace_id, app_id, embedding_uuid, object_name, origin_filename, doc_id, is_regenerate, submission_task_id)

@slow_queue.task
def process_embedding_file_slow(trace_id, app_id, embedding_uuid, object_name, origin_filename, doc_id, is_regenerate = False):
    process_embedding_file_internal(trace_id, app_id, embedding_uuid, object_name, origin_filename, doc_id, is_regenerate)

def process_embedding_file_internal(trace_id, app_id, embedding_uuid, object_name, origin_filename, doc_id, is_regenerate = False, submission_task_id=None):
    embedding_uuid_info = lanying_embedding.get_embedding_uuid_info(embedding_uuid)
    if embedding_uuid_info is None:
        logging.info(f"process_embedding_file skip for not_found embedding_uuid_info | embedding_uuid:{embedding_uuid}")
        return
    embedding_name = embedding_uuid_info['embedding_name']
    doc_info = lanying_embedding.get_doc(embedding_uuid, doc_id)
    if doc_info is None:
        # The metadata (including its parent task ID) disappears when a queued
        # document is deleted. Carry the submission ID in the queue message too.
        if not is_regenerate and submission_task_id and lanying_embedding.get_task(embedding_uuid, submission_task_id):
            lanying_embedding.increase_task_field(embedding_uuid, submission_task_id, 'processing_skip_num', 1)
            maybe_task_finish(embedding_uuid, submission_task_id)
        return
    if not is_regenerate and doc_info.get('source_kind') in ('im', 'website'):
        # Queue acknowledgement may be lost. Only one worker may charge and index this document.
        db = lanying_redis.get_redis_stack_connection()
        key = lanying_embedding.get_embedding_doc_info_key(embedding_uuid, doc_id)
        with db.pipeline() as pipe:
            pipe.watch(key)
            if pipe.hget(key, 'status') != b'wait' or pipe.hexists(key, 'file_revision'):
                return
            pipe.multi()
            pipe.hset(key, 'status', 'processing')
            try:
                pipe.execute()
            except WatchError:
                return
    is_storage_size_increased = False
    doc_task_id = None
    site_page = not is_regenerate and doc_info.get('type') == 'site' and 'task_id' in doc_info
    if site_page and not lanying_embedding.take_pending_site_doc(embedding_uuid, doc_id):
        return
    if not is_regenerate:
        if 'task_id' in doc_info:
            task_id = doc_info['task_id']
            task_info = lanying_embedding.get_task(embedding_uuid, task_id)
            if task_info:
                doc_task_id = task_id
    try:
        storage_file_size = int(doc_info.get('storage_file_size', "0"))
        if not site_page:
            lanying_embedding.update_doc_field(embedding_uuid, doc_id, "status", "processing")
        lanying_embedding.update_doc_field(embedding_uuid, doc_id, "max_block_size", embedding_uuid_info['max_block_size'])
        if 'ext' in doc_info:
            ext = doc_info['ext']
        else: # for old
            ext = lanying_embedding.parse_file_ext(origin_filename)
        if 'type' in doc_info:
            is_file_url = doc_info['type'] in ["site", "url"]
        else:
            is_file_url = lanying_embedding.is_file_url(origin_filename)
        temp_filename = os.path.join(f"{download_dir}/sub-{app_id}-{embedding_uuid}-{uuid.uuid4()}{ext}")
        if is_regenerate and is_file_url:
            if ext == '.txt':
                download_result = lanying_file_storage.download_url_in_text_format(origin_filename, temp_filename)
            else:
                download_result = lanying_file_storage.download_url(origin_filename, {}, temp_filename)
            logging.info(f"re download from url | app_id={app_id}, doc_id={doc_id}, result={download_result}, ext={ext}")
            if download_result["result"] == "error" and object_name != '':
                download_result = lanying_file_storage.download(object_name, temp_filename)
        else:
            download_result = lanying_file_storage.download(object_name, temp_filename)
        if download_result["result"] == "error":
            lanying_embedding.update_doc_field(embedding_uuid, doc_id, "status", "error")
            lanying_embedding.update_doc_field(embedding_uuid, doc_id, "reason", "download_error")
            if doc_task_id:
                lanying_embedding.increase_task_field(embedding_uuid, doc_task_id, "processing_fail_num", 1)
                maybe_task_finish(embedding_uuid, doc_task_id)
            logging.info(f"fail to download embedding: trace_id={trace_id}, app_id={app_id}, embedding_name={embedding_uuid}, object_name={object_name},doc_id:{doc_id}, message:{download_result['message']}")
            lanying_embedding.trace_finish(trace_id, app_id, "error", "download file error", doc_id, embedding_name)
            return
        old_file_size = int(doc_info["file_size"])
        file_stat = os.stat(temp_filename)
        file_size = file_stat.st_size
        if file_size != old_file_size:
            lanying_embedding.update_doc_field(embedding_uuid, doc_id, "file_size", file_size)
        delta_file_size = file_size - storage_file_size
        result = lanying_embedding.add_storage_size(app_id, embedding_uuid, doc_id, delta_file_size)
        if result["result"] == "error":
            logging.info(f"process_embedding_file | reach storage limit, app_id:{app_id}, embedding_uuid:{embedding_uuid},doc_id:{doc_id}")
            lanying_embedding.update_doc_field(embedding_uuid, doc_id, "status", "error")
            lanying_embedding.update_doc_field(embedding_uuid, doc_id, "reason", "storage_limit")
            if doc_task_id:
                lanying_embedding.increase_task_field(embedding_uuid, doc_task_id, "processing_fail_num", 1)
                maybe_task_finish(embedding_uuid, doc_task_id)
            lanying_embedding.trace_finish(trace_id, app_id, "error", "storage limit", doc_id, embedding_name)
            return
        is_storage_size_increased = True
        if is_regenerate:
            reset_document_index(app_id, embedding_uuid, doc_id, doc_info, embedding_uuid_info)
        import lanying_intake_library as intake
        if (not is_regenerate and embedding_name != '__seenical_session_materials__'
                and (lanying_embedding.get_embedding_name_info(app_id, embedding_name) or {}).get('type', 'text') == 'text'):
            intake.ready(app_id, embedding_uuid, doc_id, origin_filename, temp_filename)
        if embedding_uuid_info.get('vector_enabled') == '0':
            lanying_embedding.update_doc_field(embedding_uuid, doc_id, 'status', 'finish')
        else:
            lanying_embedding.process_embedding_file(trace_id, app_id, embedding_uuid, temp_filename, origin_filename, doc_id, ext)
        if doc_task_id:
            lanying_embedding.increase_task_field(embedding_uuid, doc_task_id, "processing_success_num", 1)
            maybe_task_finish(embedding_uuid, doc_task_id)
        lanying_embedding.trace_finish(trace_id, app_id, "success", "success", doc_id, embedding_name)
    except Exception as e:
        reason = "exception"
        try:
            exception_str = str(e)
            if exception_str in ["bad_authorization","no_quota", "deduct_failed", "empty_page"]:
                reason = exception_str
            else:
                logging.error("error:", e)
        except Exception as ee:
            pass
        lanying_embedding.update_doc_field(embedding_uuid, doc_id, "status", "error")
        lanying_embedding.update_doc_field(embedding_uuid, doc_id, "reason", reason)
        if (is_storage_size_increased and not
                (lanying_embedding.get_doc(embedding_uuid, doc_id) or {}).get('file_revision')):
            lanying_embedding.restore_storage_size(app_id, embedding_uuid, doc_id)
        if doc_task_id:
            lanying_embedding.increase_task_field(embedding_uuid, doc_task_id, "processing_fail_num", 1)
            maybe_task_finish(embedding_uuid, doc_task_id)
        logging.error(f"fail to process embedding file:trace_id={trace_id}, app_id={app_id}, embedding_uuid={embedding_uuid}, object_name={object_name},doc_id:{doc_id}")
        lanying_embedding.trace_finish(trace_id, app_id, "error", reason, doc_id, embedding_name)
        raise e

def maybe_task_finish(embedding_uuid, task_id):
    task_info = lanying_embedding.get_task(embedding_uuid, task_id)
    if task_info:
        if task_info["status"] == "adding":
            processing_success_num = int(task_info.get("processing_success_num", "0"))
            processing_fail_num = int(task_info.get("processing_fail_num", "0"))
            processing_skip_num = int(task_info.get("processing_skip_num", "0"))
            processing_total_num = int(task_info.get("processing_total_num","0"))
            if processing_fail_num + processing_success_num + processing_skip_num == processing_total_num:
                lanying_embedding.update_task_field(embedding_uuid, task_id, "status", "add_finish")

@normal_queue.task
def re_run_doc_to_embedding_by_doc_ids(trace_id, app_id, embedding_uuid, doc_ids):
    count = len(doc_ids)
    for doc_id in doc_ids:
        try:
            doc_info = lanying_embedding.get_doc(embedding_uuid, doc_id)
            if doc_info:
                lanying_embedding.update_doc_field(embedding_uuid, doc_id, "status", "wait")
                lanying_embedding.update_doc_field(embedding_uuid, doc_id, "update_time", int(time.time()))
                lanying_embedding.update_doc_field(embedding_uuid, doc_id, "progress_total", 0)
                lanying_embedding.update_doc_field(embedding_uuid, doc_id, "progress_finish", 0)
                if count > 100:
                    process_embedding_file_slow.apply_async(args = [trace_id, app_id, embedding_uuid, doc_info['object_name'], doc_info['filename'], doc_id, True])
                else:
                    process_embedding_file.apply_async(args = [trace_id, app_id, embedding_uuid, doc_info['object_name'], doc_info['filename'], doc_id, True])
        except Exception as e:
            logging.exception(e)

@normal_queue.task
def delete_doc_data(app_id, embedding_name, doc_id, embedding_index, last_total, db_type, db_table_name):
    lanying_embedding.search_doc_data_and_delete(app_id, embedding_name, doc_id, embedding_index, last_total, db_type, db_table_name)

@normal_queue.task
def process_function_embeddings(app_id, plugin_id, function_ids):
    for function_id in function_ids:
        lanying_ai_plugin.process_function_embedding(app_id, plugin_id, function_id)

global_grow_ai_max_retries = 2
@slow_queue.task(bind=True, max_retries=global_grow_ai_max_retries)
def grow_ai_run_task(self, app_id, task_run_id, dispatch_id=None):
    has_retry_times = (self.request.retries != global_grow_ai_max_retries)
    try:
        if not lanying_grow_ai.transition_run_dispatch(app_id, task_run_id, dispatch_id):
            return
        lanying_grow_ai.do_run_task(app_id, task_run_id, has_retry_times, dispatch_id)
    except Exception as e:
        raise self.retry(exc=e, countdown=5)

global_grow_ai_deply_task_run_max_retries=5
@slow_queue.task(bind=True, max_retries=global_grow_ai_deply_task_run_max_retries)
def grow_ai_deply_task_run(self, app_id, task_run_id, adopt_seenical=False, auto_upgrade_site_id=None,
                           replace_previews=None):
    has_retry_times = (self.request.retries != global_grow_ai_deply_task_run_max_retries)
    try:
        lanying_grow_ai.do_deploy_task_run(app_id, task_run_id, has_retry_times, adopt_seenical=adopt_seenical,
                                           auto_upgrade_site_id=auto_upgrade_site_id,
                                           replace_previews=replace_previews, is_retry=self.request.retries > 0)
    except Exception as e:
        delay = e.retry_after if isinstance(e, hosting.PublicationRateLimited) else 10
        raise self.retry(exc=e, countdown=delay)

@slow_queue.task
def verify_notified_site_deployments():
    lanying_grow_ai.verify_notified_deployments()


@slow_queue.task(bind=True, max_retries=None, acks_late=True, reject_on_worker_lost=True)
def grow_ai_site_language_sync_task(self, app_id, site_id):
    try:
        lanying_grow_ai.sync_queued_site_languages(app_id, site_id)
    except lanying_grow_ai.RedisError as error:
        raise self.retry(exc=error, countdown=5)


@slow_queue.task
def grow_ai_preview_task(app_id, preview_id):
    try:
        lanying_grow_ai.do_preview_task(app_id, preview_id)
    except Exception as e:
        logging.exception(e)
        preview = lanying_grow_ai.get_preview(app_id, preview_id)
        if preview:
            if preview.get('status') == 'clearing':
                lanying_grow_ai.cleanup_preview_without_site(app_id, preview_id)
            else:
                lanying_grow_ai.update_preview_field(app_id, preview_id, 'status', 'error')
                lanying_grow_ai.update_preview_field(app_id, preview_id, 'error', str(e)[:100])

@slow_queue.task
def grow_ai_preview_reconcile_task():
    lanying_grow_ai.reconcile_publication_pull_requests()
    lanying_grow_ai.reconcile_preview_pull_requests()

@normal_queue.task(bind=True, max_retries=60, acks_late=True, reject_on_worker_lost=True)
def grow_ai_domain_limit_sync_task(self, app_id):
    try:
        result = lanying_grow_ai.sync_custom_domain_limit(app_id)
        if result['result'] != 'ok':
            raise RuntimeError(result)
        return result
    except Exception as error:
        raise self.retry(exc=error, countdown=30)


global_grow_ai_cdn_config_task_run_max_retries=60
@normal_queue.task(bind=True, max_retries=global_grow_ai_cdn_config_task_run_max_retries)
def grow_ai_cdn_config_task_run(self, app_id, site_id, domain_id, tenement_id):
    has_retry_times = (self.request.retries != global_grow_ai_cdn_config_task_run_max_retries)
    try:
        result = lanying_grow_ai.do_cdn_config_task_run(app_id, site_id, domain_id, tenement_id, has_retry_times, self.request.retries, global_grow_ai_cdn_config_task_run_max_retries)
        if result.get('retry'):
            raise Exception(result)
    except Exception as e:
        retry_delay_time = 10
        if isinstance(e.args[0], dict): 
            if 'retry_delay_time' in e.args[0]:
                retry_delay_time = e.args[0]['retry_delay_time']
        raise self.retry(exc=e, countdown=retry_delay_time)

def task_error(message):
    logging.error(message)
    raise Exception(message)

@slow_queue.task(expires=300)
def retry_title_schedule(schedule_info, revision):
    import lanying_grow_ai
    lanying_grow_ai.handle_schedule(schedule_info, retry_revision=revision)


@slow_queue.task
def lanying_schedule_task():
    lanying_schedule.run_all_schedules()

@slow_queue.task
def lanying_custom_domain_schedule_task():
    is_enable = os.getenv("ENABLE_LANYING_CUSTOM_DOMAIN_SCHEDULE", "0")
    logging.info(f"lanying_custom_domain_schedule_task flag: {is_enable}")
    if is_enable == '1':
        lanying_grow_ai.custom_domain_run_renew_schedules()

global_custom_domain_renew_task_max_retries=5
@slow_queue.task(bind=True, max_retries=global_custom_domain_renew_task_max_retries)
def custom_domain_renew_task(self, renew_schedules, min_delay, max_delay, index):
    is_enable = os.getenv("ENABLE_LANYING_CUSTOM_DOMAIN_SCHEDULE", "0")
    logging.info(f"lanying_custom_domain_schedule_task flag: {is_enable}")
    if is_enable == '1':
        try:
            lanying_grow_ai.do_custom_domain_renew_task(renew_schedules, min_delay, max_delay, index)
        except Exception as e:
            retry_delay_time = 60
            raise self.retry(exc=e, countdown=retry_delay_time)

@slow_queue.task
def lanying_daily_task():
    is_enable = os.getenv("ENABLE_LANYING_DAILY_TASK", "0")
    logging.info(f"lanying_daily_task flag: {is_enable}")
    if is_enable == '1':
        try:
            lanying_grow_ai.schedule_update_all_site_statistics()
        except Exception as e:
            logging.exception(e)
        try:
            lanying_grow_ai.schedule_update_all_site_baidu_index()
        except Exception as e:
            logging.exception(e)
        try:
            lanying_grow_ai.schedule_update_all_site_google_index()
        except Exception as e:
            logging.exception(e)

global_site_statistics_task_max_retries=5
@slow_queue.task(bind=True, max_retries=global_site_statistics_task_max_retries)
def site_statistics_task(self, site_schedules, min_delay, max_delay, index):
    is_enable = os.getenv("ENABLE_LANYING_DAILY_TASK", "0")
    logging.info(f"site_statistics_task flag: {is_enable}")
    if is_enable == '1':
        try:
            lanying_grow_ai.do_site_statistics_task(site_schedules, min_delay, max_delay, index)
        except Exception as e:
            retry_delay_time = 60
            raise self.retry(exc=e, countdown=retry_delay_time)

global_site_baidu_index_task_max_retries=5
@slow_queue.task(bind=True, max_retries=global_site_baidu_index_task_max_retries)
def site_baidu_index_task(self, schedules, min_delay, max_delay, index):
    try:
        lanying_grow_ai.do_site_baidu_index_task(schedules, min_delay, max_delay, index)
    except Exception as e:
        retry_delay_time = 60
        raise self.retry(exc=e, countdown=retry_delay_time)

global_site_google_index_task_max_retries=5
@slow_queue.task(bind=True, max_retries=global_site_google_index_task_max_retries)
def site_google_index_task(self, schedules, min_delay, max_delay, index):
    try:
        lanying_grow_ai.do_site_google_index_task(schedules, min_delay, max_delay, index)
    except Exception as e:
        retry_delay_time = 60
        raise self.retry(exc=e, countdown=retry_delay_time)


@slow_queue.task
def seenical_conversation_cleanup(app_id, session_id):
    import lanying_seenical_deletion
    lanying_seenical_deletion.cleanup(app_id, session_id)


@slow_queue.task
def seenical_conversation_cleanup_sweep():
    import lanying_seenical_deletion
    lanying_seenical_deletion.sweep()
