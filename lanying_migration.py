import lanying_chatbot
import lanying_redis
import logging
import json
import lanying_ai_capsule
from lanying_grow_ai import GitBookSummary
import os
import re
import shutil
import requests
import time

def info(format):
    print(format)
    logging.info(format)


def backfill_loop_models(app_id, created_before, *, dry_run=True, preview=None):
    """固化单个 App 的普通 LOOP，包括显式跟随和没有模型字段的计划。

    created_before 为新版写入端全部上线后的 Unix 秒，边界不含。先核对预览和备份。

    保存并核对首次返回的完整预览，写入或中断后续做均传 dry_run=False, preview=原预览。
    check_result 需人工核对，不能仅凭模型相同认定由迁移写入。新版不再用 {} 恢复跟随。
    如需回退，先恢复旧写入逻辑，仅对确认由本次更新且版本、模型仍相符的计划恢复原字段。
    预览中 previous_loop_model 为 {} 表示原来显式跟随，缺失表示原来没有此字段。
    """
    import lanying_grow_ai as grow
    import lanying_openclaw

    if not app_id or type(created_before) is not int or not 0 < created_before <= time.time():
        raise ValueError('An app ID and a past rollout timestamp in seconds are required')
    if type(dry_run) is not bool:
        raise ValueError('dry_run must be a boolean')
    scope = {'app_id': app_id, 'created_before': created_before}
    if not dry_run and (not isinstance(preview, dict) or preview.get('scope') != scope
                        or not isinstance(preview.get('eligible'), dict)):
        raise ValueError('The original preview for this app and cutoff is required')

    redis = lanying_redis.get_redis_connection()
    deleting = grow.conversation_deletion.deleting_task_ids(app_id)
    binding_key = lanying_openclaw.get_chatbot_node_bind_key(app_id)
    fields = ('create_time', 'status', 'loop_model', 'schedule_template', 'chatbot_id', 'revision')
    changes, skipped, failed, check_result = {}, {}, {}, {}
    tasks = grow.get_task_id_list(app_id) if dry_run else preview['eligible']
    for task_id in tasks:
        try:
            key = grow.get_task_key(app_id, task_id)
            with redis.pipeline() as pipe:
                # Normal task/Agent reads can sync materials or fill missing capsule IDs.
                pipe.watch(key)
                created, status, model, template, bot, revision = pipe.hmget(key, fields)
                if not created or task_id in deleting or status == b'archived':
                    skipped[task_id] = 'inactive'
                    continue
                stored_model = json.loads(model) if model is not None else None
                pinned_model = model is not None and stored_model != {}
                if pinned_model and not dry_run:
                    # A previous EXEC may have succeeded without returning a reply.
                    expected = tasks[task_id]
                    pinned = {'vendor': expected['vendor'], 'model': expected['model']}
                    if (int(revision or 0) == expected['revision'] + 1 and bot.decode() == expected['chatbot_id']
                            and stored_model == pinned):
                        check_result[task_id] = 'already_matches'
                    else:
                        skipped[task_id] = 'configured_since_preview'
                    continue
                if pinned_model or int(created) >= created_before:
                    skipped[task_id] = 'configured_or_new'
                    continue
                if (template != b'seenical' and
                        not grow.lanying_agent_tools_storage.get_seenical_loop_conversation_binding(app_id, task_id)):
                    skipped[task_id] = 'not_seenical'
                    continue
                bot = bot.decode()
                agent_key = lanying_chatbot.get_chatbot_key(app_id, bot)
                pipe.watch(agent_key, binding_key)
                if pipe.hget(binding_key, bot):
                    skipped[task_id] = 'openclaw'
                    continue
                preset = json.loads(pipe.hget(agent_key, 'preset') or '{}')
                choice = {field: preset.get(field) for field in ('vendor', 'model')}
                if not grow.valid_loop_model(app_id, choice):
                    failed[task_id] = 'missing_or_unavailable_model'
                    continue
                entry = dict(choice, chatbot_id=bot, revision=int(revision or 0))
                if model is not None:
                    entry['previous_loop_model'] = {}
                if not dry_run:
                    if entry != tasks[task_id]:
                        skipped[task_id] = 'changed_since_preview'
                        continue
                    entry['revision'] += 1
                    pipe.multi()
                    pipe.hmset(key, {'loop_model': json.dumps(choice), 'revision': entry['revision'],
                                     'update_time': int(time.time())})
                    try:
                        pipe.execute()
                    except Exception as exc:
                        check_result[task_id] = type(exc).__name__
                        continue
                changes[task_id] = entry
        except Exception as exc:
            failed[task_id] = type(exc).__name__
        finally:
            if not dry_run:
                outcome = 'updated' if task_id in changes else (
                    skipped.get(task_id) or failed.get(task_id) or check_result.get(task_id) or 'interrupted')
                info(f'LOOP model backfill | app_id:{app_id} task_id:{task_id} result:{outcome}')

    action = 'eligible' if dry_run else 'updated'
    info(f'LOOP model backfill | app_id:{app_id} created_before:{created_before} '
         f'{action}:{len(changes)} skipped:{len(skipped)} failed:{len(failed)} '
         f'check_result:{len(check_result)} reasons:{failed}')
    return {'scope': scope, action: changes, 'skipped': skipped, 'failed': failed, 'check_result': check_result}


def transform_chatbot_preset(dry_run):
    redis = lanying_redis.get_redis_connection()
    keys = lanying_redis.redis_keys(redis, 'lanying_connector:chatbot:*')
    for key in keys:
        fields = key.split(':')
        if len(fields) == 4:
            app_id = fields[2]
            chatbot_id = fields[3]
            transform_chatbot_preset_one(app_id, chatbot_id, dry_run)

def transform_chatbot_preset_one(app_id, chatbot_id, dry_run):
    chatbot = lanying_chatbot.get_chatbot(app_id, chatbot_id)
    if chatbot:
        preset = chatbot.get('preset')
        if preset:
            info(f"start check app_id:{app_id}, chatbot_id:{chatbot_id}")
            old_preset_str = json.dumps(preset, ensure_ascii=False)
            changed = False
            if 'stream' not in preset:
                info(f"transform stream to true")
                preset['stream'] = True
                changed = True
            else:
                if preset['stream'] == False:
                    info(f"app_id:{app_id}, chatbot_id:{chatbot_id} stream is False")
            if 'ext' not in preset:
                info(f"Add default ext")
                preset['ext'] = {
                    'debug': False,
                    'stream_interval': 3
                }
                changed = True
            else:
                ext = preset.get('ext')
                if 'stream_interval' not in ext:
                    info(f"add stream_interval")
                    ext['stream_interval'] = 3
                    preset['ext'] = ext
                    changed = True
            if changed:
                preset_str = json.dumps(preset, ensure_ascii=False)
                if dry_run:
                    info(f"finish transform with dry run: app_id:{app_id}, chatbot_id:{chatbot_id}, old_preset_str:{old_preset_str}, preset_str:{preset_str}")
                else:
                    lanying_chatbot.set_chatbot_field(app_id, chatbot_id, "preset", preset_str)
                    info(f"finish transform: app_id:{app_id}, chatbot_id:{chatbot_id}, old_preset_str:{old_preset_str}, preset_str:{preset_str}")

def transform_capsule_income_app_ids():
    redis = lanying_redis.get_redis_connection()
    keys = lanying_redis.redis_keys(redis, 'lanying:connector:statistics:capsule:everymonth:v2:*')
    for key in keys:
        fields = key.split(':')
        if len(fields) == 8:
            app_id = fields[6]
            date_month = fields[7]
            app_ids_key = f"lanying:connector:statistics:capsule_app_ids:everymonth:{date_month}"
            info(f"add app_id{app_id}, to {date_month}")
            redis.hincrby(app_ids_key, app_id, 0)

def transform_summary_remove_date_directory(base_dir):
    summary_file = os.path.join(base_dir, 'SUMMARY.md')
    with open(summary_file, 'r') as f:
        summary_text = f.read()
    gitbook_summary = GitBookSummary(summary_text=summary_text)
    new_summary_list = []
    for summary in gitbook_summary.summary_list:
        type = summary['type']
        if type == 'link':
            link = summary['link']
            pattern = re.compile(r'/(\d{8})/\d+_\d+')
            match = pattern.search(link)
            if match:
                new_link = re.sub(r'/\d{8}/', '/', link)
                print(f"move: {link}, {new_link}")
                old_path = os.path.join(base_dir, link)
                new_path = os.path.join(base_dir, new_link)
                shutil.move(old_path, new_path)
                summary['link'] = new_link
                new_summary_list.append(summary)
            else:
                new_summary_list.append(summary)
        else:
            new_summary_list.append(summary)
    with open(summary_file, 'w') as f:
        f.write(gitbook_summary.to_markdown())
    return gitbook_summary

def add_page_keywords_and_description(directory, max_process_count = 5):
    process_queue = []
    article_id = 0
    for root, dirs, files in os.walk(directory):
        if article_id >= max_process_count:
            break
        for file in files:
            if file.endswith(".md") and file not in ['SUMMARY.md']:
                full_file = os.path.join(root, file)
                with open(full_file) as f:
                    content = f.read()
                    lines = content.splitlines()
                    if len(lines) <= 2:
                        print(f'skip for line too less: {full_file}')
                        continue
                    if re.search(f'^description: .*', content, re.MULTILINE):
                        print(f'skip for description exist: {full_file}')
                        continue
                    match = re.search(r'^(#|title:) (.*)', content, re.MULTILINE)
                    if match:
                        title = match.group(2).strip('" ')
                    else:
                        title = ''
                    summary = extract_summary(content)
                    article_id += 1
                    process_info = {'file': file, 'full_file': full_file, 'content': content, 'summary': summary, 'article_id': article_id, 'title': title}
                    process_queue.append(process_info)
                    if article_id >= max_process_count:
                        break
                    if len(process_queue) >= 10:
                        process_queue_page_keywords_and_description(process_queue)
                        process_queue = []
    if len(process_queue) > 0:
        process_queue_page_keywords_and_description(process_queue)

def process_queue_page_keywords_and_description(process_queue):
    article_infos = []
    for process_info in process_queue:
        article_infos.append({'article_id': process_info['article_id'],'content': process_info['summary']})
    article_infos
    prompt_lines = ['我会给你多个网页的ID和主要内容，请根据输入的网页ID和网页主要内容， 生成每个网页的元数据。请直接返回JSON格式的列表，前后不要有额外内容。',
              '元数据包括：网页ID，网页的描述，网页的搜索引擎SEO关键词，网页的搜索引擎SEO额外关键词。',
              '网页的描述: 用于告知搜索引擎SEO优化的网页描述，默认使用中文，请根据我提供的网页主要内容来总结，150个字符以内，单段不换行，请保持语句通顺完整，结尾有标点表示句子结束。',
              '网页的搜索引擎SEO关键词: 2 个关键词, 字符串类型，多个关键词请以英文逗号和空格连接。',
              '网页的搜索引擎SEO额外关键词: 请从提供的可能的关键词列表中选出 2 个最适合作为本文关键词且不在[网页搜索引擎SEO关键词]里的关键词，可能的关键词列表为：IM SDK,即时通讯SDK,APP内聊天功能,IM开源,IM云服务,PUSH SDK,第三方推送,RTC SDK,实时音视频,Chat AI SDK,企业级AI,AI Agent,AI智能体。',
              '输出格式为:[{"article_id": 1, "description": "", "keywords": "", "extra_keywords":""},{"article_id": 2, "description": "", "keywords": "", "extra_keywords":""}, ...]',
              f'网页主要内容列表为：{json.dumps(article_infos, ensure_ascii=False)}']
    prompt = "\n".join(prompt_lines)
    # print(f'prompt: {prompt}\n')
    url = 'https://connector-preview.lanyingim.com/v1/chat/completions'
    api_key = os.getenv('openapi_key')
    headers = {"Content-Type": "application/json", "Authorization": f"Bearer {api_key}"}
    body = {
        "model": "gpt-3.5-turbo",
        "messages": [
            {
                "role": "user",
                "content": prompt
            }
        ],
        "max_tokens": 4096
    }
    print("request to openai")
    response = requests.request("POST", url, headers=headers, json=body)
    print(f'respose: {response.text}')
    res = response.json()
    response_message = res['choices'][0]['message']
    reply = response_message.get('content', "")
    metadata_list = json.loads(reply)
    for metadata in metadata_list:
        article_id = metadata.get('article_id',0)
        description = metadata.get('description', '')
        keywords = metadata.get('keywords', '')
        extra_keywords = metadata.get('extra_keywords', '')
        if not(article_id > 0 and description != '' and keywords != '' and extra_keywords != ''):
            print(f"bad metadata: {metadata}")
            continue
        process_info = next((item for item in process_queue if item["article_id"] == article_id), None)
        if process_info is None:
            print(f'bad article_id:{metadata}')
            continue
        full_file = process_info['full_file']
        content = process_info['content']
        title = process_info['title']
        markdown_header = f'---\ndescription: {description}\nkeywords: {keywords}, {extra_keywords}\n---\n'
        print(f'update file:{full_file}\ntitle:{title}\nheader:{markdown_header}')
        with open(full_file, 'w') as f:
            f.write(f'{markdown_header}{content}')

def extract_summary(content):
    lines = []
    # 提取1、2、3级标题
    headers = re.findall(r'^#{1,3}\s+(.*)$', content, flags=re.MULTILINE)
    count = 0
    max_count = 500
    for header in headers:
        header = header.strip()
        count += len(header)
        if count <= max_count or len(lines) == 0:
            lines.append(header)
    if len(lines) < 2:
        lines = [content[:300]]
    return '\n'.join(lines)

def add_readme_file_dir_prefix(base_dir):
    summary_file = os.path.join(base_dir, 'SUMMARY.md')
    with open(summary_file, 'r') as f:
        summary_text = f.read()
    gitbook_summary = GitBookSummary(summary_text=summary_text)
    for summary in gitbook_summary.summary_list:
        type = summary['type']
        if type == 'link':
            link = summary['link']
            pattern = r'/(\d{8}|latest)/README.md'
            match = re.search(pattern, link)
            if match:
                path = os.path.join(base_dir, link)
                print(f"found: {path}")
                with open(path, 'r') as f:
                    content = f.read()
                    lines = content.splitlines()
                    if len(lines) == 1 and '/' not in content:
                        prefix = link.split('/')[0].capitalize()
                        new_content = re.sub(r'# (.*)', r'# {}/\1'.format(prefix), content)
                        print(f"change content: path:{path}\ncontent:{content}\nnew_content:{new_content}")
                        with open(path, 'w') as ff:
                            ff.write(new_content)
