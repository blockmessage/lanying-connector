"""Ordered, version-pinned inputs for native Agent tasks. One existing run per item."""
import hashlib

import lanying_intake_library as library
import lanying_seenical_materials as materials


def progress(plan):
    items = plan['task_config']['checklist']['items']
    done = plan.get('checklist_completed')
    if type(done) is not int or not 0 <= done <= len(items):
        raise ValueError('invalid_progress')
    return done


def _text(s):
    return isinstance(s, str) and bool(s) and s.strip() == s


def original(app, plan, sid, item, *, pin=False):
    from lanying_intake_loops import can_read_library
    import lanying_embedding as emb
    did = item['doc_id']
    if item['file_scope'] == 'library':
        uid = item['embedding_uuid']
        if not can_read_library(app, plan, uid):
            raise ValueError('library_access_removed')
        library.library(app, uid)
        doc = emb.get_doc(uid, did)
        version = (doc or {}).get('file_revision')
        if not version and doc and doc.get('status') == 'finish':
            version = doc.get('file_sha256')
    else:
        if item['seenical_session_id'] != sid or did not in materials.reference_ids(app, 'session', sid):
            raise ValueError('session_file_unavailable')
        doc = materials.stored_document_metadata(app, did)
        version = materials.index_document_id(doc) if doc else None
    if not doc or not doc.get('object_name') or not version:
        raise ValueError('file_unavailable')
    if pin and 'file_revision' not in item:
        item['file_revision'] = version
    expected = item.get('file_revision')
    if not (_text(expected) or type(expected) is int and expected > 0) or str(expected) != str(version):
        raise ValueError('file_changed')
    return doc


def validate(app, config, data, current):
    from lanying_intake_loops import bound, group, sessions
    old = (current or {}).get('task_config', {}).get('checklist')
    done = progress(current) if old else 0
    if 'checklist' not in config:
        if done:
            raise ValueError('cannot_remove_progress')
        return
    if not library.collaboration(app):
        raise ValueError('checklist_disabled')
    spec = config['checklist']
    trigger = config['trigger']
    if (not isinstance(spec, dict) or set(spec) != {'items', 'batch_size'}
            or not isinstance(spec['items'], list) or not spec['items']
            or trigger not in ({'kind':'manual'}, {'kind':'interval'}) or config.get('input') != {'kind':'none'}
            or type(spec['batch_size']) is not int
            or not 1 <= spec['batch_size'] <= (1 if trigger['kind'] == 'manual' else 100)):
        raise ValueError('invalid_checklist')
    if old and spec['items'][:done] != old['items'][:done]:
        raise ValueError('completed_items_changed')
    seen = set()
    pending_file = False
    sid = None
    plan = current or {'chatbot_id': str(data['chatbot_id'])}
    for index, item in enumerate(spec['items']):
        if not isinstance(item, dict):
            raise ValueError('invalid_item')
        if item.get('kind') == 'text':
            if (set(item) != {'kind','text'} or pending_file or not _text(item['text'])
                    or len(item['text']) > 60000 or len(item['text'].splitlines()) != 1):
                raise ValueError('invalid_line')
            continue
        scope = item.get('file_scope')
        field = 'embedding_uuid' if scope == 'library' else 'seenical_session_id'
        if (item.get('kind') != 'file' or scope not in ('library','session')
                or set(item) - {'kind','name','file_scope',field,'doc_id','file_revision'}
                or not all(_text(item.get(k)) for k in ('name',field,'doc_id'))):
            raise ValueError('invalid_file')
        identity = (scope, item[field], item['doc_id'])
        if identity in seen:
            raise ValueError('duplicate_file')
        seen.add(identity)
        if index < done:
            continue
        pending_file = True
        if scope == 'session' and sid is None:
            if current:
                sid = bound(app, current)['seenical_session_id']
            else:
                delivery = config['delivery']
                sid = (data.get('source_session_id') if delivery.get('format') == 'file'
                       or delivery.get('target_task_id') else delivery['session_id'])
                src = next((s for s in sessions.groups(app) if s['seenical_session_id'] == sid
                            and s['chatbot_id'] == plan['chatbot_id'] and not s.get('task_id')), None)
                group(app, src)
        original(app, plan, sid, item, pin=True)


def check_binding(plan, sid):
    spec = plan.get('task_config', {}).get('checklist')
    if spec and any(item.get('file_scope') == 'session' and item['seenical_session_id'] != sid
                    for item in spec['items'][progress(plan):]):
        raise ValueError('wrong_checklist_session')


def limit(app, plan, kind, data):
    if not library.collaboration(app):
        raise ValueError('checklist_disabled')
    spec = plan['task_config']['checklist']
    done = progress(plan)
    if done == len(spec['items']):
        raise ValueError('checklist_exhausted')
    if kind == 'manual':
        mode = data.get('checklist_run')
        expected = data.get('expected_checklist_completed')
        if type(expected) is not int or expected != done or 'input_text' in data:
            raise ValueError('reload_checklist')
        if mode == 'all' and plan['task_config']['trigger']['kind'] == 'manual':
            return len(spec['items'])
        if mode != 'next':
            raise ValueError('invalid_checklist_run')
    return min(len(spec['items']), done + spec['batch_size'])


def verify(app, plan, sid):
    if not library.collaboration(app):
        raise ValueError('checklist_disabled')
    item = plan['task_config']['checklist']['items'][progress(plan)]
    if item['kind'] == 'file':
        original(app, plan, sid, item)
    return item


def read(app, plan, sid):
    from lanying_workspace_sync import read_source, source
    item = verify(app, plan, sid)
    if item['kind'] == 'text':
        return item['text'], None
    doc = original(app, plan, sid, item)
    uid = item.get('embedding_uuid')
    info = source(dict(app_id=app, source_id=uid, doc_id=item['doc_id'],
                       source_type='knowledge_base' if uid else 'conversation'))
    if info['object'] != doc['object_name']:
        raise ValueError('file_changed')
    raw = read_source(info)
    if doc.get('file_sha256') and hashlib.sha256(raw).hexdigest() != doc['file_sha256']:
        raise ValueError('file_changed')
    text = raw.decode('utf-8-sig')
    if not text.strip() or '\x00' in text:
        raise ValueError('unsupported_source')
    return text, item
