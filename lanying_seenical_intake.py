"""Pure transformations for verified knowledge deliveries and title proposals.

Inputs are server-side records. Neither an IM extension nor a model response
is an authorization to read a file, change a LOOP, run it or publish.
"""
import unicodedata


def library_notification(session_id, change):
    """Public projection of an already authorized file change, without its URL."""
    if change['change_type'] not in ('file_added', 'file_updated'):
        raise ValueError('Unsupported file change')
    revision = change['file_revision']
    if type(revision) is not int or revision < 1:
        raise ValueError('Missing file version')
    return dict(kind='library', seenical_session_id=session_id,
                embedding_uuid=change['embedding_uuid'], doc_id=change['doc_id'],
                version=revision, change=change['change_type'], name=change['filename'])


def library_event(session, change, delivery, message):
    """Use the current subscription and persisted IM receipt, never message text."""
    library = change['embedding_uuid']
    session_id = session['seenical_session_id']
    if (session['status'] != 'ACTIVE' or session['conversation_type'] != 'GROUPCHAT'
            or library not in session['configuration'].get('knowledgeNotifications', [])
            or not change.get('notification_im_user_id')
            or not delivery.get('message_id')):
        return None
    card = library_notification(session_id, change)
    if (delivery['app_id'] != session['app_id'] or change['app_id'] != session['app_id']
            or delivery['notification'] != card
            or str(delivery['message_id']) != str(message.get('id'))
            or str(message.get('gid')) != str(session['conversation_id'])
            or str(message.get('from')) != str(change['notification_im_user_id'])):
        return None
    return dict(kind='notification', app_id=session['app_id'], chatbot_id=session['chatbot_id'],
                session_id=session_id, message_id=str(delivery['message_id']),
                source='library:' + library, doc_id=card['doc_id'], version=card['version'],
                change=card['change'], name=card['name'])


def _key(text):
    return ' '.join(unicodedata.normalize('NFKC', text).casefold().split())


def _title(text):
    if not isinstance(text, str) or not text.strip() or text.splitlines() != [text]:
        raise ValueError('Invalid title')
    return text.strip()


def suggestion(result, allowed_refs, *, session_id, loop_id, revision, run_id, action_id):
    """Validate the model's structured output before displaying an IM suggestion."""
    if not isinstance(result, dict):
        raise ValueError('Invalid task response')
    if result.get('no_action') is True and len(result) == 1:
        return None
    summary = result.get('summary')
    refs = result.get('references', [])
    titles = result.get('titles', [])
    if (set(result) - {'summary', 'titles', 'references'}
            or not isinstance(summary, str) or not summary.strip()
            or not isinstance(refs, list) or not isinstance(titles, list)
            or any(not isinstance(ref, str) or ref not in allowed_refs for ref in refs)):
        raise ValueError('Invalid task response or unknown reference')
    text = summary.strip()
    # Validate unsolicited references above, but derive provenance from the verified input.
    output = dict(content=text, references=list(allowed_refs))
    if titles:
        if not loop_id:
            raise ValueError('No target for title suggestions')
        output['seenical_action_card'] = dict(
            type='seenical_action_card', schema_version=1, action='append_loop_titles',
            action_id=action_id, task_run_id=run_id, seenical_session_id=session_id,
            target_revision=revision, status='pending', title=text.splitlines()[0],
            payload=dict(loop_id=loop_id, titles=[_title(t) for t in titles]))
    return output


def review_titles(card, message_id, request, existing, used):
    """Calculate additions against the current manual and file titles.

    The caller owns authorization, the original delivered card, checking the
    target binding and committing a decision once with the task revision.
    """
    action = request['title_action']
    expected = {k: card[k] for k in ('action_id', 'task_run_id', 'seenical_session_id')}
    expected['message_id'] = str(message_id)
    if (request['task_id'] != card['payload']['loop_id'] or card['status'] != 'pending'
            or card['action'] != 'append_loop_titles' or not message_id
            or any(action.get(k) != v for k, v in expected.items())):
        raise ValueError('Title proposal does not match delivery')
    if action['decision'] == 'cancel' and set(action) == set(expected) | {'decision'}:
        return []
    indexes = action.get('selected_indexes')
    titles = card['payload']['titles']
    if (action['decision'] != 'confirm' or set(action) != set(expected) | {'decision', 'selected_indexes'}
            or not isinstance(indexes, list) or not indexes
            or any(type(i) is not int or not 0 <= i < len(titles) for i in indexes)
            or indexes != sorted(set(indexes))):
        raise ValueError('Invalid title selection')
    seen = {_key(s) for s in existing}
    additions = []
    for i in indexes:
        title = _title(titles[i])
        key = _key(title)
        if key not in seen and not used(title):
            additions.append(title)
        seen.add(key)
    return additions
