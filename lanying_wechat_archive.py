"""Format verified WeChat deliveries for knowledge files. No network or model calls."""
import hashlib
import json
from datetime import datetime, timedelta, timezone

BEIJING = timezone(timedelta(hours=8))


def _alias(*parts):
    return hashlib.sha256(json.dumps(parts, separators=(',', ':')).encode()).hexdigest()[:24]


def source_id(app_id, binding_id):
    if not app_id or not binding_id:
        raise ValueError('Missing WeChat binding')
    return 'wx-' + _alias(str(app_id), 'wechat', str(binding_id))


def window(received_at, period, changed_at=0):
    """Natural [start,end) period of receipt, clipped at the last period change."""
    dt = datetime.fromtimestamp(received_at, BEIJING).replace(minute=0, second=0, microsecond=0)
    if period == 'hour':
        end = dt + timedelta(hours=1)
    elif period == 'day':
        dt = dt.replace(hour=0)
        end = dt + timedelta(days=1)
    elif period == 'month':
        dt = dt.replace(day=1, hour=0)
        end = (dt + timedelta(days=32)).replace(day=1)
    else:
        raise ValueError('Invalid archive period')
    if changed_at > received_at:
        raise ValueError('Archive period changed after receipt')
    return max(int(dt.timestamp()), changed_at), int(end.timestamp())


def receipt(app_id, binding_id, data, parsed, received_at, period, changed_at=0):
    """Only the server-verified binding identifies the source. Never trust IM ext."""
    if data.get('self') or parsed.get('content_type') != 'TEXT':
        return None
    content = parsed.get('content')
    if not isinstance(content, str) or not content.strip():
        return None
    channel = parsed.get('type')
    if channel not in ('CHAT', 'GROUPCHAT'):
        return None
    sender = data.get('fromUser')
    peer = data.get('fromGroup') if channel == 'GROUPCHAT' else sender
    msg = next((str(data[k]) for k in ('newMsgId', 'msgId')
                if data.get(k) and str(data[k]) != '0'), None)
    if not sender or not peer or not msg:
        raise ValueError('Missing WeChat message identity')
    source = source_id(app_id, binding_id)
    conversation = ('group-' if channel == 'GROUPCHAT' else 'chat-') + _alias(source, peer)
    start, end = window(received_at, period, changed_at)
    original = int(data.get('timestamp') or received_at)
    if original >= 10**12:
        original //= 1000
    return dict(source_id=source, conversation=conversation, period=period, start=start, end=end,
                ref=_alias(conversation, sender, msg), author=_alias(conversation, sender)[:12],
                sent_at=original, content=content.strip())


def _time(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).strftime('%Y-%m-%d %H:%M:%S')


def render(rows, limit):
    """Deterministic drafts for one frozen window. Split between messages only."""
    unique = {}
    for row in rows:
        if row['ref'] in unique and unique[row['ref']] != row:
            raise ValueError('Conflicting WeChat receipt')
        unique[row['ref']] = row
    if not unique:
        return
    messages = sorted(unique.values(), key=lambda r: (r['sent_at'], r['ref']))
    first = messages[0]
    source, peer = first['source_id'], first['conversation']
    header = (f"# 微信归档 · {source} · {peer}\n\n"
              f"{_time(first['start'])} 至 {_time(first['end'])} UTC · {first['period']}\n")
    stamp = datetime.fromtimestamp(first['start'], timezone.utc).strftime('%Y%m%dT%H%M%SZ')

    def part(records):
        batch = _alias(source, peer, [r['ref'] for r, _ in records])
        name = f'im-{source}-{peer}-{stamp}-{batch}.md'
        text = header + f'批次 {batch} · 共 {len(records)} 条\n\n'
        return name, text.encode() + b''.join(line for _, line in records)

    chunk = []
    size = 0
    for row in messages:
        if any(row[k] != first[k] for k in ('source_id', 'conversation', 'period', 'start', 'end')):
            raise ValueError('Mixed WeChat windows')
        content = '\n'.join('    ' + s for s in row['content'].splitlines())
        line = (f"{_time(row['sent_at'])} UTC · 成员 {row['author']} · [{row['ref']}]\n\n"
                f"{content}\n\n").encode()
        if not chunk:
            size = len(part([])[1])
        proposed = size + len(line) + len(str(len(chunk) + 1)) - len(str(len(chunk)))
        if proposed > limit and chunk:
            yield part(chunk)
            chunk = []
            proposed = len(part([])[1]) + len(line)
        if proposed > limit:
            raise ValueError('WeChat message exceeds archive limit')
        chunk.append((row, line))
        size = proposed
    yield part(chunk)
