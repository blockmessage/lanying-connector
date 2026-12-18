"""App-scoped language hints for Connector-generated MP3 files."""
import hashlib
import hmac
import json
import os
import re
import struct
import unicodedata


SHORT_SPEECH_PREFIXES = ('[pause]\n', '[pause]\r\n')


def synthesis_language(language, text):
    if language != 'auto':
        return language.split('-')[0]
    if text.startswith(SHORT_SPEECH_PREFIXES):
        text = text.partition('\n')[2]
    # Only infer short utterances. Latin text and Han alone can each be ambiguous.
    if len(text) > 30:
        return None
    letters = ''.join(c for c in text if c.isalpha())
    if re.fullmatch(r'[\u3040-\u30ff\u4e00-\u9fff]+', letters) and re.search(r'[\u3040-\u30ff]', letters):
        return 'ja'
    if re.fullmatch(r'[가-힣]+', letters):
        return 'ko'
    # Kanji followed by an acronym (e.g. 検索API) is also common in Japanese.
    # Restrict the Chinese hint to short verb-object requests.
    match = re.fullmatch(r'(?:请|請)?(?:使用|打开|打開|下载|下載|安装|安裝|调用|調用|接入|集成)([A-Za-z]{2,6})',
                         unicodedata.normalize('NFKC', letters))
    if match:
        suffix = match.group(1)
        # Keep ordinary words such as "Hello" out of the case-insensitive match.
        if suffix.isupper() or suffix.upper() in {'APP', 'API', 'SDK', 'URL', 'AI', 'IM', 'ID'}:
            return 'zh'
    return None


def _field(name, value):
    # All three TXXX bodies fit in 7 bits, so v2.3 and v2.4 encode their sizes identically.
    body = b'\x00' + name + b'\x00' + value
    return struct.pack('>4sI2x', b'TXXX', len(body)) + body


def _fields(language, signature):
    return (_field(b'lanying_version', b'1') +
            _field(b'lanying_language', language) +
            _field(b'lanying_signature', signature))


_TEMPLATE = _fields(b'xx', b'0' * 64)
_LANG_OFFSET = _TEMPLATE.index(b'xx')
_ID3_V23 = b'ID3\x03\x00\x00'
_ID3_V24 = b'ID3\x04\x00\x00'


def _body_size(header):
    # Unsupported flags (extended headers, footers, unsynchronisation) are left alone.
    if len(header) != 10 or header[:6] not in (_ID3_V23, _ID3_V24) or max(header[6:]) > 127:
        return None
    size = 0
    for byte in header[6:]:
        size = (size << 7) | byte
    return size


def _signed_fields(key, app_id, language, audio_hash, id3_hash):
    fields = {
        'version': 1, 'app_id': str(app_id), 'language': language,
        'audio_sha256': audio_hash,
        'id3_sha256': id3_hash,
    }
    payload = json.dumps(fields, sort_keys=True, separators=(',', ':')).encode()
    signature = hmac.new(key, payload, hashlib.sha256).hexdigest().encode()
    return _fields(language.encode('ascii'), signature)


def sign_mp3(raw, app_id, language, max_bytes):
    key = os.getenv('LANYING_AI_VOICE_SIGNING_KEY', '').encode()
    if not app_id or len(key) < 32 or not language or not re.fullmatch('[a-z]{2}', language):
        return raw
    # Insert before existing frames and padding. Keep their encoding and order intact.
    prefix, metadata, audio = _ID3_V23, b'', raw
    if raw.startswith(b'ID3'):
        size = _body_size(raw[:10])
        if size is None or size + 10 > len(raw):
            return raw
        prefix, metadata = raw[:6], raw[10:10 + size]
        audio = raw[10 + size:]
        if b'lanying_signature\x00' in metadata:
            return raw
    if len(audio) < 4 or audio[0] != 0xff or audio[1] & 0xe0 != 0xe0:
        return raw
    size = len(_TEMPLATE) + len(metadata)
    if 10 + size + len(audio) > max_bytes:
        return raw
    header = prefix + bytes((size >> shift) & 127 for shift in (21, 14, 7, 0))
    fields = _signed_fields(key, app_id, language, hashlib.sha256(audio).hexdigest(),
                            hashlib.sha256(header + metadata).hexdigest())
    return header + fields + metadata + audio


def verified_language(file, app_id, supported):
    key = os.getenv('LANYING_AI_VOICE_SIGNING_KEY', '').encode()
    if not app_id or len(key) < 32:
        return None
    try:
        header = file.read(10)
        size = _body_size(header)
        if size is None or size < len(_TEMPLATE):
            return None
        tag = file.read(len(_TEMPLATE))
        if not tag.startswith(_TEMPLATE[:_LANG_OFFSET]) or len(tag) != len(_TEMPLATE):
            return None
        code = tag[_LANG_OFFSET:_LANG_OFFSET + 2]
        if not re.fullmatch(b'[a-z]{2}', code):
            return None
        language = code.decode('ascii')
        if not any(item.split('-')[0] == language for item in supported):
            return None
        # The declared size is untrusted. Authenticate the boundary and the retained
        # frames without allocating a buffer based on the attachment's header.
        id3 = hashlib.sha256(header)
        remaining = size - len(_TEMPLATE)
        while remaining:
            chunk = file.read(min(65536, remaining))
            if not chunk:
                return None
            id3.update(chunk)
            remaining -= len(chunk)
        digest = hashlib.sha256()
        for chunk in iter(lambda: file.read(65536), b''):
            digest.update(chunk)
        expected = _signed_fields(key, app_id, language, digest.hexdigest(), id3.hexdigest())
        return language if hmac.compare_digest(tag, expected) else None
    finally:
        file.seek(0)
