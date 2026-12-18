"""Authenticated transcripts and legacy language hints for Connector-generated MP3 files."""
import base64
import hashlib
import hmac
import json
import os
import re
import unicodedata

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF


SHORT_SPEECH_PREFIXES = ('[pause]\n', '[pause]\r\n')


def synthesis_language(language, text):
    if language != 'auto':
        return language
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


_ID3_V23 = b'ID3\x03\x00\x00'
_ID3_V24 = b'ID3\x04\x00\x00'
_MAX_TEXT_BYTES = 4000 * 4
_NONCE_BYTES = 12
_TAG_BYTES = 16


def _synchsafe(size):
    return bytes((size >> shift) & 127 for shift in (21, 14, 7, 0))


def _decode_size(value):
    if max(value) > 127:
        raise ValueError('invalid ID3 size')
    size = 0
    for byte in value:
        size = (size << 7) | byte
    return size


def _field(prefix, name, value):
    body = b'\x00' + name + b'\x00' + value
    # ID3v2.4 uses synchsafe frame lengths, including for long transcripts.
    size = _synchsafe(len(body)) if prefix == _ID3_V24 else len(body).to_bytes(4, 'big')
    return b'TXXX' + size + b'\x00\x00' + body


def _read_field(file, prefix, name, limit):
    header = file.read(10)
    if len(header) != 10 or header[:4] != b'TXXX' or header[8:] != b'\x00\x00':
        raise ValueError('invalid voice frame')
    size = _decode_size(header[4:8]) if prefix == _ID3_V24 else int.from_bytes(header[4:8], 'big')
    start = b'\x00' + name + b'\x00'
    if not 0 < size - len(start) <= limit:
        raise ValueError('invalid voice frame size')
    body = file.read(size)
    if len(body) != size or not body.startswith(start):
        raise ValueError('invalid voice field')
    return body[len(start):]


def _payload(version, app_id, language, audio_hash, id3_hash):
    fields = {
        'version': version, 'app_id': str(app_id), 'language': language,
        'audio_sha256': audio_hash,
        'id3_sha256': id3_hash,
    }
    return json.dumps(fields, sort_keys=True, separators=(',', ':')).encode()


def _cipher(key):
    derived = HKDF(algorithm=hashes.SHA256(), length=32, salt=None,
                   info=b'lanying/ai-voice/v2/transcript').derive(key)
    return AESGCM(derived)


def _encoded_size(length):
    return 4 * ((_NONCE_BYTES + length + _TAG_BYTES + 2) // 3)


def sign_mp3(raw, app_id, language, text, max_bytes):
    key = os.getenv('LANYING_AI_VOICE_SIGNING_KEY', '').encode()
    if not app_id or len(key) < 32 or not language.isascii() or not 1 <= len(language) <= 64:
        return raw
    if text.startswith(SHORT_SPEECH_PREFIXES):
        text = text.partition('\n')[2]
    plaintext = text.encode('utf-8')
    if not text.strip() or len(plaintext) > _MAX_TEXT_BYTES:
        return raw
    # Insert before existing frames and padding. Keep their encoding and order intact.
    prefix, metadata, audio = _ID3_V23, b'', raw
    if raw.startswith(b'ID3'):
        if len(raw) < 10 or raw[:6] not in (_ID3_V23, _ID3_V24) or max(raw[6:10]) > 127:
            return raw
        size = _decode_size(raw[6:10])
        prefix, metadata, audio = raw[:6], raw[10:10 + size], raw[10 + size:]
        if b'lanying_version\x00' in metadata or b'lanying_signature\x00' in metadata:
            return raw
    if len(audio) < 4 or audio[0] != 0xff or audio[1] & 0xe0 != 0xe0:
        return raw
    fields = (_field(prefix, b'lanying_version', b'2') +
              _field(prefix, b'lanying_language', language.encode('ascii')))
    # Authenticate the final header, including the length of the encrypted field.
    frame_size = len(_field(prefix, b'lanying_transcript', b'')) + _encoded_size(len(plaintext))
    size = len(fields) + frame_size + len(metadata)
    if 10 + size + len(audio) > max_bytes:
        return raw
    header = prefix + _synchsafe(size)
    aad = _payload(2, app_id, language, hashlib.sha256(audio).hexdigest(),
                   hashlib.sha256(header + metadata).hexdigest())
    nonce = os.urandom(_NONCE_BYTES)
    sealed = nonce + _cipher(key).encrypt(nonce, plaintext, aad)
    return header + fields + _field(prefix, b'lanying_transcript', base64.b64encode(sealed)) + metadata + audio


def verified_voice(file, app_id, supported):
    """Return (language, original text). V1 only authenticates a language hint."""
    key = os.getenv('LANYING_AI_VOICE_SIGNING_KEY', '').encode()
    try:
        if not app_id or len(key) < 32:
            return None, None
        header = file.read(10)
        prefix = header[:6]
        if len(header) != 10 or prefix not in (_ID3_V23, _ID3_V24):
            return None, None
        size = _decode_size(header[6:])
        version = _read_field(file, prefix, b'lanying_version', 1)
        language = _read_field(file, prefix, b'lanying_language', 64).decode('ascii')
        if version == b'1':
            if not any(item.split('-')[0] == language for item in supported):
                return None, None
            signature = _read_field(file, prefix, b'lanying_signature', 64)
        elif version == b'2':
            encoded = _read_field(file, prefix, b'lanying_transcript', _encoded_size(_MAX_TEXT_BYTES))
            sealed = base64.b64decode(encoded, validate=True)
            if len(sealed) <= _NONCE_BYTES + _TAG_BYTES or base64.b64encode(sealed) != encoded:
                return None, None
        else:
            return None, None

        # Stream untrusted attachment data. Authenticate the boundary and all retained frames.
        remaining = 10 + size - file.tell()
        if remaining < 0:
            return None, None
        id3 = hashlib.sha256(header)
        while remaining:
            chunk = file.read(min(65536, remaining))
            if not chunk:
                return None, None
            id3.update(chunk)
            remaining -= len(chunk)
        digest = hashlib.sha256()
        for chunk in iter(lambda: file.read(65536), b''):
            digest.update(chunk)
        aad = _payload(int(version), app_id, language, digest.hexdigest(), id3.hexdigest())
        if version == b'1':
            expected = hmac.new(key, aad, hashlib.sha256).hexdigest().encode()
            return (language if hmac.compare_digest(signature, expected) else None), None

        text = _cipher(key).decrypt(sealed[:_NONCE_BYTES], sealed[_NONCE_BYTES:], aad).decode('utf-8')
        return (language if language in supported else None), text
    except (InvalidTag, ValueError):
        return None, None
    finally:
        file.seek(0)
