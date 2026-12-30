"""GitHub credentials and REST quota monitoring for Seenical."""
import hashlib
import logging
import os
import re
import time


class PublicationRateLimited(Exception):
    """Let the worker reschedule after releasing the publication lock."""


def retry_delay(headers):
    def seconds(name):
        value = headers.get(name)
        return int(value) if isinstance(value, str) and re.fullmatch(r'[0-9]{1,12}', value) else 0

    delay = seconds('Retry-After')
    if headers.get('X-RateLimit-Remaining') == '0':
        delay = max(delay, seconds('X-RateLimit-Reset') - int(time.time()) + 1)
    return delay or 60


def quota_scope(authorization):
    token = authorization.partition(' ')[2].strip() if isinstance(authorization, str) else ''
    if not token:
        return 'anonymous'
    if token == os.getenv('GITHUB_HOSTING_TOKEN', '').strip():
        return 'legacy'
    if token == os.getenv('SEENICAL_GITHUB_HOSTING_TOKEN', '').strip():
        return 'seenical'
    # Separate customer credentials in Redis only. Never include this suffix in alerts.
    return 'custom:' + hashlib.sha256(token.encode()).hexdigest()[:16]


def legacy_org():
    return os.getenv('GITHUB_HOSTING_ORG', '')


def configured_org(owner):
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9-]{0,38}', owner):
        return ''
    for org in (legacy_org(), os.getenv('SEENICAL_GITHUB_HOSTING_ORG', '')):
        if org and owner.lower() == org.lower():
            return org
    return ''


def token_for(owner):
    """An existing repository always uses its own organization, never the default for new ones."""
    org = configured_org(owner)
    if not org:
        return ''
    key = 'GITHUB_HOSTING_TOKEN' if org == legacy_org() else 'SEENICAL_GITHUB_HOSTING_TOKEN'
    return os.getenv(key, '').strip()


def creation_org(seenical):
    org = legacy_org()
    if seenical:
        target = os.getenv('SEENICAL_GITHUB_HOSTING_ORG', '')
        if target or os.getenv('SEENICAL_GITHUB_HOSTING_TOKEN'):
            if target.lower() == org.lower():
                return ''
            org = target
    return org if token_for(org) else ''


def rate_limited(source, status, headers, read_error, authorization=None):
    """Observe existing responses. An exhausted but successful request still succeeds."""
    remaining = headers.get('X-RateLimit-Remaining')
    limited = status == 429 or (status == 403 and (
        remaining == '0' or str(headers.get('Retry-After', '')).isdigit()))
    if status == 403 and not limited:
        # GitHub can report secondary limits only in the error message.
        try:
            limited = b'rate limit' in read_error().lower()
        except Exception:
            pass  # Keep the original HTTP error if the bounded body cannot be read.
    if limited:
        logging.warning('GitHub API rate limited source=%s status=%s', source, status)
    if not limited and remaining != '0':
        try:
            if int(remaining) * 10 > int(headers.get('X-RateLimit-Limit')):
                return False
        except (TypeError, ValueError):
            return False
    from lanying_background_usage import github_quota
    github_quota(source, headers, limited, quota_scope(authorization))
    return limited


def observe_site(response, *, publishing=False):
    headers = getattr(response, 'headers', {})
    request_headers = getattr(getattr(response, 'request', None), 'headers', {})
    limited = rate_limited('site', response.status_code, headers, lambda: response.content[:1024],
                           request_headers.get('Authorization'))
    if limited and publishing:
        error = PublicationRateLimited('GitHub API rate limit reached. Please try again later.')
        error.retry_after = retry_delay(headers)
        raise error
    return limited
