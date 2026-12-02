"""Time-limited proof for one tenant, App, site and custom hostname."""
import json
import secrets
import time

import dns.exception
import dns.resolver


TTL = 24 * 60 * 60
PREFIX = 'lanying_connector:domain_proof:'


def txt_values(host):
    try:
        answers = dns.resolver.resolve(host.rstrip('.') + '.', 'TXT', lifetime=4)
    except (dns.resolver.NXDOMAIN, dns.resolver.NoAnswer):
        return set()
    except dns.exception.DNSException:
        return None
    return {b''.join(record.strings) for record in answers}


def index_key(tenant, app):
    return f'{PREFIX}applications:{tenant}:{app}'


def application_key(tenant, app, site, domain):
    return f'{PREFIX}request:{tenant}:{app}:{site}:{domain}'


def submissions_key(app):
    return f'{PREFIX}submitted:{app}'


def submitted_state(target):
    return {'site_id': target['site_id'], 'domain_name': target['domain_name'], 'scope': target['scope'],
            'state': 'verify_domain_owner', 'binding_submitted': True, 'query_retry': True,
            'records': [], 'notice': target['notice']}


class ProviderAccountError(Exception):
    """Alibaba Cloud requires the CDN account owner to resolve an account issue."""


def public_state(attempt):
    fields = ('site_id', 'domain_name', 'scope', 'expires_at', 'records', 'query_retry')
    data = {field: attempt[field] for field in fields}
    data['notice'] = attempt.get('notice', '')
    data['root_domain'] = attempt.get('root', '')
    data['state'] = 'verify_domain_owner'
    if data['records']:
        # Preserve the existing single-record response for older Consoles.
        data.update(data['records'][0])
    return data


def pending(redis, tenant, app):
    index = index_key(tenant, app)
    now = int(time.time())
    redis.zremrangebyscore(index, '-inf', now)
    keys = redis.zrange(index, 0, -1)
    attempts = [json.loads(value) for value in redis.mget(keys) if value] if keys else []
    rows = {(item['site_id'], item['domain_name']): public_state(item) for item in attempts}
    for raw in redis.hvals(submissions_key(app)):
        target = json.loads(raw)
        if target['tenant'] == str(tenant):
            rows[target['site_id'], target['domain_name']] = submitted_state(target)
    return list(rows.values())


def save(redis, key, attempt):
    with redis.pipeline() as pipe:
        pipe.set(key, json.dumps(attempt))
        pipe.expireat(key, attempt['expires_at'])
        pipe.execute()


def pending_result(redis, key, attempt, notice=''):
    attempt['notice'] = notice
    save(redis, key, attempt)
    return {'result': 'ok', 'data': public_state(attempt)}


def check(redis, cdn, tenant, app, site, domain, region):
    """Called under the App and hostname locks, before any CDN binding."""
    key = application_key(tenant, app, site, domain)
    value = redis.get(key)
    if value:
        attempt = json.loads(value)
    else:
        expires = int(time.time()) + TTL
        attempt = dict(site_id=site, domain_name=domain, scope=region, expires_at=expires,
                       token=secrets.token_hex(24), records=[], query_retry=True)
        index = index_key(tenant, app)
        with redis.pipeline() as pipe:
            pipe.set(key, json.dumps(attempt), ex=TTL)
            pipe.zadd(index, {key: expires})
            pipe.expire(index, TTL)
            # The provider may time out before it tells us the verification root.
            # Index suffixes on admission so sibling requests already count.
            labels = domain.split('.')
            for start in range(len(labels) - 1):
                scope_index = PREFIX + 'scope:' + '.'.join(labels[start:])
                pipe.zremrangebyscore(scope_index, '-inf', expires - 2 * TTL)
                pipe.zadd(scope_index, {attempt['token']: expires})
                pipe.expire(scope_index, 2 * TTL)
            pipe.execute()
    approved = {'result': 'ok', 'data': {'success': True}, 'attempt': attempt}
    attempt['scope'] = region
    attempt['query_retry'] = True

    def waiting(notice=''):
        return pending_result(redis, key, attempt, notice)

    try:
        info = cdn.describe_domain_verify_data(domain)
    except ProviderAccountError:
        return waiting('domain_provider_account_exception')
    except PermissionError:
        return waiting('domain_provider_access_denied')
    if info['result'] != 'ok':
        return waiting()
    record = info['data']
    root = record['root_domain'].lower().rstrip('.')
    if not root or not (domain == root or domain.endswith('.' + root)):
        return waiting()
    host = record['verify_key'].lower().rstrip('.')
    if host == '@':
        host = root
    elif host != root and not host.endswith('.' + root):
        host += '.' + root
    provider_record = dict(kind='aliyun', verify_key=record['verify_key'], verify_code=record['verify_code'])
    name = '_seenical.' + domain
    own_record = dict(kind='seenical', verify_key=name[:-(len(root) + 1)],
                      verify_code='seenical_verify=' + attempt['token'])
    scope_key = PREFIX + 'scope:' + root
    # Keep history for two request lifetimes: an overlapping application can
    # expire before this one finishes. A refresh reuses the original token.
    def sole_applicant():
        start = attempt['expires_at'] - TTL
        return redis.zcount(scope_key, f'({start}', '+inf') == 1

    token = attempt['token']
    if attempt.get('root') != root:
        attempt.pop('baseline', None)
    attempt['root'] = root
    try:
        verified = cdn.verify_domain_owner(domain)
    except ProviderAccountError:
        return waiting('domain_provider_account_exception')
    except PermissionError:
        return waiting('domain_provider_access_denied')
    if verified is None:
        return waiting()
    fingerprint = [host, record['verify_code']]
    if not attempt.get('observed'):
        if not verified and sole_applicant():
            values = txt_values(host)
            if values is None:
                return waiting()
            if not values:
                attempt['baseline'] = fingerprint
        attempt['observed'] = True

    attributed = scope_key + ':attributed'
    eligible = (attempt.get('baseline') == fingerprint and sole_applicant()
                and redis.get(attributed) in (None, token, token.encode()))
    attempt['records'] = [] if verified else [provider_record]
    if verified and eligible:
        values = txt_values(host)
        if values is None:
            return waiting()
        if record['verify_code'].encode() not in values:
            attempt['records'] = [provider_record]
            attempt['query_retry'] = False
            return waiting('wait_dns')
        if time.time() < attempt['expires_at'] and sole_applicant():
            # Attribute this provider proof once, including retries of this application.
            if redis.set(attributed, token, nx=True) or redis.get(attributed) in (token.encode(), token):
                return approved
        eligible = False
    if not eligible:
        attempt['records'].append(own_record)
        if verified:
            values = txt_values(name)
            if values is None:
                return waiting()
            if own_record['verify_code'].encode() in values and time.time() < attempt['expires_at']:
                return approved
    attempt['query_retry'] = False
    return waiting()
