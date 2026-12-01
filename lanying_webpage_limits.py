"""Admission limits for public webpage reads; Redis commands only, no Lua."""

from contextlib import contextmanager
import logging
import os
import threading
import uuid

from redis import ConnectionPool, StrictRedis
from redis.exceptions import RedisError


REQUESTS_PER_MINUTE = 30
APP_CONCURRENCY = 2
GLOBAL_CONCURRENCY = 20
LEASE_SECONDS = 120
KEY_PREFIX = 'lanying_connector:webpage'

# This is a worker safety bound, not the cross-node application quota. Keep it
# held even if system DNS outlives the Redis lease. Production has 10 threads
# per worker; at most two can be occupied by webpage reads/admission/cleanup.
_worker_slots = threading.BoundedSemaphore(2)
# Separate bounded I/O from other Redis users, which have no socket timeout.
_pool = ConnectionPool.from_url(
    os.getenv('LANYING_CONNECTOR_REDIS_SERVER', 'redis://localhost:6379'),
    socket_connect_timeout=1, socket_timeout=1, retry_on_timeout=False,
    max_connections=10,
)


class WebpageLimitError(Exception):
    def __init__(self, status, code, message, retry_after):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.retry_after = retry_after


def _busy():
    return WebpageLimitError(429, 'webpage_busy',
                             'Too many webpages are being read. Try again shortly.', 1)


def _reserve(redis, key, token, now, limit):
    # EXEC keeps expiry cleanup, insertion and counting atomic on this key.
    # A rejected reservation is removed by the caller's finally block. Other
    # requests may briefly see it and be rejected too; they never wait in a queue.
    with redis.pipeline(transaction=True) as pipe:
        pipe.zremrangebyscore(key, '-inf', now)
        pipe.zadd(key, {token: now + LEASE_SECONDS})
        pipe.zcard(key)
        pipe.expire(key, LEASE_SECONDS * 2)
        return pipe.execute()[2] <= limit


@contextmanager
def permit(app_id):
    if not _worker_slots.acquire(blocking=False):
        raise _busy()
    reserved = []
    try:
        try:
            redis = StrictRedis(connection_pool=_pool)
            token = uuid.uuid4().hex
            # Redis time makes the windows/leases consistent across nodes.
            now = int(redis.time()[0])
            rate_key = f'{KEY_PREFIX}:app:{app_id}:minute:{now // 60}'
            with redis.pipeline(transaction=True) as pipe:
                pipe.incr(rate_key)
                pipe.expire(rate_key, 120)
                count = pipe.execute()[0]
            if count > REQUESTS_PER_MINUTE:
                raise WebpageLimitError(429, 'webpage_rate_limited',
                                        'Too many webpage requests. Try again later.', 60 - now % 60)
            for key, limit in (
                (f'{KEY_PREFIX}:app:{app_id}:active', APP_CONCURRENCY),
                (f'{KEY_PREFIX}:global:active', GLOBAL_CONCURRENCY),
            ):
                # Include the key BEFORE EXEC: a timeout may mean the write
                # succeeded but its reply was lost. Only remove our own UUID.
                reserved.append(key)
                if not _reserve(redis, key, token, now, limit):
                    raise _busy()
        except RedisError as error:
            logging.warning('Webpage admission unavailable | error_type:%s', type(error).__name__)
            raise WebpageLimitError(503, 'webpage_unavailable',
                                    'Webpage reading is temporarily unavailable. Try again later.', 5) from None
        yield
    finally:
        try:
            for key in reversed(reserved):
                try:
                    redis.zrem(key, token)
                except RedisError as error:
                    # The lease will reclaim this reservation after a crash or
                    # Redis outage. Never delete somebody else's reservation.
                    logging.warning('Webpage reservation release failed | error_type:%s', type(error).__name__)
        finally:
            _worker_slots.release()
