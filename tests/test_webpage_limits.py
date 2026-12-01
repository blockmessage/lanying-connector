"""Exercise admission against a shared, atomic Redis command model."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import threading
import unittest
from unittest import mock

from redis.exceptions import ConnectionError, TimeoutError

import lanying_webpage_limits as limits


class RedisState:
    def __init__(self):
        self.now = 6000
        self.values = {}
        self.expires = {}
        self.lock = threading.RLock()

    def command(self, name, *args):
        with self.lock:
            key = args[0]
            if self.expires.get(key, float('inf')) <= self.now:
                self.values.pop(key, None)
                self.expires.pop(key, None)
            if name == 'incr':
                self.values[key] = self.values.get(key, 0) + 1
                return self.values[key]
            if name == 'expire':
                if key not in self.values:
                    return False
                self.expires[key] = self.now + args[1]
                return True
            members = self.values.get(key, {})
            if name == 'zadd':
                members.update(args[1])
                self.values[key] = members
                return 1
            if name == 'zcard':
                return len(members)
            if name == 'zremrangebyscore':
                removed = [token for token, score in members.items() if score <= args[2]]
            elif name == 'zrem':
                removed = [token for token in args[1:] if token in members]
            else:
                raise AssertionError(name)
            for token in removed:
                del members[token]
            if not members:
                self.values.pop(key, None)
                self.expires.pop(key, None)
            return len(removed)


class RedisClient:
    def __init__(self, state):
        self.state = state

    def time(self):
        return self.state.now, 0

    def zrem(self, *args):
        return self.state.command('zrem', *args)

    def pipeline(self, transaction=True):
        if not transaction:
            raise AssertionError('Admission must use atomic EXEC')
        return Pipeline(self.state)


class Pipeline:
    def __init__(self, state):
        self.state = state
        self.commands = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def __getattr__(self, name):
        if name not in {'incr', 'expire', 'zremrangebyscore', 'zadd', 'zcard'}:
            raise AttributeError(name)

        def queue(*args):
            self.commands.append((name, args))
            return self
        return queue

    def execute(self):
        with self.state.lock:
            return [self.state.command(name, *args) for name, args in self.commands]


class WebpageLimitTests(unittest.TestCase):
    def setUp(self):
        self.state = RedisState()
        # Each permit uses a different client, sharing only the Redis server.
        self.clients = mock.patch.object(limits, 'StrictRedis', side_effect=lambda **kwargs: RedisClient(self.state))
        self.clients.start()
        self.addCleanup(self.clients.stop)
        self.slots = threading.BoundedSemaphore(100)
        worker = mock.patch.object(limits, '_worker_slots', self.slots)
        worker.start()
        self.addCleanup(worker.stop)

    def active(self):
        return {key: dict(value) for key, value in self.state.values.items() if key.endswith(':active')}

    def assert_limit(self, app='app', code='webpage_busy', status=429):
        with self.assertRaises(limits.WebpageLimitError) as caught:
            with limits.permit(app):
                self.fail('A denied request must not run')
        self.assertEqual(code, caught.exception.code)
        self.assertEqual(status, caught.exception.status)
        return caught.exception

    def test_rate_is_shared_by_clients_and_resets_at_next_minute(self):
        for _ in range(limits.REQUESTS_PER_MINUTE):
            with limits.permit('app'):
                pass
        self.state.now += 59
        self.assertEqual(1, self.assert_limit(code='webpage_rate_limited').retry_after)
        with limits.permit('other-app'):
            pass
        self.state.now += 1
        with limits.permit('app'):
            pass
        self.assertFalse(self.active())
        for key in self.state.values:
            self.assertIn(key, self.state.expires)

    def test_app_concurrency_is_shared_and_other_apps_are_independent(self):
        with limits.permit('app'), limits.permit('app'):
            before = self.active()
            self.assert_limit()
            self.assertEqual(before, self.active())
            with limits.permit('other-app'):
                pass
        with limits.permit('app'):
            pass
        self.assertFalse(self.active())

    def test_global_concurrency_and_partial_reservation_cleanup(self):
        with ExitStack() as stack:
            for index in range(limits.GLOBAL_CONCURRENCY):
                stack.enter_context(limits.permit(str(index)))
            before = self.active()
            self.assert_limit('extra-app')
            self.assertEqual(before, self.active())
        self.assertFalse(self.active())

    def test_reader_exception_releases_both_reservations(self):
        with self.assertRaisesRegex(RuntimeError, 'reader failed'):
            with limits.permit('app'):
                raise RuntimeError('reader failed')
        self.assertFalse(self.active())
        with limits.permit('app'):
            pass

    def test_redis_failure_denies_admission_and_releases_local_slot(self):
        with mock.patch.object(limits, '_worker_slots', threading.BoundedSemaphore(1)), \
                mock.patch.object(limits, 'StrictRedis', side_effect=ConnectionError('secret-redis-url')):
            for _ in range(3):
                with self.assertLogs(level='WARNING') as logs:
                    error = self.assert_limit(code='webpage_unavailable', status=503)
                self.assertNotIn('secret-redis-url', str(error) + str(logs.output))

    def test_lost_exec_reply_removes_written_reservation(self):
        execute = Pipeline.execute

        def lost_reply(pipe):
            result = execute(pipe)
            if any(name == 'zadd' for name, _ in pipe.commands):
                raise TimeoutError('reply lost after EXEC')
            return result

        with mock.patch.object(Pipeline, 'execute', lost_reply), self.assertLogs(level='WARNING'):
            self.assert_limit(code='webpage_unavailable', status=503)
        self.assertFalse(self.active())

    def test_release_failure_is_logged_and_lease_reclaims_capacity(self):
        with mock.patch.object(RedisClient, 'zrem', side_effect=TimeoutError('unavailable')), \
                self.assertLogs(level='WARNING') as logs:
            with limits.permit('app'), limits.permit('app'):
                pass
        self.assertTrue(any('release failed' in log for log in logs.output))
        self.assert_limit()
        self.state.now += limits.LEASE_SECONDS
        with limits.permit('app'):
            pass
        self.assertFalse(self.active())

    def test_expired_owner_cannot_remove_a_new_request(self):
        old = limits.permit('app')
        old.__enter__()
        self.addCleanup(old.__exit__, None, None, None)
        self.state.now += limits.LEASE_SECONDS
        with limits.permit('app'), limits.permit('app'):
            before = self.active()
            old.__exit__(None, None, None)
            self.assertEqual(before, self.active())
            self.assert_limit()

    def test_local_bound_is_held_even_after_distributed_lease_expires(self):
        with mock.patch.object(limits, '_worker_slots', threading.BoundedSemaphore(2)):
            with limits.permit('app'), limits.permit('other-app'):
                self.state.now += limits.LEASE_SECONDS + 1
                with mock.patch.object(limits, 'StrictRedis') as client:
                    self.assert_limit('third-app')
                    client.assert_not_called()
            with limits.permit('third-app'):
                pass

    def concurrent_attempts(self, app_for_index, expected):
        size = 40
        barrier = threading.Barrier(size)
        finished = threading.Condition()
        release = threading.Event()
        counts = {'attempted': 0, 'accepted': 0}

        def attempt(index):
            barrier.wait(timeout=5)
            entered = False
            try:
                with limits.permit(app_for_index(index)):
                    entered = True
                    with finished:
                        counts['accepted'] += 1
                        counts['attempted'] += 1
                        finished.notify_all()
                    if not release.wait(5):
                        raise AssertionError('Test did not release active requests')
            except limits.WebpageLimitError as error:
                self.assertEqual(429, error.status)
            finally:
                if not entered:
                    with finished:
                        counts['attempted'] += 1
                        finished.notify_all()

        with ThreadPoolExecutor(max_workers=size) as executor:
            futures = [executor.submit(attempt, index) for index in range(size)]
            try:
                with finished:
                    self.assertTrue(finished.wait_for(lambda: counts['attempted'] == size, timeout=5))
                self.assertEqual(expected, counts['accepted'])
            finally:
                release.set()
            for future in futures:
                future.result(timeout=5)
        self.assertFalse(self.active())

    def test_simultaneous_clients_cannot_over_admit_an_app(self):
        self.concurrent_attempts(lambda _: 'app', limits.APP_CONCURRENCY)

    def test_simultaneous_apps_cannot_over_admit_globally(self):
        self.concurrent_attempts(str, limits.GLOBAL_CONCURRENCY)


if __name__ == '__main__':
    unittest.main()
