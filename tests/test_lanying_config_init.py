import unittest
from unittest import mock
from types import SimpleNamespace

import lanying_config


class _Meta:
    key = b'/apps/app-1.lanying_connector'


class _EtcdClient:
    def __init__(self, fail=False):
        self.fail = fail
        self.watch = None

    def get_prefix_response(self, prefix):
        if self.fail:
            raise RuntimeError('etcd unavailable')
        return SimpleNamespace(header=SimpleNamespace(revision=41),
                               kvs=[SimpleNamespace(key=_Meta.key, value=b'{"product_id":7002}')])

    def add_watch_prefix_callback(self, prefix, callback, start_revision):
        self.watch = (prefix, callback, start_revision)


class LanyingConfigInitTests(unittest.TestCase):
    def setUp(self):
        self.addCleanup(mock.patch.stopall)
        mock.patch.object(lanying_config.threading, 'Thread').start()
        mock.patch.object(lanying_config, '_watch_lost', lanying_config.threading.Event()).start()
        self.old_mode = lanying_config.mode
        self.old_etcd = lanying_config.etcd
        self.old_prefix = lanying_config.prefix
        self.old_configs = dict(lanying_config.configs)
        lanying_config.mode = 'env'
        lanying_config.etcd = None
        lanying_config.prefix = '/apps/'
        lanying_config.configs.clear()

    def tearDown(self):
        lanying_config.mode = self.old_mode
        lanying_config.etcd = self.old_etcd
        lanying_config.prefix = self.old_prefix
        lanying_config.configs.clear()
        lanying_config.configs.update(self.old_configs)

    def test_init_loads_config_and_registers_watch(self):
        client = _EtcdClient()
        with mock.patch.dict('os.environ', {
                'LANYING_CONNECTOR_ETCD_SERVER': 'etcd',
                'LANYING_CONNECTOR_ETCD_PORT': '2379'}, clear=False), mock.patch.object(
                lanying_config.etcd3, 'client', return_value=client):
            lanying_config.init()

        self.assertIs(client, lanying_config.etcd)
        self.assertEqual('etcd', lanying_config.mode)
        self.assertEqual(7002, lanying_config.configs[
            '/apps/app-1.lanying_connector']['product_id'])
        self.assertEqual(('/apps/', 42), (client.watch[0], client.watch[2]))

    def test_watch_loss_denies_cached_key_until_resnapshot_and_resubscription(self):
        client = _EtcdClient()
        key = lanying_config.prefix + 'a.' + lanying_config.AI_ASSIST_AUTH
        snapshot = client.get_prefix_response('/apps/')
        snapshot.kvs.append(SimpleNamespace(key=key.encode(), value=b'"old"'))
        client.get_prefix_response = mock.Mock(return_value=snapshot)
        lost = lanying_config._load_watch(client)
        first_callback = client.watch[1]
        self.assertEqual('old', lanying_config.get_config('a', lanying_config.AI_ASSIST_AUTH, None))
        first_callback(RuntimeError('watch disconnected'))
        self.assertIsNone(lanying_config.get_config('a', lanying_config.AI_ASSIST_AUTH, None))
        snapshot.kvs.pop()
        snapshot.header.revision = 88
        client.get_prefix_response.side_effect = [RuntimeError('unavailable'), snapshot]
        with mock.patch.object(lanying_config.time, 'sleep') as backoff, mock.patch.object(
                lanying_config.threading.Event, 'wait', autospec=True,
                side_effect=lambda event: event is lost):
            lanying_config._recover_watch(client, lost)
        backoff.assert_called_once()
        self.assertEqual(89, client.watch[2])
        self.assertFalse(lanying_config._watch_lost.is_set())
        self.assertIsNone(lanying_config.get_config('a', lanying_config.AI_ASSIST_AUTH, None))
        put = mock.Mock(spec=lanying_config.etcd3.events.PutEvent, key=key.encode(), value=b'"new"')
        update = SimpleNamespace(events=[put])
        first_callback(update)
        self.assertIsNone(lanying_config.get_config('a', lanying_config.AI_ASSIST_AUTH, None))
        client.watch[1](update)
        self.assertEqual('new', lanying_config.get_config('a', lanying_config.AI_ASSIST_AUTH, None))
        first_callback(RuntimeError('old watch'))
        self.assertFalse(lanying_config._watch_lost.is_set())

    def test_plan_reopen_preserves_real_deduction_failures(self):
        lanying_config.mode = 'etcd'
        base = '/apps/a.lanying_connector'
        with mock.patch.dict(lanying_config.configs, {base: {'product_id': 7001}}):
            self.assertFalse(lanying_config.message_plan_closed('a'))
            lanying_config.configs[base + '.enable_ai_assist'] = False
            self.assertTrue(lanying_config.get_lanying_connector_deduct_failed('a'))
            lanying_config.configs[base + '.enable_ai_assist'] = True
            self.assertFalse(lanying_config.get_lanying_connector_deduct_failed('a'))
            for flag in ('deduct_failed', 'new_deduct_failed'):
                with mock.patch.dict(lanying_config.configs, {base + '.' + flag: True}):
                    self.assertTrue(lanying_config.get_lanying_connector_deduct_failed('a'))

    def test_failed_init_can_be_retried(self):
        failing_client = _EtcdClient(fail=True)
        working_client = _EtcdClient()
        with mock.patch.dict('os.environ', {
                'LANYING_CONNECTOR_ETCD_SERVER': 'etcd',
                'LANYING_CONNECTOR_ETCD_PORT': '2379'}, clear=False), mock.patch.object(
                lanying_config.etcd3, 'client',
                side_effect=[failing_client, working_client]):
            with self.assertRaises(RuntimeError):
                lanying_config.init()
            self.assertIsNone(lanying_config.etcd)
            lanying_config.init()

        self.assertIs(working_client, lanying_config.etcd)

    def test_generic_error_message_uses_configured_text_or_existing_default(self):
        default = '抱歉，因为某些无法说明的原因，我暂时无法回答你的问题。'
        with mock.patch.dict('os.environ', {}, clear=True):
            self.assertEqual(default, lanying_config.get_message_404('app-1'))
            for value in ('自定义异常回复', '  '):
                with mock.patch.dict('os.environ', {'LANYING_CONNECTOR_MESSAGE_404': value}):
                    self.assertEqual(value if value.strip() else default, lanying_config.get_message_404('app-1'))
        lanying_config.mode = 'etcd'
        lanying_config.configs['/apps/app-1.lanying_connector'] = {'lanying_connector_message_404': '当前应用的回复'}
        self.assertEqual('当前应用的回复', lanying_config.get_message_404('app-1'))
        self.assertEqual(default, lanying_config.get_message_404('app-2'))


if __name__ == '__main__':
    unittest.main()
