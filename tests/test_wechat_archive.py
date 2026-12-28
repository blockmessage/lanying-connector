import unittest
from datetime import datetime

from lanying_wechat_archive import receipt, render, window


def epoch(local):
    return int(datetime.fromisoformat(local + '+08:00').timestamp())


class ArchiveTest(unittest.TestCase):
    now = epoch('2028-02-29T23:58:00')

    def message(self, seq=1, binding='1', group='g1', now=None, **flags):
        data = dict(fromUser='sensitive-id', fromGroup=group, newMsgId=seq,
                    timestamp=self.now * 1000, wId='do-not-export')
        data.update(flags)
        parsed = dict(type='GROUPCHAT', content_type='TEXT', content='反馈\n**ok**')
        return receipt('app', binding, data, parsed, now or self.now, 'day')

    def test_beijing_period_and_change(self):
        end = epoch('2028-03-01T00:00:00')
        for period, start in [('hour','2028-02-29T23:00:00'), ('day','2028-02-29T00:00:00'),
                              ('month','2028-02-01T00:00:00')]:
            self.assertEqual(window(self.now, period), (epoch(start), end))
            self.assertEqual(window(end, period)[0], end)
            self.assertEqual(window(self.now, period, self.now-1), (self.now-1, end))

    def test_message_identity_survives_rollover_and_reconnect(self):
        msg = self.message()
        late = self.message(now=self.now + 500, wId='new')
        self.assertEqual(msg['ref'], late['ref'])
        self.assertNotEqual(msg['start'], late['start'])
        for other in (self.message(group='g2'), self.message(binding='2')):
            self.assertNotEqual(msg['ref'], other['ref'])
            with self.assertRaises(ValueError):
                list(render([msg, other], 2048))
        self.assertIsNone(receipt('app', '1', {'self': True}, {}, self.now, 'day'))

    def test_deduplicate_and_split_by_bytes(self):
        a, b = self.message(), self.message(2)
        [(name, data)] = render([a, a], 2048)
        self.assertNotIn('sensitive-id', data.decode())
        self.assertNotIn('do-not-export', name + data.decode())
        self.assertIn('共 1 条', data.decode())
        self.assertEqual(list(render([], 2048)), [])
        pair = list(render([a, b], len(data)))
        self.assertEqual(len(pair), 2)
        self.assertEqual(pair, list(render([b, a], len(data))))
        self.assertTrue(all(len(raw) <= len(data) for _, raw in pair))
        with self.assertRaises(ValueError):
            list(render([a], len(data)-1))
