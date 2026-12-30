import os
import unittest
from unittest import mock

import lanying_seenical_region as region


class RegionTest(unittest.TestCase):
    @mock.patch.dict(os.environ, LANYING_CONNECTOR_ACCESS_TOKEN='test-region-key',
                     LANYING_BUTLER_ENDPOINT='https://example.invalid')
    @mock.patch.object(region.time, 'time', return_value=1700000000)
    @mock.patch.object(region.requests, 'post')
    def test_scoped_signature_and_closed_failure(self, post, clock):
        post.return_value.status_code = 200
        post.return_value.json.return_value = {'workspace_region': 'CN', 'allow_mainland': True}
        self.assertTrue(region.policy('app')['allow_mainland'])
        post.assert_called_once_with('https://example.invalid/callback/seenical/region/app', headers={
            'X-Region-Time': '1700000000',
            'X-Region-Signature': 'e11008001acdfdb7e4682aaa624e101b5453750b6caf7a0ae7db2dc1146d3bcf'
        }, timeout=5, allow_redirects=False)
        post.return_value.json.return_value = {'allow_mainland': 'true'}
        self.assertEqual({}, region.policy('app'))
        post.return_value.status_code = 403
        self.assertEqual({}, region.policy('app'))
        post.side_effect = region.requests.Timeout()
        self.assertEqual({}, region.policy('app'))
