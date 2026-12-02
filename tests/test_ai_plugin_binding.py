import copy
import importlib.util
import sys
import types
import unittest
from pathlib import Path
from unittest import mock


class PluginBindingTests(unittest.TestCase):
    def setUp(self):
        # Load the real plugin implementation without initializing external services.
        stubs = {name: types.ModuleType(name) for name in (
            'lanying_redis', 'lanying_embedding', 'lanying_config',
            'lanying_vendor', 'lanying_ai_capsule', 'lanying_chatbot',
            'lanying_utils', 'lanying_logging', 'lanying_agent_tools_storage')}
        for name in ('get_chatbot', 'get_chatbot_key', 'get_name_chatbot_id'):
            setattr(stubs['lanying_chatbot'], name, mock.Mock())
        path = Path(__file__).resolve().parents[1] / 'lanying_ai_plugin.py'
        spec = importlib.util.spec_from_file_location('plugin_binding_test', path)
        self.plugins = importlib.util.module_from_spec(spec)
        with mock.patch.dict(sys.modules, stubs):
            spec.loader.exec_module(self.plugins)
        self.redis = mock.Mock()
        self.plugins.lanying_redis.get_redis_connection = mock.Mock(return_value=self.redis)
        self.plugins.lanying_embedding.get_preset_names = mock.Mock(
            return_value=['first', 'second', 'third'])
        self.relation = {'first': ['target', 'other'], 'second': ['other']}
        self.original = copy.deepcopy(self.relation)
        self.plugins.get_ai_plugin_bind_relation = mock.Mock(
            side_effect=lambda app: copy.deepcopy(self.relation))
        self.plugins.set_ai_plugin_bind_relation = mock.Mock(side_effect=self.save_relation)
        self.plugins.get_ai_plugin = mock.Mock(
            side_effect=lambda app, plugin: {'name': plugin} if plugin in ['target', 'other'] else None)
        self.plugins._save_plugin_binding_revisions = mock.Mock(
            return_value={'result': 'ok', 'chatbot_ids': []})

    def save_relation(self, app, relation):
        self.relation = copy.deepcopy(relation)

    def assert_revision(self, affected_names):
        self.plugins._save_plugin_binding_revisions.assert_called_once_with(
            'app', self.original, affected_names)

    def test_binding_adds_and_removes_only_the_selected_plugin(self):
        result = self.plugins.bind_ai_plugin(
            'app', 'preset_name_list', 'target', ['second', 'third'])
        self.assertEqual('ok', result['result'])
        self.assertEqual({'first': ['other'], 'second': ['other', 'target'],
                          'third': ['target']}, self.relation)
        self.assert_revision({'first', 'second', 'third'})

    def test_empty_selection_unbinds_plugin(self):
        result = self.plugins.bind_ai_plugin('app', 'preset_name_list', 'target', [])
        self.assertEqual('ok', result['result'])
        self.assertEqual({'first': ['other'], 'second': ['other']}, self.relation)
        self.assert_revision({'first'})

    def test_unchanged_selection_does_not_duplicate_binding_or_mark_revision(self):
        result = self.plugins.bind_ai_plugin('app', 'preset_name_list', 'target', ['first'])
        self.assertEqual('ok', result['result'])
        self.assertEqual(self.original, self.relation)
        self.assert_revision(set())

    def test_plugin_list_branch_still_filters_missing_plugins(self):
        result = self.plugins.bind_ai_plugin(
            'app', 'plugin_list', 'second', ['target', 'missing'])
        self.assertEqual('ok', result['result'])
        self.assertEqual({'first': ['target', 'other'], 'second': ['target']}, self.relation)
        self.assert_revision({'second'})

    def test_deleting_empty_plugin_unbinds_it_before_deleting_metadata(self):
        self.plugins.list_ai_function_ids = mock.Mock(return_value=[])

        def delete_metadata(key):
            self.assertEqual({'first': ['other'], 'second': ['other']}, self.relation)

        self.redis.delete.side_effect = delete_metadata
        result = self.plugins.delete_ai_plugin('app', 'target')
        self.assertEqual('ok', result['result'])
        self.assert_revision({'first'})
        self.redis.delete.assert_called_once_with(self.plugins.get_ai_plugin_key('app', 'target'))
        self.redis.lrem.assert_called_once_with(
            self.plugins.get_ai_plugin_ids_key('app'), 1, 'target')


if __name__ == '__main__':
    unittest.main()
