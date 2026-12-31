import importlib.util
import json
import os
import pathlib
import sys
import types
import unittest
from unittest import mock

from requests.exceptions import RequestException
from sqlalchemy.exc import OperationalError


def load_agent_tools():
    module_name = "lanying_agent_tools_test"
    sys.modules.pop(module_name, None)
    stubs = {
        "requests": types.SimpleNamespace(RequestException=RequestException),
        "lanying_ai_plugin": types.SimpleNamespace(),
        "lanying_chatbot": types.SimpleNamespace(get_chatbot=lambda app_id, chatbot_id: None),
        "lanying_grow_ai": types.SimpleNamespace(
            ARTICLE_LANGUAGE_VALUES={"auto", "zh-hans", "en"},
            parse_keywords=lambda value: [line for line in value.splitlines() if line.strip()],
            get_task=lambda app_id, task_id: None,
            set_loop_conversation_binding=lambda app_id, task_id, value: {"result": "ok"}),
        "lanying_im_api": types.SimpleNamespace(
            get_group_info=lambda app_id, group_id: {},
            filter_group_member_ids=lambda app_id, group_id, user_ids: []),
        "lanying_agent_tools_storage": types.SimpleNamespace(
            append_agent_tool_audit_log=lambda value: {"result": "ok"},
            save_agent_tool_request_view=lambda value: {"result": "ok"},
            get_agent_tool_request_view=lambda app_id, request_id: None,
            list_seenical_conversation_bindings=lambda app_id: [],
            save_seenical_conversation_binding=lambda value: {"result": "ok"},
            deactivate_seenical_conversation_binding=lambda *args: {"result": "ok"},
            is_feature_enabled=lambda app_id, chatbot_id="": False,
            get_active_public_skill_catalog=lambda: None,
            get_public_skill_revision=lambda skill_id, revision: None,
            save_public_skill_catalog=lambda value: {"result": "ok"}),
        "lanying_redis": types.SimpleNamespace(),
        "lanying_vendor": types.SimpleNamespace(),
        "yaml": types.SimpleNamespace(safe_load=lambda value: {}),
    }
    old_modules = {name: sys.modules.get(name) for name in stubs}
    sys.modules.update(stubs)
    try:
        path = pathlib.Path(__file__).resolve().parents[1] / "lanying_agent_tools.py"
        spec = importlib.util.spec_from_file_location(module_name, path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    finally:
        for name, old_module in old_modules.items():
            if old_module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = old_module


class FakeRedis:
    def __init__(self):
        self.values = {}
        self.sets = {}

    def get(self, key):
        return self.values.get(key)

    def set(self, key, value, ex=None, nx=False):
        if nx and key in self.values:
            return False
        self.values[key] = value
        return True

    def setex(self, key, ttl, value):
        self.values[key] = value

    def delete(self, key):
        self.values.pop(key, None)

    def sadd(self, key, value):
        self.sets.setdefault(key, set()).add(value)

    def srem(self, key, value):
        self.sets.setdefault(key, set()).discard(value)

    def smembers(self, key):
        return self.sets.get(key, set())

    def pipeline(self, transaction=True):
        return self

    def watch(self, *keys):
        return None

    def unwatch(self):
        return None

    def multi(self):
        return None

    def execute(self):
        return []


class AgentToolsTest(unittest.TestCase):
    def setUp(self):
        self.module = load_agent_tools()
        self.redis = FakeRedis()

    def template_catalog(self):
        root = pathlib.Path(os.environ.get(
            "SEENICAL_SKILLS_TEST_ROOT", pathlib.Path(__file__).resolve().parents[2] / "seenical-skills"))
        manifest = (root / ".seenical/manifest.json").read_text()
        paths = sorted(path for path in (root / "skills").rglob("*") if path.is_file())
        files = {
            path.relative_to(root).as_posix(): (path.read_text(), "sha")
            for path in paths
        }
        config = {
            "repository_url": "https://github.com/seenical/skills",
            "owner": "seenical", "repo": "skills", "ref": "main",
            "manifest_path": ".seenical/manifest.json",
        }
        with mock.patch.object(
                self.module, "_github_file",
                side_effect=lambda owner, repo, path, ref, token, limit: files[path]):
            return self.module._normalize_public_skill_catalog(
                config, "a" * 40, manifest, "manifest-sha",
                {".seenical/manifest.json", *files.keys()})

    def activate_catalog(self):
        catalog = self.template_catalog()
        self.redis.set(self.module.PUBLIC_CATALOG_CACHE_KEY, json.dumps(catalog))
        return catalog

    def bind_app(self, app_id="app", user_id="22"):
        with mock.patch.object(self.module, "_redis", return_value=self.redis):
            result = self.module.sync_im_binding_projection(app_id, {
                "status": "BOUND", "im_user_id": user_id, "revision": 1
            })
        self.assertEqual("ok", result["result"])

    def test_template_loads_dynamic_butler_tools(self):
        catalog = self.template_catalog()
        skill = catalog["skills"][0]
        self.assertEqual(3, len(catalog["skills"]))
        self.assertEqual("seenical-api", skill["skill_id"])
        self.assertEqual("知见API", skill["name_zh"])
        self.assertEqual("Seenical API", skill["name_en"])
        self.assertIn("Butler APIs", skill["description_en"])
        self.assertIn("name: seenical-api", skill["skill_markdown"])
        self.assertEqual("butler_api", skill["runtime"]["type"])
        self.assertEqual(set(skill["required_tools"]), {tool["tool_id"] for tool in skill["tools"]})
        self.assertEqual("/app/grow_ai/configure_task",
                         next(tool for tool in skill["tools"] if tool["tool_id"] == "seenical.plan.update")["request"]["path"])
        schedule = next(
            tool for tool in skill["tools"]
            if tool["tool_id"] == "seenical.plan.schedule")
        self.assertEqual(["task_id", "schedule"], schedule["parameters"]["required"])
        domain = next(
            tool for tool in skill["tools"]
            if tool["tool_id"] == "seenical.site.domain.create")
        self.assertEqual("destructive", domain["risk"])
        self.assertEqual(["site_id", "domain_name"], domain["parameters"]["required"])
        domain_check = next(
            tool for tool in skill["tools"]
            if tool["tool_id"] == "seenical.site.domain.check")
        self.assertEqual("write", domain_check["risk"])
        plan_update = next(
            tool for tool in skill["tools"]
            if tool["tool_id"] == "seenical.plan.update")
        title_pool = plan_update["parameters"]["properties"]["keywords"]
        self.assertIn("article-title pool", title_pool["description"])
        self.assertIn("replaces the whole pool", title_pool["description"])
        self.assertIn("Never store a requested title", plan_update["description"])
        self.assertIn("non-recurring plan is run manually again",
                      plan_update["parameters"]["properties"]["title_reuse"]["description"])
        self.assertIn("GitBook navigation/SUMMARY directory",
                      plan_update["parameters"]["properties"]["target_summary_dir"]["description"])
        plan_run = next(
            tool for tool in skill["tools"]
            if tool["tool_id"] == "seenical.plan.run")
        self.assertIn("existing uploaded title file in file_list",
                      plan_run["description"])
        self.assertIn("Never put a requested article title",
                      skill["instructions"])
        self.assertIn("Never treat a choice number", skill["instructions"])
        self.assertIn("action marker such as A/B/C", skill["instructions"])
        self.assertIn("Before running a plan", skill["instructions"])
        plugin_functions = next(
            tool for tool in skill["tools"]
            if tool["tool_id"] == "seenical.plugin.functions.list")
        self.assertEqual(["plugin_id"], plugin_functions["parameters"]["required"])
        knowledge_documents = next(
            tool for tool in skill["tools"]
            if tool["tool_id"] == "seenical.knowledge.documents.list")
        self.assertEqual(["embedding_name"], knowledge_documents["parameters"]["required"])
        plugin_update = next(
            tool for tool in skill["tools"]
            if tool["tool_id"] == "seenical.plugin.update")
        self.assertIn("headers", plugin_update["parameters"]["properties"])
        self.module.validate_tool_arguments(plugin_update, {
            "plugin_id": "plugin-1",
            "headers": {"Authorization": "__MASKED_SENSITIVE_VALUE__"},
            "auth": {"type": "basic", "password": "replacement"},
        })
        self.assertGreater(len(skill["tools"]), 40)
        instruction_skills = {
            item["skill_id"]: item for item in catalog["skills"][1:]
        }
        self.assertEqual(
            {"seenical-console", "seenical-product-onboarding"},
            set(instruction_skills))
        self.assertTrue(all(item["runtime"] is None
                            and item["tools"] == []
                            and item["required_tools"] == []
                            for item in instruction_skills.values()))

    def test_legacy_public_skill_id_remains_active_during_catalog_upgrade(self):
        catalog = self.template_catalog()
        catalog["skills"][0]["skill_id"] = "seenical-console"
        self.redis.set(self.module.PUBLIC_CATALOG_CACHE_KEY, json.dumps(catalog))
        with mock.patch.object(self.module, "_redis", return_value=self.redis):
            self.assertEqual("seenical-console", self.module._official_skill()["skill_id"])

    def test_public_skill_detail_exposes_downloadable_markdown_only_in_detail(self):
        catalog = self.template_catalog()
        summary = self.module.public_catalog_view(catalog)
        self.assertNotIn("skill_markdown", summary["skills"][0])
        with mock.patch.object(self.module, "get_public_catalog", return_value=catalog):
            detail = self.module.public_skill_detail("seenical-api")
        self.assertEqual("ok", detail["result"])
        self.assertIn("name: seenical-api", detail["data"]["skill_markdown"])

    def test_writing_template_is_not_installable_and_invalid_sync_keeps_previous_catalog(self):
        m = self.module
        root = pathlib.Path(os.environ.get(
            "SEENICAL_SKILLS_TEST_ROOT", pathlib.Path(__file__).resolve().parents[2] / "seenical-skills"))
        # The public Skill fixtures can still be from before the template rollout.
        paths = {".seenical/manifest.json"}
        paths.update(p.relative_to(root).as_posix() for p in (root / "skills").rglob("*") if p.is_file())
        template = {m.WRITING_TEMPLATE_ROOT + name: "# fixture" for name in m.WRITING_TEMPLATE_FILES}
        entry = "templates/writing/SKILL.md.template"
        guide = "templates/writing/references/writing.md"
        template[entry] = (
            "---\nname: {{skill_id}}\ndescription: {{description}}\n---\n\n# {{skill_name}}\n"
            "[config](references/writing-config.json) [ontology](references/ontology.md#sources)")
        template[guide] = (
            "[publish](publishing.md) [external](https://example.org/) [here](#here)\n"
            "示例 `* [文章](wiki/product.md)` 和 `[示例](example.md)`\n"
            "```md\n* [文章](wiki/product.md)\n* [示例](example.md)\n````\n"
            "~~~~md\n~~~\n* [示例](example.md)\n~~~~~\n"
            "\n    * [示例](example.md)\n\n")
        paths.update(template)
        config = dict(owner="maxim-top", repo="seenical-skills", ref="main",
                      repository_url="https://github.com/maxim-top/seenical-skills",
                      manifest_path=".seenical/manifest.json")

        def read(owner, repo, path, ref, token, limit):
            self.assertEqual(commit.return_value, ref)
            return (template[path] if path in template else (root / path).read_text()), "sha"

        with mock.patch.object(m, "_public_repository_config", return_value=config), \
                mock.patch.object(m, "_redis", return_value=self.redis), \
                mock.patch.object(m, "_github_commit", return_value="a" * 40) as commit, \
                mock.patch.object(m, "_github_tree", return_value=paths) as tree, \
                mock.patch.object(m, "_github_file", side_effect=read):
            old = self.template_catalog()
            old.update(repository_url=config["repository_url"], ref=config["ref"])
            old.pop("writing_template", None)
            self.redis.set(m.PUBLIC_CATALOG_CACHE_KEY, json.dumps(old))
            self.assertEqual("ok", m.sync_public_catalog()["result"])
            catalog = m.public_catalog_view()
            self.assertEqual(3, len(catalog["skills"]))
            self.assertEqual("error", m.public_skill_detail("seenical-authoring")["result"])
            self.assertEqual(set(m.WRITING_TEMPLATE_FILES), set(catalog["writing_template"]["files"]))
            self.assertTrue(m.sync_public_catalog()["unchanged"])
            tree.assert_called_once()
            config.update(owner="lanying-ai", repository_url="https://github.com/lanying-ai/seenical-skills")
            # A partial migration must not replace a working catalog with a legacy one.
            commit.return_value = "b" * 40
            tree.return_value = paths - template.keys()
            with mock.patch.object(m.lanying_agent_tools_storage, "save_public_skill_catalog",
                                   return_value={"result": "ok"}) as save:
                result = m.sync_public_catalog()
                self.assertEqual("error", result["result"])
                self.assertIn("writing template missing", result["message"])
                save.assert_not_called()
            self.assertEqual(catalog, m.public_catalog_view())
            # The new repository may start from the very same commit as the original.
            commit.return_value = "a" * 40
            tree.return_value = paths
            with mock.patch.object(m.lanying_agent_tools_storage, "save_public_skill_catalog",
                                   side_effect=OperationalError("INSERT", {}, TimeoutError("write timeout"))):
                result = m.sync_public_catalog()
                self.assertEqual({"result": "error", "message": "failed to save public Skill catalog"}, result)
                self.assertEqual(catalog, m.public_catalog_view())
            self.assertEqual("ok", m.sync_public_catalog()["result"])
            catalog = m.public_catalog_view()
            self.assertEqual(config["repository_url"], m.get_public_catalog()["repository_url"])
            self.assertEqual(set(m.WRITING_TEMPLATE_FILES), set(catalog["writing_template"]["files"]))
            commit.return_value = "b" * 40
            for path, extra in ((entry, "{{session_title}}"), (entry, "[typo](references/ontolgy.md)"),
                                (guide, "[typo](publish.md)"),
                                (guide, "```md\nabc\n````\n[typo](publish.md)\n```md\ntext\n```\n")):
                with self.subTest(extra=extra), mock.patch.dict(template, {path: template[path] + extra}):
                    result = m.sync_public_catalog()
                    self.assertEqual("error", result["result"])
                    self.assertIn("invalid writing template", result["message"])
                    self.assertEqual(catalog, m.public_catalog_view())
            for missing in ({"templates/writing/references/ontology.md"},
                            {p for p in paths if p.startswith("templates/")}):
                tree.return_value = paths - missing
                self.assertEqual("error", m.sync_public_catalog()["result"])
                self.assertEqual(catalog, m.public_catalog_view())

    def test_writing_template_requires_trusted_source_and_fixed_files(self):
        m = self.module
        config = dict(owner="maxim-top", repo="seenical-skills", ref="main")
        paths = {m.WRITING_TEMPLATE_ROOT + name for name in m.WRITING_TEMPLATE_FILES}
        for override in ({"owner": "other"}, {"repo": "other"}, {"ref": "feature"},
                         {"owner": "lanying-ai", "repo": "other"}, {"owner": "lanying-ai", "ref": "feature"}):
            with self.assertRaisesRegex(ValueError, "untrusted"):
                m._read_writing_template({**config, **override}, "a"*40, paths, 1000)
        with self.assertRaisesRegex(ValueError, "unsupported"):
            m._read_writing_template(config, "a"*40, paths | {"templates/writing/.env"}, 1000)
        with mock.patch.object(m, "_github_file", return_value=("def broken(", "sha")):
            with self.assertRaisesRegex(ValueError, "invalid writing template script"):
                m._read_writing_template(config, "a"*40, paths, 1000)
        with mock.patch.object(m.requests, "get", create=True) as get:
            get.return_value.status_code = 200
            get.return_value.json.return_value = {"tree": [
                {"path": "templates/writing/scripts/prepare-materials.py", "type": "blob", "mode": "120000"}]}
            with self.assertRaisesRegex(ValueError, "links"):
                m._github_tree("maxim-top", "seenical-skills", "a"*40, "")

    def test_runtime_rejects_absolute_urls_headers_and_weakened_risk(self):
        runtime = json.dumps({
            "schema_version": 1, "skill_id": "seenical-console",
            "runtime": {"type": "butler_api", "version": 1, "authentication": "host_console_session"},
            "tools_files": ["references/api/content.json"]
        })
        base = {
            "tool_id": "seenical.test", "version": 1, "function_name": "seenical_test",
            "title": "Test", "description": "Test", "risk": "read",
            "parameters": {"type": "object", "properties": {}, "additionalProperties": False},
            "request": {"method": "GET", "path": "/app/grow_ai/get_task_list", "arguments": "query"},
            "result_fields": ["status"]
        }
        for mutate in [
            lambda tool: tool["request"].update(path="https://evil.example/app/test"),
            lambda tool: tool["request"].update(headers={"Authorization": "x"}),
            lambda tool: tool.update(risk="read", request={"method": "POST", "path": "/app/test", "arguments": "body"}),
            lambda tool: tool["parameters"]["properties"].update(token={"type": "string"}),
            lambda tool: tool.update(result_fields=["access_token"]),
            lambda tool: tool.update(result_fields=["unexpected"]),
        ]:
            tool = json.loads(json.dumps(base))
            mutate(tool)
            with self.subTest(tool=tool), self.assertRaises(ValueError):
                self.module._normalize_butler_runtime(runtime, {
                    "references/api/content.json": json.dumps({
                        "schema_version": 1, "tools": [tool], "definitions": {}
                    })
                }, "seenical-console")

    def test_capability_is_runtime_scoped_and_requires_bound_im_user(self):
        self.activate_catalog()
        self.bind_app()
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module, "is_feature_enabled", return_value=True):
            result = self.module.register_capabilities("app", {
                "subject_id": "11", "tenement_id": "2", "im_user_id": "22"
            }, {
                "schema_version": 1, "client_instance_id": "tab-a",
                "seenical_session_id": "session-a", "chatbot_id": "bot-a",
                "chatbot_ids": ["bot-a", "bot-b"],
                "conversation_type": "CHAT", "conversation_id": "22", "im_user_id": "22",
                "runtimes": [{"type": "butler_api", "version": 1}]
            })
        self.assertEqual("ok", result["result"])
        self.assertEqual("butler_api", result["data"]["runtimes"][0]["type"])
        self.assertEqual({"tab-a"}, self.redis.smembers(self.module.capability_index_key(
            "app", "bot-b", "CHAT", "22")))

    def test_binding_projection_rejects_same_revision_with_different_user(self):
        self.bind_app(user_id="22")
        with mock.patch.object(self.module, "_redis", return_value=self.redis):
            result = self.module.sync_im_binding_projection("app", {
                "status": "BOUND", "im_user_id": "23", "revision": 1
            })
        self.assertEqual("error", result["result"])
        stored = json.loads(self.redis.get(self.module.im_binding_projection_key("app")))
        self.assertEqual("22", stored["im_user_id"])

    def test_binding_projection_accepts_identical_revision_without_rewriting(self):
        self.bind_app(user_id="22")
        key = self.module.im_binding_projection_key("app")
        stored = json.loads(self.redis.get(key))
        stored["synced_at"] = 123
        self.redis.set(key, json.dumps(stored))

        with mock.patch.object(self.module, "_redis", return_value=self.redis):
            result = self.module.sync_im_binding_projection("app", {
                "status": "BOUND", "im_user_id": "22", "revision": 1
            })

        self.assertEqual("ok", result["result"])
        self.assertEqual(123, json.loads(self.redis.get(key))["synced_at"])

    def test_binding_projection_accepts_watch_conflict_when_winner_is_identical(self):
        class WatchError(Exception):
            pass

        class ConflictPipeline:
            def __init__(self, redis):
                self.redis = redis
                self.pending = None

            def watch(self, *keys):
                return None

            def get(self, key):
                return None

            def unwatch(self):
                return None

            def multi(self):
                return None

            def set(self, key, value):
                self.pending = (key, value)

            def execute(self):
                key, value = self.pending
                self.redis.values[key] = value
                raise WatchError()

        class ConflictRedis(FakeRedis):
            def pipeline(self, transaction=True):
                return ConflictPipeline(self)

        redis = ConflictRedis()
        with mock.patch.object(self.module, "_redis", return_value=redis):
            result = self.module.sync_im_binding_projection("app", {
                "status": "BOUND", "im_user_id": "22", "revision": 1
            })

        self.assertEqual("ok", result["result"])

    def test_loop_conversation_binding_validates_group_and_members(self):
        self.bind_app(user_id="22")
        stored = []
        group = {"code": 200, "data": {
            "description": json.dumps({"seenical": {
                "scene": "agent_session", "app_id": "app",
                "agent_user_id": 33, "session_id": "session-a",
                "loop_id": ""
            }}),
            "ext": json.dumps({"seenical": {
                "scene": "agent_session", "app_id": "app",
                "agent_user_id": 33, "session_id": "session-a",
                "loop_id": "191"
            }})
        }}
        with mock.patch.object(self.module, "_redis", return_value=self.redis), \
             mock.patch.object(self.module.lanying_grow_ai, "get_task", return_value={
                 "task_id": "191", "chatbot_id": "chatbot-a"
             }), \
             mock.patch.object(self.module.lanying_chatbot, "get_chatbot", return_value={
                 "user_id": 33
             }), \
             mock.patch.object(self.module.lanying_im_api, "get_group_info", return_value=group), \
             mock.patch.object(self.module.lanying_im_api, "filter_group_member_ids", return_value=["22", "33"]), \
             mock.patch.object(self.module.lanying_grow_ai, "set_loop_conversation_binding", side_effect=lambda app_id, task_id, value: (stored.append(value), {"result": "ok"})[1]):
            result = self.module.bind_loop_conversation("app", {
                "im_user_id": "22"
            }, {
                "task_id": "191", "conversation_type": "GROUPCHAT",
                "conversation_id": "1001", "seenical_session_id": "session-a"
            })

        self.assertEqual("ok", result["result"])
        self.assertEqual("1001", stored[0]["conversation_id"])
        self.assertEqual("33", stored[0]["agent_user_id"])

    def test_loop_conversation_binding_rejects_mismatched_metadata(self):
        self.bind_app(user_id="22")
        group = {"code": 200, "data": {"description": json.dumps({
            "seenical": {
                "scene": "agent_session", "app_id": "app",
                "agent_user_id": 33, "session_id": "another-session",
                "loop_id": "191"
            }
        })}}
        with mock.patch.object(self.module, "_redis", return_value=self.redis), \
             mock.patch.object(self.module.lanying_grow_ai, "get_task", return_value={
                 "task_id": "191", "chatbot_id": "chatbot-a"
             }), \
             mock.patch.object(self.module.lanying_chatbot, "get_chatbot", return_value={
                 "user_id": 33
             }), \
             mock.patch.object(self.module.lanying_im_api, "get_group_info", return_value=group), \
             mock.patch.object(self.module.lanying_grow_ai, "set_loop_conversation_binding") as save:
            result = self.module.bind_loop_conversation("app", {
                "im_user_id": "22"
            }, {
                "task_id": "191", "conversation_type": "GROUPCHAT",
                "conversation_id": "1001", "seenical_session_id": "session-a"
            })

        self.assertEqual("error", result["result"])
        save.assert_not_called()

    def test_register_seenical_conversation_persists_verified_group(self):
        self.bind_app(user_id="22")
        group = {"code": 200, "data": {"name": "Child", "ext": json.dumps({
            "seenical": {
                "scene": "agent_session", "app_id": "app",
                "agent_id": "chatbot-a", "agent_user_id": 33,
                "session_id": "session-a", "loop_id": ""
            }
        })}}
        with mock.patch.object(self.module, "_redis", return_value=self.redis), \
             mock.patch.object(self.module.lanying_chatbot, "get_chatbot", return_value={"user_id": 33}), \
             mock.patch.object(self.module.lanying_im_api, "get_group_info", return_value=group), \
             mock.patch.object(self.module.lanying_im_api, "filter_group_member_ids", return_value=["22", "33"]), \
             mock.patch.object(self.module.lanying_agent_tools_storage, "save_seenical_conversation_binding", return_value={"result": "ok"}) as save:
            result = self.module.register_seenical_conversation("app", {
                "im_user_id": "22"
            }, {
                "chatbot_id": "chatbot-a", "conversation_type": "GROUPCHAT",
                "conversation_id": "1001", "seenical_session_id": "session-a"
            })

        self.assertEqual("ok", result["result"])
        self.assertEqual("Child", save.call_args.args[0]["conversation_name"])
        self.assertEqual("", save.call_args.args[0]["task_id"])

    def test_unregister_seenical_conversation_uses_bound_actor_and_exact_target(self):
        self.bind_app(user_id="22")
        with mock.patch.object(self.module, "_redis", return_value=self.redis), \
             mock.patch.object(self.module.lanying_agent_tools_storage,
                               "deactivate_seenical_conversation_binding",
                               return_value={"result": "ok"}) as deactivate:
            result = self.module.unregister_seenical_conversation("app", {
                "im_user_id": "22"
            }, {
                "conversation_type": "GROUPCHAT", "conversation_id": "1001",
                "seenical_session_id": "session-a"
            })
        self.assertEqual("ok", result["result"])
        deactivate.assert_called_once_with(
            "app", "session-a", "GROUPCHAT", "1001", "22")

    def test_primary_material_conversation_requires_canonical_agent_identity(self):
        data = {'conversation_type': 'CHAT', 'conversation_id': '33',
                'seenical_session_id': 'primary:bot-a', 'chatbot_id': 'bot-a'}
        with mock.patch.object(self.module, 'get_im_binding_projection',
                               return_value={'status': 'BOUND', 'im_user_id': '22'}), \
             mock.patch.object(self.module.lanying_chatbot, 'get_chatbot',
                               return_value={'user_id': '33', 'name': 'Agent'}), \
             mock.patch.object(self.module.lanying_im_api, 'get_group_info') as group:
            validate = self.module._validate_seenical_conversation
            self.assertEqual('ok', validate('app', {'im_user_id': '22'}, data)['result'])
            self.assertEqual('error', validate('app', {'im_user_id': '23'}, data)['result'])
            self.assertEqual('error', validate('app', {'im_user_id': '22'},
                             dict(data, conversation_id='44'))['result'])
            self.assertEqual('error', validate('app', {'im_user_id': '22'},
                             dict(data, seenical_session_id='primary:other'))['result'])
            self.assertEqual('error', validate('app', {'im_user_id': '22'}, data,
                             {'chatbot_id': 'bot-a', 'task_id': '1'})['result'])
            group.assert_not_called()

    def test_unregister_seenical_conversation_rejects_unbound_actor(self):
        self.bind_app(user_id="22")
        with mock.patch.object(self.module, "_redis", return_value=self.redis), \
             mock.patch.object(self.module.lanying_agent_tools_storage,
                               "deactivate_seenical_conversation_binding") as deactivate:
            result = self.module.unregister_seenical_conversation("app", {
                "im_user_id": "23"
            }, {
                "conversation_type": "GROUPCHAT", "conversation_id": "1001",
                "seenical_session_id": "session-a"
            })
        self.assertEqual("error", result["result"])
        deactivate.assert_not_called()

    def test_unregister_seenical_conversation_rejects_existing_bound_loop(self):
        self.bind_app(user_id="22")
        stored = [{
            "seenical_session_id": "session-a",
            "conversation_type": "GROUPCHAT", "conversation_id": "1001",
            "bound_im_user_id": "22", "task_id": "191",
        }]
        with mock.patch.object(self.module, "_redis", return_value=self.redis), \
             mock.patch.object(self.module.lanying_agent_tools_storage,
                               "list_seenical_conversation_bindings",
                               return_value=stored), \
             mock.patch.object(self.module.lanying_grow_ai, "get_task",
                               return_value={"task_id": "191"}), \
             mock.patch.object(self.module.lanying_agent_tools_storage,
                               "deactivate_seenical_conversation_binding") as deactivate:
            result = self.module.unregister_seenical_conversation("app", {
                "im_user_id": "22"
            }, {
                "conversation_type": "GROUPCHAT", "conversation_id": "1001",
                "seenical_session_id": "session-a"
            })
        self.assertEqual("error", result["result"])
        self.assertEqual("Seenical conversation has a bound LOOP",
                         result["message"])
        deactivate.assert_not_called()

    def test_conversation_list_reports_storage_unavailable(self):
        self.bind_app(user_id="22")
        with mock.patch.object(self.module, "_redis", return_value=self.redis), \
             mock.patch.object(self.module.lanying_agent_tools_storage,
                               "list_seenical_conversation_bindings",
                               side_effect=RuntimeError("MySQL disabled")):
            result = self.module.list_seenical_conversations("app", {
                "im_user_id": "22"
            })
        self.assertEqual("error", result["result"])
        self.assertEqual("Seenical conversation storage unavailable",
                         result["message"])

    def test_unbound_sender_does_not_receive_skill_or_tools(self):
        self.activate_catalog()
        self.bind_app(user_id="22")
        messages = [{"role": "user", "content": "list plans"}]
        with mock.patch.object(self.module, "_redis", return_value=self.redis):
            output_messages, functions = self.module.apply_active_skills(
                "app", {"chatbot_id": "bot", "send_from": "23",
                        "reply_msg_type": "CHAT", "reply_to": "23"}, messages, [])
        self.assertEqual(messages, output_messages)
        self.assertEqual([], functions)

    def test_bound_sender_without_matching_capability_does_not_receive_skill(self):
        self.activate_catalog()
        self.bind_app(user_id="22")
        messages = [{"role": "user", "content": "list plans"}]
        config = {
            "chatbot_id": "bot", "send_from": "22", "reply_msg_type": "CHAT",
            "reply_to": "22", "seenical_client_context": {
                "schema_version": 1, "client_instance_id": "tab-a",
                "seenical_session_id": "session-a"
            }
        }
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module, "is_feature_enabled", return_value=True):
            output_messages, functions = self.module.apply_active_skills(
                "app", config, messages, [])
        self.assertEqual(messages, output_messages)
        self.assertEqual([], functions)

    def test_catalog_storage_failure_disables_skill_for_current_message(self):
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module.lanying_agent_tools_storage,
                "get_active_public_skill_catalog", side_effect=RuntimeError("mysql down")), mock.patch.object(
                self.module.logging, "exception"):
            self.assertIsNone(self.module.get_public_catalog())

    def test_catalog_sync_stops_when_active_catalog_read_fails(self):
        m = self.module
        config = dict(owner="lanying-ai", repo="seenical-skills", ref="main")
        with mock.patch.object(m, "_redis", return_value=self.redis), \
                mock.patch.object(m, "_public_repository_config", return_value=config), \
                mock.patch.object(m, "_github_commit", return_value="a" * 40), \
                mock.patch.object(m, "_github_tree") as tree, \
                mock.patch.object(m.lanying_agent_tools_storage, "get_active_public_skill_catalog",
                                  side_effect=TimeoutError("read timeout")), \
                mock.patch.object(m.lanying_agent_tools_storage, "save_public_skill_catalog") as save:
            result = m.sync_public_catalog()
            self.assertEqual("error", result["result"])
            tree.assert_not_called()
            save.assert_not_called()
            self.assertIsNone(self.redis.get(m.PUBLIC_CATALOG_CACHE_KEY))

    def test_matching_seenical_capability_loads_complete_official_skill(self):
        catalog = self.activate_catalog()
        self.bind_app(user_id="22")
        capability = {
            "app_id": "app", "im_user_id": "22", "chatbot_ids": ["bot"],
            "client_instance_id": "tab-a", "seenical_session_id": "session-a",
            "conversation_type": "CHAT", "conversation_id": "22",
            "runtimes": {"butler_api": 1}, "updated_at": 1
        }
        self.redis.set(self.module.capability_key("app", "tab-a"), json.dumps(capability))
        self.redis.sadd(self.module.capability_index_key("app", "bot", "CHAT", "22"), "tab-a")
        messages = [{"role": "user", "content": "list plans"}]
        config = {
            "chatbot_id": "bot", "send_from": "22", "reply_msg_type": "CHAT",
            "reply_to": "22", "seenical_client_context": {
                "schema_version": 1, "client_instance_id": "tab-a",
                "seenical_session_id": "session-a"
            }
        }
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module, "is_feature_enabled", return_value=True):
            output_messages, functions = self.module.apply_active_skills(
                "app", config, messages, [])
        self.assertEqual(len(catalog["skills"][0]["tools"]), len(functions))
        self.assertIn("Seenical Skill", output_messages[0]["content"])
        plan_list_description = next(
            item for item in functions
            if item["name"] == "seenical_plan_list")["description"]
        self.assertIn("prompt is the plan topic", plan_list_description)
        self.assertIn("article_prompt is the per-article instruction",
                      plan_list_description)
        self.assertIn("never substitute prompt or note", plan_list_description)

    def test_product_onboarding_loads_only_for_marked_turns_and_keeps_api_tools(self):
        catalog = self.activate_catalog()
        self.bind_app(user_id="22")
        skill = next(s for s in catalog["skills"] if s["skill_id"] == "seenical-product-onboarding")
        context = {"schema_version": 1, "client_instance_id": "tab", "seenical_session_id": "primary:bot"}
        config = {"chatbot_id": "bot", "reply_msg_type": "CHAT", "reply_to": "22", "send_from": "22",
                  "seenical_client_context": context}
        capability = dict(context, actor_subject_id="11", actor_tenement_id="2", runtimes={"butler_api": 1})
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module, "find_capability", return_value=capability):
            def turn(content):
                messages, tools = self.module.apply_active_skills(
                    "app", config, [{"role": "user", "content": content}], [])
                loaded = [msg["content"] for msg in messages if msg["role"] == "system"
                          and skill["instructions"] in msg["content"]]
                return len(loaded), {tool["name"] for tool in tools}

            loaded, api_tools = turn("请使用新产品引导")
            self.assertEqual(0, loaded)
            self.assertIn("seenical_plan_create", api_tools)
            context["workflow"] = "product_onboarding"
            self.assertEqual((1, api_tools), turn("文档已上传"))
            self.assertEqual((1, api_tools), turn("就选第一个"))
            context["client_instance_id"] = "wrong-tab"
            self.assertEqual((0, set()), turn("选第一个"))
            context["client_instance_id"] = "tab"
            del context["workflow"]
            self.assertEqual((0, api_tools), turn("查看计划"))

    def test_resume_after_plan_creation(self):
        request = {"tool_id": "seenical.plan.create", "continuation": {"config": {
            "reply_msg_type": "CHAT", "seenical_client_context": {"workflow": "product_onboarding"}}}}
        execution = {"result": "ok", "data": {"task_id": 201}}
        saved = {"status": "completed", "execution": execution}
        reply = self.module.tool_result_for_model(saved, request)
        self.assertEqual({"task_id": 201}, reply["data"])
        self.assertIn("已在 Console 批准", reply["message"])
        self.assertIn("LOOP）已创建", reply["message"])
        self.assertIn("按用户原来的顺序，只为下一个标题", reply["message"])
        self.assertIn("会话列表打开对应子会话，点击 LOOP", reply["message"])
        self.assertNotIn("message", execution)

        ordinary = self.module.tool_result_for_model(saved, {"tool_id": "seenical.plan.create"})
        self.assertIn("LOOP）已创建", ordinary["message"])
        self.assertNotIn("下一个标题", ordinary["message"])
        self.assertEqual(execution, self.module.tool_result_for_model(saved, {"tool_id": "seenical.plan.run"}))
        for status, payload in (("failed", {"result": "error"}), ("rejected", {"result": "error"}),
                                ("pending", execution), ("completed", {"result": "ok", "data": {}}),
                                ("completed", {"result": "ok", "data": {"task_id": ""}})):
            with self.subTest(status=status, payload=payload):
                self.assertEqual(payload, self.module.tool_result_for_model(
                    {"status": status, "execution": payload}, request))

    def test_onboarding_create_requires_one_title_and_deferred_generation(self):
        self.activate_catalog()
        self.bind_app(user_id="22")
        context = {"workflow": "product_onboarding", "client_instance_id": "tab",
                   "seenical_session_id": "primary:bot"}
        config = {"chatbot_id": "bot", "reply_msg_type": "CHAT", "reply_to": "22",
                  "send_from": "22", "seenical_client_context": context}
        capability = dict(context, actor_subject_id="11", actor_tenement_id="2")
        title = "蓝莺 IM：SDK 快速集成（开发者版）"
        args = {"chatbot_id": "bot", "name": "Wiki — " + title, "prompt": "产品介绍",
                "keywords": title, "run_immediately": False, "cycle_type": "none", "auto_deploy": "off"}
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module, "find_capability", return_value=capability), mock.patch.object(self.module, "_audit"):
            def request(tool, arguments):
                func = self.module.registry_function(tool)
                func["seenical_builtin_tool"] = True
                return self.module.create_client_request("app", config, {"id": "call"}, func, arguments, {})

            for change in ({"keywords": ""}, {"keywords": "Wiki 题目\nQA 题目"}, {"run_immediately": True},
                           {"cycle_type": "cycle"}, {"auto_deploy": "on"}):
                with self.subTest(change=change):
                    self.assertEqual("error", request("seenical.plan.create", dict(args, **change))["result"])
            self.assertEqual("error", request("seenical.plan.run", {"task_id": "task"})["result"])
            for change in ({"cycle_type": "cycle"}, {"auto_deploy": "on"}):
                with self.subTest(change=change):
                    self.assertEqual("error", request("seenical.plan.update", dict(task_id="task", **change))["result"])
            self.assertEqual("ok", request("seenical.plan.update", {"task_id": "task", "keywords": title})["result"])
            created = request("seenical.plan.create", args)
            self.assertEqual("ok", created["result"])
            self.assertEqual(args, created["data"]["arguments"])
            self.assertEqual("pending", created["data"]["status"])
            self.assertNotIn("loop_model", created["data"]["preview"])
            model = {"vendor": "alpha", "model": "writer"}
            config["chatbot"] = {"preset": dict(model, messages=["private"])}
            card = request("seenical.plan.create", args)["data"]
            config["chatbot"]["preset"]["model"] = "other"
            self.assertEqual(model, self.module.public_request(card)["preview"]["loop_model"])
            config["chatbot"]["preset"] = {"vendor": "openai", "model": "gpt-5-nano"}
            preview = request("seenical.plan.create", args)["data"]["preview"]
            self.assertEqual({"vendor": "openai", "model": "gpt-6-luna"}, preview["loop_model"])
            self.assertEqual("gpt-5-nano", config["chatbot"]["preset"]["model"])
            config["chatbot"]["openclaw_id"] = "node"
            self.assertNotIn("loop_model", request("seenical.plan.create", args)["data"]["preview"])
            config["seenical_verified_workspace_context"] = {"content_language": "ja"}
            for extra, expected in (({}, "ja"), ({"article_language": "auto"}, "ja"), ({"article_language": "en"}, "en")):
                created = request("seenical.plan.create", dict(args, **extra))
                self.assertEqual(expected, created["data"]["arguments"]["article_language"])
            del context["workflow"]
            self.assertEqual("ok", request("seenical.plan.update", {"task_id": "task", "auto_deploy": "on"})["result"])
            ordinary = dict(args)
            del ordinary["keywords"]
            self.assertEqual("ok", request("seenical.plan.create", ordinary)["result"])

    def test_plan_create_keeps_source_language_when_article_language_is_explicit(self):
        grow = self.module.lanying_grow_ai
        with mock.patch.object(grow, "TaskSetting", create=True) as setting, \
                mock.patch.object(grow, "create_task", create=True):
            model = {"vendor": "alpha", "model": "writer"}
            self.module._plan_create("app", {"name": "English wiki", "article_language": "en"},
                                     {"workspace_context": {"content_language": "zh-hans"}, "preview": {"loop_model": model}})
            self.assertEqual(model, setting.call_args.kwargs["loop_model"])
            self.assertEqual("zh-hans", setting.call_args.kwargs["conversation_language"])
            self.assertEqual("en", setting.call_args.kwargs["article_language"])

    def test_chat_article_language_is_applied_without_online_tools(self):
        self.bind_app(user_id="22")
        config = {"chatbot_id": "bot", "send_from": "22", "reply_msg_type": "CHAT", "reply_to": "22",
                  "seenical_client_context": {"schema_version": 1, "client_instance_id": "tab",
                                              "seenical_session_id": "session", "workspace_context": {}}}
        with mock.patch.object(self.module, "_redis", return_value=self.redis):
            for code in ("zh-hans", "zh-hant", "en", "ja"):
                config["seenical_client_context"]["workspace_context"]["content_language"] = code
                messages, functions = self.module.apply_active_skills("app", config, [{"role": "user", "content": "Write an article"}], [])
                self.assertIn(self.module.LANGUAGES[code], messages[0]["content"])
                self.assertEqual([], functions)

    def test_chat_prefers_latest_language_of_its_own_loop_even_without_tools(self):
        self.bind_app(user_id="22")
        client = {"schema_version": 1, "client_instance_id": "tab", "seenical_session_id": "session",
                  "workspace_context": {"task_id": "task", "content_language": "zh-hans"}}
        config = {"chatbot_id": "bot", "send_from": "22", "reply_msg_type": "CHAT",
                  "reply_to": "22", "seenical_client_context": client}
        task = {"task_id": "task", "chatbot_id": "bot", "article_language": "ja"}
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module, "find_capability", return_value=None), mock.patch.object(
                self.module.lanying_grow_ai, "get_task", create=True, return_value=task) as get_task:
            for owner, saved, expected in (("bot", "ja", "ja"), ("bot", "zh-hant", "zh-hant"),
                                           ("other", "ja", "zh-hans")):
                with self.subTest(owner=owner, saved=saved):
                    task.update(chatbot_id=owner, article_language=saved)
                    messages, _ = self.module.apply_active_skills("app", config, [{"role": "user", "content": "写文章"}], [])
                    self.assertIn("Write requested articles in " + self.module.LANGUAGES[expected], messages[0]["content"])
            task.update(chatbot_id="bot", article_language="en", conversation_language="ja")
            messages, _ = self.module.apply_active_skills("app", config, [{"role": "user", "content": "写文章"}], [])
            self.assertIn("Write requested articles in " + self.module.LANGUAGES["ja"], messages[0]["content"])
            self.assertEqual(4, get_task.call_count)

    def test_verified_workspace_context_is_injected_as_reference_data(self):
        self.activate_catalog()
        self.bind_app(user_id="22")
        capability = {
            "app_id": "app", "im_user_id": "22", "chatbot_ids": ["bot"],
            "client_instance_id": "tab-a", "seenical_session_id": "session-a",
            "conversation_type": "CHAT", "conversation_id": "22",
            "runtimes": {"butler_api": 1}, "updated_at": 1
        }
        self.redis.set(self.module.capability_key("app", "tab-a"), json.dumps(capability))
        self.redis.sadd(self.module.capability_index_key("app", "bot", "CHAT", "22"), "tab-a")
        config = {
            "chatbot_id": "bot", "send_from": "22", "reply_msg_type": "CHAT",
            "reply_to": "22", "seenical_client_context": {
                "schema_version": 1, "client_instance_id": "tab-a",
                "seenical_session_id": "session-a", "workspace_context": {
                    "task_id": "task-a", "site_id": "site-a", "content_language": "zh-hans",
                    "task_run_id": "run-a", "preview_id": "preview-a"
                }
            }
        }
        grow_ai = self.module.lanying_grow_ai
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module, "is_feature_enabled", return_value=True), mock.patch.object(
                self.module.lanying_chatbot, "get_chatbot", create=True,
                return_value={"name": "Writer"}), mock.patch.object(
                grow_ai, "get_task", create=True,
                return_value={"task_id": "task-a", "chatbot_id": "bot", "name": "News", "schedule": "off", "article_language": "en"}), mock.patch.object(
                grow_ai, "get_site", create=True,
                return_value={"site_id": "site-a", "name": "Docs", "language": "en"}), mock.patch.object(
                grow_ai, "get_task_run", create=True,
                return_value={"task_run_id": "run-a", "task_id": "task-a", "status": "success"}), mock.patch.object(
                grow_ai, "get_preview", create=True,
                return_value={"preview_id": "preview-a", "task_run_id": "run-a", "site_id": "site-a", "status": "ready"}):
            messages, _ = self.module.apply_active_skills(
                "app", config, [{"role": "user", "content": "update this plan"}], [])
        self.assertIn("Write requested articles in English", messages[0]["content"])
        workspace_messages = [item for item in messages if "verified workspace context" in item.get("content", "")]
        self.assertEqual(1, len(workspace_messages))
        self.assertIn('"task_id":"task-a"', workspace_messages[0]["content"])
        self.assertEqual("task-a", config["seenical_verified_workspace_context"]["task"]["task_id"])

    def test_workspace_context_omits_wrong_agent_plan_and_mismatched_run(self):
        config = {
            "chatbot_id": "bot", "reply_msg_type": "CHAT", "reply_to": "22",
            "seenical_client_context": {
                "seenical_session_id": "session-a", "workspace_context": {
                    "task_id": "task-a", "task_run_id": "run-a"
                }
            }
        }
        with mock.patch.object(
                self.module.lanying_chatbot, "get_chatbot", create=True,
                return_value={"name": "Writer"}), mock.patch.object(
                self.module.lanying_grow_ai, "get_task", create=True,
                return_value={"task_id": "task-a", "chatbot_id": "other"}), mock.patch.object(
                self.module.lanying_grow_ai, "get_task_run", create=True,
                return_value={"task_run_id": "run-a", "task_id": "other-task"}):
            context = self.module._verified_workspace_context("app", config)
        self.assertNotIn("task", context)
        self.assertNotIn("task_run", context)

    def test_request_freezes_runtime_and_original_message_context(self):
        catalog = self.activate_catalog()
        self.bind_app()
        skill = catalog["skills"][0]
        capability = {
            "client_instance_id": "tab-a", "seenical_session_id": "session-a",
            "actor_subject_id": "11", "actor_tenement_id": "2",
            "runtimes": {"butler_api": 1}
        }
        config = {
            "chatbot_id": "bot", "reply_msg_type": "CHAT", "reply_to": "22", "send_from": "22",
            "request_msg_id": "9001", "seenical_client_context": {
                "client_instance_id": "tab-a", "seenical_session_id": "session-a"
            }
        }
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module, "find_capability", return_value=capability), mock.patch.object(
                self.module, "_audit"):
            function = self.module.registry_function("seenical.plan.list")
            function["seenical_builtin_tool"] = True
            result = self.module.create_client_request(
                "app", config, {"id": "call"}, function, {}, {"config": {}})
        self.assertEqual("ok", result["result"])
        request = result["data"]
        self.assertEqual("9001", request["trigger_message_id"])
        self.assertEqual("22", request["trigger_from_user_id"])
        self.assertEqual("session-a", request["seenical_session_id"])
        self.assertEqual("/app/grow_ai/get_task_list", request["request"]["path"])
        self.assertEqual(skill["revision"], request["skill_versions"][0]["revision"])
        self.assertEqual(
            self.module.REQUEST_TTL_SECONDS,
            request["expires_at"] - request["created_at"])

    def test_hosted_knowledge_queries_follow_current_agent_through_resume(self):
        m = self.module
        self.activate_catalog()
        self.bind_app()
        capability = dict(app_id="app", chatbot_id="bot", conversation_type="CHAT",
                          conversation_id="22", im_user_id="22", actor_subject_id="11",
                          client_instance_id="tab", seenical_session_id="primary:bot",
                          runtimes={"butler_api": 1})
        self.redis.set(m.capability_key("app", "tab"), json.dumps(capability))
        actor = dict(subject_id="11", im_user_id="22", client_instance_id="tab")
        config = dict(chatbot_id="bot", reply_msg_type="CHAT", reply_to="22", send_from="22",
                      seenical_client_context=capability)
        mounted = {"wechat-discussion": "652"}

        def request(tool, **args):
            function = m.registry_function("seenical." + tool)
            function["seenical_builtin_tool"] = True
            return m.create_client_request("app", config, {"id": "call"}, function, args, {})

        def approve(req):
            return m.decide_request("app", req["request_id"], actor, "approve")

        def submit(req, rows):
            return m.submit_local_result("app", req["request_id"], actor,
                                         {"ok": True, "data": {"list": rows, "total": len(rows)}})

        with mock.patch.object(m, "_redis", return_value=self.redis), mock.patch.object(
                m, "find_capability", return_value=capability), mock.patch.object(
                m, "is_feature_enabled", return_value=True), mock.patch.object(
                m, "_mounted_libraries", return_value=mounted) as scope, mock.patch.object(m, "_audit"):
            req = request("agent.list")["data"]
            self.assertTrue(approve(req)["data"]["execute_allowed"])
            agent = {"name": "Other", "linked_embedding_names": ["seenical-sites"], "linked_plugin_names": ["photo"]}
            saved = submit(req, [agent])["data"]
            visible = {"name": "Other", "linked_plugin_names": ["photo"]}
            self.assertEqual([visible], saved["execution"]["data"]["list"])
            self.assertNotIn("seenical-sites", self.redis.get(m.result_key(req["request_id"])))
            legacy = {"execution": {"result": "ok", "data": {"list": [agent]}}}
            self.assertEqual([visible], m.tool_result_for_model(legacy, req)["data"]["list"])
            self.assertEqual(["seenical-sites"], agent["linked_embedding_names"])
            scope.assert_not_called()

            req = request("knowledge.list")["data"]
            self.assertTrue(approve(req)["data"]["execute_allowed"])
            own = {"embedding_name": "wechat-discussion", "embedding_uuid": 652}
            other = [{"embedding_name": "other-" + str(i), "embedding_uuid": i} for i in range(48)]
            saved = submit(req, other + [{"embedding_name": "seenical-sites", "embedding_uuid": "631"},
                                         dict(own, embedding_uuid="631"), own])["data"]
            self.assertEqual({"list": [own], "total": 1}, saved["execution"]["data"])
            self.assertNotIn("seenical-sites", self.redis.get(m.result_key(req["request_id"])))
            mounted.clear()
            self.assertEqual({"list": [], "total": 0}, m.tool_result_for_model(saved, req)["data"])
            mounted["wechat-discussion"] = "652"
            for tool, field in [("documents.list", "doc_id"), ("tasks.list", "task_id")]:
                denied = request("knowledge." + tool, embedding_name="seenical-sites")
                self.assertEqual("error", denied["result"])
                self.assertIn("not attached", denied["message"])
                req = request("knowledge." + tool, embedding_name="wechat-discussion")["data"]
                self.assertTrue(approve(req)["data"]["execute_allowed"])
                mounted.clear()
                self.assertEqual("error", approve(req)["result"])
                self.assertEqual("error", submit(req, [{field: "652-1"}])["result"])
                mounted["wechat-discussion"] = "652"
                self.assertEqual("error", submit(req, [{field: "631-1"}])["result"])
                scope.reset_mock()
                saved = submit(req, [{field: "652-1"}])["data"]
                scope.assert_called_once_with("app", "bot")
                self.assertEqual("ok", m.tool_result_for_model(saved, req)["result"])
                mounted["wechat-discussion"] = "700"
                self.assertEqual("error", m.tool_result_for_model(saved, req)["result"])
                mounted["wechat-discussion"] = "652"
            scope.assert_called_with("app", "bot")
            scope.reset_mock()
            self.assertEqual("ok", request("knowledge.create", embedding_name="new")["result"])
            scope.assert_not_called()

    def test_knowledge_scope_checks_server_agent_and_fails_closed(self):
        m = self.module
        config = mock.Mock()
        config._watch_lost.is_set.return_value = False
        config.get_service_config.return_value = {"enable": True, "embeddings": {"Ray": ["652"]}}
        writing = mock.Mock()
        writing.export_knowledge.return_value = [{"embedding_uuid": "652", "embedding_name": "wechat"}]
        with mock.patch.dict(sys.modules, lanying_config=config, lanying_writing_materials=writing), \
                mock.patch.object(m.lanying_chatbot, "get_chatbot", return_value={"name": "Ray"}):
            self.assertEqual({"wechat": "652"}, m._mounted_libraries("app", "bot"))
            writing.export_knowledge.assert_called_once_with({"Ray": ["652"]}, "app", "Ray")
            config._watch_lost.is_set.return_value = True
            with self.assertRaises(ValueError):
                m._mounted_libraries("app", "bot")
            config._watch_lost.is_set.return_value = False
            config.get_service_config.return_value = None
            with self.assertRaises(ValueError):
                m._mounted_libraries("app", "bot")

    def test_client_result_is_field_constrained_and_rejects_credentials(self):
        result = self.module._constrain_client_result({
            "ok": True, "data": {"task_id": "1", "extra": "hidden"}
        }, {"result_fields": ["task_id"]})
        self.assertEqual({"ok": True, "data": {"task_id": "1"}}, result)
        redacted = self.module._constrain_client_result({
            "ok": True, "data": {"list": [{"name": "plugin", "headers": {"Authorization": "secret"}}]}
        }, {"result_fields": ["list"]})
        self.assertEqual({"ok": True, "data": {"list": [{"name": "plugin"}]}}, redacted)

    def test_model_catalog_preserves_late_aliases_without_relaxing_other_results(self):
        rows = [{'model': str(i)} for i in range(60)]
        rows.append({'model': 'gpt-4', 'replacement_model': 'gpt-6-luna', 'apiKey': 'secret'})
        value = {'ok': True, 'data': {'list': rows, 'other': rows}}
        result = self.module._constrain_client_result(value, {'result_fields': ['list'], 'tool_id': 'seenical.model.list'})
        self.assertEqual({'list': rows[:-1] + [{'model': 'gpt-4', 'replacement_model': 'gpt-6-luna'}]},
                         result['data'])
        self.assertEqual(rows[:50], self.module._constrain_client_result(value, {'result_fields': ['list']})['data']['list'])

    def test_client_result_redacts_secret_field_name_variants(self):
        result = self.module._constrain_client_result({
            "ok": True,
            "data": {
                "apiKey": "top-secret",
                "resource": {
                    "name": "Plan",
                    "temporary_password": "nested-secret",
                },
            },
        }, {"result_fields": ["apiKey", "resource"]})
        self.assertEqual({
            "ok": True,
            "data": {"resource": {"name": "Plan"}},
        }, result)

    def test_repeated_client_approval_does_not_repeat_business_request(self):
        now = self.module.time.time()
        request = {
            "schema_version": 1, "request_id": "request-a", "app_id": "app",
            "actor_subject_id": "11", "im_user_id": "22",
            "client_instance_id": "tab-a", "seenical_session_id": "session-a",
            "chatbot_id": "bot-a", "conversation_type": "CHAT",
            "conversation_id": "22", "execution": "butler_api", "risk": "write",
            "runtime": {"type": "butler_api", "version": 1},
            "status": "pending", "expires_at": int(now) + 60,
        }
        capability = {
            "app_id": "app", "actor_subject_id": "11", "im_user_id": "22",
            "client_instance_id": "tab-a", "seenical_session_id": "session-a",
            "chatbot_id": "bot-a", "chatbot_ids": ["bot-a"], "conversation_type": "CHAT",
            "conversation_id": "22", "runtimes": {"butler_api": 1},
        }
        actor = {"subject_id": "11", "im_user_id": "22", "client_instance_id": "tab-a"}
        self.redis.set(self.module.request_key("request-a"), json.dumps(request))
        self.redis.set(self.module.capability_key("app", "tab-a"), json.dumps(capability))
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module, "_request_execution_error", return_value=""), mock.patch.object(
                self.module, "_audit"):
            first = self.module._decide_request_locked("app", "request-a", actor, "approve")
            second = self.module._decide_request_locked("app", "request-a", actor, "approve")
        self.assertTrue(first["data"]["execute_allowed"])
        self.assertFalse(second["data"]["execute_allowed"])

    def test_approval_matches_run_target_and_allows_pause_without_revision(self):
        request = {
            "request_id": "request-a", "app_id": "app", "execution": "butler_api",
            "status": "pending", "expires_at": int(self.module.time.time()) + 60,
            "arguments": {"task_id": "1"}, "tool_id": "seenical.plan.run",
            "preview": {"target": {"task_id": "1", "revision": 4}}
        }
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module, "_request_actor_error", return_value=""), mock.patch.object(
                self.module, "_request_execution_error", return_value=""), mock.patch.object(self.module, "_audit"):
            self.redis.set(self.module.request_key("request-a"), json.dumps(request))
            def approve(plan):
                return self.module.decide_request("app", "request-a", {}, "approve", expected_plan=plan)["data"]
            self.assertTrue(approve({"task_id": "1"})["review_required"])
            with mock.patch.object(self.module.lanying_grow_ai, "get_task", return_value={"revision": 4}):
                self.assertTrue(approve({"task_id": "1", "revision": 4})["execute_allowed"])
            request.update(tool_id="seenical.plan.schedule", arguments={"task_id": "1", "schedule": "off"},
                           preview={"after": {"schedule": "off"}})
            self.redis.set(self.module.request_key("request-a"), json.dumps(request))
            self.assertTrue(approve({"task_id": "1"})["execute_allowed"])

    def test_run_approval_rechecks_bound_materials_at_unchanged_revision(self):
        plan = {"task_id": "1", "revision": 4}
        request = {"request_id": "run", "app_id": "app", "execution": "butler_api",
                   "status": "pending", "expires_at": int(self.module.time.time()) + 60,
                   "arguments": {"task_id": "1"}, "tool_id": "seenical.plan.run"}
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module, "_request_actor_error", return_value=""), mock.patch.object(
                self.module, "_request_execution_error", return_value=""), mock.patch.object(
                self.module.lanying_grow_ai, "get_task") as read, mock.patch.object(
                self.module.lanying_grow_ai, "run_task", create=True) as run, mock.patch.object(self.module, "_audit"):
            for before, after in [(["a"], ["b"]), ([], ["a"]), (["a"], [])]:
                request["preview"] = {"target": dict(plan, reference_document_ids=before)}
                self.redis.set(self.module.request_key("run"), json.dumps(request))
                read.return_value = dict(plan, reference_document_ids=after)
                reply = self.module.decide_request("app", "run", {}, "approve", expected_plan=plan)
                self.assertIn("reference materials changed", reply["message"])
                self.assertEqual("pending", json.loads(self.redis.get(self.module.request_key("run")))["status"])
                self.assertEqual("error", self.module._plan_run("app", request["arguments"], request)["result"])
            run.assert_not_called()
            read.return_value = request["preview"]["target"]
            self.assertTrue(self.module.decide_request("app", "run", {}, "approve", expected_plan=plan)["data"]["execute_allowed"])

    def test_stale_rejection_does_not_retry_failed_resume(self):
        request = {"app_id": "app", "request_id": "done", "status": "completed", "resume_status": "failed"}
        self.redis.set(self.module.request_key("done"), json.dumps(request))
        self.redis.set(self.module.result_key("done"), json.dumps({"status": "completed"}))
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module, "_request_actor_error", return_value=""), mock.patch.object(self.module, "_audit"):
            stale = self.module.decide_request("app", "done", {}, "reject")
            self.assertFalse(stale["resume"])
            self.assertEqual("completed", stale["data"]["status"])
            self.assertTrue(self.module.decide_request("app", "done", {}, "approve")["resume"])

    def test_legacy_plan_approval_cannot_execute_or_consume_pending_request(self):
        request = {"request_id": "old", "app_id": "app", "execution": "butler_api",
                   "status": "pending", "expires_at": int(self.module.time.time()) + 60}
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module, "_request_actor_error", return_value=""), mock.patch.object(
                self.module, "_request_execution_error", return_value="") as execute, mock.patch.object(
                self.module, "_audit"):
            for tool, changes in (("run", {}), ("schedule", {"schedule": "on"}),
                                  ("update", {"cycle_type": "cycle"}), ("update", {"article_language": "en"})):
                request.update(tool_id="seenical.plan." + tool, arguments=dict(changes, task_id="1"))
                current = {"target": {"revision": 0}} if tool == "run" else {"revision": 0, "publication": {"title_count": 2}}
                for preview, plan in ((current, None), ({"after": changes}, {"task_id": "1"})):
                    self.redis.set(self.module.request_key("old"), json.dumps(dict(request, preview=preview)))
                    result = self.module.decide_request("app", "old", {}, "approve", expected_plan=plan)
                    self.assertEqual("error", result["result"])
                    self.assertIn("Refresh Console", result["message"])
                    self.assertEqual("pending", json.loads(self.redis.get(self.module.request_key("old")))["status"])
            execute.assert_not_called()
            self.assertEqual("rejected", self.module.decide_request("app", "old", {}, "reject")["data"]["status"])

    def test_same_console_user_can_resume_request_after_client_refresh(self):
        request = {
            "app_id": "app", "actor_subject_id": "11", "im_user_id": "22",
            "client_instance_id": "tab-before-refresh", "seenical_session_id": "session-a",
            "chatbot_id": "bot-a", "conversation_type": "CHAT", "conversation_id": "22",
            "runtime": {"type": "butler_api", "version": 1},
        }
        capability = {
            "app_id": "app", "actor_subject_id": "11", "im_user_id": "22",
            "client_instance_id": "tab-after-refresh", "seenical_session_id": "session-a",
            "chatbot_id": "bot-a", "chatbot_ids": ["bot-a"],
            "conversation_type": "CHAT", "conversation_id": "22",
            "runtimes": {"butler_api": 1},
        }
        actor = {
            "subject_id": "11", "im_user_id": "22",
            "client_instance_id": "tab-after-refresh",
        }
        self.redis.set(
            self.module.capability_key("app", "tab-after-refresh"),
            json.dumps(capability))
        with mock.patch.object(self.module, "_redis", return_value=self.redis):
            self.assertEqual("", self.module._request_actor_error(request, actor))

    def test_same_console_user_can_resume_request_after_browser_session_restore(self):
        request = {
            "app_id": "app", "actor_subject_id": "11", "im_user_id": "22",
            "client_instance_id": "browser-a", "seenical_session_id": "local-session-a",
            "chatbot_id": "bot-a", "conversation_type": "CHAT", "conversation_id": "22",
            "runtime": {"type": "butler_api", "version": 1},
        }
        capability = {
            "app_id": "app", "actor_subject_id": "11", "im_user_id": "22",
            "client_instance_id": "browser-b", "seenical_session_id": "restored-session-b",
            "chatbot_id": "bot-a", "chatbot_ids": ["bot-a"],
            "conversation_type": "CHAT", "conversation_id": "22",
            "runtimes": {"butler_api": 1},
        }
        actor = {
            "subject_id": "11", "im_user_id": "22", "client_instance_id": "browser-b",
        }
        self.redis.set(
            self.module.capability_key("app", "browser-b"),
            json.dumps(capability))
        with mock.patch.object(self.module, "_redis", return_value=self.redis):
            self.assertEqual("", self.module._request_actor_error(request, actor))

    def test_expired_request_uses_mysql_display_snapshot(self):
        now = int(self.module.time.time())
        snapshot = {
            "schema_version": 1, "request_id": "request-old", "app_id": "app",
            "actor_subject_id": "11", "im_user_id": "22",
            "client_instance_id": "browser-a", "seenical_session_id": "old-session",
            "chatbot_id": "bot-a", "conversation_type": "CHAT", "conversation_id": "22",
            "runtime": {"type": "butler_api", "version": 1},
            "tool_id": "seenical.plan.list", "tool_name": "List plans",
            "execution": "butler_api", "risk": "read", "status": "pending",
            "created_at": now - 9000, "expires_at": now - 1800,
            "trigger_message_id": "message-a",
        }
        capability = {
            "app_id": "app", "actor_subject_id": "11", "im_user_id": "22",
            "client_instance_id": "browser-b", "seenical_session_id": "new-session",
            "chatbot_id": "bot-a", "chatbot_ids": ["bot-a"],
            "conversation_type": "CHAT", "conversation_id": "22",
            "runtimes": {"butler_api": 1},
        }
        actor = {
            "subject_id": "11", "im_user_id": "22", "client_instance_id": "browser-b",
        }
        self.redis.set(
            self.module.capability_key("app", "browser-b"), json.dumps(capability))
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module.lanying_agent_tools_storage, "get_agent_tool_request_view",
                return_value=snapshot):
            result = self.module.get_request_for_actor("app", "request-old", actor)
        self.assertEqual("ok", result["result"])
        self.assertEqual("expired", result["data"]["status"])

    def test_missing_historical_request_returns_expired_tombstone(self):
        actor = {
            "subject_id": "11", "im_user_id": "22",
            "client_instance_id": "browser-b",
        }
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module.lanying_agent_tools_storage, "get_agent_tool_request_view",
                return_value=None):
            result = self.module.get_request_for_actor(
                "app", "missing-request", actor)

        self.assertEqual("ok", result["result"])
        self.assertEqual({
            "schema_version": 1,
            "request_id": "missing-request",
            "status": "expired",
            "unavailable": True,
        }, result["data"])

    def test_mysql_display_snapshot_excludes_execution_context_and_credentials(self):
        snapshot = self.module._request_view_snapshot({
            "request_id": "request-a", "app_id": "app", "status": "pending",
            "expires_at": 1700000000,
            "arguments": {
                "name": "Plan", "token": "secret", "apiKey": "secret",
            },
            "preview": {"after": {
                "name": "Plan", "temporary_password": "secret",
                "url": "https://example.com/file?X-Amz-Signature=secret#access_token=secret",
            }},
            "continuation": {"preset": {"messages": ["private"]}},
            "tool_call": {"id": "call-a"},
            "resume_message": "provider diagnostic",
        })
        self.assertNotIn("continuation", snapshot)
        self.assertNotIn("tool_call", snapshot)
        self.assertNotIn("resume_message", snapshot)
        self.assertNotIn("token", snapshot["arguments"])
        self.assertNotIn("apiKey", snapshot["arguments"])
        self.assertNotIn("temporary_password", snapshot["preview"]["after"])
        self.assertEqual(
            "https://example.com/file",
            snapshot["preview"]["after"]["url"])

    def test_mysql_display_snapshot_removes_url_userinfo(self):
        snapshot = self.module._request_view_snapshot({
            "request_id": "request-a", "app_id": "app", "status": "pending",
            "expires_at": 1700000000,
            "arguments": {
                "url": "https://user:password@example.com:8443/file?mode=read#section",
            },
        })
        self.assertEqual(
            "https://example.com:8443/file",
            snapshot["arguments"]["url"])

    def test_mysql_display_snapshot_keeps_malformed_text(self):
        snapshot = self.module._request_view_snapshot({
            "request_id": "request-a", "app_id": "app", "status": "pending",
            "expires_at": 1700000000,
            "arguments": {"article_prompt": "Explain http://[ as plain text"},
        })
        self.assertEqual(
            "Explain http://[ as plain text",
            snapshot["arguments"]["article_prompt"])

    def test_callback_endpoint_rejects_query_credentials_and_fragments(self):
        for endpoint in [
                "https://api.example.com/callback?token=secret",
                "https://api.example.com/callback?mode=test",
                "https://api.example.com/callback#credential"]:
            with self.assertRaisesRegex(ValueError, "callback endpoint"):
                self.module._validate_public_url(
                    endpoint, https_only=True, allow_query=False)

    def test_public_url_rejects_sensitive_query_parameter_variants(self):
        for url in [
                "https://example.com/page?access_token=secret",
                "https://example.com/page?apiKey=secret",
                "https://example.com/page?temporary-password=secret"]:
            with self.assertRaisesRegex(ValueError, "credential query"):
                self.module._validate_public_url(url)

    def test_visible_request_still_requires_the_same_im_conversation(self):
        request = {
            "app_id": "app", "actor_subject_id": "11", "im_user_id": "22",
            "client_instance_id": "browser-a", "seenical_session_id": "session-a",
            "chatbot_id": "bot-a", "conversation_type": "GROUPCHAT", "conversation_id": "group-a",
            "runtime": {"type": "butler_api", "version": 1},
        }
        capability = {
            "app_id": "app", "actor_subject_id": "11", "im_user_id": "22",
            "client_instance_id": "browser-b", "seenical_session_id": "session-b",
            "chatbot_id": "bot-a", "chatbot_ids": ["bot-a"],
            "conversation_type": "GROUPCHAT", "conversation_id": "group-b",
            "runtimes": {"butler_api": 1},
        }
        actor = {
            "subject_id": "11", "im_user_id": "22", "client_instance_id": "browser-b",
        }
        self.redis.set(
            self.module.capability_key("app", "browser-b"),
            json.dumps(capability))
        with mock.patch.object(self.module, "_redis", return_value=self.redis):
            self.assertEqual(
                "tool request client capability is no longer valid",
                self.module._request_actor_error(request, actor))

    def test_another_console_user_cannot_resume_visible_request(self):
        request = {
            "app_id": "app", "actor_subject_id": "11", "im_user_id": "22",
            "client_instance_id": "tab-a", "seenical_session_id": "session-a",
            "chatbot_id": "bot-a", "conversation_type": "CHAT", "conversation_id": "22",
            "runtime": {"type": "butler_api", "version": 1},
        }
        actor = {
            "subject_id": "12", "im_user_id": "22", "client_instance_id": "tab-b",
        }
        self.assertEqual(
            "tool request does not belong to current user",
            self.module._request_actor_error(request, actor))

    def test_read_request_can_be_reclaimed_after_client_refresh(self):
        now = self.module.time.time()
        request = {
            "schema_version": 1, "request_id": "request-read", "app_id": "app",
            "actor_subject_id": "11", "im_user_id": "22",
            "client_instance_id": "tab-before-refresh", "seenical_session_id": "session-a",
            "chatbot_id": "bot-a", "conversation_type": "CHAT", "conversation_id": "22",
            "execution": "butler_api", "risk": "read",
            "runtime": {"type": "butler_api", "version": 1},
            "status": "awaiting_client_result", "expires_at": int(now) + 60,
        }
        capability = {
            "app_id": "app", "actor_subject_id": "11", "im_user_id": "22",
            "client_instance_id": "tab-after-refresh", "seenical_session_id": "session-a",
            "chatbot_id": "bot-a", "chatbot_ids": ["bot-a"],
            "conversation_type": "CHAT", "conversation_id": "22",
            "runtimes": {"butler_api": 1},
        }
        actor = {
            "subject_id": "11", "im_user_id": "22",
            "client_instance_id": "tab-after-refresh",
        }
        self.redis.set(self.module.request_key("request-read"), json.dumps(request))
        self.redis.set(
            self.module.capability_key("app", "tab-after-refresh"),
            json.dumps(capability))
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module, "_request_execution_error", return_value=""), mock.patch.object(
                self.module, "_audit"):
            result = self.module._decide_request_locked(
                "app", "request-read", actor, "approve")
        self.assertTrue(result["data"]["execute_allowed"])

    def test_schedule_uses_reviewed_revision_and_redacts_legacy_credentials(self):
        args = {"task_id": "1", "schedule": "on"}
        task = {"task_id": "1", "revision": 0, "schedule": "off", "deploy": {"gitbook_token": "legacy"}}
        with mock.patch.object(self.module.lanying_grow_ai, "get_task", create=True, return_value=task), \
                mock.patch.object(self.module.lanying_grow_ai, "set_task_schedule", create=True,
                                  return_value={"result": "ok", "data": {"resource": task}}) as save:
            preview = self.module._preview_tool("app", "seenical.plan.schedule", args, {})
            result = self.module.execute_tool("app", "seenical.plan.schedule", args, {"preview": preview})
            save.assert_called_once_with("app", "1", "on", adopt_seenical=True, expected_revision=0)
            self.assertNotIn("gitbook_token", result["data"]["resource"]["deploy"])
            self.assertNotIn("revision", self.module._preview_tool(
                "app", "seenical.plan.schedule", dict(args, schedule="off"), {}))

    def test_loop_publication_preview_uses_resulting_plan_without_title_files_or_credentials(self):
        task = {"revision": 0, "schedule": "off", "auto_deploy": "off", "site_id_list": ["42"],
                "target_dir": "/qa", "keywords": "A\r\n \nB", "file_list": [{"url": "signed"}],
                "deploy": {"gitbook_token": "private"}}
        with mock.patch.object(self.module.lanying_grow_ai, "get_task", return_value=task):
            resume = self.module._preview_tool("app", "seenical.plan.schedule", {"task_id": "1", "schedule": "on"}, {})
            self.assertEqual({"auto_deploy": "off", "site_id_list": ["42"], "target_dir": "/qa",
                              "title_count": 2, "title_file_count": 1}, resume["publication"])
            start = self.module._preview_tool("app", "seenical.plan.update", {
                "task_id": "1", "cycle_type": "cycle", "site_id_list": ["51"], "auto_deploy": "on",
                "target_dir": "/wiki", "keywords": "new"}, {})
            self.assertEqual({"auto_deploy": "on", "site_id_list": ["51"], "target_dir": "/wiki",
                              "title_count": 1, "title_file_count": 1}, start["publication"])
            self.assertNotIn("publication", self.module._preview_tool(
                "app", "seenical.plan.schedule", {"task_id": "1", "schedule": "off"}, {}))

    def test_plan_preview_only_contains_business_fields(self):
        with mock.patch.object(
                self.module.lanying_grow_ai, "get_task",
                create=True,
                return_value={"task_id": "1", "prompt": "old", "revision": 3}):
            preview = self.module._preview_tool("app", "seenical.plan.update", {
                "task_id": "1", "prompt": "new"
            }, {})
        self.assertEqual({"prompt": "old"}, preview["before"])
        self.assertEqual({"prompt": "new"}, preview["after"])
        self.assertEqual(3, preview["revision"])
        with mock.patch.object(self.module.lanying_grow_ai, "patch_task", create=True) as save:
            self.module._plan_update("app", {"task_id": "1", "prompt": "new"}, {"preview": preview})
            save.assert_called_once_with("app", "1", {"prompt": "new"}, adopt_seenical=True, expected_plan_revision=3)

    def test_pending_plan_request_can_retarget_and_refreeze_arguments(self):
        self.activate_catalog()
        now = int(self.module.time.time())
        request = {
            "schema_version": 1, "request_id": "request-target", "app_id": "app",
            "actor_subject_id": "11", "im_user_id": "22",
            "client_instance_id": "tab-a", "seenical_session_id": "session-a",
            "chatbot_id": "bot-a", "conversation_type": "CHAT", "conversation_id": "22",
            "tool_id": "seenical.plan.update", "tool_version": 1,
            "execution": "butler_api", "risk": "write",
            "runtime": {"type": "butler_api", "version": 1},
            "arguments": {"task_id": "old", "article_language": "en"},
            "arguments_hash": "old-hash",
            "tool_call": {"id": "call-a", "type": "function", "function": {
                "name": "seenical_plan_update", "arguments": "{}"
            }},
            "status": "pending", "expires_at": now + 60,
        }
        actor = {"subject_id": "11", "im_user_id": "22", "client_instance_id": "tab-a"}
        self.redis.set(self.module.request_key("request-target"), json.dumps(request))
        tasks = [
            {"task_id": "new", "name": "New plan", "chatbot_id": "bot-b", "schedule": "off"},
            {"task_id": "old", "name": "Old plan", "chatbot_id": "bot-a", "schedule": "on"},
        ]
        def get_task(app_id, task_id):
            return next((item for item in tasks if item["task_id"] == task_id), None)
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module, "_request_actor_error", return_value=""), mock.patch.object(
                self.module, "_audit") as audit, mock.patch.object(
                self.module.lanying_grow_ai, "get_task", create=True,
                side_effect=get_task), mock.patch.object(
                self.module.lanying_grow_ai, "get_task_list", create=True,
                return_value={"result": "ok", "data": {"list": tasks}}), mock.patch.object(
                self.module.lanying_chatbot, "get_chatbot", create=True,
                side_effect=lambda app_id, chatbot_id: {"name": "Current" if chatbot_id == "bot-a" else "Other"}):
            result = self.module.retarget_request(
                "app", "request-target", actor, "new")
        self.assertEqual("ok", result["result"])
        updated = json.loads(self.redis.get(self.module.request_key("request-target")))
        self.assertEqual({"task_id": "new", "article_language": "en"}, updated["arguments"])
        self.assertEqual(updated["arguments"], json.loads(updated["tool_call"]["function"]["arguments"]))
        self.assertEqual({"article_language": None}, updated["preview"]["before"])
        self.assertEqual("new", result["data"]["target_selector"]["selected_id"])
        self.assertTrue(result["data"]["target_selector"]["options"][0]["current_agent"])
        audit.assert_called_once()
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module, "_request_actor_error", return_value=""), mock.patch.object(
                self.module, "_request_execution_error", return_value="") as execution, mock.patch.object(
                self.module, "_audit"):
            for stale in ({"task_id": "old", "revision": 0}, {"task_id": "new", "revision": 1}):
                reply = self.module.decide_request("app", "request-target", actor, "approve", expected_plan=stale)
                self.assertTrue(reply["data"]["review_required"])
                self.assertFalse(reply["resume"])
                self.assertEqual("pending", json.loads(self.redis.get(self.module.request_key("request-target")))["status"])
            execution.assert_not_called()
            reply = self.module.decide_request("app", "request-target", actor, "approve",
                                               expected_plan={"task_id": "new", "revision": 0})
            self.assertTrue(reply["data"]["execute_allowed"])

    def test_non_pending_or_unknown_plan_request_cannot_retarget(self):
        now = int(self.module.time.time())
        base = {
            "request_id": "request-target", "app_id": "app", "tool_id": "seenical.plan.update",
            "status": "completed", "expires_at": now + 60,
        }
        actor = {"subject_id": "11", "im_user_id": "22", "client_instance_id": "tab-a"}
        self.redis.set(self.module.request_key("request-target"), json.dumps(base))
        with mock.patch.object(self.module, "_redis", return_value=self.redis), mock.patch.object(
                self.module, "_request_actor_error", return_value=""):
            result = self.module.retarget_request("app", "request-target", actor, "new")
        self.assertEqual("error", result["result"])
        self.assertIn("no longer", result["message"])

    def test_target_change_and_approval_share_one_request_lock(self):
        request_id = "request-locked"
        self.redis.set(
            f"lanying_connector:agent_tools:decision_lock:{request_id}",
            "approving")
        with mock.patch.object(self.module, "_redis", return_value=self.redis):
            result = self.module.retarget_request(
                "app", request_id,
                {"subject_id": "11", "im_user_id": "22", "client_instance_id": "tab-a"},
                "new")
        self.assertEqual("error", result["result"])
        self.assertIn("being updated", result["message"])

    def test_non_client_functions_keep_legacy_behavior(self):
        functions = [
            {"name": "legacy_http", "function_call": {"type": "http"}},
            {"name": "legacy_system", "function_call": {"type": "system"}},
        ]
        self.assertEqual(functions, self.module.filter_supported_client_functions(
            "app", {"chatbot_id": "1"}, functions))

    def test_public_notification_limits_are_shared(self):
        class Pipeline:
            def __init__(self, values): self.values = values
            def incr(self, key): return self
            def expire(self, key, ttl): return self
            def execute(self): return self.values
        for values, expected in [([10, True, 60, True], True), ([11, True, 1, True], False), ([1, True, 61, True], False)]:
            with mock.patch.object(self.module, "_redis", return_value=types.SimpleNamespace(
                    pipeline=lambda transaction=True, values=values: Pipeline(values))):
                self.assertEqual(expected, self.module._rate_limit_notification("127.0.0.1"))


if __name__ == "__main__":
    unittest.main()
