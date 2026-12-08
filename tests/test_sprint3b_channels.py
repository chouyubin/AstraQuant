"""Sprint 3B channel concurrency, explicit model grants and Weixin outbox."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import threading

import pytest

from aq_next.local_sandbox_paper import LocalSandboxError
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.settings import LLMSettingsStore
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
from test_first_model_setup_http import ACTION, _host, _post, _request
from test_personal_weixin import http_sandbox, post


def test_grants_migrate_independently_and_local_selection_wins(tmp_path):
    with ProfileLease.acquire(tmp_path) as lease:
        settings = LLMSettingsStore(tmp_path, profile_lease=lease)
        cfg = {"enabled": True, "provider_type": "openai-compatible", "protocol": "openai-chat-completions",
               "deployment": "USER_CONFIGURED_REMOTE", "base_url": "https://example.invalid/v1",
               "api_key": "fixture", "quick_model": "research", "deep_model": "strategy"}
        settings.save(cfg)
        local = {"service_id": "svc-" + "a" * 24, "model": "research"}
        settings.save_named_chat_service(local["service_id"], {
            "enabled": True, "quick_model": "research", "deep_model": "research",
            "base_url": "http://127.0.0.1:1234/v1", "deployment": "USER_CONFIGURED_LOCAL",
            "provider_type": "openai-compatible", "protocol": "openai-chat-completions",
            "display_name": "local",
        }, create=True)
        team = SandboxMultiAgentStore(tmp_path)
        first, second = team.sandbox_cloud_permissions(settings, {})["models"]
        team.sandbox_cloud_permissions(settings, {**first, "enabled": True})
        old = json.loads(team.file_path.read_text(encoding="utf-8"))
        del old["cloud_grants"]
        team.file_path.write_text(json.dumps(old), encoding="utf-8")
        grants = team.sandbox_cloud_permissions(settings, {**second, "enabled": True})["grants"]
        assert grants == [{**first, "weixin": True}, {**second, "weixin": True}]
        bound = team.bind_cloud_context(settings, first, weixin=True)
        team.sandbox_cloud_permissions(settings, {**second, "enabled": False})
        bound["_cloud_grant_check"](*settings.connection_settings())
        assert not team.bind_cloud_context(settings, second, weixin=True).get("allow_remote")
        team.update_config({"default_chat_model": local})
        for weixin in (False, True):
            assert team.bind_cloud_context(settings, {}, weixin=weixin) == local
        settings.save({**cfg, "api_key": "rotated-fixture"})
        with pytest.raises(LocalSandboxError, match="授权"):
            bound["_cloud_grant_check"](*settings.connection_settings())


@pytest.mark.parametrize("consent", [False, True])
def test_first_cloud_model_http_grants_only_with_explicit_consent(tmp_path, monkeypatch, consent):
    from aq_next.providers.openai_compatible import OpenAICompatibleProvider

    monkeypatch.setattr(OpenAICompatibleProvider, "list_model_details",
                        lambda self: [{"id": "controlled-model"}])
    profile = tmp_path / "profile"
    with _host(profile) as (_, base, csrf):
        request = _request("https://example.invalid/v1")
        request["config"]["deployment"] = "USER_CONFIGURED_REMOTE"
        request["allow_sandbox_context"] = consent
        status, response = _post(base, csrf, ACTION, request)
        assert status == 200, response
        status, result = post(base, "/api/local-sandbox/cloud-grant", **{"X-AQN-CSRF": csrf})
        assert status == 200, result
        assert [r["model"] for r in result["grants"]] == (["controlled-model"] if consent else [])
        if consent:
            status, _ = post(base, "/api/local-sandbox/cloud-grant", {"enabled": False}, **{"X-AQN-CSRF": csrf})
            assert status == 200
            assert _post(base, csrf, ACTION, request)[0] == 200
            assert post(base, "/api/local-sandbox/cloud-grant", **{"X-AQN-CSRF": csrf})[1]["grants"] == []


def test_desktop_research_allows_concurrent_weixin_query_and_notification_ack(tmp_path, monkeypatch):
    from aq_next import sandbox_chat_router

    entered, release = threading.Event(), threading.Event()
    dispatch = sandbox_chat_router.dispatch_sandbox_chat

    def research(**kwargs):
        if kwargs["payload"]["message"] == "慢速研判":
            entered.set()
            assert release.wait(10)
            return {"kind": "STATUS", "summary": "研判完成"}
        return dispatch(**kwargs)

    monkeypatch.setattr(sandbox_chat_router, "dispatch_sandbox_chat", research)
    with http_sandbox(tmp_path / "profile") as (wb, base, csrf):
        admin = {"X-AQN-CSRF": csrf}
        prefix = "/api/personal-weixin/"
        def manage(action, data=None):
            return post(base, prefix + action, data, **admin)
        assert manage("test-notification")[1]["code"] == "PERSONAL_WEIXIN_BIND_REQUIRED"
        _, enabled = manage("enable", {"notifications_enabled": False})
        bearer = {"Authorization": "Bearer " + json.loads(Path(enabled["connection_file"]).read_text())["token"]}
        def bridge(action, data=None):
            code, value = post(base, prefix + "bridge/" + action, data, **bearer)
            assert code == 200, value
            return value
        def send(key, text):
            return bridge("message", {"account_id": "wx", "sender_id": "user", "message_id": key, "text": text})
        send("bind", "绑定 " + enabled["pairing_code"])
        assert manage("test-notification")[1]["code"] == "PERSONAL_WEIXIN_NOTIFICATIONS_DISABLED"
        assert manage("enable", {"notifications_enabled": True})[0] == 200
        assert manage("test-notification")[1]["test_notification"] == "QUEUED"
        assert manage("test-notification")[1]["test_notification"] == "QUEUED"
        notice, = bridge("poll")["deliveries"]
        assert "测试通知" in notice["text"] and notice["sender_id"] == "user"
        bridge("ack", {"id": notice["id"], "ok": True})
        assert not bridge("poll")["deliveries"]
        wb.execute("local_sandbox_enable", {"initial_cash": "12345", "start_automatic": False})
        thread = wb.execute("home_thread_create", {"scope": "sandbox", "title": "desktop"})["thread"]["thread_id"]
        with ThreadPoolExecutor(max_workers=2) as pool:
            desktop = pool.submit(wb.execute, "local_sandbox_dispatch", {
                "thread_id": thread, "command_key": "slow", "message": "慢速研判", "allow_network_quotes": False})
            try:
                assert entered.wait(3)
                reply = pool.submit(send, "status", "查询当前详细情况").result(4)
                assert "可用资金 ¥12345.00" in reply["text"] and not desktop.done()
            finally:
                release.set()
            assert desktop.result(5)["summary"] == "研判完成"


def test_first_model_grant_storage_failure_keeps_connection_receipt(tmp_path, monkeypatch):
    from aq_next.providers.openai_compatible import OpenAICompatibleProvider

    monkeypatch.setattr(OpenAICompatibleProvider, "list_model_details", lambda _: [{"id": "controlled-model"}])
    def fail_save(*args):
        raise OSError("controlled storage failure")
    monkeypatch.setattr(SandboxMultiAgentStore, "_save_unlocked", fail_save)
    with _host(tmp_path / "profile") as (_, base, csrf):
        request = _request("https://example.invalid/v1")
        request["config"]["deployment"] = "USER_CONFIGURED_REMOTE"
        status, result = _post(base, csrf, ACTION, {**request, "allow_sandbox_context": True})
        assert status == 200 and result["status"] == "SAVED"
        assert "授权未完成" in result["sandbox_authorization_notice"]
        assert post(base, "/api/local-sandbox/cloud-grant", **{"X-AQN-CSRF": csrf})[1]["grants"] == []
