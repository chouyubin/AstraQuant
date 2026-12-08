from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Thread

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.workbench import Workbench


@pytest.mark.parametrize("via_bootstrap_http", [False, True], ids=["workbench", "bootstrap-http"])
def test_home_personal_chat_uses_saved_local_model_and_replays_without_paper(tmp_path, via_bootstrap_http, monkeypatch):
    requests = []
    local_discovery = []

    class LocalModel(BaseHTTPRequestHandler):
        def do_GET(self):
            assert self.path == "/v1/models"
            local_discovery.append(self.path)
            self._reply({"data": [
                {"id": "local-fast"},
                {"id": "local-deep", "supported_reasoning_efforts": ["low", "high", "unsupported"]},
                {"id": "not-saved", "supported_reasoning_efforts": ["high"]},
            ]})

        def do_POST(self):
            row = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append((self.path, row))
            self._reply({
                "model": row["model"],
                "choices": [{"message": {"content": "Local answer"}}],
                "usage": {"prompt_tokens": 4, "completion_tokens": 3, "total_tokens": 7},
            })

        def _reply(self, payload):
            response = json.dumps(payload).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(response)))
            self.end_headers()
            self.wfile.write(response)

    with ThreadingHTTPServer(("127.0.0.1", 0), LocalModel) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with ExitStack() as stack:
                if via_bootstrap_http:
                    import sqlite3

                    from test_home_conversation_flow import _HttpFlow
                    from test_paper_bootstrap import _bootstrap

                    bootstrap, lease = _bootstrap(tmp_path)
                    stack.callback(lease.close)
                    stack.callback(bootstrap.close)
                    http = _HttpFlow(bootstrap, bootstrap=True)
                    stack.callback(http.close)

                    def execute(action, payload):
                        status, result = http.post(action, payload)
                        if status != 200:
                            raise ValueError(result.get("error", str(result)))
                        return result

                    execute("initialize_account", {
                        "command_key": "personal-chat-bootstrap-account",
                        "initial_cash": "100000.00",
                    })

                    def ledger():
                        uri = (tmp_path / "paper.sqlite3").resolve().as_uri() + "?mode=ro"
                        db = sqlite3.connect(uri, uri=True)
                        try:
                            return json.loads(db.execute("SELECT body FROM state").fetchone()[0])
                        finally:
                            db.close()

                    original_ledger = ledger()
                    assert not original_ledger["orders"]
                else:
                    lease = stack.enter_context(ProfileLease.acquire(tmp_path))
                    execute = Workbench(tmp_path, profile_lease=lease).execute
                assert execute("home_personal_chat_options", {})["models"] == []
                execute("save_model_settings", {
                    "command_key": "personal-chat-settings-fixture",
                    "config": {
                        "provider_type": "openai-compatible",
                        "deployment": "USER_CONFIGURED_LOCAL",
                        "protocol": "openai-chat-completions",
                        "base_url": f"http://127.0.0.1:{server.server_port}/v1",
                        "quick_model": "local-fast",
                        "deep_model": "local-deep",
                        "enabled": True,
                    },
                })
                assert execute("test_model_settings", {"command_key": "check-deep", "model": "local-deep"})["status"] == "CONNECTED"
                options = execute("home_personal_chat_options", {})
                assert [option["model"] for option in options["models"]] == ["local-fast", "local-deep"]
                assert [option["reasoning_levels"] for option in options["models"]] == [[], ["low", "high"]]

                request = {"command_key": "one", "message": "为什么买入100股", "model": "local-deep",
                           "reasoning_effort": "high", "context_scope": "message-only",
                           "paper_account_id": original_ledger["account_id"] if via_bootstrap_http else None}
                clarification = execute("home_personal_chat", {
                    **request, "command_key": "paper-missing-symbol", "message": "买入100股",
                })
                assert clarification["paper_action"]["blockers"] == ["ORDER_INSTRUMENT_ID_REQUIRED"]
                not_ready = execute("home_personal_chat", {
                    **request, "command_key": "paper-not-ready", "message": "买入600519.SH 100股，限价9.05元",
                })
                assert not_ready["paper_action"]["blockers"] == ["PAPER_ACCOUNT_NOT_BOUND"]
                assert not requests
                with pytest.raises(ValueError, match="PERSONAL_CHAT_REQUEST_INVALID"):
                    execute("home_personal_chat", {**request, "account_id": "foreign"})
                with pytest.raises(ValueError, match="MODEL_CONFIGURATION_SAVE_REQUIRED"):
                    execute("home_personal_chat", {**request, "model": "unknown"})
                with pytest.raises(ValueError, match="PERSONAL_CHAT_REASONING_UNVERIFIED"):
                    execute("home_personal_chat", {**request, "reasoning_effort": "medium"})
                answer = execute("home_personal_chat", request)
                assert answer["model"] == "local-deep"
                assert answer["reported_model"] == "local-deep"
                assert answer["reasoning_effort"] == "high"
                with pytest.raises(ValueError, match="PERSONAL_CHAT_CONTEXT_TOO_SMALL"):
                    execute("home_personal_chat", {**request, "command_key": "reject-budget", "context_tokens": 1})
                assert requests[0][1]["reasoning_effort"] == "high"
                assert answer["reply"] == "Local answer"
                assert answer["execution_authority"] is False
                assert answer["cached"] is False
                assert requests[0][0] == "/v1/chat/completions"
                assert requests[0][1]["messages"] == [{"role": "user", "content": "为什么买入100股"}]
                assert "tools" not in requests[0][1]
                fast = execute("home_personal_chat", {
                    **request, "command_key": "two", "model": "local-fast", "reasoning_effort": None,
                })
                assert fast["reported_model"] == "local-fast"
                assert requests[1][1]["model"] == "local-fast"
                assert "reasoning_effort" not in requests[1][1]
                assert execute("home_personal_chat", request)["cached"] is True
                with pytest.raises(ValueError, match="IDEMPOTENCY_CONFLICT"):
                    execute("home_personal_chat", {**request, "message": "Conflicting prompt."})
                execute("save_model_settings", {
                    "command_key": "untrusted-endpoint-fixture",
                    "config": {
                        "base_url": "https://provider.example/v1",
                        "deployment": "USER_CONFIGURED_REMOTE",
                    },
                })
                blocked = execute("home_personal_chat_options", {})
                assert blocked["models"] == []
                assert blocked["blocker"] == "PERSONAL_CHAT_LOOPBACK_MODEL_REQUIRED"
                with pytest.raises(ValueError, match="PERSONAL_CHAT_LOOPBACK_MODEL_REQUIRED"):
                    execute("home_personal_chat", {**request, "command_key": "remote"})
                assert len(requests) == 2

                from urllib.request import Request
                from aq_next.providers import budgeted

                cloud_dispatches = []
                original_opener = budgeted._default_opener

                def contract_opener(req, *, timeout, cancel_signal=None):
                    if not req.full_url.startswith(("https://provider.example/", "https://token-plan-cn.xiaomimimo.com/")):
                        return original_opener(req, timeout=timeout, cancel_signal=cancel_signal)
                    cloud_dispatches.append((req.full_url, req.get_header("Authorization")))
                    fixture = Request(
                        f"http://127.0.0.1:{server.server_port}/v1/chat/completions",
                        data=req.data, headers=dict(req.header_items()), method=req.get_method(),
                    )
                    response = original_opener(fixture, timeout=timeout, cancel_signal=cancel_signal)
                    # Test transport only: present the contract URL to the production redirect check.
                    response.geturl = lambda: req.full_url
                    return response

                monkeypatch.setattr(budgeted, "_default_opener", contract_opener)
                execute("save_model_settings", {
                    "command_key": "legacy-cloud-key-fixture",
                    "config": {"api_key": "fixture-cloud-only"},
                })
                named = execute("save_named_model_service", {
                    "command_key": "named-cloud-fixture", "service_id": None,
                    "config": {
                        "provider_type": "openai-compatible",
                        "deployment": "USER_CONFIGURED_REMOTE",
                        "protocol": "openai-chat-completions",
                        "base_url": "https://provider.example/v1",
                        "quick_model": "local-deep", "deep_model": "local-deep",
                        "display_name": "Named remote fixture", "api_key": "fixture-named-only",
                        "enabled": True,
                    },
                })
                service_id = named["service"]["service_id"]
                named_local = execute("save_named_model_service", {
                    "command_key": "named-loopback-fixture", "service_id": None,
                    "config": {
                        "provider_type": "openai-compatible",
                        "deployment": "USER_CONFIGURED_LOCAL",
                        "protocol": "openai-chat-completions",
                        "base_url": f"http://127.0.0.1:{server.server_port}/v1",
                        "quick_model": "local-fast", "deep_model": "local-deep",
                        "display_name": "Named local fixture", "enabled": True,
                    },
                })["service"]["service_id"]
                before_discovery = len(local_discovery)
                before_options = len(requests)
                options = execute("home_personal_chat_options", {})
                assert len(requests) == before_options and cloud_dispatches == []
                assert {(row["service_id"], row["remote"]) for row in options["models"]} == {
                    ("default", True), (service_id, True), (named_local, False),
                }
                assert len(local_discovery) == before_discovery
                assert all(not row["reasoning_levels"] for row in options["models"])
                execute("test_model_settings", {"command_key": "check-named-deep", "service_id": named_local,
                                                "model": "local-deep"})
                observed = execute("home_personal_chat_options", {"service_id": named_local})
                assert len(local_discovery) == before_discovery + 1
                assert [row["reasoning_levels"] for row in observed["models"] if row["service_id"] == named_local] == [[], ["low", "high"]]
                assert cloud_dispatches == []
                route_ids = {row["service_id"]: row["connection_id"] for row in options["models"]}
                cloud = {**request, "command_key": "named-cloud", "reasoning_effort": None, "service_id": service_id}
                with pytest.raises(ValueError, match="PERSONAL_CHAT_REMOTE_CONFIRMATION_REQUIRED"):
                    execute("home_personal_chat", cloud)
                assert cloud_dispatches == []
                cloud["allow_remote"] = True
                with pytest.raises(ValueError, match="PERSONAL_CHAT_REMOTE_SELECTION_CHANGED"):
                    execute("home_personal_chat", cloud)
                cloud["connection_id"] = route_ids[service_id]
                answer_cloud = execute("home_personal_chat", cloud)
                assert answer_cloud["service_id"] == service_id and answer_cloud["reply"] == "Local answer"
                assert requests[-1][1]["messages"] == [{"role": "user", "content": "为什么买入100股"}]
                assert cloud_dispatches == [("https://provider.example/v1/chat/completions", "Bearer fixture-named-only")]
                assert execute("home_personal_chat", cloud)["cached"] is True
                history = {
                    **cloud, "command_key": "follow-up", "message": "Next sample.",
                    "context_scope": "recent-personal", "history_keys": [answer_cloud["history_key"]],
                }
                for foreign in ({**history, "service_id": "default", "connection_id": route_ids["default"]},
                                {**history, "history_keys": [fast["history_key"]]}):
                    with pytest.raises(ValueError, match="PERSONAL_CHAT_HISTORY_UNAVAILABLE"):
                        execute("home_personal_chat", foreign)
                assert len(cloud_dispatches) == 1
                assert execute("home_personal_chat", history)["context_scope"] == "recent-personal"
                assert requests[-1][1]["messages"] == [
                    {"role": "user", "content": "为什么买入100股"},
                    {"role": "assistant", "content": "Local answer"},
                    {"role": "user", "content": "Next sample."},
                ]
                legacy = {**cloud, "command_key": "legacy-cloud", "service_id": "default",
                          "connection_id": route_ids["default"]}
                assert execute("home_personal_chat", legacy)["service_id"] == "default"
                assert cloud_dispatches[-1][1] == "Bearer fixture-cloud-only"
                assert len(cloud_dispatches) == 3
                # The controlled transport records the bytes the official Token Plan endpoint would receive.
                execute("save_model_settings", {"command_key": "mimo-token-plan", "config": {
                    "base_url": "https://token-plan-cn.xiaomimimo.com/v1",
                    "quick_model": "mimo-v2.6-flash", "deep_model": "mimo-v2.6-flash", "api_key": "fixture-new-endpoint"}})
                option = next(o for o in execute("home_personal_chat_options", {})["models"] if o["service_id"] == "default")
                assert option["reasoning_levels"] == ["enabled", "disabled"] and option["context_limit"] == 1048576
                result = execute("home_personal_chat", {**legacy, "command_key": "mimo-thinking",
                    "model": option["model"], "connection_id": option["connection_id"],
                    "context_tokens": 2048, "reasoning_effort": "enabled"})
                assert result["context_tokens"] == 2048 and result["reasoning_effort"] == "enabled"
                assert requests[-1][1]["thinking"] == {"type": "enabled"} and "reasoning_effort" not in requests[-1][1]
                if via_bootstrap_http:
                    assert execute("home_chat", {"command_key": "normal-ask", "message": "Explain the ledger."})[
                        "blockers"
                    ] == ["MODEL_CAPABILITY_NOT_READY"]
                    status, response = http.post("home_chat_result_read", {})
                    assert status == 422 and response["error"] == "PAPER_BOOTSTRAP_NOT_READY: home_chat_result_read"
                    status, state = http.get_status()
                    assert status == 200
                    assert state["runtime"] is None and state["scheduler"] is None
                    assert state["account_assembly"]["status"] == "NOT_ASSEMBLED"
                    assert bootstrap.paper_application is None
                    assert ledger() == original_ledger
                    assert len(requests) == 6
        finally:
            server.shutdown()
            thread.join(timeout=3)

@pytest.mark.parametrize("port,owner,metadata,expected", [
    (1234, "studio", {"models":[{"key":"model-a", "max_context_length":32768,
                               "loaded_instances":[{"id":"model-a","config":{"context_length":4096}}]}]},4096),
    (1234, "studio", {"models":[{"key":"model-a","max_context_length":32768,"loaded_instances":[]}]},None),
    (11434, "library", {"models":[{"model":"model-a","context_length":8192}]},8192),
    (8080, "llamacpp", {"model_alias":"model-a","default_generation_settings":{"n_ctx":2048}},2048),
    (8080, "llamacpp", {"model_alias":"another","default_generation_settings":{"n_ctx":2048}},None),
    (9000, "unknown", {},None),
])
def test_loaded_window_uses_matching_running_instance(monkeypatch, port, owner, metadata, expected):
    from aq_next.providers.openai_compatible import LLMProviderConfig, OpenAICompatibleProvider
    provider = OpenAICompatibleProvider(LLMProviderConfig(provider_type="openai-compatible",
        base_url=f"http://127.0.0.1:{port}/v1", deployment="USER_CONFIGURED_LOCAL",
        quick_model="model-a", deep_model="model-a"))
    monkeypatch.setattr(provider, "_request", lambda method, path, **kw: metadata if path != "models" else
                        {"data":[{"id":"model-a","owned_by":owner,"context_length":32768}]})
    row, = provider.list_model_details()
    assert row["context_window"] == 32768
    assert row.get("loaded_context_tokens") == expected
