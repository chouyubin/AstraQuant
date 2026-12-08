import json

import pytest

from test_acceptance_phase1 import FakeLLMHandler, fake_llm_url

from aq_next.local_sandbox_paper import LocalSandboxError
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore, _resolve_model_route
from test_personal_chat_connection_snapshot import _open_host


def test_launch_and_manual_mode_keep_per_symbol_permission_and_circuit(tmp_path, monkeypatch):
    worker_requests = []

    def sync_worker(**kwargs):
        worker_requests.append(kwargs["enabled"])
        return kwargs["enabled"]

    monkeypatch.setattr("aq_next.sandbox_multi_agent.sync_autopilot_worker", sync_worker)
    with _open_host(tmp_path / "profile") as (http, _):
        code, sandbox = http.post("local_sandbox_enable", {"start_automatic": True})
        assert code == 200, sandbox
        team = SandboxMultiAgentStore(tmp_path / "profile", sandbox["account_id"])
        assert sandbox["active"] and sandbox["multi_agent"]["autopilot"]["execution_mode"] == "FULL_AUTO"
        assert worker_requests == [True]
        team.add_watchlist_items([{"symbol": "601899.SH", "auto_trade_enabled": False}])
        code, manual = http.post("local_sandbox_enable", {"start_automatic": False})
        assert code == 200, manual
        assert manual["active"] and not manual["multi_agent"]["autopilot"]["enabled"]
        assert manual["multi_agent"]["watchlist_items"][0]["auto_trade_enabled"] is False
        assert worker_requests == [True, False]

        code, automatic = http.post("local_sandbox_enable", {"start_automatic": True})
        assert code == 200, automatic
        team.evaluate_circuit("2026-12-05", 100000)
        assert team.evaluate_circuit("2026-12-05", 91000)["tripped"]
        code, rejected = http.post("local_sandbox_enable", {"start_automatic": True})
        assert code >= 400 and rejected["error"] == "SANDBOX_AUTOPILOT_CIRCUIT_TRIPPED"
        code, rejected = http.post("local_sandbox_team_config", {"autopilot": {"execution_mode": "FULL_AUTO"}})
        assert code >= 400 and rejected["error"] == "SANDBOX_AUTOPILOT_CIRCUIT_TRIPPED"
        assert team.status()["autopilot"]["execution_mode"] == "SEMI_AUTO"


def test_role_routes_save_independently_and_pick_named_service(tmp_path, fake_llm_url, monkeypatch):
    requests = []

    def complete(handler):
        body = json.loads(handler.rfile.read(int(handler.headers["Content-Length"])))
        requests.append((handler.path, body["model"]))
        return handler._reply(200, {
            "model": body["model"],
            "choices": [{"message": {"content": "fixture analysis"}}],
            "usage": {"prompt_tokens": 8, "completion_tokens": 8, "total_tokens": 16},
        })

    monkeypatch.setattr(FakeLLMHandler, "do_POST", complete)
    service = "svc-" + "f" * 24
    with _open_host(tmp_path / "profile") as (http, settings):
        default = dict(provider_type="openai-compatible", deployment="USER_CONFIGURED_LOCAL",
                       base_url=f"{fake_llm_url}/default", quick_model="shared", deep_model="default-deep", enabled=True)
        settings.save(default)
        named_url = f"{fake_llm_url}/named"
        settings.save_named_chat_service(service, {
            **default, "base_url": named_url, "display_name": "Named", "deep_model": "named-deep",
        }, create=True)
        roles = {
            "market_analyst": {"service_id": service, "model": "shared"},
            "fundamental_analyst": {"service_id": service, "model": "named-deep"},
            "synthesizer": {"service_id": service, "model": "named-deep"},
        }
        for role, route in roles.items():
            code, saved = http.post("local_sandbox_team_config", {"role_models": {role: route}})
            assert code == 200, saved
        code, status = http.post("local_sandbox_team_status", {})
        assert code == 200, status
        for role, route in roles.items():
            assert status["role_models"][role] == route
            cfg, _, model = _resolve_model_route(
                settings, requested_service="default", requested_model="default-deep",
                role_override=status["role_models"][role],
            )
            assert cfg.base_url == named_url
            assert (model["service_id"], model["model"]) == (service, route["model"])
        with pytest.raises(LocalSandboxError, match="不可用"):
            _resolve_model_route(settings, role_override={"service_id": service, "model": "default-deep"})
        config, _, option = _resolve_model_route(settings, requested_service=service)
        assert config.base_url == named_url and option["service_id"] == service
        with pytest.raises(LocalSandboxError) as error:
            _resolve_model_route(settings, requested_service="svc-" + "0" * 24)
        assert error.value.code == "SANDBOX_RESEARCH_MODEL_UNAVAILABLE"

        code, started = http.post("local_sandbox_enable", {"start_automatic": False})
        assert code == 200, started
        code, run = http.post("local_sandbox_team_run", {
            "message": "Team research", "allow_network_quotes": False,
            "model": "default-deep", "service_id": "default",
        })
        assert code == 200, run
        failures = [(role["role_id"], role["error"]) for role in run["run"]["roles"] if role["error"]]
        assert not failures
        assert ("/v1/named/chat/completions", "shared") in requests
        assert requests.count(("/v1/named/chat/completions", "named-deep")) == 2
        assert ("/v1/default/chat/completions", "default-deep") in requests

        requests.clear()
        code, chat = http.post("local_sandbox_chat", {
            "message": "A plain question", "include_context": False, "allow_network_quotes": False,
            "model": "shared", "service_id": service,
        })
        assert code == 200, chat
        assert requests == [("/v1/named/chat/completions", "shared")]


def test_sandbox_threads_replay_owned_history_and_read_current_ledger(tmp_path, monkeypatch):
    from io import BytesIO

    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.providers import budgeted
    from aq_next.workbench import Workbench

    profile = tmp_path / "profile"
    owner = ["test-owner-a"]
    requests = []

    def scoped_store(_workbench):
        return LocalSandboxStore(profile, owner[0])

    def complete(request, *, timeout, cancel_signal=None):
        body = json.loads(request.data)
        requests.append(body)
        return BytesIO(json.dumps({
            "model": body["model"], "choices": [{"message": {"content": "Fixture model reply"}}],
            "usage": {"prompt_tokens": 12, "completion_tokens": 7},
        }).encode())

    monkeypatch.setattr(Workbench, "_local_sandbox_store", scoped_store)
    monkeypatch.setattr(budgeted, "_default_opener", complete)
    scope = {"scope": "sandbox"}

    def send(http, thread_id, key, message, **args):
        return http.post("local_sandbox_dispatch", {"thread_id": thread_id, "command_key": key,
                         "message": message, "allow_network_quotes": False, **args})

    with _open_host(profile) as (http, settings):
        assert http.post("local_sandbox_enable", {"start_automatic": False})[0] == 200
        settings.save({"enabled": True, "provider_type": "openai-compatible", "deployment": "USER_CONFIGURED_LOCAL",
                       "base_url": "http://127.0.0.1:1234/v1", "quick_model": "thread-model", "deep_model": "thread-model"})
        threads = [http.post("home_thread_create", {**scope, "title": title})[1]["thread"]["thread_id"] for title in ("甲", "乙")]
        first, second = threads
        assert {t["thread_id"] for t in http.post("home_thread_list", scope)[1]["items"]} == set(threads)
        assert send(http, first, "learn-style", "记住以后用详细方式回答")[1]["preference"]["value"] == "detailed"
        assert "详细" in send(http, second, "read-style", "查看长期偏好")[1]["summary"]
        assert send(http, first, "learn-note", "记住：比较采矿企业时查看单位采选成本")[1]["knowledge"]
        assert "单位采选成本" in send(http, second, "read-note", "查看长期知识库")[1]["summary"]
        assert send(http, first, "answer-a", "Question exclusively for A", route_mode="single")[0] == 200
        assert send(http, first, "answer-a-2", "Follow-up for A", route_mode="single")[0] == 200
        assert requests[-1]["messages"][1]["content"] == "Question exclusively for A"
        ledger = scoped_store(None)
        ledger.adjust_cash({"action": "deposit", "amount": "321.00", "command_key": "deposit-test"})
        assert send(http, second, "answer-b", "Question in B", route_mode="single")[0] == 200
        wire = requests[-1]["messages"]
        assert [entry["role"] for entry in wire] == ["system", "user"]
        assert "100321.00" in wire[0]["content"] and '"answer_style": "detailed"' in wire[0]["content"]
        assert "单位采选成本" in wire[0]["content"]
        code, card = send(http, first, "order-card", "买入紫金矿业 100 股")
        assert code == 200 and card["order"]["symbol"] == "601899.SH" and not ledger.status()["orders"]
        assert send(http, second, "order-card", "买入紫金矿业 100 股")[0] >= 400

    with _open_host(profile) as (http, _):
        code, history = http.post("home_thread_open", {**scope, "thread_id": first})
        assert code == 200
        assert all(row["evidence"]["home_conversation"]["account_id"] == "sandbox:test-owner-a" for row in history["items"])
        saved = history["items"][-1]["evidence"]["sandbox_chat_result"]
        assert saved["kind"] == "ACTION_CONFIRM" and saved["order"] == card["order"]
        code, cached = send(http, first, "order-card", "买入紫金矿业 100 股")
        assert code == 200 and cached["cached"] and cached["order"] == card["order"]
        order = {"chat_command_key": "order-card", "command_key": "test-confirm", "symbol": "601899.SH",
                 "side": "BUY", "quantity": 100, "reference_price": "18.50", "limit_price": "18.50"}
        assert http.post("local_sandbox_submit_order", {**order, "thread_id": second})[0] >= 400
        assert not scoped_store(None).status()["orders"]
        code, receipt = http.post("local_sandbox_submit_order", {**order, "thread_id": first})
        assert code == 200 and receipt["action"] == "order_submitted"
        code, retry = http.post("local_sandbox_submit_order", {**order, "thread_id": first, "command_key": "second-confirm"})
        assert code == 200 and retry["cached"] and retry["order"] == receipt["order"]
        assert len(scoped_store(None).status()["orders"]) == 1
        code, confirmed = http.post("home_thread_open", {**scope, "thread_id": first})
        assert code == 200 and confirmed["items"][-1]["evidence"]["sandbox_chat_result"]["chat_command_key"] == "order-card"
        owner[0] = "test-owner-b"
        assert http.post("local_sandbox_enable", {"start_automatic": False})[0] == 200
        assert http.post("home_thread_list", scope)[1]["items"] == []
        assert http.post("home_thread_open", {**scope, "thread_id": first})[0] >= 400
        assert not http.post("home_account_preferences_read", scope)[1]["items"]
        other = http.post("home_thread_create", {**scope, "title": "其他账户"})[1]["thread"]["thread_id"]
        assert send(http, other, "other-knowledge", "查看长期知识库")[1]["knowledge"] == []


def test_threaded_sandbox_remote_requires_the_exact_authorized_route(tmp_path, monkeypatch):
    from io import BytesIO

    from aq_next.providers import budgeted

    requests = []

    def complete(request, *, timeout, cancel_signal=None):
        body = json.loads(request.data)
        requests.append(body)
        return BytesIO(json.dumps({
            "model": body["model"], "choices": [{"message": {"content": "Fixture remote reply"}}],
            "usage": {"prompt_tokens": 12, "completion_tokens": 7},
        }).encode())

    monkeypatch.setattr(budgeted, "_default_opener", complete)
    with _open_host(tmp_path / "profile") as (http, settings):
        assert http.post("local_sandbox_enable", {"start_automatic": False})[0] == 200
        settings.save({"enabled": True, "provider_type": "openai-compatible", "deployment": "USER_CONFIGURED_REMOTE",
                       "base_url": "https://models.example/v1", "quick_model": "fixture", "deep_model": "fixture",
                       "api_key": "fixture"})
        thread = http.post("home_thread_create", {"scope": "sandbox", "title": "远端授权"})[1]["thread"]["thread_id"]
        option = http.post("home_personal_chat_options", {})[1]["models"][0]
        body = {"thread_id": thread, "message": "Review the positions", "route_mode": "single", "service_id": "default",
                "model": "fixture", "allow_network_quotes": False}
        for key, auth in (("denied", {}), ("stale", {"allow_remote": True, "connection_id": "stale"})):
            code, result = http.post("local_sandbox_dispatch", {**body, "command_key": key, **auth})
            assert code >= 400 and result["error"] == "SANDBOX_REMOTE_CONTEXT_NOT_AUTHORIZED" and not requests
            assert "请授权后重发" in result["message"]
        code, result = http.post("local_sandbox_dispatch", {**body, "command_key": "allowed", "allow_remote": True,
                                 "connection_id": option["connection_id"]})
        assert code == 200 and result["kind"] == "SINGLE" and len(requests) >= 1
        assert "当前沙盒持仓" in requests[-1]["messages"][0]["content"]
        if len(requests) > 1:
            assert "当前沙盒持仓" not in requests[0]["messages"][0]["content"]


def test_sandbox_watchlist_reference_and_order_continuation_stay_in_thread(tmp_path, monkeypatch):
    from aq_next import sandbox_chat_router

    monkeypatch.setattr(sandbox_chat_router, "fetch_market_context", lambda *_args, **_kwargs: {
        "last_price": "10.00", "source": "LOCAL_RETAINED_DAILY",
    })
    with _open_host(tmp_path / "profile") as (http, _):
        assert http.post("local_sandbox_enable", {"start_automatic": False})[0] == 200
        first, second = [
            http.post("home_thread_create", {"scope": "sandbox", "title": title})[1]["thread"]["thread_id"]
            for title in ("甲", "乙")
        ]

        def send(command, message, *, thread=first, **fields):
            return http.post("local_sandbox_dispatch", {
                "thread_id": thread, "command_key": command, "message": message,
                "allow_network_quotes": False, **fields,
            })

        assert send("add-first", "把紫金矿业加入自选")[0] == 200
        assert send("add-second", "把松霖科技加入自选")[0] == 200
        assert send("read-list", "看看我的自选")[1]["kind"] == "STATUS"
        request = "这两只分别买入100股，限价10元"
        assert send("without-context", request, thread=second)[1].get("kind") != "ACTION_CONFIRM"
        code, card = send("first-card", request)
        assert code == 200 and card["kind"] == "ACTION_CONFIRM" and card["order"]["quantity"] == 100, card
        resume = card["resume"]
        code, too_early = send("too-early", **resume)
        assert code == 200 and too_early["kind"] == "STATUS"
        assert "前一张委托确认卡" in too_early["summary"]

        def confirm(card, command):
            return http.post("local_sandbox_submit_order", {
                **card["order"], "thread_id": first,
                "chat_command_key": card["command_key"], "command_key": command,
            })

        assert confirm(card, "first-confirm")[1]["status"] == "PENDING"
        code, next_card = send("second-card", **resume)
        assert code == 200 and next_card["kind"] == "ACTION_CONFIRM" and next_card["order"]["quantity"] == 100
        assert {card["order"]["symbol"], next_card["order"]["symbol"]} == {"601899.SH", "603992.SH"}
        assert confirm(next_card, "second-confirm")[1]["status"] == "PENDING"
        assert confirm(next_card, "second-retry")[1]["cached"]
        ledger = http.post("local_sandbox_status", {})[1]
        assert ledger["pending_order_count"] == 2 and ledger["fills"] == []


def test_sandbox_candidate_continuation_is_thread_bound_after_cold_reopen(tmp_path, monkeypatch):
    from aq_next import ashare_symbol_resolver, sandbox_chat_router

    profile = tmp_path / "profile"
    resolver = ashare_symbol_resolver.AshareSymbolResolver(profile, allow_network=False, directory_fetcher=lambda: [
        {"symbol": "600701.SH", "name": "海云科技"}, {"symbol": "600702.SH", "name": "海云设备"},
    ])
    monkeypatch.setattr(ashare_symbol_resolver, "AshareSymbolResolver", lambda *_args, **_kw: resolver)
    scope = {"scope": "sandbox"}
    with _open_host(profile) as (http, _):
        assert http.post("local_sandbox_enable", {"start_automatic": False})[0] == 200
        first, second = [http.post("home_thread_create", {**scope, "title": title})[1]["thread"]["thread_id"] for title in ("甲", "乙")]
        code, result = http.post("local_sandbox_dispatch", {"thread_id": first, "command_key": "candidate",
                                "message": "买入海云 100 股", "allow_network_quotes": False})
        assert code == 200 and result["kind"] == "CANDIDATE_CONFIRM"
    monkeypatch.setattr(sandbox_chat_router, "_CONTINUATION_KEY", b"new-signing-key-after-process-restart")
    with _open_host(profile) as (http, _):
        opened = http.post("home_thread_open", {**scope, "thread_id": first})[1]
        card = opened["items"][-1]["evidence"]["sandbox_chat_result"]
        payload = {**card["confirmation"], "selected_symbols": ["600702.SH"], "allow_network_quotes": False}
        code, refused = http.post("local_sandbox_dispatch", {**payload, "command_key": "cross-thread", "thread_id": second})
        assert code >= 400 and refused["error"] == "SANDBOX_CHAT_SELECTION_INVALID"
        code, resumed = http.post("local_sandbox_dispatch", {**payload, "command_key": "resume", "thread_id": first})
        assert code == 200 and resumed["order"]["symbol"] == "600702.SH"
