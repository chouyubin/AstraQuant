from __future__ import annotations

from contextlib import nullcontext
from dataclasses import replace
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import json
import re
from threading import Event, Thread
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest
import test_paper_application_manual_preview as manual_preview_fixtures
from aq_next.web import handler_for_bootstrap, handler_for_workbench
from aq_next.workbench import Workbench


PREVIEW_REQUEST_SCHEMA = "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1"
CONFIRM_REQUEST_SCHEMA = "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1"


def test_bj_home_order_drafts_preserve_terms_and_require_missing_fields():
    from aq_next.home_conversation import build_preview_proposal, parse_home_action

    # The chat parser preserves integer shares. Eligibility, lot rules and
    # sellable quantity remain the original preview/confirmation owner's job.
    for verb, side, quantity in (("买入", "BUY", 201), ("卖出", "SELL", 1)):
        parsed = parse_home_action(f"{verb} CN.BJ.430047 数量{quantity} 限价9.05")
        draft = build_preview_proposal(
            parsed=parsed, command_key=f"bj-home-{side}",
            account_id="controlled-bj-account", ledger_version=7,
        )
        assert draft["instrument_id"] == "CN.BJ.430047"
        assert draft["side"] == side
        assert draft["quantity"] == quantity
        assert draft["limit_price"] == "9.05"
        assert draft["expected_ledger_version"] == 7
        assert draft["account_id"] == "controlled-bj-account"
        assert draft["schema"] == PREVIEW_REQUEST_SCHEMA
    for text, blocker in (
        ("买入 CN.BJ.430047 限价9.05", "ORDER_QUANTITY_REQUIRED"),
        ("卖出 CN.BJ.430047 数量1", "ORDER_LIMIT_PRICE_REQUIRED"),
        ("买入 CN.BJ.430047 数量0 限价9.05", "ORDER_QUANTITY_INVALID"),
        ("买入 CN.BJ.430047 数量201 限价0", "ORDER_LIMIT_PRICE_INVALID"),
    ):
        parsed = parse_home_action(text)
        assert parsed.action_intent
        assert parsed.operation is None
        assert parsed.fields is None
        assert parsed.blockers == (blocker,)


class _HttpFlow:
    def __init__(self, workbench, *, bootstrap: bool = False):
        handler = handler_for_bootstrap(workbench) if bootstrap else handler_for_workbench(workbench)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self.server.daemon_threads = True
        self.thread = Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.root = f"http://127.0.0.1:{self.server.server_port}"
        static_path = "/js/terminal.js" if bootstrap else "/workbench.js"
        with urlopen(self.root + static_path, timeout=5) as response:
            text = response.read().decode("utf-8")
        match = re.search(r"window\.__AQN_TOKEN=(.*?);", text)
        assert match is not None
        self.token = json.loads(match.group(1))

    def post(self, action: str, payload: dict):
        request = Request(
            f"{self.root}/api/workbench/{action}",
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "X-AQN-CSRF": self.token,
            },
        )
        try:
            with urlopen(request, timeout=10) as response:
                return response.status, json.loads(response.read().decode("utf-8"))
        except HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def get_status(self):
        try:
            with urlopen(self.root + "/api/workbench", timeout=10) as response:
                return response.status, json.loads(response.read().decode("utf-8"))
        except HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)


@pytest.fixture
def config7_local_qwen_original_owner(tmp_path, monkeypatch, request):
    """Build an isolated CONFIG/7 Bootstrap owner with its original budgeted local route."""
    from copy import deepcopy
    from datetime import datetime

    import _lease_support
    import aq_next.paper_runtime_resources as resources_module
    from aq_next.account_catalog import AccountCatalog
    from aq_next.paper_account_assembly import assemble_account_siblings
    from aq_next.paper_account_config import save_account_configuration
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.paper_profile import calendar_binding_digest
    from aq_next.persistence.ledger import ClockReading
    from aq_next.providers.budgeted import BudgetStore
    from aq_next.providers.configured_model import load_configured_model, public_connection_digest
    from aq_next.providers.settings import LLMSettingsStore
    from aq_next.research.team_binding import MODEL_ROLE_IDS
    from test_daily_account_config import request as daily_request

    open_host = getattr(request, "param", True)
    if type(open_host) is not bool:
        raise ValueError("CONFIG7_HOME_FIXTURE_OPEN_HOST_INVALID")
    model_id = "qwen3.6-35b-a3b"

    class LocalQwenHandler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            raw = self.rfile.read(int(self.headers["Content-Length"]))
            request_body = json.loads(raw)
            self.server.requests.append(request_body)
            content = "受控本机 Qwen 回答：仅作只读讨论，不改变策略、风险或账本。"
            response = json.dumps({
                "id": "chatcmpl-config7-local-owner",
                "object": "chat.completion",
                "created": 0,
                "model": request_body["model"],
                "choices": [{
                    "index": 0,
                    "finish_reason": "stop",
                    "message": {"role": "assistant", "content": content},
                }],
                "usage": {"prompt_tokens": 24, "completion_tokens": 16, "total_tokens": 40},
            }, ensure_ascii=False).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(response)))
            self.end_headers()
            self.wfile.write(response)

    model_server = ThreadingHTTPServer(("127.0.0.1", 0), LocalQwenHandler)
    model_server.daemon_threads = True
    model_server.requests = []
    model_thread = Thread(target=model_server.serve_forever, daemon=True)
    model_thread.start()

    bootstrap = None
    lease = None
    try:
        catalog = AccountCatalog(tmp_path / "config7-local-qwen-catalog")
        created = catalog.create_account(
            name="CONTROLLED CONFIG7 local Qwen", initial_cash="100000.00",
            command_key="config7-local-qwen-create",
        )
        profile = catalog.profile_path(created["account_id"])
        lease = _lease_support.open_for(profile)
        endpoint = f"http://127.0.0.1:{model_server.server_port}/v1"
        model_settings = LLMSettingsStore(profile, profile_lease=lease)
        model_settings.save({
            "provider_type": "openai-compatible",
            "display_name": "Isolated CONFIG/7 local Qwen",
            "base_url": endpoint,
            "deployment": "USER_CONFIGURED_LOCAL",
            "quick_model": model_id,
            "deep_model": model_id,
            "protocol": "openai-chat-completions",
            "api_key_ref": "CONTROLLED_CONFIG7_LOCAL_QWEN",
            "timeout": 5.0,
            "max_retries": 0,
            "max_output_tokens": 128,
            "max_input_bytes": 200_000,
            "enabled": True,
        })
        configured_model = load_configured_model(
            profile, expected_model=model_id, profile_lease=lease,
        )
        model_config = configured_model.config
        route = {
            "provider_id": configured_model.provider_id,
            "public_connection_digest": public_connection_digest(
                provider_id=configured_model.provider_id,
                endpoint=model_config.base_url,
                protocol=model_config.protocol,
                deployment=model_config.deployment,
                credential_ref=model_config.api_key_ref,
            ),
            "endpoint_identity": model_config.base_url,
            "protocol": model_config.protocol,
            "deployment": model_config.deployment,
            "credential_ref": model_config.api_key_ref,
            "requested_model_id": model_config.quick_model,
            "request_options": {},
            "capacity": {
                "context_tokens": 32_000,
                "output_tokens": 128,
                "max_input_bytes": 200_000,
                "max_response_bytes": 64_000,
                "capacity_basis": {
                    "kind": "RELIABLE_MANUAL",
                    "source_ref": "CONTROLLED_CONFIG7_LOCAL_QWEN_CAPACITY",
                    "observed_at": "2026-11-16T10:00:00+08:00",
                },
                "token_count_method": {
                    "method_id": "controlled-whitespace-counter@1",
                    "source_ref": "tests/test_home_conversation_flow.py",
                },
            },
            "timeout_seconds": 5,
            "concurrency_limit": 1,
        }
        routes = [
            {"role_id": role, "primary": deepcopy(route), "fallbacks": []}
            for role in MODEL_ROLE_IDS
        ]
        configuration = daily_request(created["account_id"], routes=routes)
        configuration["model_name"] = model_id
        configuration["model_provider_id"] = route["provider_id"]
        configuration["calendar_id"] = "CN-EXCHANGE-SSE"
        configuration["schedule"]["calendar_id"] = "CN-EXCHANGE-SSE"
        configuration["calendar_digest"] = calendar_binding_digest(
            "CN-EXCHANGE-SSE", tuple(configuration["schedule"]["trading_days"]),
        )
        saved = save_account_configuration(
            profile, profile_lease=lease, command_key="config7-local-qwen-save",
            configuration=configuration,
        )
        assemble_account_siblings(
            profile, lease, command_key="config7-local-qwen-assemble",
        )
        budget = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
        budget.ensure_model_usage_grant(
            saved["model_grant_id"], saved["model_grant_version"], saved["model_account_id"],
            source_config={"team_role_routes": saved["team_role_routes"]},
            max_output_tokens=128, max_input_bytes=200_000,
        )

        class FixedClock:
            provider_id = "CONTROLLED_CONFIG7_LOCAL_QWEN_CLOCK"

            def __call__(self):
                point = datetime.fromisoformat("2026-11-04T16:30:00+08:00")
                return ClockReading(point, point, self.provider_id)

            commit_reading = __call__

        clock = FixedClock()
        monkeypatch.setattr(resources_module, "WindowsNtpClock", lambda **_kwargs: clock)

        def forbidden(*_args, **_kwargs):
            raise AssertionError("opening the CONFIG/7 owner must not probe a model or market source")

        monkeypatch.setattr(resources_module, "_verify_model_inference", forbidden)
        monkeypatch.setattr(resources_module.ObservedPaperMarketData, "probe", forbidden)
        bootstrap = create_bootstrap_application(profile, lease)
        application = bootstrap.paper_application
        if open_host:
            bootstrap.open_paper_application(
                command_key="config7-local-qwen-open", _maintenance_review=True,
            )
            application = bootstrap.paper_application
            assert application.spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"
            assert application.spec.model_ready is False
            assert application.spec.paper_fill_ready is False
            assert application._auto_tick is False
            assert application._scheduler_thread is None
        yield SimpleNamespace(
            profile=profile, lease=lease, bootstrap=bootstrap, application=application,
            model_server=model_server, model_id=model_id, endpoint=endpoint,
            model_settings=model_settings, budget=budget,
            grant_id=saved["model_grant_id"],
        )
    finally:
        if bootstrap is not None:
            bootstrap.close()
        if lease is not None:
            _lease_support.clear()
        model_server.shutdown()
        model_server.server_close()
        model_thread.join(timeout=3)


def _confirm_request(preview: dict, command_key: str) -> dict:
    return {
        "schema": CONFIRM_REQUEST_SCHEMA,
        "command_key": command_key,
        "preview_id": preview["preview_id"],
        "preview_digest": preview["preview_digest"],
        "expected_account_id": preview["account_id"],
        "expected_ledger_version": preview["ledger_version"],
    }


def _seed_sellable_lot(ledger) -> None:
    """Seed one CONTROLLED lot through the original Ledger test seam."""
    before = ledger.snapshot()

    def seed(state):
        state["cash"] = str(Decimal(state["cash"]) - Decimal("1000.00"))
        state["lots"].append({
            "instrument_id": "CN.SH.600519",
            "quantity": 100,
            "sellable_date": "2026-09-14",
            "cost": "1000.00",
            "order_id": "controlled-home-sellable-seed",
        })
        return {"seeded": 100}

    ledger._command(
        "controlled-home-sellable-seed",
        {"action": "CONTROLLED_TEST_SEED", "instrument_id": "CN.SH.600519", "quantity": 100},
        before["version"],
        seed,
    )


def _home_conversation(message: dict) -> dict:
    value = message.get("evidence", {}).get("home_conversation")
    return value if type(value) is dict else {}


def test_home_chat_rejects_sensitive_text_before_persistence_or_model_submission(tmp_path, monkeypatch):
    from aq_next.home_conversation import contains_sensitive_home_text

    app, profile, lease, _clock = manual_preview_fixtures._create_paper_default_application(tmp_path)
    workbench = Workbench(profile, application=app)
    model_calls = []
    monkeypatch.setattr(
        app.strategy_model_client,
        "complete",
        lambda *args, **kwargs: model_calls.append((args, kwargs)),
    )
    before_messages = workbench.strategy_store.messages(channel="room")
    before_ledger = app._runtime._ledger.snapshot()
    request = {
        "command_key": "home-sensitive-input-rejection",
        "message": "请不要保存 api_key=TEST_ONLY_SENTINEL",
    }
    try:
        assert contains_sensitive_home_text(request["message"])
        with pytest.raises(ValueError, match="HOME_CHAT_SENSITIVE_INPUT_REJECTED"):
            workbench._home_chat(request)
        assert workbench.strategy_store.messages(channel="room") == before_messages
        assert app._runtime._ledger.snapshot() == before_ledger
        assert model_calls == []
    finally:
        app.close()
        lease.close()


def test_home_context_scope_reaches_bound_model_without_implicit_account_data(tmp_path, monkeypatch):
    app, profile, lease, _clock = manual_preview_fixtures._create_paper_default_application(tmp_path)
    workbench = Workbench(profile, application=app)
    account_id = app.spec.account_id
    prompts = []

    def complete(_key, messages):
        prompts.append(messages)
        return SimpleNamespace(content="Research only", evidence={})

    client = SimpleNamespace(complete=complete)
    monkeypatch.setattr(workbench, "_strategy_model_capability", lambda **_: (client, True, "fixture-model", None))
    monkeypatch.setattr(workbench, "_home_account_context", lambda: {"safe_fixture": "ACCOUNT_CONTEXT_FIXTURE"})
    try:
        private = {
            "command_key": "home-private",
            "message": "How do markets work?",
            "context_mode": "message_only",
            "history_limit": 0,
        }
        workbench._home_chat(private)
        assert len(prompts) == 1
        assert "ACCOUNT_CONTEXT_FIXTURE" not in str(prompts[-1])
        assert private["message"] in str(prompts[-1])

        scoped = dict(private, command_key="home-scoped", message="What is in this account?",
                      context_mode="account", history_limit=2)
        workbench._home_chat(scoped)
        assert len(prompts) == 2
        assert "ACCOUNT_CONTEXT_FIXTURE" in str(prompts[-1])
        assert private["message"] in str(prompts[-1])
        workbench._home_chat(scoped)
        assert len(prompts) == 2
        with pytest.raises(Exception, match="STRATEGY_CHAT_COMMAND_CONFLICT"):
            workbench._home_chat(dict(scoped, history_limit=0))
        assert len(prompts) == 2
        workbench._home_chat(dict(scoped, command_key="home-account-without-history", history_limit=0))
        assert len(prompts) == 3
        assert "ACCOUNT_CONTEXT_FIXTURE" in str(prompts[-1])
        assert private["message"] not in str(prompts[-1])
        assert app._runtime._ledger.snapshot()["account_id"] == account_id
    finally:
        app.close()
        lease.close()


def test_home_chat_dispatch_identity_is_ephemeral_and_only_for_current_completed_model_call(tmp_path, monkeypatch):
    from aq_next.home_conversation import internal_command_key

    app, profile, lease, _clock = manual_preview_fixtures._create_paper_default_application(tmp_path)
    workbench = Workbench(profile, application=app)
    request = {
        "command_key": "home-dispatch-identity-regression",
        "message": "请解释当前运行状态。",
    }
    command = internal_command_key(request["command_key"])
    result = {
        "status": "COMPLETED",
        "user_message": {"request_id": command, "evidence": {}},
        "assistant_message": {
            "message_id": "MSG-home-dispatch-identity",
            "request_id": f"{command}:assistant",
            "content": "只读说明。",
            "evidence": {},
        },
    }
    persisted = []
    monkeypatch.setattr(workbench, "_strategy_model_capability", lambda **_kwargs: (object(), True, "fixture-model", None))
    monkeypatch.setattr(workbench, "_strategy_chat_model_dispatch", lambda *_args, **_kwargs: nullcontext())
    monkeypatch.setattr(workbench.strategy_store, "chat", lambda **_kwargs: result)
    monkeypatch.setattr(
        workbench.strategy_store,
        "record_home_response",
        lambda *, response, account_id, **_kwargs: persisted.append((dict(response), account_id)) or dict(response),
    )
    try:
        direct = workbench._home_chat(request)
        assert direct["_home_turn"] == {
            "schema": "AQN-HOME-DISPATCH-IDENTITY/1",
            "status": "DISPATCHED",
            "origin": "MODEL",
            "account_id": app.spec.account_id,
            "turn_request_id": command,
            "assistant_request_id": f"{command}:assistant",
            "assistant_message_id": "MSG-home-dispatch-identity",
        }
        assert "_home_turn" not in persisted[-1][0], "the dispatch marker must not be persisted into history"
        assert persisted[-1][1] == app.spec.account_id

        result["status"] = "REPLAYED"
        replayed = workbench._home_chat(request)
        assert "_home_turn" not in replayed, "a replay must not claim a newly dispatched model call"
        assert "_home_turn" not in persisted[-1][0]
    finally:
        app.close()
        lease.close()


@pytest.mark.parametrize("recipient", ["control", "personal", "team"])
def test_paper_home_action_stays_out_of_models_and_order_submission(tmp_path, monkeypatch, recipient):
    from dataclasses import replace

    from aq_next import paper_bootstrap
    from aq_next.providers import personal_home_chat

    app, profile, lease, _clock = manual_preview_fixtures._create_paper_default_application(tmp_path)
    workbench = Workbench(profile, application=app)
    http = _HttpFlow(workbench)
    config = "isolated-home-route-config"
    monkeypatch.setattr(app, "_spec", replace(app.spec, account_configuration_digest=config))

    def unexpected_dispatch(*args, **kwargs):
        pytest.fail("an explicit Paper message reached a model or order submission")

    monkeypatch.setattr(personal_home_chat, "chat", unexpected_dispatch)
    monkeypatch.setattr(app.strategy_model_client, "complete", unexpected_dispatch)
    monkeypatch.setattr(app, "confirm_manual_order_preview", unexpected_dispatch)
    bootstrap = SimpleNamespace(
        _workbench_for_current_state=lambda: workbench,
        _paper_role_ask_before_paper=unexpected_dispatch,
    )

    def send(key, message, account_id=None):
        account_id = account_id or app.spec.account_id
        if recipient == "control":
            status, response = http.post("home_chat", {"command_key": key, "message": message})
        elif recipient == "personal":
            status, response = http.post("home_personal_chat", {
                "command_key": key, "message": message, "paper_account_id": account_id,
                "model": "fixture-selected-model", "reasoning_effort": None,
                "context_scope": "message-only",
            })
        else:
            response = paper_bootstrap.BootstrapWorkbench._paper_team_ask(bootstrap, {
                "command_key": key, "material": message, "account_id": account_id,
                "configuration_digest": config,
            })
            status = 200
        assert status == 200, response
        if recipient != "control":
            assert response["command_key"] == key
            response = response["paper_action"]
        return response

    try:
        ledger = app._runtime._ledger
        before = ledger.snapshot()
        cases = [
            ("买入100股", "ORDER_INSTRUMENT_ID_REQUIRED"),
            ("卖出100股", "ORDER_INSTRUMENT_ID_REQUIRED"),
            ("买入600519.SH 100股", "ORDER_LIMIT_PRICE_REQUIRED"),
            ("卖出600519.SH 一百股，限价9.05元", "ORDER_QUANTITY_REQUIRED"),
            ("买入002023.SZ 100股，限价9.05元", "ORDER_INSTRUMENT_NOT_IN_PAPER_POOL"),
            ("加仓600519.SH 100股，限价9.05元", "ORDER_POSITION_CHANGE_TERMS_REQUIRED"),
            ("减仓600519.SH 100股，限价9.05元", "ORDER_POSITION_CHANGE_TERMS_REQUIRED"),
            ("平仓", "ORDER_POSITION_CHANGE_TERMS_REQUIRED"),
        ]
        for index, (message, blocker) in enumerate(cases):
            response = send(f"home-route-{index}", message)
            assert response["blockers"] == [blocker]
            assert response["action_proposal"] is None

        if recipient != "control":
            foreign = send("home-route-foreign", "买入600519.SH 100股，限价9.05元", "other-account")
            assert foreign["blockers"] == ["PAPER_ACCOUNT_NOT_BOUND"]
            assert foreign["action_proposal"] is None

        ready = send("home-route-buy", "买入600519.SH 100股，限价9.05元")
        proposal = ready["action_proposal"]
        assert proposal["side"] == "BUY"
        assert proposal["account_id"] == before["account_id"]
        assert proposal["expected_ledger_version"] == before["version"]
        assert send("home-route-sell", "卖出600519.SH 100股，限价9.05元")["action_proposal"]["side"] == "SELL"
        assert send("home-route-close", "清仓")["action_proposal"]["operation"] == "CLOSE_AVAILABLE"
        status, preview = http.post("manual_order_preview", proposal)
        assert status == 200 and preview["status"] == "PREVIEW_READY", preview
        assert ledger.snapshot() == before

        app.control("home-route-pause", "PAUSE")
        paused = ledger.snapshot()
        assert paused["new_enabled"] is False
        for key in ("home-route-buy", "home-route-while-paused"):
            response = send(key, "买入600519.SH 100股，限价9.05元")
            assert response["blockers"] == ["PAPER_APPLICATION_PAUSED"]
            assert response["action_proposal"] is None
        assert ledger.snapshot() == paused
    finally:
        http.close()
        app.close()
        lease.close()


def test_home_parser_history_is_tagged_with_the_current_account(tmp_path):
    app, profile, lease, _clock = manual_preview_fixtures._create_paper_default_application(tmp_path)
    workbench = Workbench(profile, application=app)
    try:
        response = workbench._home_chat({
            "command_key": "home-history-account-scope",
            "message": "买入 CN.SH.600519 数量100 限价10.00",
        })
        assert response["action_proposal"]["account_id"] == app.spec.account_id
        rows = workbench.strategy_store.request_messages(
            "HOME-" + hashlib.sha256(b"home-history-account-scope").hexdigest(),
        )
        assert len(rows) == 2
        assert all(
            item["evidence"]["home_conversation"]["account_id"] == app.spec.account_id
            for item in rows
        )
        request = {
            "command_key": "home-history-account-scope",
            "message": "买入 CN.SH.600519 数量100 限价10.00",
        }
        assert workbench._home_chat_result_read(request)["status"] == "COMPLETED"
        workbench.application = SimpleNamespace(spec=SimpleNamespace(account_id="different-paper-account"))
        with pytest.raises(ValueError, match="HOME_CHAT_RESULT_ACCOUNT_MISMATCH"):
            workbench._home_chat_result_read(request)
    finally:
        app.close()
        lease.close()


def test_home_chat_result_read_is_pending_or_rejected_without_replaying(tmp_path, monkeypatch):
    from aq_next.home_conversation import internal_command_key

    app, profile, lease, _clock = manual_preview_fixtures._create_paper_default_application(tmp_path)
    workbench = Workbench(profile, application=app)
    http = _HttpFlow(workbench)
    request = {
        "command_key": "home-result-read-saved-turn",
        "message": "买入 CN.SH.600519 数量100 限价10.00",
    }
    try:
        saved_status, saved_response = http.post("home_chat", request)
        assert saved_status == 200
        assert saved_response["action_proposal"]["account_id"] == app.spec.account_id

        monkeypatch.setattr(workbench, "_runtime_status", lambda: pytest.fail("result read called runtime status"))
        monkeypatch.setattr(workbench, "_home_chat", lambda _payload: pytest.fail("result read replayed home chat"))
        monkeypatch.setattr(workbench.strategy_store, "chat", lambda **_kwargs: pytest.fail("result read called model chat"))

        read_status, read = http.post("home_chat_result_read", request)
        assert read_status == 200
        assert read == {"status": "COMPLETED", "response": saved_response}

        missing = {"command_key": "home-result-read-missing", "message": "仍未登记的请求"}
        assert http.post("home_chat_result_read", missing) == (200, {"status": "PENDING"})

        running = {"command_key": "home-result-read-running", "message": "等待中的原消息"}
        running_id = internal_command_key(running["command_key"])
        workbench.strategy_store._claim_chat_turn(
            command=running_id,
            request_digest="home-result-read-running-digest",
            selected="room",
            user_text=running["message"],
            normalized_scope=None,
            normalized_home_sources=None,
            normalized_home_plugin_sources=None,
            normalized_home_plugin_source_context=None,
            home_account_id=app.spec.account_id,
        )
        assert http.post("home_chat_result_read", running) == (200, {"status": "PENDING"})

        wrong_message_status, wrong_message = http.post(
            "home_chat_result_read", {**request, "message": "另一条消息"},
        )
        assert wrong_message_status == 422
        assert wrong_message["error"] == "HOME_CHAT_RESULT_MESSAGE_MISMATCH"
        assert "response" not in wrong_message

        monkeypatch.setattr(
            workbench, "application",
            SimpleNamespace(spec=SimpleNamespace(account_id="different-home-account")),
        )
        wrong_account_status, wrong_account = http.post("home_chat_result_read", request)
        assert wrong_account_status == 422
        assert wrong_account["error"] == "HOME_CHAT_RESULT_ACCOUNT_MISMATCH"
        assert "response" not in wrong_account
        assert http.post("home_chat_result_read", running) == (
            422, {"error": "HOME_CHAT_RESULT_ACCOUNT_MISMATCH"},
        )
    finally:
        http.close()
        app.close()
        lease.close()


def test_home_chat_running_replay_does_not_persist_owner_reason(tmp_path, monkeypatch):
    """Keep result reads and same-command replay responsive during the model RPC."""
    from aq_next.home_conversation import internal_command_key

    app, profile, lease, _clock = manual_preview_fixtures._create_paper_default_application(tmp_path)
    workbench = Workbench(profile, application=app)
    http = _HttpFlow(workbench)
    request = {
        "command_key": "home-chat-running-duplicate",
        "message": "请解释当前策略是什么？",
    }
    command = internal_command_key(request["command_key"])
    model_entered = Event()
    release_model = Event()
    model_calls = []
    original_results = []
    original_errors = []

    def controlled_model_complete(request_id, messages):
        model_calls.append((request_id, messages))
        model_entered.set()
        if not release_model.wait(timeout=8):
            raise TimeoutError("controlled home chat model was not released")
        return SimpleNamespace(
            content="原请求的受控最终回答。",
            model="controlled-home-model",
            provider_id="CONTROLLED_TEST",
            evidence_origin=SimpleNamespace(value="CONTROLLED_TEST"),
        )

    monkeypatch.setattr(app.strategy_model_client, "complete", controlled_model_complete)
    monkeypatch.setattr(
        workbench,
        "_strategy_model_capability",
        lambda **_kwargs: (app.strategy_model_client, True, "controlled-home-model", None),
    )

    def send_original_request():
        try:
            original_results.append(http.post("home_chat", request))
        except BaseException as exc:
            original_errors.append(exc)

    original_thread = Thread(target=send_original_request, daemon=True)
    try:
        original_thread.start()
        assert model_entered.wait(timeout=5), "original request did not reach the controlled model"

        pending_status, pending = http.post("home_chat_result_read", request)
        assert pending_status == 200
        assert pending == {"status": "PENDING"}

        duplicate_status, duplicate = http.post("home_chat", request)
        assert duplicate_status == 200
        assert duplicate["reply"] == "STRATEGY_CHAT_OUTCOME_UNKNOWN"
        assert duplicate["blockers"] == ["STRATEGY_CHAT_OUTCOME_UNKNOWN"]
        assert len(model_calls) == 1
        rows = workbench.strategy_store.request_messages(command)
        assert len(rows) == 1
        assert "response" not in _home_conversation(rows[0])

        release_model.set()
        original_thread.join(timeout=10)
        assert not original_thread.is_alive(), "original HTTP chat did not finish after model release"
        assert not original_errors, repr(original_errors)
        assert len(original_results) == 1
        original_status, original_response = original_results[0]
        assert original_status == 200
        assert original_response["reply"] == "原请求的受控最终回答。"
        assert original_response["_home_turn"]["status"] == "DISPATCHED"
        persisted_response = {key: value for key, value in original_response.items() if key != "_home_turn"}
        assert len(model_calls) == 1

        rows = workbench.strategy_store.request_messages(command)
        assert [item["sender_type"] for item in rows] == ["USER", "AGENT"]
        assert all(
            _home_conversation(item).get("origin") == "MODEL"
            and _home_conversation(item).get("response") == persisted_response
            for item in rows
        )

        read_status, saved = http.post("home_chat_result_read", request)
        assert read_status == 200
        assert saved == {"status": "COMPLETED", "response": persisted_response}
    finally:
        release_model.set()
        if original_thread.ident is not None:
            original_thread.join(timeout=10)
        http.close()
        app.close()
        lease.close()


def test_home_strategy_queries_are_read_only_and_explicit_changes_use_feedback_path():
    from aq_next.home_conversation import (
        is_strategy_read_only_query,
        wants_optimization_recommendation,
        wants_strategy_feedback,
    )

    for message in (
        "当前策略是什么？", "解释一下已生效策略", "现在的策略预设是什么",
        "解释策略调整记录", "查看策略调整历史", "当前策略是否会生成回测建议？",
    ):
        assert is_strategy_read_only_query(message)
        assert not wants_optimization_recommendation(message)
        assert not wants_strategy_feedback(message)
    for message in (
        "调整下轮方向", "修改策略", "优化下一轮策略方向",
        "把策略改为趋势跟随", "解释后将策略改为趋势跟随",
    ):
        assert wants_strategy_feedback(message)
        assert not is_strategy_read_only_query(message)
        assert not wants_optimization_recommendation(message)


def test_config7_home_strategy_chat_skips_historical_backtest_contract(
    config7_local_qwen_original_owner, monkeypatch,
):
    case = config7_local_qwen_original_owner
    app = case.application
    workbench = Workbench(case.profile, application=app)
    http = _HttpFlow(workbench)
    calls = []

    def controlled_model_complete(request_id, messages):
        calls.append((request_id, messages))
        return SimpleNamespace(
            content="受控回答：按当前账户已保存研究说明，并保留数据限制。",
            model="controlled-home-model",
            provider_id="CONTROLLED_TEST",
            evidence_origin=SimpleNamespace(value="CONTROLLED_TEST"),
        )

    monkeypatch.setattr(app.strategy_model_client, "complete", controlled_model_complete)
    chat_calls = []
    original_chat = workbench.strategy_store.chat

    def observe_chat(**kwargs):
        chat_calls.append(kwargs)
        return original_chat(**kwargs)

    monkeypatch.setattr(workbench.strategy_store, "chat", observe_chat)
    try:
        status, readonly = http.post("home_chat", {
            "command_key": "config7-home-current-strategy",
            "message": "请解释当前策略是什么。",
        })
        assert status == 200
        assert readonly["reply"].startswith("受控回答")
        assert "optimization_recommendation" not in readonly
        assert chat_calls[-1]["response_contract"] is None
        assert readonly["team_research_references"]["status"] == "NOT_AVAILABLE"

        status, change = http.post("home_chat", {
            "command_key": "config7-home-change-direction",
            "message": "请调整下轮方向。",
        })
        assert status == 200
        assert change["strategy_feedback_requested"] is True
        reference = change["strategy_feedback_reference"]
        assert reference == {
            "schema": "AQN-HOME-STRATEGY-FEEDBACK-REFERENCE/1",
            "account_id": app.spec.account_id,
            "request_id": "HOME-" + hashlib.sha256(
                b"config7-home-change-direction",
            ).hexdigest(),
        }
        saved_turn = workbench.strategy_store.request_messages(reference["request_id"])
        assert [item["sender_type"] for item in saved_turn] == ["USER", "AGENT"]
        assert saved_turn[0]["content"] == "请调整下轮方向。"
        assert all(
            item["evidence"]["home_conversation"]["response"]["strategy_feedback_reference"]
            == reference for item in saved_turn
        )
        assert "optimization_recommendation" not in change
        assert chat_calls[-1]["response_contract"] is None
        assert len(calls) == 2
    finally:
        http.close()


def test_config7_home_chat_uses_original_local_budgeted_qwen_without_global_readiness(
    config7_local_qwen_original_owner,
):
    case = config7_local_qwen_original_owner
    app = case.application
    client = app.strategy_model_client
    assert client is not None
    assert client.model_id == case.model_id
    assert client.deployment == "USER_CONFIGURED_LOCAL"
    assert client.endpoint_identity == case.endpoint.rstrip("/")
    assert client.model_location.value == "LOCAL"
    assert client.evidence_origin.value == "USER_CONFIGURED_LOCAL"
    assert client.usage_grant_identity[:3] == (
        app.spec.model_grant_id, app.spec.model_grant_version, app.spec.model_account_id,
    )
    assert app._runtime._budget_client is client
    assert app._runtime.profile_lease is case.lease
    assert client.budget_store._profile_lease is case.lease

    ledger_before = app._runtime._ledger.snapshot()
    calls_before = client.budget_store.state(case.grant_id).used_calls
    workbench = Workbench(case.profile, application=app)
    http = _HttpFlow(workbench)
    try:
        status, state = http.get_status()
        assert status == 200
        assert state["strategy_workspace"]["chat_capability"]["status"] == "READY"
        assert case.model_server.requests == []
        assert app.spec.model_ready is False
        assert app.spec.paper_fill_ready is False
        assert "MODEL_CAPABILITY_NOT_READY" in app.status()["reasons"]

        status, response = http.post("home_chat", {
            "command_key": "config7-original-local-qwen-home-chat",
            "message": "请解释当前策略是什么？",
        })
        assert status == 200
        assert response["reply"] == "受控本机 Qwen 回答：仅作只读讨论，不改变策略、风险或账本。"
        assert len(case.model_server.requests) == 1
        assert case.model_server.requests[0]["model"] == case.model_id
        from aq_next.paper_account_config import inspect_account_configuration

        inspection = inspect_account_configuration(case.profile)
        assert inspection["status"] == "CONFIGURED"
        saved_configuration = inspection["configuration"]
        captured_prompt = case.model_server.requests[0]["messages"][-1]["content"]
        context_json = captured_prompt.split("最近权威研究上下文（只读）：", 1)[1].splitlines()[0]
        captured_context = json.loads(context_json)
        configured_context = captured_context["home_account_configuration"]
        assert configured_context["status"] == "CONFIGURED"
        assert configured_context["account_id"] == app.spec.account_id
        assert configured_context["configuration_digest"] == app.spec.account_configuration_digest
        assert configured_context["initial_cash"] == saved_configuration["initial_cash"]
        assert configured_context["max_position_lots"] == saved_configuration["max_position_lots"]
        assert configured_context["max_cash_fraction"] == saved_configuration["max_cash_fraction"]
        assert configured_context["configured_strategy_version"] == saved_configuration["strategy_version"]
        assert configured_context["current_strategy_version"] == app.spec.strategy_version
        assert configured_context["execution_authority"] is False
        research_reference = captured_context["home_team_research_references"]
        assert research_reference["reason_code"] == "NO_SAVED_TEAM_RESEARCH"
        assert research_reference["current_strategy_match"] is None
        assert client.budget_store.state(case.grant_id).used_calls == calls_before + 1
        assert app._runtime._ledger.snapshot() == ledger_before
        assert app.spec.model_ready is False
        assert app.spec.paper_fill_ready is False
        assert "MODEL_CAPABILITY_NOT_READY" in app.status()["reasons"]
    finally:
        http.close()


def test_config7_bootstrap_home_chat_uses_open_account_for_balance_question(
    config7_local_qwen_original_owner,
):
    case = config7_local_qwen_original_owner
    app = case.application
    ledger = app._runtime._ledger
    before = ledger.snapshot()
    calls_before = case.budget.state(case.grant_id).used_calls
    http = _HttpFlow(case.bootstrap, bootstrap=True)
    try:
        status, state = http.get_status()
        assert status == 200
        assert state["scheduler"]["plan_state"] == "ACTIVE"
        assert state["runtime"]["ledger"]["account_id"] == before["account_id"]
        assert state["runtime"]["ledger"]["version"] == before["version"]

        request = {
            "command_key": "config7-open-home-balance",
            "message": "核对当前模拟账户的现金余额、持仓和订单数量。请引用当前账本。",
        }
        status, response = http.post("home_chat", request)
        assert status == 200
        references = response["team_research_references"]
        assert references["reason_code"] == "NO_SAVED_TEAM_RESEARCH"
        assert references["account_id"] == before["account_id"]
        assert response["blockers"] == []
        assert response["action_proposal"] is None

        model_request, = case.model_server.requests
        prompt = model_request["messages"][-1]["content"]
        context = json.loads(prompt.split("最近权威研究上下文（只读）：", 1)[1].splitlines()[0])
        account_context = context["home_account_context"]
        assert account_context["account"]["account_id"] == before["account_id"]
        assert account_context["ledger"]["version"] == before["version"]
        assert account_context["ledger"]["cash"] == before["cash"]
        assert account_context["ledger"]["available_cash"] == before["available_cash"]
        assert account_context["ledger"]["position_lot_count"] == len(before["lots"])
        assert before["orders"] == {}
        assert account_context["ledger"]["order_count"] == 0
        assert "orders" not in account_context["ledger"]
        assert account_context["execution_authority"] is False
        assert case.budget.state(case.grant_id).used_calls == calls_before + 1

        case.budget.revoke_grant(case.grant_id)
        status, refused = http.post("home_chat", {**request, "command_key": "config7-open-home-revoked"})
        assert status == 200
        assert refused["reply"] == "MODEL_CAPABILITY_NOT_READY"
        assert refused["team_research_references"] == references
        assert len(case.model_server.requests) == 1
        assert ledger.snapshot() == before
    finally:
        http.close()


@pytest.mark.parametrize("config7_local_qwen_original_owner", [False], indirect=True)
def test_config7_bootstrap_home_chat_cold_opens_only_valid_post(
    config7_local_qwen_original_owner, monkeypatch,
):
    from aq_next.home_conversation import internal_command_key
    from aq_next.paper_bootstrap import BootstrapApplicationError

    case = config7_local_qwen_original_owner
    bootstrap = case.bootstrap
    assert bootstrap.paper_application is None
    http = _HttpFlow(bootstrap, bootstrap=True)
    open_calls = []
    open_snapshots = []
    original_open = bootstrap.open_paper_application

    def counted_open(*, command_key, _maintenance_review=False):
        open_calls.append((command_key, _maintenance_review))
        result = original_open(
            command_key=command_key,
            _maintenance_review=_maintenance_review,
        )
        application = bootstrap.paper_application
        assert application is not None
        open_snapshots.append(application._runtime._ledger.snapshot())
        return result

    monkeypatch.setattr(bootstrap, "open_paper_application", counted_open)

    def forbidden_start(*_args, **_kwargs):
        pytest.fail("cold home_chat must not bind or resume Paper")

    monkeypatch.setattr(bootstrap, "start_paper_application", forbidden_start)
    monkeypatch.setattr(bootstrap, "bind_execution_policy", forbidden_start)
    monkeypatch.setattr(bootstrap, "control_paper_application", forbidden_start)

    request = {
        "command_key": "config7-cold-home-chat-open",
        "message": "请解释当前策略是什么？",
    }
    try:
        status, cold_status = http.get_status()
        assert status == 200
        assert bootstrap.paper_application is None
        assert open_calls == []

        result_status, result = http.post("home_chat_result_read", request)
        assert result_status == 422
        assert result["error"] == "PAPER_BOOTSTRAP_NOT_READY: home_chat_result_read"
        assert bootstrap.paper_application is None
        assert open_calls == []

        invalid_status, invalid = http.post("home_chat", {
            **request, "unexpected": "field",
        })
        assert invalid_status == 400
        assert invalid["error"] == "HOME_CHAT_REQUEST_INVALID"
        source_status, invalid_source = http.post("home_chat", {
            **request, "mcp_source_ids": ["not-a-saved-source"],
        })
        assert source_status == 400
        assert invalid_source["error"] == "HOME_CHAT_MCP_SOURCES_INVALID"
        assert bootstrap.paper_application is None
        assert open_calls == []
        assert case.model_server.requests == []

        budget_calls_before = case.budget.state(case.grant_id).used_calls
        status, response = http.post("home_chat", request)
        assert status == 200
        application = bootstrap.paper_application
        assert application is not None
        assert application._auto_tick is False
        assert application._scheduler_thread is None
        # Fixture assembly persists an ACTIVE research plan. Its plan label is
        # separate from execution control, checked by the guards and ledger below.
        assert application._scheduler.status()["plan_state"] == "ACTIVE"
        assert application._runtime._ledger.snapshot()["new_enabled"] is False
        assert application.spec.model_ready is False
        assert application.spec.paper_fill_ready is False
        assert response["reply"] == "受控本机 Qwen 回答：仅作只读讨论，不改变策略、风险或账本。"
        assert len(case.model_server.requests) == 1
        assert case.budget.state(case.grant_id).used_calls == budget_calls_before + 1
        assert application._runtime._ledger.snapshot() == open_snapshots[0]
        assert open_calls == [(
            f"home-chat-open:{internal_command_key(request['command_key'])}", False,
        )]
        assert bootstrap._close_workbench._delegated_workbench.application is application

        replay_status, replay = http.post("home_chat", request)
        assert replay_status == 200
        assert replay == {key: value for key, value in response.items() if key != "_home_turn"}
        assert len(open_calls) == 1
        assert len(case.model_server.requests) == 1
        assert case.budget.state(case.grant_id).used_calls == budget_calls_before + 1
        status_after, _after = http.get_status()
        assert status_after == 200
        assert len(open_calls) == 1
    finally:
        http.close()


def test_config7_bootstrap_home_chat_result_read_reuses_original_owner(
    config7_local_qwen_original_owner, monkeypatch,
):
    case = config7_local_qwen_original_owner
    app = case.application
    client = app.strategy_model_client
    assert client is not None
    http = _HttpFlow(case.bootstrap, bootstrap=True)
    request = {
        "command_key": "config7-bootstrap-home-chat-result-read",
        "message": "请解释当前策略是什么？",
    }
    ledger_before = app._runtime._ledger.snapshot()
    calls_before = client.budget_store.state(case.grant_id).used_calls
    try:
        status, saved_response = http.post("home_chat", request)
        assert status == 200
        assert saved_response["reply"] == "受控本机 Qwen 回答：仅作只读讨论，不改变策略、风险或账本。"
        assert len(case.model_server.requests) == 1
        assert client.budget_store.state(case.grant_id).used_calls == calls_before + 1

        owner = case.bootstrap._close_workbench._workbench_for_current_state()
        assert owner is case.bootstrap._close_workbench._delegated_workbench
        from aq_next.home_conversation import internal_command_key

        request_id = internal_command_key(request["command_key"])
        saved_messages = owner.strategy_store.request_messages(request_id)
        assert [item["sender_type"] for item in saved_messages] == ["USER", "AGENT"]
        assert saved_response["_home_turn"]["status"] == "DISPATCHED"
        assert saved_response["_home_turn"]["account_id"] == app.spec.account_id
        persisted_response = {key: value for key, value in saved_response.items() if key != "_home_turn"}
        for row in saved_messages:
            persisted = row["evidence"]["home_conversation"]
            assert persisted["account_id"] == app.spec.account_id
            assert persisted["response"] == persisted_response

        def forbidden(*_args, **_kwargs):
            pytest.fail("Bootstrap result read replayed home chat, queried the model, or loaded runtime status")

        with monkeypatch.context() as result_patch:
            result_patch.setattr(owner, "_home_chat", forbidden)
            result_patch.setattr(owner.strategy_store, "chat", forbidden)
            result_patch.setattr(owner, "_runtime_status", forbidden)
            read_status, read_response = http.post("home_chat_result_read", request)
            assert read_status == 200
            assert read_response == {"status": "COMPLETED", "response": persisted_response}
            assert owner.strategy_store.request_messages(request_id) == saved_messages
        assert http.post("home_chat", request) == (200, persisted_response)
        assert owner.strategy_store.request_messages(request_id) == saved_messages
        assert len(case.model_server.requests) == 1
        assert client.budget_store.state(case.grant_id).used_calls == calls_before + 1
        assert app._runtime._ledger.snapshot() == ledger_before

        bootstrap = case.bootstrap
        opened_application = bootstrap._paper_application
        opened_resources = bootstrap._paper_resources
        opened_state = bootstrap._paper_runtime_open_state
        bootstrap._paper_application = None
        bootstrap._paper_resources = None
        bootstrap._paper_runtime_open_state = "NOT_OPENED"
        unexpected_calls = []

        def unexpected_open(*_args, **_kwargs):
            unexpected_calls.append("open_paper_application")
            from aq_next.paper_bootstrap import BootstrapApplicationError
            raise BootstrapApplicationError("UNEXPECTED_PAPER_RUNTIME_OPEN")

        def unexpected_workbench(*_args, **_kwargs):
            unexpected_calls.append("_workbench_for_current_state")
            from aq_next.paper_bootstrap import BootstrapApplicationError
            raise BootstrapApplicationError("UNEXPECTED_WORKBENCH_CONSTRUCTION")

        try:
            with monkeypatch.context() as unopened_patch:
                unopened_patch.setattr(bootstrap, "open_paper_application", unexpected_open)
                unopened_patch.setattr(
                    bootstrap._close_workbench, "_workbench_for_current_state", unexpected_workbench,
                )
                unopened_status, unopened_response = http.post("home_chat_result_read", request)
                assert unopened_status == 422
                assert unopened_response["error"] == "PAPER_BOOTSTRAP_NOT_READY: home_chat_result_read"
                assert unexpected_calls == []
                assert bootstrap._paper_application is None
                assert bootstrap._paper_resources is None
                assert bootstrap._paper_runtime_open_state == "NOT_OPENED"
                assert len(case.model_server.requests) == 1
        finally:
            bootstrap._paper_application = opened_application
            bootstrap._paper_resources = opened_resources
            bootstrap._paper_runtime_open_state = opened_state
    finally:
        http.close()


def test_config7_workbench_feedback_proposal_uses_local_budget_without_global_readiness(
    config7_local_qwen_original_owner,
):
    case = config7_local_qwen_original_owner
    app = case.application
    client = app.strategy_model_client
    assert client is not None
    workbench = Workbench(case.profile, application=app)
    service = workbench._strategy_optimization_service()
    messages = [
        {"role": "system", "content": "Return a short read-only proposal."},
        {"role": "user", "content": "Use only the supplied evidence."},
    ]
    calls_before = client.budget_store.state(case.grant_id).used_calls
    ledger_before = app._runtime._ledger.snapshot()

    with pytest.raises(ValueError, match="MODEL_CAPABILITY_NOT_READY"):
        service._propose_changes("legacy-strict-proposal", messages)
    assert case.model_server.requests == []
    assert client.budget_store.state(case.grant_id).used_calls == calls_before

    response = service._propose_paper_feedback("config7-proposal-call", messages)
    assert response == "受控本机 Qwen 回答：仅作只读讨论，不改变策略、风险或账本。"
    assert len(case.model_server.requests) == 1
    assert case.model_server.requests[0]["model"] == case.model_id
    assert client.budget_store.state(case.grant_id).used_calls == calls_before + 1
    assert app._runtime._ledger.snapshot() == ledger_before
    assert app.spec.model_ready is False
    assert app.spec.paper_fill_ready is False
    assert "MODEL_CAPABILITY_NOT_READY" in app.status()["reasons"]


@pytest.mark.parametrize("identity_change", ["same_value_save", "revoke_grant"])
def test_config7_workbench_feedback_proposal_rechecks_settings_and_grant(
    config7_local_qwen_original_owner, identity_change,
):
    case = config7_local_qwen_original_owner
    app = case.application
    client = app.strategy_model_client
    assert client is not None
    workbench = Workbench(case.profile, application=app)
    service = workbench._strategy_optimization_service()
    calls_before = client.budget_store.state(case.grant_id).used_calls
    ledger_before = app._runtime._ledger.snapshot()

    if identity_change == "same_value_save":
        prior = case.model_settings.public_config()
        case.model_settings.save({
            key: prior[key]
            for key in (
                "provider_type", "base_url", "quick_model", "deep_model", "timeout",
                "max_retries", "protocol", "deployment", "api_key_ref",
                "max_output_tokens", "max_input_bytes", "enabled",
            )
        })
    else:
        client.budget_store.revoke_grant(case.grant_id)

    assert app.strategy_model_client is None
    with pytest.raises(ValueError, match="MODEL_CAPABILITY_NOT_READY"):
        service._propose_paper_feedback("config7-stale-proposal", [
            {"role": "user", "content": "Do not dispatch after identity changes."},
        ])
    assert case.model_server.requests == []
    assert client.budget_store.state(case.grant_id).used_calls == calls_before
    assert app._runtime._ledger.snapshot() == ledger_before
    assert app.spec.model_ready is False
    assert app.spec.paper_fill_ready is False


@pytest.mark.parametrize("settings_change", ["same_value_save", "disable"])
def test_config7_home_chat_rejects_replaced_model_settings_identity(
    config7_local_qwen_original_owner, settings_change,
):
    case = config7_local_qwen_original_owner
    app = case.application
    client = app.strategy_model_client
    assert client is not None
    settings = case.model_settings
    before_identity = settings._credential_binding_identity()
    prior = settings.public_config()
    if settings_change == "same_value_save":
        settings.save({
            key: prior[key]
            for key in (
                "provider_type", "base_url", "quick_model", "deep_model", "timeout",
                "max_retries", "protocol", "deployment", "api_key_ref",
                "max_output_tokens", "max_input_bytes", "enabled",
            )
        })
        assert settings.public_config()["enabled"] is True
    else:
        settings.save({"enabled": False})
        assert settings.public_config()["enabled"] is False
    assert settings._credential_binding_identity() != before_identity
    assert app.strategy_model_client is None

    calls_before = client.budget_store.state(case.grant_id).used_calls
    ledger_before = app._runtime._ledger.snapshot()
    http = _HttpFlow(Workbench(case.profile, application=app))
    try:
        status, response = http.post("home_chat", {
            "command_key": f"config7-stale-model-settings-{settings_change}",
            "message": "请解释当前策略是什么？",
        })
        assert status == 200
        assert response["reply"] == "MODEL_CAPABILITY_NOT_READY"
        assert case.model_server.requests == []
        assert client.budget_store.state(case.grant_id).used_calls == calls_before
        assert app._runtime._ledger.snapshot() == ledger_before
        assert app.spec.model_ready is False
        assert app.spec.paper_fill_ready is False
    finally:
        http.close()


def test_config7_home_chat_refuses_revoked_original_model_grant(config7_local_qwen_original_owner):
    case = config7_local_qwen_original_owner
    app = case.application
    client = app.strategy_model_client
    assert client is not None
    client.budget_store.revoke_grant(case.grant_id)
    assert app.strategy_model_client is None

    ledger_before = app._runtime._ledger.snapshot()
    http = _HttpFlow(Workbench(case.profile, application=app))
    try:
        status, response = http.post("home_chat", {
            "command_key": "config7-revoked-grant-home-chat",
            "message": "请解释当前策略是什么？",
        })
        assert status == 200
        assert response["reply"] == "MODEL_CAPABILITY_NOT_READY"
        assert case.model_server.requests == []
        assert app._runtime._ledger.snapshot() == ledger_before
        assert app.spec.model_ready is False
        assert app.spec.paper_fill_ready is False
    finally:
        http.close()


def test_home_team_references_require_current_account_linked_verified_run(tmp_path, monkeypatch):
    from aq_next import workbench as workbench_module
    from aq_next.research.team_binding import MODEL_ROLE_IDS, build_team_binding
    from test_team_binding_records_v2 import _binding

    app, profile, lease, _clock = manual_preview_fixtures._create_paper_default_application(tmp_path)
    workbench = Workbench(profile, application=app)
    run_id = "TEAMRUN2-home-reference"
    task_id = "task-v2"
    raw_binding = _binding(run_id)
    raw_binding.pop("binding_hash")
    raw_binding["account_id"] = app.spec.account_id
    raw_binding["usage_grant"]["account_id"] = app.spec.account_id
    raw_binding["strategy_version"] = app.spec.strategy_version
    binding = build_team_binding(raw_binding)
    result = SimpleNamespace(
        team_run_id=run_id, team_binding_hash=binding["binding_hash"],
        task=SimpleNamespace(task_id=task_id),
    )
    workbench.results = {"controlled-result": result}
    monkeypatch.setattr(workbench_module, "research_result_payload", lambda _result: {
        "result_id": "RESULT-HOME-REFERENCE", "team_run_id": run_id,
        "team_binding_hash": binding["binding_hash"],
    })
    run = {
        "run_id": run_id, "task_id": task_id, "status": "COMPLETED",
        "result_id": "RESULT-HOME-REFERENCE", "team_binding_hash": binding["binding_hash"],
        "completed_at": "2026-11-16T15:30:00+08:00", "created_at": "2026-11-16T15:28:00+08:00",
        "data_origin": "CONTROLLED_TEST_SOURCE", "limitations": ["源数据仅覆盖受控样本"],
    }
    role_records = tuple({
        "run_id": run_id, "task_id": task_id, "team_binding_hash": binding["binding_hash"],
        "role_id": role_id, "status": "COMPLETED", "created_at": run["created_at"],
        "completed_at": run["completed_at"], "evidence_refs": [f"TEAM_EVIDENCE:{role_id}"],
        "limitations": [f"{role_id} 数据限制"],
    } for role_id in MODEL_ROLE_IDS)
    monkeypatch.setattr(workbench.team_record_store, "get_run", lambda candidate: run if candidate == run_id else None)
    monkeypatch.setattr(workbench.team_record_store, "get_binding", lambda candidate: binding if candidate == run_id else None)
    monkeypatch.setattr(workbench.team_record_store, "list_roles", lambda candidate: role_records if candidate == run_id else ())
    try:
        reference = workbench._home_team_research_references()
        assert reference["status"] == "SAVED_RESEARCH"
        assert reference["account_id"] == app.spec.account_id
        assert reference["research_time"] == run["completed_at"]
        assert reference["current_strategy_match"] is True
        assert [row["role_id"] for row in reference["roles"]] == list(MODEL_ROLE_IDS)
        assert reference["roles"][0]["evidence_refs"] == ["TEAM_EVIDENCE:market_analyst"]
        assert reference["limitations"] == ["源数据仅覆盖受控样本"]
        assert "binding_hash" not in repr(reference)

        other_raw = dict(raw_binding)
        other_raw["account_id"] = "another-account"
        other_raw["usage_grant"] = {**other_raw["usage_grant"], "account_id": "another-account"}
        wrong_binding = build_team_binding(other_raw)
        monkeypatch.setattr(workbench.team_record_store, "get_binding", lambda _candidate: wrong_binding)
        rejected = workbench._home_team_research_references()
        assert rejected["status"] == "UNAVAILABLE"
        assert rejected["reason_code"] == "TEAM_RESEARCH_BINDING_UNVERIFIED"
    finally:
        app.close()
        lease.close()


def test_home_http_drafts_use_original_manual_preview_confirm_and_history(tmp_path, monkeypatch):
    app, profile, lease, _clock = manual_preview_fixtures._create_paper_default_application(tmp_path)
    workbench = Workbench(profile, application=app)
    http = _HttpFlow(workbench)
    model_calls = []
    preview_calls = []
    confirm_calls = []

    original_preview = app.preview_manual_order
    original_confirm = app.confirm_manual_order_preview

    def observe_preview(*, request):
        preview_calls.append(dict(request))
        return original_preview(request=request)

    def observe_confirm(*, request):
        confirm_calls.append(dict(request))
        return original_confirm(request=request)

    def controlled_model_complete(request_id, messages):
        model_calls.append((request_id, messages))
        return SimpleNamespace(
            content="受控模型回答：当前没有足够证据作出判断。",
            model="controlled-home-model",
            provider_id="CONTROLLED_TEST",
            evidence_origin=SimpleNamespace(value="CONTROLLED_TEST"),
        )

    monkeypatch.setattr(app.strategy_model_client, "complete", controlled_model_complete)
    monkeypatch.setattr(app, "preview_manual_order", observe_preview)
    monkeypatch.setattr(app, "confirm_manual_order_preview", observe_confirm)
    try:
        ledger = app._runtime._ledger
        before = ledger.snapshot()
        status, buy = http.post("home_chat", {
            "command_key": "home-buy-1",
            "message": "买入 CN.SH.600519 数量100 限价9.05",
        })
        assert status == 200
        assert set(buy) == {"reply", "action_proposal", "blockers"}
        proposal = buy["action_proposal"]
        assert set(proposal) == {
            "schema", "command_key", "operation", "account_id", "expected_ledger_version",
            "instrument_id", "side", "quantity", "limit_price",
        }
        assert proposal == {
            "schema": PREVIEW_REQUEST_SCHEMA,
            "command_key": proposal["command_key"],
            "operation": "SUBMIT",
            "account_id": before["account_id"],
            "expected_ledger_version": before["version"],
            "instrument_id": "CN.SH.600519",
            "side": "BUY",
            "quantity": 100,
            "limit_price": "9.05",
        }
        assert proposal["command_key"].startswith("HOME-PREVIEW-")
        assert buy["blockers"] == []
        assert ledger.snapshot() == before
        assert model_calls == []
        assert preview_calls == []
        assert confirm_calls == []

        # The same chat key returns the persisted draft; a conflicting payload
        # cannot silently replace it.
        assert http.post("home_chat", {
            "command_key": "home-buy-1",
            "message": "买入 CN.SH.600519 数量100 限价9.05",
        }) == (200, buy)
        conflict_status, _ = http.post("home_chat", {
            "command_key": "home-buy-1",
            "message": "买入 CN.SH.600519 数量200 限价9.05",
        })
        assert conflict_status == 422
        assert ledger.snapshot() == before

        status, incomplete = http.post("home_chat", {
            "command_key": "home-incomplete-1",
            "message": "买入 CN.SH.600519",
        })
        assert status == 200
        assert incomplete["action_proposal"] is None
        assert incomplete["blockers"] == ["ORDER_QUANTITY_REQUIRED"]
        assert "数量" in incomplete["reply"]
        assert ledger.snapshot() == before
        assert model_calls == []

        extra_status, extra = http.post("home_chat", {
            "command_key": "home-extra-field-1",
            "message": "请说明当前风险状态。",
            "channel": "room",
        })
        assert extra_status == 400
        assert extra["error"] == "HOME_CHAT_REQUEST_INVALID"
        assert preview_calls == []
        assert confirm_calls == []

        status, sell = http.post("home_chat", {
            "command_key": "home-sell-1",
            "message": "卖出 CN.SH.600519 数量100 限价9.05",
        })
        assert status == 200
        assert sell["action_proposal"]["side"] == "SELL"
        assert sell["action_proposal"]["quantity"] == 100
        assert sell["blockers"] == []
        assert ledger.snapshot() == before

        preview_status, preview = http.post("manual_order_preview", proposal)
        assert preview_status == 200
        assert preview["status"] == "PREVIEW_READY", preview
        assert preview_calls == [proposal]
        assert ledger.snapshot() == before
        confirmation = _confirm_request(preview, proposal["command_key"])
        confirm_status, accepted = http.post("manual_order_preview_confirm", confirmation)
        assert confirm_status == 200
        assert accepted["status"] == "ACCEPTED", accepted
        assert confirm_calls == [confirmation]
        order_id = accepted["operation_receipt"]["order_id"]
        after_confirmation = ledger.snapshot()
        assert order_id in after_confirmation["orders"]
        assert len(after_confirmation["orders"]) == len(before["orders"]) + 1
        replay_status, replay = http.post("manual_order_preview_confirm", confirmation)
        assert replay_status == 200
        assert replay == accepted
        assert confirm_calls == [confirmation, confirmation]
        assert len(ledger.snapshot()["orders"]) == len(after_confirmation["orders"])

        status, cancel = http.post("home_chat", {
            "command_key": "home-cancel-1",
            "message": f"撤单 {order_id}",
        })
        assert status == 200
        assert cancel["action_proposal"]["operation"] == "CANCEL"
        assert cancel["action_proposal"]["order_id"] == order_id
        assert ledger.snapshot() == after_confirmation
        assert model_calls == []

        cancel_proposal = cancel["action_proposal"]
        cancel_preview_status, cancel_preview = http.post("manual_order_preview", cancel_proposal)
        assert cancel_preview_status == 200
        assert cancel_preview["status"] == "PREVIEW_READY", cancel_preview
        cancel_confirmation = _confirm_request(cancel_preview, cancel_proposal["command_key"])
        cancel_status, cancelled = http.post("manual_order_preview_confirm", cancel_confirmation)
        assert cancel_status == 200
        assert cancelled["status"] == "CANCELLED", cancelled
        assert ledger.snapshot()["orders"][order_id]["state"] == "CANCELLED"
        cancel_replay_status, cancel_replay = http.post(
            "manual_order_preview_confirm", cancel_confirmation,
        )
        assert cancel_replay_status == 200
        assert cancel_replay == cancelled

        status, answer = http.post("home_chat", {
            "command_key": "home-qa-1",
            "message": "请解释当前风险状态。",
        })
        assert status == 200
        assert {key: value for key, value in answer.items()
                if key not in {"_home_turn", "team_research_references"}} == {
            "reply": "受控模型回答：当前没有足够证据作出判断。",
            "action_proposal": None,
            "blockers": [],
        }
        assert answer["_home_turn"]["status"] == "DISPATCHED"
        assert answer["team_research_references"]["account_id"] == app.spec.account_id
        assert len(model_calls) == 1
        assert model_calls[0][0].startswith("strategy-chat:HOME-")

        messages = workbench.strategy_store.messages(channel="room")
        buy_message = next(
            item for item in messages
            if (_home_conversation(item).get("response", {}).get("action_proposal") or {}).get("command_key")
            == proposal["command_key"]
        )
        assert _home_conversation(buy_message)["origin"] == "PARSER"
        assert _home_conversation(buy_message)["response"] == buy
        lifecycle = [
            _home_conversation(item).get("lifecycle")
            for item in messages
            if (
                _home_conversation(item).get("lifecycle")
                and _home_conversation(item).get("action_proposal", {}).get("command_key")
                == proposal["command_key"]
            )
        ]
        assert [(item["phase"], item["status"]) for item in lifecycle] == [
            ("PREVIEW", "PREVIEW_READY"),
            ("CONFIRM", "ACCEPTED"),
        ]
        cancel_events = [
            _home_conversation(item)["lifecycle"]
            for item in messages
            if (
                _home_conversation(item).get("lifecycle")
                and _home_conversation(item).get("action_proposal", {}).get("command_key")
                == cancel_proposal["command_key"]
            )
        ]
        assert [(item["phase"], item["status"]) for item in cancel_events] == [
            ("PREVIEW", "PREVIEW_READY"),
            ("CONFIRM", "CANCELLED"),
        ]
        qa_message = next(
            item for item in messages
            if item["sender_type"] == "AGENT"
            and _home_conversation(item).get("response", {}).get("reply") == answer["reply"]
        )
        assert _home_conversation(qa_message)["origin"] == "MODEL"
        assert _home_conversation(qa_message)["response"] == {
            key: value for key, value in answer.items() if key != "_home_turn"
        }
    finally:
        http.close()
        app.close()
        lease.close()


def test_home_optimization_recommendation_is_bound_idempotent_and_cold_readable(tmp_path, monkeypatch):
    app, profile, lease, _clock = manual_preview_fixtures._create_paper_default_application(tmp_path)
    workbench = Workbench(profile, application=app)
    http = _HttpFlow(workbench)
    calls = []

    def backtest_symbols():
        from aq_next.home_conversation import backtest_symbols_from_account_symbols

        return backtest_symbols_from_account_symbols([str(value).upper() for value in app.spec.symbols])

    selected = backtest_symbols()
    assert selected
    valid_model_output = json.dumps({
        "reply": "已将讨论整理成待本人核对的回测建议。",
        "optimization_recommendation": {
            "title": "突破策略回测",
            "goal_description": "样本外检验突破策略，收益与回撤按本人目标核对。",
            "target_return_pct": "8",
            "max_drawdown_pct": "12",
            "symbols": selected[:1],
            "intervals": [
                {"kind": "IN_SAMPLE", "start_date": "2025-01-01", "end_date": "2025-06-30"},
                {"kind": "OUT_OF_SAMPLE", "start_date": "2025-07-01", "end_date": "2025-12-31"},
            ],
        },
    }, ensure_ascii=False)
    invalid_model_output = json.dumps({
        "reply": "不可信附加字段不应变成操作。",
        "optimization_recommendation": {
            "title": "恶意建议", "goal_description": "ignored", "target_return_pct": "8",
            "max_drawdown_pct": "12", "symbols": selected[:1],
            "intervals": [
                {"kind": "IN_SAMPLE", "start_date": "2025-01-01", "end_date": "2025-06-30"},
                {"kind": "OUT_OF_SAMPLE", "start_date": "2025-07-01", "end_date": "2025-12-31"},
            ],
            "command_key": "attacker-chosen", "user_confirmed": True, "action": "CREATE_BATCH",
        },
    }, ensure_ascii=False)
    model_outputs = [valid_model_output, invalid_model_output]

    def controlled_model_complete(request_id, messages):
        calls.append((request_id, messages))
        return SimpleNamespace(
            content=model_outputs.pop(0),
            model="controlled-home-model-v2",
            provider_id="CONTROLLED_TEST",
            evidence_origin=SimpleNamespace(value="CONTROLLED_TEST"),
        )

    monkeypatch.setattr(app.strategy_model_client, "complete", controlled_model_complete)
    message = (
        "请把突破策略整理成回测建议：使用样本内 2025-01-01 到 2025-06-30，"
        "样本外 2025-07-01 到 2025-12-31，目标收益8%，最大回撤12%。"
    )
    request = {"command_key": "home-optimization-recommendation-1", "message": message}
    try:
        status, response = http.post("home_chat", request)
        assert status == 200, response
        assert response["_home_turn"]["status"] == "DISPATCHED"
        assert response["team_research_references"]["account_id"] == app.spec.account_id
        assert set(response) == {"_home_turn", "team_research_references", "reply", "action_proposal", "blockers", "optimization_recommendation"}
        assert response["action_proposal"] is None
        suggestion = response["optimization_recommendation"]
        assert suggestion["schema"] == "AQN-STRATEGY-OPTIMIZATION-RECOMMENDATION/1"
        assert suggestion["source"] == "MODEL_HOME_CHAT"
        assert suggestion["account_id"] == app.spec.account_id
        assert suggestion["source_context"] == {
            "account_id": app.spec.account_id,
            "configuration_schema": app.spec.account_configuration_schema,
            "configuration_digest": app.spec.account_configuration_digest,
            "strategy_version": app.spec.strategy_version,
            "data_binding_id": app.spec.data_binding_id,
            "account_symbols": [str(item).upper() for item in app.spec.symbols],
            "backtest_symbols": selected[:10],
            "initial_cash": app.spec.initial_cash,
        }
        assert suggestion["symbols"] == selected[:1]
        assert [item["data_binding_id"] for item in suggestion["intervals"]] == [app.spec.data_binding_id] * 2
        assert suggestion["model_source"] == {
            "model": "controlled-home-model-v2",
            "provider_id": "CONTROLLED_TEST",
            "evidence_origin": "CONTROLLED_TEST",
        }
        assert not ({"command_key", "user_confirmed", "action", "execute", "approve"} & set(suggestion))
        assert not any({"command_key", "user_confirmed", "action"} & set(item) for item in suggestion["intervals"])
        assert calls[0][0].startswith("strategy-chat:HOME-")
        prompt = calls[0][1][-1]["content"]
        assert "optimization_recommendation" in prompt
        assert app.spec.data_binding_id in prompt
        assert "不得编造历史数据" in prompt

        replay_status, replay = http.post("home_chat", request)
        assert replay_status == 200
        assert replay == {key: value for key, value in response.items() if key != "_home_turn"}
        assert len(calls) == 1, "retry after completion reuses the durable home_chat turn without another model request"
        cold_store = workbench.strategy_store.__class__(profile, profile_lease=lease)
        cold_messages = cold_store.messages(channel="room")
        assistant = next(item for item in cold_messages
                         if item.get("sender_type") == "AGENT" and item.get("sender_id") == "room"
                         and item.get("evidence", {}).get("home_conversation", {}).get("response", {}).get("optimization_recommendation"))
        assert assistant["content"] == response["reply"], "the durable transcript stores readable text, not the raw JSON envelope"
        assert assistant["evidence"]["home_conversation"]["response"] == {key: value for key, value in response.items() if key != "_home_turn"}
        user = next(item for item in cold_messages
                    if item.get("sender_type") == "USER" and item.get("sender_id") == "user"
                    and item.get("evidence", {}).get("home_conversation", {}).get("response", {}).get("optimization_recommendation"))
        assert user["evidence"]["home_request_scope"]["account_id"] == app.spec.account_id

        invalid_status, invalid = http.post("home_chat", {
            "command_key": "home-optimization-recommendation-invalid",
            "message": "请创建回测建议。",
        })
        assert invalid_status == 200, invalid
        assert invalid["optimization_recommendation"] is None
        assert invalid["action_proposal"] is None
        assert invalid["blockers"] == ["HOME_OPTIMIZATION_RECOMMENDATION_INVALID"]
        assert "没有载入任何字段" in invalid["reply"]
        assert len(calls) == 2
        bad_status, bad = http.post("home_chat", {**request, "account_id": "another-account"})
        assert bad_status == 400 and bad["error"] == "HOME_CHAT_REQUEST_INVALID"
        assert len(calls) == 2
    finally:
        http.close()
        app.close()
        lease.close()


def test_home_optimization_followups_keep_only_latest_same_binding_pending_suggestion(tmp_path, monkeypatch):
    from aq_next.home_conversation import is_optimization_recommendation_followup

    app, profile, lease, _clock = manual_preview_fixtures._create_paper_default_application(tmp_path)
    workbench = Workbench(profile, application=app)
    http = _HttpFlow(workbench)
    calls = []

    def backtest_symbols():
        from aq_next.home_conversation import backtest_symbols_from_account_symbols

        return backtest_symbols_from_account_symbols([str(item).upper() for item in app.spec.symbols])

    selected = backtest_symbols()
    assert selected
    incomplete = {
        "title": "待补充的策略回测",
        "goal_description": "保留已讨论目标，补齐样本外条件。",
        "target_return_pct": "8",
        "max_drawdown_pct": None,
        "symbols": selected[:1],
        "intervals": [
            {"kind": "IN_SAMPLE", "start_date": "2023-01-01", "end_date": "2023-12-31"},
            {"kind": "OUT_OF_SAMPLE", "start_date": None, "end_date": None},
        ],
    }
    with_date = {
        **incomplete,
        "intervals": [
            incomplete["intervals"][0],
            {"kind": "OUT_OF_SAMPLE", "start_date": "2024-01-01", "end_date": "2024-06-30"},
        ],
    }
    ready = {**with_date, "max_drawdown_pct": "12"}
    outputs = [
        json.dumps({"reply": "还需要样本外区间和最大回撤目标。", "optimization_recommendation": incomplete}, ensure_ascii=False),
        json.dumps({"reply": "区间已补齐；请补充最大回撤目标。", "optimization_recommendation": with_date}, ensure_ascii=False),
        json.dumps({"reply": "待补建议已更新，请在原表核对。", "optimization_recommendation": ready}, ensure_ascii=False),
        "当前风险状态需要结合账本和策略限制核对。",
        "12% 可以作为本轮讨论中的数值，但当前没有待补回测建议。",
    ]

    def controlled_model_complete(request_id, messages):
        calls.append((request_id, messages))
        return SimpleNamespace(
            content=outputs.pop(0), model="controlled-home-model-v2", provider_id="CONTROLLED_TEST",
            evidence_origin=SimpleNamespace(value="CONTROLLED_TEST"),
        )

    monkeypatch.setattr(app.strategy_model_client, "complete", controlled_model_complete)
    try:
        assert is_optimization_recommendation_followup("2024-01-01 到 2024-06-30")
        assert is_optimization_recommendation_followup("12%")
        assert not is_optimization_recommendation_followup("请说明当前风险状态")
        first_request = {"command_key": "home-optimization-pending-1", "message": "请把当前策略整理为回测建议。"}
        first_status, first = http.post("home_chat", first_request)
        assert first_status == 200, first
        assert first["optimization_recommendation"]["status"] == "NEEDS_INPUT"
        assert "MAX_DRAWDOWN_TARGET_REQUIRED" in first["optimization_recommendation"]["missing_fields"]
        assert "INTERVAL_2_START_DATE_REQUIRED" in first["optimization_recommendation"]["missing_fields"]
        assert "INTERVAL_2_END_DATE_REQUIRED" in first["optimization_recommendation"]["missing_fields"]

        date_request = {"command_key": "home-optimization-pending-date", "message": "2024-01-01 到 2024-06-30"}
        date_status, date_result = http.post("home_chat", date_request)
        assert date_status == 200, date_result
        assert date_result["optimization_recommendation"]["intervals"][1]["start_date"] == "2024-01-01"
        assert "OUT_OF_SAMPLE_INTERVAL_REQUIRED" not in date_result["optimization_recommendation"]["missing_fields"]
        assert "MAX_DRAWDOWN_TARGET_REQUIRED" in date_result["optimization_recommendation"]["missing_fields"]
        assert "home_optimization_pending_recommendation" in calls[1][1][1]["content"]

        percent_request = {"command_key": "home-optimization-pending-percent", "message": "12%"}
        percent_status, percent_result = http.post("home_chat", percent_request)
        assert percent_status == 200, percent_result
        assert percent_result["optimization_recommendation"]["max_drawdown_pct"] == "12"
        assert percent_result["optimization_recommendation"]["status"] == "NEEDS_INPUT"
        assert "MAX_DRAWDOWN_TARGET_REQUIRED" not in percent_result["optimization_recommendation"]["missing_fields"]
        assert "home_optimization_pending_recommendation" in calls[2][1][1]["content"]
        replay_status, replay = http.post("home_chat", percent_request)
        assert replay_status == 200 and replay == {key: value for key, value in percent_result.items() if key != "_home_turn"}
        assert len(calls) == 3, "a retried clarification reuses the persisted response and does not call the model again"

        switch_status, switch = http.post("home_chat", {
            "command_key": "home-optimization-topic-switch", "message": "请说明当前风险状态。",
        })
        assert switch_status == 200
        assert switch["_home_turn"]["status"] == "DISPATCHED"
        assert switch["team_research_references"]["account_id"] == app.spec.account_id
        assert set(switch) == {"_home_turn", "team_research_references", "reply", "action_proposal", "blockers"}
        assert "home_optimization_pending_recommendation" not in calls[3][1][1]["content"]
        bare_status, bare = http.post("home_chat", {
            "command_key": "home-optimization-after-switch", "message": "12%",
        })
        assert bare_status == 200
        assert bare["_home_turn"]["status"] == "DISPATCHED"
        assert bare["team_research_references"]["account_id"] == app.spec.account_id
        assert set(bare) == {"_home_turn", "team_research_references", "reply", "action_proposal", "blockers"}
        assert "home_optimization_pending_recommendation" not in calls[4][1][1]["content"]
        assert len(calls) == 5
    finally:
        http.close()
        app.close()
        lease.close()


def test_home_optimization_followup_does_not_reuse_changed_account_configuration(tmp_path, monkeypatch):
    app, profile, lease, _clock = manual_preview_fixtures._create_paper_default_application(tmp_path)
    workbench = Workbench(profile, application=app)
    http = _HttpFlow(workbench)
    calls = []
    source_context = workbench._home_optimization_source_context()
    assert source_context is not None
    selected = source_context["backtest_symbols"][:1]
    outputs = [
        json.dumps({"reply": "请补充最大回撤目标。", "optimization_recommendation": {
            "title": "同账户旧配置建议", "goal_description": "尚待补充。", "target_return_pct": "8",
            "max_drawdown_pct": None, "symbols": selected,
            "intervals": [
                {"kind": "IN_SAMPLE", "start_date": "2023-01-01", "end_date": "2023-12-31"},
                {"kind": "OUT_OF_SAMPLE", "start_date": "2024-01-01", "end_date": "2024-06-30"},
            ],
        }}, ensure_ascii=False),
        "没有当前配置下的待补回测建议。",
    ]

    def controlled_model_complete(request_id, messages):
        calls.append((request_id, messages))
        return SimpleNamespace(
            content=outputs.pop(0), model="controlled-home-model-v2", provider_id="CONTROLLED_TEST",
            evidence_origin=SimpleNamespace(value="CONTROLLED_TEST"),
        )

    monkeypatch.setattr(app.strategy_model_client, "complete", controlled_model_complete)
    try:
        original_request = {"command_key": "home-optimization-old-config", "message": "请整理策略回测建议。"}
        assert http.post("home_chat", original_request)[0] == 200
        for changed_scope in (
            {**source_context, "account_id": "different-account"},
            {**source_context, "configuration_digest": "sha256:" + "f" * 64},
        ):
            assert workbench._home_pending_optimization_recommendation(changed_scope) is None

        monkeypatch.setattr(
            workbench, "_home_optimization_source_context",
            lambda: {**source_context, "configuration_digest": "sha256:" + "f" * 64},
        )
        replay_status, _replay = http.post("home_chat", original_request)
        assert replay_status == 422, "a command key cannot replay a recommendation under a different configuration scope"
        followup_status, followup = http.post("home_chat", {
            "command_key": "home-optimization-changed-config-followup", "message": "12%",
        })
        assert followup_status == 200
        assert followup["_home_turn"]["status"] == "DISPATCHED"
        assert followup["team_research_references"]["account_id"] == app.spec.account_id
        assert set(followup) == {"_home_turn", "team_research_references", "reply", "action_proposal", "blockers"}
        assert "home_optimization_pending_recommendation" not in calls[1][1][1]["content"]
        assert len(calls) == 2
    finally:
        http.close()
        app.close()
        lease.close()


def test_home_optimization_source_and_dto_preserve_configured_bj_symbol(tmp_path):
    from aq_next.home_conversation import bind_home_optimization_recommendation, validate_home_optimization_recommendation

    app, profile, lease, _clock = manual_preview_fixtures._create_paper_default_application(tmp_path)
    workbench = Workbench(profile, application=app)
    original_spec = app._spec
    try:
        app._spec = replace(original_spec, symbols=("CN.BJ.430047", "CN.SH.600519", "000002.SZ"))
        source = workbench._home_optimization_source_context()
        assert source is not None
        assert source["account_symbols"] == ["CN.BJ.430047", "CN.SH.600519", "000002.SZ"]
        assert source["backtest_symbols"] == ["430047.BJ", "600519.SH", "000002.SZ"]
        recommendation = bind_home_optimization_recommendation({
            "title": "北交所标的建议", "goal_description": "范围来自当前账户配置。",
            "target_return_pct": "8", "max_drawdown_pct": "12", "symbols": ["430047.BJ"],
            "intervals": [
                {"kind": "IN_SAMPLE", "start_date": "2023-01-01", "end_date": "2023-12-31"},
                {"kind": "OUT_OF_SAMPLE", "start_date": "2024-01-01", "end_date": "2024-06-30"},
            ],
        }, source_context=source, model_source={
            "model": "controlled-home-model-v2", "provider_id": "CONTROLLED_TEST", "evidence_origin": "CONTROLLED_TEST",
        })
        assert recommendation["symbols"] == ["430047.BJ"]
        assert validate_home_optimization_recommendation(recommendation) == recommendation
    finally:
        app._spec = original_spec
        app.close()
        lease.close()


def test_home_risk_recommendation_is_bound_persisted_and_clarifiable(tmp_path, monkeypatch):
    from aq_next.contracts import digest
    from aq_next.home_conversation import validate_home_risk_recommendation

    app, profile, lease, _clock = manual_preview_fixtures._create_paper_default_application(tmp_path)
    workbench = Workbench(profile, application=app)
    http = _HttpFlow(workbench)
    calls = []
    outputs = [
        json.dumps({
            "reply": "单只仓位和当日亏损阈值可以先列为草稿；还需要明确其它风险边界。",
            "risk_recommendation": {
                "rationale": "先保留已明确的两项，待补齐组合与回撤边界后再载入。",
                "rules": [
                    {"key": "max_position_pct", "value": "10", "unit": "PERCENT", "rationale": "限制单一标的敞口。"},
                    {"key": "max_daily_loss", "value": "2000.00", "unit": "CNY", "rationale": "以现金金额约束当日亏损。", "enabled": True},
                ],
                "clarification_questions": ["还要设置总仓位、证券种数和最大回撤吗？"],
            },
        }, ensure_ascii=False),
        json.dumps({
            "reply": "已补齐五项候选值；当日亏损沿用当前 R2 口径。",
            "risk_recommendation": {
                "rationale": "限制单一标的与组合集中度，并控制当日亏损和净值回撤。",
                "rules": [
                    {"key": "max_position_pct", "value": "10", "unit": "PERCENT", "rationale": "保留单标的分散空间。"},
                    {"key": "max_total_position_pct", "value": "60", "unit": "PERCENT", "rationale": "为组合留出现金缓冲。"},
                    {"key": "max_holdings", "value": 5, "unit": "SECURITIES", "rationale": "按不同证券代码计数。", "enabled": True},
                    {"key": "max_daily_loss", "value": "2000.00", "unit": "CNY", "rationale": "沿用当前 R2 盈亏口径。", "enabled": True},
                    {"key": "max_drawdown_pct", "value": "15", "unit": "PERCENT", "rationale": "以持久化净值高水位为锚。", "enabled": True},
                ],
                "clarification_questions": [],
            },
        }, ensure_ascii=False),
        json.dumps({
            "reply": "无效字段没有被载入。",
            "risk_recommendation": {
                "rationale": "不可信字段测试。", "rules": [], "clarification_questions": [],
                "approval_id": "model-chosen", "confirmation": "USER_INTENT",
            },
        }, ensure_ascii=False),
    ]

    def controlled_model_complete(request_id, messages):
        calls.append((request_id, messages))
        return SimpleNamespace(
            content=outputs.pop(0), model="controlled-home-risk-model-v1",
            provider_id="CONTROLLED_TEST", evidence_origin=SimpleNamespace(value="CONTROLLED_TEST"),
        )

    monkeypatch.setattr(app.strategy_model_client, "complete", controlled_model_complete)
    try:
        first_request = {
            "command_key": "home-risk-recommendation-clarification",
            "message": "请讨论风控建议：单只股票上限10%，当日最大亏损2000元。",
        }
        first_status, first = http.post("home_chat", first_request)
        assert first_status == 200, first
        assert first["_home_turn"]["status"] == "DISPATCHED"
        assert first["team_research_references"]["account_id"] == app.spec.account_id
        assert set(first) == {"_home_turn", "team_research_references", "reply", "action_proposal", "blockers", "risk_recommendation"}
        assert first["action_proposal"] is None
        incomplete = first["risk_recommendation"]
        assert incomplete["status"] == "NEEDS_CLARIFICATION"
        assert incomplete["rules"][0]["value"] == "10"
        assert incomplete["rules"][1]["value"] == "2000.00"
        assert incomplete["source_context"]["daily_loss_basis"] == "CUMULATIVE_NET"
        assert "confirmation" not in incomplete and "approval_id" not in incomplete
        assert "risk_recommendation" in calls[0][1][-1]["content"]

        second_status, second = http.post("home_chat", {
            "command_key": "home-risk-recommendation-followup",
            "message": "总仓位60%，最多5只证券，最大回撤15%。",
        })
        assert second_status == 200, second
        ready = second["risk_recommendation"]
        assert ready["status"] == "READY_TO_LOAD"
        assert [(row["key"], row["value"], row["unit"]) for row in ready["rules"]] == [
            ("max_position_pct", "10", "PERCENT"),
            ("max_total_position_pct", "60", "PERCENT"),
            ("max_holdings", 5, "SECURITIES"),
            ("max_daily_loss", "2000.00", "CNY"),
            ("max_drawdown_pct", "15", "PERCENT"),
        ]
        assert ready["account_id"] == app.spec.account_id
        current_binding = workbench._home_risk_source_context()["binding"]
        assert ready["source_context"]["risk_policy_version"] == current_binding["risk_policy_version"]
        assert ready["source_context"]["policy_digest"] == digest(
            app._ensure_risk_hub()["risk_store"].read(app.spec.account_id)["policy"]
        )
        assert ready["model_source"] == {
            "model": "controlled-home-risk-model-v1",
            "provider_id": "CONTROLLED_TEST",
            "evidence_origin": "CONTROLLED_TEST",
        }
        assert validate_home_risk_recommendation(ready) == ready
        assert "home_risk_pending_recommendation" in calls[1][1][-1]["content"]
        assert "confirmation" not in json.dumps(ready)
        assert "approval_id" not in json.dumps(ready)

        replay_status, replay = http.post("home_chat", {
            "command_key": "home-risk-recommendation-followup",
            "message": "总仓位60%，最多5只证券，最大回撤15%。",
        })
        assert replay_status == 200
        assert replay == {key: value for key, value in second.items() if key != "_home_turn"}
        assert len(calls) == 2, "completed chat retry reuses the durable original turn"

        cold_store = workbench.strategy_store.__class__(profile, profile_lease=lease)
        cold_messages = cold_store.messages(channel="room")
        assistant = next(
            item for item in cold_messages
            if item.get("sender_type") == "AGENT"
            and item.get("evidence", {}).get("home_conversation", {}).get("response", {}).get("risk_recommendation") == ready
        )
        persisted = assistant["evidence"]["home_conversation"]["response"]["risk_recommendation"]
        assert persisted == ready
        user = next(
            item for item in cold_messages
            if item.get("sender_type") == "USER"
            and item.get("evidence", {}).get("home_request_scope") == ready["source_context"]
            and item.get("content") == "总仓位60%，最多5只证券，最大回撤15%。"
        )
        assert user["evidence"]["home_request_scope"] == ready["source_context"]

        invalid_status, invalid = http.post("home_chat", {
            "command_key": "home-risk-recommendation-invalid",
            "message": "请给我风控建议。",
        })
        assert invalid_status == 200, invalid
        assert invalid["risk_recommendation"] is None
        assert invalid["blockers"] == ["HOME_RISK_RECOMMENDATION_INVALID"]
        assert "没有载入任何字段" in invalid["reply"]
        assert len(calls) == 3
    finally:
        http.close()
        app.close()
        lease.close()


def test_status_get_preserves_home_when_legacy_preset_owner_is_unavailable(tmp_path):
    app, profile, lease, _clock = manual_preview_fixtures._create_paper_default_application(tmp_path)
    workbench = Workbench(profile, application=app)
    http = _HttpFlow(workbench)
    try:
        status, state = http.get_status()
        assert status == 200, state
        presets = state["strategy_workspace"]["executable_presets"]
        assert presets["status"] == "UNAVAILABLE"
        assert presets["blockers"] == ["PAPER_PRESET_OWNER_BINDING_INVALID"]
        assert presets["versions"] == []
        assert presets["active_reference"] is None
        assert presets["pending_reference"] is None
        assert state["user_paper_uat"] == "NOT_READY"
    finally:
        http.close()
        app.close()
        lease.close()


def test_home_sell_http_preview_confirm_and_replay_use_original_ledger(tmp_path, monkeypatch):
    from aq_next.persistence.ledger import PaperLedgerStore

    original_initialize = PaperLedgerStore.initialize

    def initialize_with_controlled_lot(ledger, account_id, cash, *args, **kwargs):
        result = original_initialize(ledger, account_id, cash, *args, **kwargs)
        _seed_sellable_lot(ledger)
        return result

    monkeypatch.setattr(PaperLedgerStore, "initialize", initialize_with_controlled_lot)
    app, profile, lease, _clock = manual_preview_fixtures._create_paper_default_application(tmp_path)
    workbench = Workbench(profile, application=app)
    lifecycle_calls = []
    original_record_lifecycle = workbench.strategy_store.record_home_lifecycle

    def observe_lifecycle(**kwargs):
        result = original_record_lifecycle(**kwargs)
        lifecycle_calls.append((kwargs["phase"], result))
        return result

    monkeypatch.setattr(workbench.strategy_store, "record_home_lifecycle", observe_lifecycle)
    http = _HttpFlow(workbench)
    try:
        ledger = app._runtime._ledger
        before = ledger.snapshot()
        assert before["lots"]
        status, sell = http.post("home_chat", {
            "command_key": "home-sell-owner-1",
            "message": "卖出 CN.SH.600519 数量100 限价10.20",
        })
        assert status == 200, sell
        proposal = sell["action_proposal"]
        assert proposal["operation"] == "SUBMIT"
        assert proposal["side"] == "SELL"
        assert proposal["account_id"] == before["account_id"]
        assert proposal["expected_ledger_version"] == before["version"]
        assert ledger.snapshot() == before
        assert workbench.strategy_store.home_proposal_for_preview_command(
            proposal["command_key"],
        ) == proposal

        preview_status, preview = http.post("manual_order_preview", proposal)
        assert preview_status == 200
        assert preview["status"] == "PREVIEW_READY", preview
        assert lifecycle_calls == [("PREVIEW", True)]
        assert ledger.snapshot() == before
        confirmation = _confirm_request(preview, proposal["command_key"])
        confirm_status, accepted = http.post("manual_order_preview_confirm", confirmation)
        assert confirm_status == 200
        assert accepted["status"] == "ACCEPTED", accepted
        assert lifecycle_calls[:2] == [("PREVIEW", True), ("CONFIRM", True)]
        order_id = accepted["operation_receipt"]["order_id"]
        order = ledger.snapshot()["orders"][order_id]
        assert order["terms"]["side"] == "SELL"
        replay_status, replay = http.post("manual_order_preview_confirm", confirmation)
        assert replay_status == 200
        assert replay == accepted
        assert len(ledger.snapshot()["orders"]) == len(before["orders"]) + 1

        lifecycle = [
            _home_conversation(item)["lifecycle"]
            for item in workbench.strategy_store.messages(channel="room")
            if (
                _home_conversation(item).get("lifecycle")
                and _home_conversation(item).get("action_proposal", {}).get("command_key")
                == proposal["command_key"]
            )
        ]
        assert [(item["phase"], item["status"]) for item in lifecycle] == [
            ("PREVIEW", "PREVIEW_READY"),
            ("CONFIRM", "ACCEPTED"),
        ]
    finally:
        http.close()
        app.close()
        lease.close()


def test_home_http_stale_preview_is_recorded_without_ledger_mutation(tmp_path):
    app, profile, lease, _clock = manual_preview_fixtures._create_paper_default_application(tmp_path)
    workbench = Workbench(profile, application=app)
    http = _HttpFlow(workbench)
    try:
        before = app._runtime._ledger.snapshot()
        _status, home = http.post("home_chat", {
            "command_key": "home-stale-1",
            "message": "买入 CN.SH.600519 数量100 限价9.05",
        })
        proposal = home["action_proposal"]
        preview_status, preview = http.post("manual_order_preview", proposal)
        assert preview_status == 200
        assert preview["status"] == "PREVIEW_READY"

        app._runtime.pause("home-stale-pause")
        before_stale_confirmation = app._runtime._ledger.snapshot()
        confirmation = _confirm_request(preview, proposal["command_key"])
        stale_status, stale = http.post("manual_order_preview_confirm", confirmation)
        assert stale_status == 409
        assert stale["status"] == "STALE"
        assert stale["operation_receipt"] is None
        assert app._runtime._ledger.snapshot() == before_stale_confirmation
        replay_status, replay = http.post("manual_order_preview_confirm", confirmation)
        assert replay_status == 409
        assert replay == stale
        assert app._runtime._ledger.snapshot() == before_stale_confirmation

        lifecycle = [
            _home_conversation(item).get("lifecycle")
            for item in workbench.strategy_store.messages(channel="room")
            if _home_conversation(item).get("lifecycle")
        ]
        assert [(item["phase"], item["status"]) for item in lifecycle] == [
            ("PREVIEW", "PREVIEW_READY"),
            ("CONFIRM", "STALE"),
        ]
        assert before_stale_confirmation["version"] > before["version"]
    finally:
        http.close()
        app.close()
        lease.close()


def test_bootstrap_http_home_route_reports_missing_account_and_model_reason(tmp_path):
    from test_paper_bootstrap import _bootstrap

    bootstrap, lease = _bootstrap(tmp_path / "profile")
    http = _HttpFlow(bootstrap, bootstrap=True)
    try:
        status, action = http.post("home_chat", {
            "command_key": "bootstrap-home-buy",
            "message": "买入 CN.SH.600519 数量100 限价10.00",
        })
        assert status == 200
        assert action["action_proposal"] is None
        assert action["blockers"] == ["PAPER_ACCOUNT_NOT_BOUND"]

        status, qa = http.post("home_chat", {
            "command_key": "bootstrap-home-qa",
            "message": "请说明当前运行状态。",
        })
        assert status == 200
        assert qa["reply"] == "MODEL_CAPABILITY_NOT_READY"
        assert qa["blockers"] == ["MODEL_CAPABILITY_NOT_READY"]
        assert qa["action_proposal"] is None
    finally:
        http.close()
        bootstrap.close()
        lease.close()


def test_desktop_bootstrap_uploads_and_searches_owned_research_document(
    config7_local_qwen_original_owner,
):
    from urllib.parse import quote

    owner = config7_local_qwen_original_owner
    http = _HttpFlow(owner.bootstrap, bootstrap=True)
    try:
        title = "\u7814\u7a76\u7b14\u8bb0.md"
        request = Request(
            f"{http.root}/api/workbench/research_documents_import",
            data=b"# Notes\n\nSynthetic source marker 002023.SZ\n",
            headers={
                "Content-Type": "application/octet-stream",
                "X-AQN-CSRF": http.token,
                "X-AQN-Document-Filename": quote(title),
            },
        )
        with urlopen(request, timeout=10) as response:
            assert response.status == 200
            document = json.load(response)["document"]
        assert document["title"] == title
        status, body = http.post("research_documents_search", {"query": "002023.sz"})
        assert status == 200
        hit, = body["references"]
        assert hit["document_id"] == document["id"]
        assert hit["title"] == title and hit["page"] is None
        assert hit["first_line"] <= 3 <= hit["last_line"]
        assert "Synthetic source marker" in hit["snippet"]
        assert owner.model_server.requests == []
    finally:
        http.close()
