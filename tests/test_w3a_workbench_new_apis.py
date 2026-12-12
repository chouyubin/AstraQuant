import json
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from threading import Event
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pytest

import _lease_support
from aq_next.execution_card import archive_execution_card, build_execution_card
from aq_next.providers.settings import LLMSettingsStore
from aq_next.sandbox_chat_knowledge import knowledge_command
from aq_next.unified_memory import ROLE_KEYS, write_workspace_note
from aq_next.workbench import Workbench
from test_workbench_http import bootstrap_serving


@pytest.fixture
def api(tmp_path):
    lease = _lease_support.open_for(tmp_path)
    bench = Workbench(tmp_path, profile_lease=lease)
    try:
        bench._local_sandbox_store().enable()
        with bootstrap_serving(tmp_path) as (_, root, token):
            def call(path, body=None, *, csrf=True, origin=None, status=200):
                headers = {"Content-Type": "application/json"}
                if csrf:
                    headers["X-AQN-CSRF"] = token
                if origin:
                    headers["Origin"] = origin
                prefix = "/api/local-sandbox/" if not path.startswith("/") else ""
                url = root + prefix + path
                data = None if body is None else json.dumps(body).encode()
                try:
                    response = urlopen(Request(url, data=data, headers=headers), timeout=5)
                except HTTPError as exc:
                    response = exc
                with response:
                    assert response.status == status
                    if response.headers.get_content_type() == "text/html":
                        return response.headers, response.read().decode()
                    return json.load(response)

            yield bench, call
    finally:
        try:
            bench.close()
        finally:
            _lease_support.clear()


def test_model_routing_and_source_pool_read_back(api, monkeypatch):
    from aq_next.providers import secret_store

    # This route test uses an empty credential and exercises settings projection only.
    monkeypatch.setattr(secret_store, "_crypt", lambda raw, *, decrypt: raw)
    bench, call = api
    LLMSettingsStore(bench.root, profile_lease=bench._profile_lease).save({
        "base_url": "http://127.0.0.1:1234/v1", "provider_type": "openai-compatible",
        "deployment": "USER_CONFIGURED_LOCAL", "protocol": "openai-chat-completions",
        "enabled": True, "quick_model": "quick-fixture", "deep_model": "deep-fixture",
    })
    models = {row["model"]: {key: row[key] for key in ("model", "service_id", "connection_id")}
              for row in call("model-routing")["models"]}
    quick, deep = models["quick-fixture"], models["deep-fixture"]
    assert call("model-routing", {"primary_model": quick}, csrf=False, status=403)["error"] == "CSRF_REJECTED"
    assert call("model-routing", {"primary_model": quick})["primary_model"] == quick
    patch = {"model_routing_mode": "per_role", "role_model_bindings": {"reviewer": deep},
             "fallback_models": [quick]}
    assert call("model-routing", patch)["role_model_bindings"] == patch["role_model_bindings"]
    routing = call("model-routing")
    assert {key: routing[key] for key in patch} == patch
    assert call("model-routing", {"model_routing_mode": "single"})["model_routing_mode"] == "single"
    assert call("model-routing")["primary_model"] == quick

    pool = call("data-sources/pool")
    order = list(reversed(pool["default_source_order"]))
    result = call("data-sources/pool", {"source_order": order, "symbol": "600000", "allow_network": False})
    assert [row["source"] for row in result["test"]["failover_trace"]] == order
    assert result["test"]["symbol"] == "600000.SH" and result["test"]["ok"] is False
    assert call("data-sources/pool")["source_order"] == order
    call("data-sources/pool", {"source_order": [order[0], order[0]]}, status=400)
    assert call("data-sources/pool")["source_order"] == order


def test_strategy_preset_crud_and_read_only_trial(api):
    _, call = api
    path = "strategies/presets"
    assert len([row for row in call(path)["presets"] if row["builtin"]]) == 5
    preset_id = "custom-rsi"
    saved = call(path, {"action": "save", "preset": {
        "preset_id": preset_id, "name": "RSI 观察", "rules": {"rsi_min": 40},
    }})
    assert saved["preset"]["preset_id"] == preset_id
    active = [preset_id, "holding_radar"]
    assert call(path, {"active_preset_ids": active})["active_preset_ids"] == active
    assert call(path)["active_preset_ids"] == active
    results = call(path, {"action": "run", "universe_rows": [{"symbol": "600000.SH", "rsi": 50}]})["results"]
    assert results[preset_id]["total_scanned"] == results["holding_radar"]["total_scanned"] == 1
    assert call(path, {"action": "delete", "preset_id": preset_id})["deleted"] is True
    assert call(path)["active_preset_ids"] == ["holding_radar"]


def test_dispatch_list_query_and_cancel(api, monkeypatch):
    bench, call = api
    started, cancelled = Event(), Event()

    def run(_self, task, cancel, report):
        assert task["symbols"] == ["600000.SH"]
        report("research", 20)
        started.set()
        assert cancel.wait(5)
        cancelled.set()
        return {}

    monkeypatch.setattr(Workbench, "_run_sandbox_dispatch_task", run)
    assert {role["role_id"] for role in call("dispatch-tasks")["roles"]} >= {"evidence_service", "market_analyst"}
    task = call("dispatch-tasks", {"goal": "复核浦发银行", "symbols": ["600000"]})["task"]
    task_id = task["task_id"]
    assert started.wait(5)
    detail = call(f"dispatch-tasks?task_id={task_id}")["task"]
    assert (detail["status"], detail["progress"]) == ("RUNNING", 20)
    occupied = call("dispatch-tasks", {"goal": "补查行业", "symbols": ["600000"]})["task"]["task_id"]
    queued = call("dispatch-tasks", {"goal": "补查公告", "symbols": ["600000"]})["task"]["task_id"]
    assert call(f"dispatch-tasks?task_id={queued}")["task"]["status"] == "QUEUED"
    assert call(f"dispatch-tasks/{queued}/cancel", {})["task"]["status"] == "CANCELLED"
    assert call(f"dispatch-tasks/{task_id}/cancel", {}, csrf=False, status=403)["error"] == "CSRF_REJECTED"
    assert call(f"dispatch-tasks/{task_id}/cancel", {})["task"]["status"] == "CANCELLED"
    assert cancelled.wait(5)
    assert call(f"dispatch-tasks/{occupied}/cancel", {})["task"]["status"] == "CANCELLED"
    assert {item["task_id"] for item in call("dispatch-tasks?status=CANCELLED&limit=3")["items"]} == {
        task_id, occupied, queued,
    }
    disk = json.loads((bench.root / "workspace" / "dispatch_tasks.json").read_text(encoding="utf-8"))
    assert all(item["status"] == "CANCELLED" for item in disk)
    call("dispatch-tasks/DISP-00000000/cancel", {}, status=404)


def test_dispatch_runs_real_role_handoff_and_local_sizing(api, monkeypatch):
    from aq_next import sandbox_agent_runtime
    from aq_next.providers.budgeted import BudgetedProviderError
    from aq_next.strategy_presets import StrategyPresetStore
    from test_w2a_strategy_presets_and_pipeline import _bars, _quote

    bench, call = api
    sandbox, team, _ = bench._sandbox_ui_stores()
    account = sandbox.status()
    with team._lock:
        configuration = team._load_unlocked()
        configuration["autopilot"]["max_position_pct"] = 5
        team._save_unlocked(configuration)
    StrategyPresetStore(bench.root).set_active_presets(["short_term_sprint"])
    symbols = ["600519.SH", "600000.SH"]
    monkeypatch.setattr(Workbench, "_sandbox_pool_quote", lambda _, symbol, **kw: {
        **_quote(symbol), "bar_interval": "1d", "bars": _bars(),
    })
    prompts = {}

    class News:
        def search_news(self, query, top_k=5):
            assert symbols[0] in query
            return [{"title": f"公司公告（对照 {symbols[1]}）", "symbol": symbols[0],
                     "published_at": datetime.now(timezone.utc).isoformat(),
                     "metadata": {"document_id": "fixture-report"}}]

    def model(role, _system, prompt, *_):
        context = prompt.split("勿把另一证券的观点移用到本票。\n", 1)[1]
        prompts[role], _ = json.JSONDecoder().raw_decode(context)
        if role == "fundamental_analyst":
            raise BudgetedProviderError("RATE_LIMIT_EXCEEDED", "fixture")
        if role == "news_announcement_analyst":
            if "fixture-report" not in prompt:
                return {"action": "tool", "tool": "pingan_news", "arguments": {"query": symbols[0]}}
            return {"by_symbol": {
                symbol: {"rationale": "核对新闻", "evidence_refs": ["模型声称两票都有新闻"]} for symbol in symbols
            }}
        if role == "synthesizer":
            return "```json\n" + json.dumps({"items": [
                {"symbol": symbols[0], "direction": "买入", "rationale": "首席确认买区",
                 "counter_evidence": ["放量不涨"], "invalidation_conditions": ["跌破前低"]},
                {"symbol": symbols[1], "direction": "HOLD", "rationale": "第二只观望"},
            ]}, ensure_ascii=False) + "\n```"
        return {"by_symbol": {symbol: {"rationale": f"{role} 核验 {symbol}", "evidence_refs": ["TEST_QUOTE"]}
                              for symbol in symbols}}

    configured = sandbox_agent_runtime.run_configured_sandbox_agent_turn

    def controlled(message, *, runtime, **kwargs):
        return configured(message, runtime={**runtime, "llm_invoker": model, "allow_network_quotes": False,
                                             "pingan_client": News()}, **kwargs)

    monkeypatch.setattr(sandbox_agent_runtime, "run_configured_sandbox_agent_turn", controlled)
    task_id = call("dispatch-tasks", {"goal": "多角色逐票研究", "symbols": symbols,
                                     "risk_budget_pct": 4})["task"]["task_id"]
    task = bench._sandbox_dispatch_center().wait_task(task_id, timeout=8)
    assert task["status"] == "COMPLETED" and task["research_status"] == "DEGRADED", task
    synthesis = prompts["synthesizer"]
    assert synthesis["symbols"] == symbols
    assert synthesis["missing_roles"] == ["fundamental_analyst", "news_announcement_analyst"]
    assert synthesis["research"]["screens"]["short_term_sprint"]["matched_count"] == 2
    assert synthesis["role_results"]["market_analyst"]["by_symbol"][symbols[1]]["rationale"].endswith(symbols[1])
    news = synthesis["role_results"]["news_announcement_analyst"]["by_symbol"]
    assert news[symbols[0]]["evidence_refs"] == ["平安证券 AI Skill · fixture-report"]
    assert "evidence_gap" not in news[symbols[0]]
    assert not news[symbols[1]]["evidence_refs"] and news[symbols[1]]["evidence_gap"]
    assert "total_equity" not in json.dumps(prompts) and "available_cash" not in json.dumps(prompts)
    assert len(task["role_trace"]) == 6
    assert task["role_trace"][2]["error_detail"] == "当前模型请求受到限流，请稍后重试。"
    assert task["role_trace"][3]["status"] == "DEGRADED"
    assert task["result"]["role_errors"]["fundamental_analyst"] == "DISPATCH_MODEL_RATE_LIMITED"
    assert task["role_trace"][-1]["summary"].startswith("首席确认买区")
    assert all(row["started_at"] and row["finished_at"] and row["elapsed_ms"] >= 0 for row in task["role_trace"])
    disk = json.loads((bench.root / "workspace" / "dispatch_tasks.json").read_text(encoding="utf-8"))
    assert disk[0]["role_trace"] == task["role_trace"]
    first, second = [entry["card"] for entry in task["result"]["execution_cards"]]
    assert first["task_id"] == first["run_id"] == task_id and first["direction"] == "BUY"
    assert first["account_equity"] == account["total_equity"] and first["available_cash"] == account["available_cash"]
    assert first["max_position_pct"] == 5 and first["risk_budget_pct"] == 4
    assert first["suggested_shares"] > 0 and "POSITION_LIMIT" in first["position_sizing"]["constraints"]
    assert (first["suggested_shares"] * Decimal(first["trigger_price"])
            <= Decimal(first["account_equity"]) * Decimal("0.05"))
    assert second["symbol"] == symbols[1] and second["direction"] == "HOLD"
    assert sandbox.status()["orders"] == account["orders"] == []

    from aq_next.sandbox_agent_tools import build_business_tools

    runtime = {"profile_root": bench.root, "profile_lease": bench._profile_lease,
               "allow_network_quotes": False, "silent_quote_fetcher": bench._sandbox_pool_quote}
    remote_tools = build_business_tools(sandbox, team, runtime, {"message": "查询派发任务"},
                                        remote=True, read_only=True)
    remote_task = remote_tools["manage_dispatch_tasks"]("get", task_id)["data"]["task"]
    assert remote_task["research_status"] == "DEGRADED" and "result" not in remote_task
    archived = remote_tools["build_execution_card"]("get_latest", symbol=symbols[0])["data"]["card"]
    assert archived["card_id"] == first["card_id"]
    assert not {"account_equity", "available_cash", "position_sizing"} & archived.keys()

    local_tools = build_business_tools(sandbox, team, runtime, {"message": "派发多角色研究任务"})
    dispatched = local_tools["manage_dispatch_tasks"](
        "submit", kind="team_research", goal="多角色逐票研究", symbols=symbols,
    )["data"]["task"]
    from_tool = bench._sandbox_dispatch_center().wait_task(dispatched["task_id"], timeout=8)
    assert len(from_tool["role_trace"]) == 6 and from_tool["research_status"] == "DEGRADED"
    tool_card = from_tool["result"]["execution_cards"][0]["card"]
    assert tool_card["trigger_price"] and tool_card["suggested_shares"] is None
    assert any("单笔止损风险预算" in warning for warning in tool_card["evidence_warnings"])


def test_execution_card_preview_and_path_safety(api):
    bench, call = api
    card = build_execution_card(symbol="600000.SH", direction="WATCH", rationale="<script>alert(1)</script>")
    archived = archive_execution_card(bench.root, card)
    assert call("execution-cards")["items"] == [card]
    assert call("execution-cards?symbol=600000.SH")["items"] == [card]
    headers, html = call("execution-cards/600000.SH/html")
    assert headers["Content-Type"] == "text/html; charset=utf-8"
    assert headers["X-Content-Type-Options"] == "nosniff"
    assert "default-src 'none'" in headers["Content-Security-Policy"]
    assert "&lt;script&gt;" in html and "<script>" not in html
    call("execution-cards/600001.SH/html", status=404)
    call("execution-cards/%2e%2e%2fsettings.json/html", status=400)
    call("execution-cards/..%5csettings.json/html", status=400)
    call("execution-cards?symbol=..%2Fsettings.json", status=400)
    newer = archive_execution_card(bench.root, build_execution_card(
        symbol=card["symbol"], direction="HOLD", rationale="后写入的卡",
    ))
    request = {"symbol": card["symbol"], "card_id": card["card_id"]}
    exact = bench.execute("sandbox_execution_card_html", request)
    assert card["card_id"] in exact and "后写入的卡" not in exact
    _, archived_html = call(f"execution-cards/600000.SH/html?card_id={card['card_id']}")
    assert archived_html == archived["html"].read_text(encoding="utf-8")
    call(f"execution-cards/600001.SH/html?card_id={card['card_id']}", status=404)
    call("execution-cards/600000.SH/html?card_id=..%2Foutside", status=404)
    forged_id = "CARD-" + ("00000001" if card["card_id"] == "CARD-00000000" else "00000000")
    forged = archived["json"].with_name(f"600000.SH_card_{forged_id}.json")
    forged.write_bytes(archived["json"].read_bytes())
    call(f"execution-cards/600000.SH/html?card_id={forged_id}", status=404)
    first = call("execution-cards?history=true&symbol=600000.SH&limit=1")
    assert [item["card_id"] for item in first["items"]] == [json.loads(newer["json"].read_text(encoding="utf-8"))["card_id"]]
    query = urlencode({"history": "1", "symbol": "600000.SH", "cursor": first["next_cursor"], "limit": 1})
    assert call(f"execution-cards?{query}") == {"items": [card], "next_cursor": None}
    assert "后写入的卡" in newer["latest_html"].read_text(encoding="utf-8")
    os.link(archived["latest_json"], archived["latest_json"].with_name("600001.SH_latest_card.json"))
    assert call("execution-cards/600000.SH/html", status=503)["error"] == "LOCAL_STORAGE_INTEGRITY_ERROR"


def test_factor_preview_and_optimistic_save_http(api):
    bench, call = api
    from aq_next.sandbox_agent_tools import build_business_tools
    from aq_next.quant_toolkit import run_readonly_factor_script

    code = "def compute(data):\n    return data['value']\n"
    run_readonly_factor_script(bench.root, factor_name="example", code=code, data_context={"value": 1})
    factor = call("factors/example")
    assert factor["code"] == code and factor["recent_result"]["value"] == 1
    assert call("factors") == {"items": [{"factor_name": "example", "path": "workspace/factors/example.py",
                                        "version": factor["version"]}]}
    edited = "def compute(data):\n    return data['value'] * 2\n"
    payload = {"code": edited, "data_context": {"value": 4}}
    call("factors/example/preview", payload, csrf=False, status=403)
    assert call("factors/example/preview", payload, origin="http://example.invalid", status=403)["error"] == "ORIGIN_REJECTED"
    assert call("factors/example/preview", payload)["result"] == 8
    assert call("factors/example") == factor
    save = {"code": edited, "expected_version": factor["version"]}
    updated = call("factors/example/save", save)
    assert updated["version"] != factor["version"]
    assert call("factors/example/save", save, status=409)["code"] == "VERSION_CONFLICT"
    stale = call("factors/example")
    assert stale["code"] == edited and stale["recent_result"] is None and stale["result_stale"] is True

    run = build_business_tools(None, None, {"profile_root": bench.root}, {})["run_readonly_factor"]
    assert run("example", code, {"value": 1})["error_code"] == "VERSION_CONFLICT"
    assert run("example", edited, {"value": 4}, expected_version=factor["version"])["error_code"] == "VERSION_CONFLICT"
    assert run("example", edited, {"value": 4})["data"]["version"] == updated["version"]
    current = call("factors/example")
    assert current["result_stale"] is False and current["recent_result"]["value"] == 8


def test_r2_failed_scan_survives_store_gc(tmp_path, monkeypatch):
    import gc
    import sqlite3
    import weakref
    from types import SimpleNamespace
    from aq_next import sandbox_multi_agent as multi

    monkeypatch.setattr(multi, "_SCAN_JOURNALS", {})
    store = multi.SandboxMultiAgentStore(tmp_path)
    journal = weakref.ref(store.scan_journal)
    failed = Event()

    def fail_write(db):
        failed.set()
        raise sqlite3.OperationalError("disk full")

    monkeypatch.setattr(multi.RiskScanJournal, "_ensure", staticmethod(fail_write))
    assert store.scan_journal.submit({"trade_day": "2026-12-11", "ledger_generation": 1})
    assert failed.wait(2)
    worker = store.scan_journal.writer
    if worker:
        worker.join(2)
    assert store.scan_journal.write_failed and store.scan_journal.writer is None
    del store
    gc.collect()
    bench = Workbench.__new__(Workbench)
    bench.root = tmp_path
    bench.personal_weixin = SimpleNamespace(close=lambda: True)
    bench._drain_agent_dispatch = lambda timeout: True
    bench.application = bench.validation_session = None
    with pytest.raises(RuntimeError, match="RISK_SCAN_SHUTDOWN_BUSY"):
        bench.close()
    assert journal() is not None


def test_r2_confirm_config_then_undo_keeps_watchlist(tmp_path):
    from aq_next.sandbox_agent_tools import build_business_tools
    from aq_next.sandbox_chat_actions import change_config
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
    from aq_next.local_sandbox_paper import LocalSandboxStore

    store = LocalSandboxStore(tmp_path)
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    tools = build_business_tools(store, team, payload={"message": "加入自选"})
    assert tools["manage_watchlist"]("add", ["601899.SH"])["ok"]
    original_alert = team.status()["autopilot"]["price_alert_pct"]
    card = change_config(team, {"stop_loss_pct": 8, "price_alert_pct": 3})
    assert card["action"] == "update_config"
    bench = Workbench.__new__(Workbench)
    bench.root, bench.validation_session, bench._model_settings_store = tmp_path, None, object()
    bench._sync_local_sandbox_autopilot = lambda *_: False
    result = bench._execute_local_sandbox("local_sandbox_team_config", {"autopilot": card["autopilot"]}, sandbox_store=store)
    assert result["status"] == "SAVED" and team.status()["autopilot"]["stop_loss_pct"] == 8
    latest = team._load_unlocked()["action_receipts"][-1]
    assert latest["kind"] == "CONFIG_UPDATED"
    undo = build_business_tools(store, team, payload={"message": "撤销上一步"})["undo_last_action"]()
    assert undo["data"]["receipt_id"] == latest["receipt_id"]
    assert team.status()["autopilot"]["stop_loss_pct"] == 5
    assert team.status()["autopilot"]["price_alert_pct"] == original_alert
    assert team.status()["watchlist_items"][0]["symbol"] == "601899.SH"


def test_r2_dispatch_progress_shows_quality(tmp_path, monkeypatch):
    from aq_next import agent_task_dispatch as dispatch

    task = dict(status="COMPLETED", stage="completed", progress=100, research_status="DEGRADED",
                result={"quant_fallback": True, "reply": "研究摘要"})
    monkeypatch.setattr(dispatch, "dispatch_snapshot", lambda *args, **kwargs: task)
    summary = dispatch.dispatch_progress_reply(tmp_path, "DISP-123456789abc")["summary"]
    assert all(part in summary for part in ("COMPLETED", "100%", "DEGRADED", "量化降级", "研究摘要"))


def test_bounded_close_waits_for_inflight_and_queued_scans(tmp_path, monkeypatch):
    from threading import RLock
    from uuid import uuid4
    from aq_next.paper_resource_close import PaperCloseAdmission
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

    bench = Workbench.__new__(Workbench)
    bench.root, bench._lock, bench._close_workers = tmp_path, RLock(), {}
    bench._close_admission = PaperCloseAdmission()
    journal = SandboxMultiAgentStore(tmp_path, "sandbox-default").scan_journal
    entered, release = Event(), Event()
    ensure = journal._ensure

    def blocked(db):
        ensure(db)
        entered.set()
        release.wait(5)

    monkeypatch.setattr(journal, "_ensure", blocked)
    row = {"trade_day": "2026-12-11", "ledger_generation": 1}
    try:
        assert journal.submit({**row, "index": 1}) and entered.wait(2)
        assert journal.submit({**row, "index": 2})
        generation, deadline = bench._close_admission.begin_generation(str(uuid4()), 0.05)
        status = bench.drain_workers_bounded(close_generation=generation, deadline=deadline)
        assert status.state == "BUSY" and status.reason_code == "PAPER_CLOSE_DEADLINE"
        assert not journal.submit({**row, "index": 3})
        assert not journal.flush_and_close(timeout=0)
    finally:
        release.set()
    retry = bench._close_admission.issue_retry_deadline(generation, 2.0)
    assert bench.drain_workers_bounded(close_generation=generation, deadline=retry).state == "DRAINED"
    assert journal.flush_and_close(timeout=0)
    rows, gap = journal.read_day(1, row["trade_day"])
    assert not gap and [item["index"] for item in rows] == [1, 2]


def test_strategy_research_radar_and_saved_source_order(tmp_path, monkeypatch):
    from aq_next.data.silent_quote_pool import DEFAULT_SILENT_SOURCE_ORDER
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
    from test_w2a_strategy_presets_and_pipeline import _bars, SYMBOL

    bench = Workbench.__new__(Workbench)
    bench.root = tmp_path
    team = SandboxMultiAgentStore(tmp_path, "sandbox-default")
    monkeypatch.setattr(bench, "_sandbox_ui_stores", lambda: (None, team, None))
    order = list(reversed(DEFAULT_SILENT_SOURCE_ORDER))
    with team._lock:
        state = team._load_unlocked()
        state["shared_context"]["silent_source_order"] = order
        team._save_unlocked(state)
    calls = []

    def quote(symbol, *, source_order):
        calls.append(source_order)
        return {"name": "", "risk_flags": [], "is_st": False, "bar_interval": "1d", "bars": _bars()}

    monkeypatch.setattr(bench, "_sandbox_pool_quote", quote)
    bars = _bars()
    for bar in bars:
        bar["high"] = bar["close"] + 1

    def run(**fields):
        row = {"symbol": SYMBOL, "bars": bars, "name": "TEST", **fields}
        return bench._sandbox_strategy_presets({"action": "run", "universe_rows": [row]}, save=True)["results"]

    assert run()["holding_radar"]["radars"][0]["action_stance"] == "BUY_ZONE"
    radar = run(name="*ST TEST", position={"shares": 100})["holding_radar"]["radars"][0]
    assert radar["action_stance"] == "REDUCE" and radar["position"] == {"shares": 100}
    assert run(risk_flags=["SUSPENSION"])["holding_radar"]["radars"][0]["action_stance"] == "REDUCE"
    for status in ("STALE", "UNKNOWN"):
        for bar in bars:
            if status == "STALE":
                bar["time"] = (datetime.fromisoformat(bar["time"]) - timedelta(days=40)).isoformat()
            else:
                bar.pop("source")
                bar["time"] = (datetime.fromisoformat(bar["time"]) + timedelta(days=40)).isoformat()
        result = run()
        radar = result["holding_radar"]["radars"][0]
        assert radar["daily_freshness"]["freshness_status"] == status and radar["degraded_reason"]
        assert radar["observed_at"].startswith(bars[-1]["time"])
        assert radar["source"] == ("TEST_DAILY" if status == "STALE" else None)
        assert radar["action_stance"] == "WATCH" and radar["buy_zone"] is radar["stop_loss"] is radar["take_profit"] is None
        brief = result["short_term_sprint"]["brief"]
        assert "资料不足" in brief and "买入区间" not in brief
    assert calls == [order] * 5
    for preset in ("short_term_sprint", "swing_ma_slope", "value_inflection"):
        with pytest.raises(ValueError, match="STRATEGY_REQUEST_INVALID"):
            bench._sandbox_strategy_presets({"action": "run", "preset_id": preset,
                                              "universe_rows": [{"symbol": SYMBOL, "ma": None}]}, save=True)


def test_strategy_run_uses_per_field_market_evidence(api, monkeypatch):
    _, call = api
    path = "strategies/presets"
    preset = "custom-growth"
    call(path, {"action": "save", "preset": {"preset_id": preset, "name": "增长试跑",
                                          "rules": {"positive_growth": True, "positive_pe": True,
                                                    "positive_main_net_inflow": True, "strong_sector": True}}})
    from aq_next.data import silent_quote_pool
    from aq_next.market_terminal import MarketTerminal

    observed = "2026-12-11T15:00:00+08:00"

    def quote(symbol, **kwargs):
        return {"symbol": symbol, "source": "valuation-source", "name": "样本",
                "observed_at": observed, "pe_ttm": 12, "main_net_inflow": 50000, "sector_strength": 1.2,
                "field_sources": {"main_net_inflow": {"source": "flow-source", "observed_at": observed},
                                  "sector_strength": {"source": "sector-source", "observed_at": observed}},
                "snapshot": {"source": "financial-source", "report_period": "2026-09-30",
                             "observed_at": observed, "net_profit_yoy_pct": -2 if symbol == "600001.SH" else 3}}

    def daily(_terminal, symbol, **_kwargs):
        return {"symbol": symbol, "source": "daily-only", "bars": []}

    monkeypatch.setattr(silent_quote_pool, "fetch_quote_silent_failover", quote)
    monkeypatch.setattr(MarketTerminal, "read", daily)
    payload = {"action": "run", "preset_id": preset, "symbols": ["600001", "600002.SH"]}
    result = call(path, payload)["results"]
    rejected, = result["rejections"]
    assert rejected["status"] == "FAILED_RULE"
    assert rejected["rules"]["positive_growth"]["source"] == "financial-source"
    evidence = result["candidates"][0]["matched_evidence"]
    assert evidence["positive_growth"]["report_period"] == "2026-09-30"
    assert evidence["positive_growth"]["observed_at"] == observed
    assert evidence["positive_pe"]["source"] == "valuation-source"
    assert evidence["positive_main_net_inflow"]["source"] == "flow-source"
    assert evidence["strong_sector"]["source"] == "sector-source"

    monkeypatch.setattr(silent_quote_pool, "fetch_quote_silent_failover", lambda _, **kwargs: {"name": "样本"})
    result = call(path, {"action": "run", "preset_id": preset, "universe_rows": [{
        "symbol": "600000.SH", "bars": [], "source": "daily-only", "net_profit_yoy_pct": 5,
    }]})["results"]
    rejected, = result["rejections"]
    assert rejected["status"] == "MISSING_DATA"
    assert rejected["rules"]["positive_growth"]["source"] is None

    from test_w2a_strategy_presets_and_pipeline import _bars

    row = {"symbol": "600000.SH", "name": "*ST TEST", "position": {"shares": 100}, "bars": _bars()}
    for bar in row["bars"]:
        bar["high"] = bar["close"] + 1
    radar, = call(path, {"action": "run", "preset_id": "holding_radar", "universe_rows": [row]})["results"]["radars"]
    assert radar["action_stance"] == "REDUCE" and radar["position"] == row["position"]


def test_benchmark_failure_and_gap_and_read_only_mcp_catalog(api, monkeypatch):
    from io import BytesIO
    from aq_next.data import market_transport
    from aq_next.local_sandbox_paper import LocalSandboxStore

    bench, call = api
    from aq_next.sandbox_agent_tools import build_business_tools
    days = {f"2026-12-0{day}": {"nav": nav, "equity": "100"} for day, nav in ((1, "1"), (2, "1"), (3, "0.9"))}
    monkeypatch.setattr(LocalSandboxStore, "analytics_state",
                        lambda _: {"positions": {}, "nav_history": {"days": days}})

    def unavailable(*_args, **_kwargs):
        raise OSError("controlled network failure")

    monkeypatch.setattr(market_transport, "open_market_url", unavailable)
    result = call("analytics", {"benchmark": "000300.SH", "include_benchmark": True})
    assert result["benchmark_source"] is None
    assert result["benchmark_unavailable_reason"] == "ALL_BENCHMARK_SOURCES_UNAVAILABLE"
    assert result["drawdown_attribution"]["trough"] == "2026-12-03"
    for remote in (False, True):
        tool = build_business_tools(bench._local_sandbox_store(), None, remote=remote)["get_sandbox_analytics"]
        projected = tool()["data"]
        assert projected["benchmark_source"] == result["benchmark_source"]
        assert projected["benchmark_unavailable_reason"] == result["benchmark_unavailable_reason"]
        assert projected["metrics"]["max_drawdown"] == result["metrics"]["max_drawdown"]
        if remote:
            assert "curve" not in projected and "total_fees" not in projected["metrics"]
    content = {"data": {"sh000300": {"day": [["2026-12-01", "3000", "3000"], ["2026-12-03", "2700", "2700"]]}}}
    monkeypatch.setattr(market_transport, "open_market_url", lambda *_args, **_kwargs: BytesIO(json.dumps(content).encode()))
    result = call("analytics", {"benchmark": "000300.SH", "include_benchmark": True})
    assert result["benchmark_source"] == "TENCENT" and result["benchmark_unavailable_reason"] is None
    assert [row["benchmark_nav"] for row in result["curve"]] == [1.0, None, 0.9]
    assert result["curve"][1]["benchmark_drawdown"] is None

    items = call("mcp-presets")["items"]
    assert {item["repository"] for item in items} == {
        "27dream/mcp-eastmoney", "youhaozhao/cninfo-mcp", "akfamily/aktools", "JingxuanC/causal-memory",
    }
    assert all(item["read_only"] is True and item["execution_authority"] is False
               and item["config"]["enabled"] is False and item["config"]["allowed_tools"] == []
               and item["config"]["network"] == "NONE" for item in items)


def test_remote_dispatch_transmits_no_unredacted_account_amounts(api, monkeypatch):
    from dataclasses import dataclass
    from types import SimpleNamespace
    from aq_next import sandbox_agent_runtime, sandbox_session_dispatcher
    from aq_next.providers import configured_model

    @dataclass
    class Config:
        timeout: int = 10
        protocol: str = "openai-chat-completions"
        reasoning_effort: str | None = None

    captured = []

    class Client:
        timeout_seconds = 10

        def prepare_request(self, messages, **kwargs):
            captured.append(messages)
            return SimpleNamespace(body_digest="fixture")

        def complete_with_metadata(self, _key, messages, **kwargs):
            assert messages == captured[-1]
            return SimpleNamespace(receipt=SimpleNamespace(content="{}", output_tokens=0), input_tokens=0)

    monkeypatch.setattr(configured_model, "ConfiguredModelCapability",
                        lambda *args: SimpleNamespace(create_usage_client=lambda **kwargs: Client()))
    monkeypatch.setattr(sandbox_session_dispatcher, "_remote_context_allowed", lambda *_: True)
    monkeypatch.setattr(sandbox_agent_runtime, "bind_agent_transport", lambda *_: None)
    bench, _ = api
    _, invoke, native = sandbox_agent_runtime._configured_model_invokers(
        Config(), "", {"model": "fixture", "remote": True}, {}, signal=None, root=bench.root,
        lease=bench._profile_lease, read_only=True,
    )
    first, second = "764321.37", "461982.53"
    packet = f'{{"total_equity": {first}, "available_cash": "{second}", "总资产": "{first}", "可用现金": {second}}}'
    single_quoted = f"{{'total_equity': '{first}', 'available_cash': '{second}'}}"
    messages = [
        {"role": "system", "content": f"总权益 {first} 元，账户可用现金 {second} 元"},
        {"role": "user", "content": json.dumps({"serialized": packet, "single_quoted": single_quoted}, ensure_ascii=False)},
        {"role": "assistant", "tool_calls": [{"function": {"arguments": packet}}]},
        {"role": "tool", "content": packet},
    ]
    invoke(messages, 5)
    native(messages, [], 5)
    for sent in captured:
        body = json.dumps(sent, ensure_ascii=False)
        assert first not in body and second not in body
        assert "[账户数值已隐藏]" in body
        assert all(value == "[账户数值已隐藏]" for value in json.loads(sent[3]["content"]).values())
        assert json.loads(sent[1]["content"])["single_quoted"] == (
            "{'total_equity': '[账户数值已隐藏]', 'available_cash': '[账户数值已隐藏]'}"
        )
    assert first in messages[0]["content"]


def test_dispatch_accepts_peer_comparison_and_keeps_complete_role_views():
    from aq_next.sandbox_agent_runtime import parse_dispatch_role_reply

    symbol, peer = "600519.SH", "600000.SH"
    names = {symbol: "贵州茅台", peer: "浦发银行"}
    counter = [f"反证 {index}" for index in range(10)]
    conditions = [f"失效条件 {index}" for index in range(10)]
    row = {"symbol": symbol, "direction": "BUY", "rationale": f"本票趋势强于同行 {peer}",
           "counter_evidence": counter, "invalidation_conditions": conditions}
    view = parse_dispatch_role_reply(row, [symbol], role_key="synthesizer", names=names)[symbol]
    assert view["counter_evidence"] == counter and view["invalidation_conditions"] == conditions
    assert not parse_dispatch_role_reply({**row, "symbol": None}, [symbol], role_key="synthesizer")
    assert not parse_dispatch_role_reply({**row, "instrument_id": peer}, [symbol], role_key="synthesizer")
    for rationale in (f"建议买入 {peer}", "浦发银行建议买入", f"买入本票，另建议卖出 {peer}"):
        assert not parse_dispatch_role_reply(
            {**row, "rationale": rationale}, [symbol], role_key="synthesizer", names=names,
        )
    reviewer = parse_dispatch_role_reply(
        [{"symbol": symbol, "counter_evidence": counter[:6], "invalidation_conditions": conditions[:6]},
         {"symbol": symbol, "counter_evidence": counter[5:], "invalidation_conditions": conditions[5:]}],
        [symbol], role_key="counter_reviewer",
    )[symbol]
    assert reviewer["counter_evidence"] == counter and reviewer["invalidation_conditions"] == conditions


def test_unified_memory_and_optional_role_threads(api):
    import sqlite3
    from contextlib import closing
    from aq_next.persistence.knowledge import KnowledgeStore
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

    bench, call = api
    account = bench._sandbox_thread_account(bench._local_sandbox_store())
    store = bench.strategy_store
    roles = {role: store.ensure_role_thread(account, role)["thread_id"] for role in ROLE_KEYS}
    store.save_account_preference(account_id=account, key="answer_style", value="concise")
    knowledge_command(bench.root, account, "记住：对照行业中位数")
    KnowledgeStore(bench.root, profile_lease=bench._profile_lease)._ensure()
    write_workspace_note(bench.root, name="dispatch-review", text="继续观察")
    thread = roles["researcher"]
    message = store.append_message(session_id=thread, channel="room", sender_type="AGENT",
                                   sender_id="researcher", sender_name="研究员", content="留意波动",
                                   home_account_id=account)
    store.save_home_thread_summary(account_id=account, thread_id=thread,
                                   through_message_id=message["message_id"], summary="留意波动")
    team = SandboxMultiAgentStore(bench.root, bench._local_sandbox_store().account_id)
    with team._lock:
        state = team._load_unlocked()
        state["pending_attribution"].append({"risk_ref": "RISK-TEST"})
        team._save_unlocked(state)

    def disk_snapshot():
        return {path.relative_to(bench.root): (path.stat().st_mtime_ns, path.stat().st_size,
                                              None if path.name == ".aq-next-profile.lock" else path.read_bytes())
                for path in bench.root.rglob("*") if path.is_file()}

    before = disk_snapshot()
    memory = call("memory/workspace")
    assert memory["causal_index_status"] == "PENDING"
    assert disk_snapshot() == before
    knowledge_path = bench.root / "research-knowledge.sqlite3"
    with closing(sqlite3.connect(knowledge_path)) as writer:
        writer.execute("PRAGMA wal_autocheckpoint=0")
        writer.execute("PRAGMA user_version=1")
        assert knowledge_path.with_suffix(".sqlite3-wal").stat().st_size > 32
        before = disk_snapshot()
        assert call("memory/workspace")["recall_status"] == "BUSY"
        assert disk_snapshot() == before
    notes_path = bench.root / "research-documents.sqlite3"
    with closing(sqlite3.connect(notes_path)) as writer:
        assert writer.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
        writer.execute("PRAGMA wal_autocheckpoint=0")
        writer.execute("UPDATE document_chunks SET body=? WHERE body=?", ("核对同行估值", "对照行业中位数"))
        writer.commit()
        assert notes_path.with_suffix(".sqlite3-wal").stat().st_size > 32
        assert call("memory/workspace")["knowledge_notes"][0]["text"] == "核对同行估值"
    assert memory["preferences"][0]["value"] == "concise" and memory["discipline"]
    assert memory["knowledge_notes"][0]["text"] == "对照行业中位数"
    assert {row["role_key"]: row["thread"]["thread_id"] for row in memory["roles"]} == roles
    assert next(row["summary"]["summary"] for row in memory["roles"] if row["role_key"] == "researcher") == "留意波动"
    assert set(memory["workspace_files"]) == {"memory", "symbols", "strategies", "factors"}
    assert memory["workspace_files"]["memory"][0]["path"] == "workspace/memory/dispatch-review.md"
    path = "/api/workbench/home_thread_list"
    assert not any(row["thread_id"].startswith("role:") for row in call(path, {"scope": "sandbox"})["items"])
    opted_in = call(path, {"scope": "sandbox", "include_roles": True})["items"]
    assert set(roles.values()) <= {row["thread_id"] for row in opted_in}
