from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from threading import Event

import pytest

from aq_next.agent_task_dispatch import run_quant_team_pipeline
from aq_next.quant_toolkit import compute_technical_indicators, evaluate_holding_radar
from aq_next.strategy_presets import StrategyPresetStore


def test_synthesis_rejects_unbound_or_crossed_directions_and_preserves_complete_conditions():
    from aq_next.sandbox_agent_runtime import parse_dispatch_role_reply

    first, second = "600519.SH", "600000.SH"
    assert not parse_dispatch_role_reply({"direction": "BUY", "rationale": "买区确认"},
                                         [first], role_key="synthesizer")
    condition = "仅在趋势与量价同时确认时继续观察。" * 95 + "尾部条件不得遗漏"
    views = parse_dispatch_role_reply(
        {"items": [
            {"symbol": first, "direction": "BUY", "rationale": f"本票走势强于同行 {second}",
             "counter_evidence": [condition], "invalidation_conditions": [condition]},
            {"symbol": second, "direction": "SELL", "rationale": f"建议卖出 {first}"},
            {"symbol": first, "instrument_id": second, "direction": "SELL", "rationale": "本票破位"},
        ]},
        [first, second], role_key="synthesizer", names={first: "贵州茅台", second: "浦发银行"},
    )
    assert list(views) == [first]
    assert views[first]["direction"] == "BUY" and second in views[first]["rationale"]
    assert views[first]["counter_evidence"] == views[first]["invalidation_conditions"] == [condition]
    assert [bool(parse_dispatch_role_reply(
        {"symbol": symbol, "direction": "BUY", "rationale": rationale},
        [symbol], role_key="synthesizer",
    )) for symbol, rationale in (
        (first, f"建议买入100股 {second}"),
        (first, f"{second}：建议买入"),
        (second, f"与 601398.SH 对比，买入结论仅针对 {second}"),
    )] == [False, False, True]


SYMBOL = "600519.SH"


def _bars(count=65):
    today = datetime.now(timezone.utc).date()
    bars = []
    for index in range(count):
        close = 10 + index * 0.1
        bars.append({"time": (today - timedelta(days=count - index)).isoformat(),
                     "close": close, "low": close - 0.2, "high": close + 0.5,
                     "volume": 200 if index == count - 1 else 100, "source": "TEST_DAILY"})
    return bars


def _quote(symbol):
    return {"symbol": symbol, "name": "测试股份", "price": "16.4", "source": "TEST_QUOTE",
            "observed_at": datetime.now(timezone.utc).isoformat(), "risk_flags": []}


def test_daily_metrics_and_holding_radar():
    bars = _bars()
    bars[0]["high"] = 100
    technical = compute_technical_indicators(bars)
    assert technical["ma20_slope"] == pytest.approx(0.5)
    assert technical["ma20_slope_pct"] == pytest.approx(0.5 / 14.95 * 100)
    assert technical["high_60d_window"] == 60
    assert technical["high_60d"] == pytest.approx(16.9)
    assert technical["distance_to_60d_high_pct"] == pytest.approx(-0.5 / 16.9 * 100)
    assert compute_technical_indicators(bars[:19])["high_60d"] is None
    partial = compute_technical_indicators(bars[-24:])
    assert partial["high_60d_window"] == 24
    assert partial["ma20_slope"] is partial["ma20_slope_pct"] is None
    assert compute_technical_indicators(bars[-25:])["ma20_slope"] == pytest.approx(0.5)

    radar = evaluate_holding_radar(SYMBOL, bars, name="测试股份", position={"shares": 100}, source="TEST_DAILY")
    assert radar["action_stance"] == "HOLD"
    assert radar["latest_close"] == pytest.approx(16.4)
    assert radar["ma5"] == pytest.approx(16.2)
    assert radar["ma20"] == pytest.approx(15.45)
    assert radar["support_20d"] == pytest.approx(14.3)
    assert radar["stop_loss"] < radar["buy_zone"]["low"] <= radar["buy_zone"]["high"]
    assert radar["take_profit"]["price"] == pytest.approx(16.9)
    assert radar["volume_ratio_5d"] == 2
    assert radar["rsi14"] == 100
    assert "MA20斜率" in radar["summary_line"] and "距60日高" in radar["summary_line"]
    assert evaluate_holding_radar(SYMBOL, bars, snapshot={"is_st": True})["action_stance"] == "REDUCE"
    assert evaluate_holding_radar(SYMBOL, [])["action_stance"] == "WATCH"


def test_prompt_intersects_repeated_limits(tmp_path):
    store = StrategyPresetStore(tmp_path)
    def parse(prompt):
        return store.save_custom_preset({"id": "limits", "name": "区间", "prompt": prompt})["rules"]

    for prompt in ("RSI>=70且RSI>=40", "RSI>=40且RSI>=70"):
        assert parse(prompt) == {"rsi_min": 70.0}
    assert parse("RSI<=80且RSI40至90且RSI>=70") == {"rsi_min": 70, "rsi_max": 80}
    assert parse("量比至少2且量比至少1且PE<=20且PE<=30") == {"min_volume_ratio": 2, "pe_max": 20}
    with pytest.raises(ValueError, match="不能大于"):
        parse("RSI>=70且RSI40至60")


def test_all_builtin_strategies_match_and_reject(tmp_path):
    store = StrategyPresetStore(tmp_path)
    config = store.list_presets()
    assert len(config["presets"]) == 5
    assert config["active_preset_ids"] == [preset["preset_id"] for preset in config["presets"]]
    row = {"symbol": SYMBOL, "name": "测试股份", "bars": _bars()}
    cases = {
        "short_term_sprint": (row, {**row, "name": "*ST样例"}),
        "swing_ma_slope": (
            {**compute_technical_indicators(row["bars"]), "name": "测试股份", "symbol": SYMBOL,
             "volume_ratio_5d": 0.9, "rsi14": 40, "distance_to_60d_high_pct": -15},
            {"volume_ratio_5d": 0.901},
        ),
        "capital_resonance": ({**row, "main_net_inflow": 1, "sector_strength": 0.8}, {"main_net_inflow": 0}),
        "value_inflection": (
            {**row, "net_profit_yoy_pct": 8, "pe_ttm": 35, "risk_flags": []}, {"risk_flags": None},
        ),
    }
    for preset, (good, bad) in cases.items():
        result = store.run_preset_screen(preset, [good, {**good, **bad}])
        assert result["matched_count"] == 1
        assert result["candidates"][0]["matched_evidence"]
        assert "符合 1 只" in result["brief"]
    radar = store.run_preset_screen("holding_radar", [row, {"symbol": "000001.SZ"}])
    assert [item["action_stance"] for item in radar["radars"]] == ["HOLD", "WATCH"]


def test_custom_rules_and_active_combination_survive_reopen(tmp_path, monkeypatch):
    store = StrategyPresetStore(tmp_path)
    saved = store.save_custom_preset({"id": "my_swing", "name": "量价策略",
                                      "prompt": "非ST，量比至少 1.5 且 距60日高 -8% 至 0%",
                                      "factor_script": "my_factor.py"})
    assert saved["rules"] == {"exclude_st": True, "min_volume_ratio": 1.5,
                              "distance_to_60d_high_min_pct": -8, "distance_to_60d_high_max_pct": 0}
    active = ["holding_radar", "my_swing"]
    assert store.set_active_presets(active) == active
    reopened = StrategyPresetStore(tmp_path)
    assert reopened.list_presets()["presets"][-1] == saved
    assert reopened.list_presets()["active_preset_ids"] == active
    assert reopened.run_preset_screen("my_swing", [{"symbol": SYMBOL, "name": "样例", "bars": _bars()}])[
        "matched_count"] == 1
    with pytest.raises(ValueError, match="不可删除"):
        reopened.delete_custom_preset("holding_radar")
    with pytest.raises(ValueError, match="无法识别"):
        store.save_custom_preset({"id": "vague", "name": "模糊", "prompt": "买入表现好的股票"})
    assert reopened.delete_custom_preset("my_swing")
    assert store.list_presets()["active_preset_ids"] == ["holding_radar"]

    read = store._read
    disk_reads = []

    def wrong_readback():
        state = read()
        disk_reads.append(state["active_preset_ids"])
        return {**state, "active_preset_ids": []} if len(disk_reads) == 2 else state

    monkeypatch.setattr(store, "_read", wrong_readback)
    with pytest.raises(OSError, match="读回不一致"):
        store.set_active_presets(["short_term_sprint"])
    assert disk_reads == [["holding_radar"], ["short_term_sprint"]]
    reopened.set_active_presets([])
    assert store.run_active_presets([]) == {}


@pytest.mark.parametrize("split", [False, True])
def test_pipeline_archives_card_and_memory_with_role_degradation(tmp_path, split):
    StrategyPresetStore(tmp_path).set_active_presets(["short_term_sprint", "holding_radar"])
    calls, progress, memory = [], [], []

    def role_runner(context, _cancel):
        role = context["role_id"]
        calls.append(role)
        assert context["research"]["screens"]["short_term_sprint"]["matched_count"] == 1
        if role == "fundamental_analyst":
            raise RuntimeError("fixture")
        if role == "counter_reviewer":
            return {"by_symbol": {SYMBOL: {"counter_evidence": ["缩量前高回踩可推翻判断"]}}}
        if role == "synthesizer":
            assert context["missing_roles"] == ["fundamental_analyst"]
            return {"intents": [{"instrument_id": "CN.SH.600519", "action": "HOLD", "rationale": "趋势观察",
                                 "invalidation_conditions": ["跌破20日均线"]}]}
        return {"direction": "SELL" if role == "market_analyst" else "HOLD"}

    roles = ["market_analyst", "fundamental_analyst", "news_announcement_analyst", "counter_reviewer", "synthesizer"]
    result = run_quant_team_pipeline(
        tmp_path, symbols=[SYMBOL], goal="盘前研究", quote_fetcher=_quote, bars_fetcher=lambda _: _bars(),
        role_runners=dict.fromkeys(roles, role_runner) if split else role_runner,
        report_progress=lambda *args: progress.append(args), memory_writer=memory.append,
    )
    assert result["ok"] and not result["cancelled"]
    assert result["model_routing_mode"] == ("per_role" if split else "single")
    assert calls == roles
    assert result["missing_roles"] == ["fundamental_analyst"]
    assert result["role_errors"]["fundamental_analyst"] == "RuntimeError"
    assert progress[0][1] == 0 and progress[-1] == ("completed", 100)
    entry, = result["execution_cards"]
    card, paths = entry["card"], entry["paths"]
    assert card["paper_only"] and not card["live_enabled"] and not card["broker_enabled"]
    assert card["direction"] == "WATCH"
    assert card["source"] == "TEST_QUOTE"
    assert entry["disagreements"]["market_analyst"] == "SELL"
    assert card["rationale"].startswith("角色观点有分歧，先观望")
    assert card["role_views"]["synthesizer"]["rationale"] == "趋势观察"
    assert card["research_status"] == result["research_status"] == "DEGRADED"
    assert any("角色分歧" in item for item in card["counter_evidence"])
    assert json.loads(Path(paths["json"]).read_text(encoding="utf-8")) == card
    assert "跌破20日均线" in Path(paths["md"]).read_text(encoding="utf-8")
    assert "Content-Security-Policy" in Path(paths["html"]).read_text(encoding="utf-8")
    assert "[仅模拟]" in result["weixin_brief"]
    assert memory[0]["counter_evidence"] == card["counter_evidence"]
    assert json.loads(Path(result["memory"][0]["path"]).read_text(encoding="utf-8")) == memory[0]


def test_pipeline_missing_daily_and_failed_callback_remain_visible(tmp_path):
    def minute_data(symbol):
        return {**_quote(symbol), "bar_interval": "1m", "bars": _bars()}

    result = run_quant_team_pipeline(
        tmp_path, symbols=[SYMBOL], goal="行情研究", quote_fetcher=minute_data,
        bars_fetcher=lambda _: [], memory_writer=lambda _: False,
    )
    assert not result["ok"]
    assert result["research_status"] == "FAILED"
    assert result["market"][0]["bar_count"] == 0
    assert result["market"][0]["market_errors"] == {"bars": "缺少日线"}
    assert result["execution_cards"][0]["card"]["direction"] == "WATCH"
    assert result["memory"][0]["callback_error"] == "ValueError"
    assert Path(result["memory"][0]["path"]).is_file()

    cancel = Event()
    cancel.set()
    cancelled = run_quant_team_pipeline(tmp_path / "cancelled", symbols=[SYMBOL], goal="研究", cancel_event=cancel)
    assert cancelled["cancelled"] and not cancelled["execution_cards"]
    assert not (tmp_path / "cancelled").exists()
