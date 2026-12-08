"""Read-only intraday alert rules, cooldowns and sweep robustness."""
from datetime import datetime, timedelta
import json
from zoneinfo import ZoneInfo

import pytest

from aq_next.local_sandbox_paper import LocalSandboxError, LocalSandboxStore
from aq_next.sandbox_intraday_alerts import evaluate_intraday_alerts, manage_intraday_alerts
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore


_SHANGHAI = ZoneInfo("Asia/Shanghai")
_OPEN = datetime(2026, 12, 4, 10, 0, tzinfo=_SHANGHAI)
_KINDS = ("price_range", "intraday_pct", "short_window_pct", "stop_take_hit")


def _fields(kind, **fields):
    base = {"kind": kind, "symbol": "600519.SH", "notify_weixin": True, "notify_desktop": True}
    if kind == "price_range":
        base.update(low=1400.0, high=1500.0)
    elif kind == "intraday_pct":
        base.update(pct=3.0)
    elif kind == "short_window_pct":
        base.update(pct=1.5, window_minutes=5)
    return {**base, **fields}


def _create(team, kind, *, now=_OPEN, **fields):
    return manage_intraday_alerts(team, {"action": "create", **_fields(kind, **fields)}, now=now)


def _quotes(prices, prev_close=10.0):
    return lambda symbol: ({"last_price": prices[symbol], "prev_close": prev_close}
                           if symbol in prices else None)


def _events(team):
    raw = json.loads(team.file_path.read_text(encoding="utf-8"))
    return raw.get("intraday_alert_events") or []


def _watchlist(team, *symbols):
    team.add_watchlist_items([{"symbol": symbol} for symbol in symbols])


@pytest.mark.parametrize("kind", _KINDS)
def test_each_kind_round_trips_through_create_list_update_pause_resume_delete(tmp_path, kind):
    team = SandboxMultiAgentStore(tmp_path)
    created = _create(team, kind)
    rule = created["rule"]
    assert created["ok"] is True and created["action"] == "create"
    assert len(rule["rule_id"]) == len("ALERT-") + 8 and rule["rule_id"].startswith("ALERT-")
    assert rule["rule_id"][len("ALERT-"):] == rule["rule_id"][len("ALERT-"):].upper()
    assert (rule["kind"], rule["symbol"], rule["status"]) == (kind, "600519.SH", "ACTIVE")
    assert (rule["notify_weixin"], rule["notify_desktop"]) == (True, True)
    assert rule["cooldown_seconds"] == 900
    assert rule["name"] and rule["rule_id"] in created["summary"]

    listing = manage_intraday_alerts(team, {"action": "list"})
    assert [row["rule_id"] for row in listing["rules"]] == [rule["rule_id"]]
    assert rule["rule_id"] in listing["summary"]

    changed = {"notify_weixin": False, "cooldown_seconds": 120}
    if kind == "price_range":
        changed.update(low=1380.0, high=1480.0)
    elif kind == "intraday_pct":
        changed["pct"] = 5.0
    elif kind == "short_window_pct":
        changed.update(pct=2.5, window_minutes=10)
    else:
        changed["symbol"] = ""
    updated = manage_intraday_alerts(team, {"action": "update", "rule_id": rule["rule_id"], **changed},
                                     now=_OPEN + timedelta(minutes=1))["rule"]
    assert updated["cooldown_seconds"] == 120 and updated["notify_weixin"] is False
    assert updated["created_at"] == rule["created_at"] and updated["updated_at"] > rule["created_at"]
    for key, value in changed.items():
        assert updated[key] == value

    paused = manage_intraday_alerts(team, {"action": "pause", "rule_id": rule["rule_id"]})["rule"]
    assert paused["status"] == "PAUSED"
    resumed = manage_intraday_alerts(team, {"action": "resume", "rule_id": rule["rule_id"]})["rule"]
    assert resumed["status"] == "ACTIVE"
    removed = manage_intraday_alerts(team, {"action": "delete", "rule_id": rule["rule_id"]})
    assert removed["rule"]["rule_id"] == rule["rule_id"]
    assert manage_intraday_alerts(team, {"action": "list"})["rules"] == []
    assert "还没有盘中提醒" in manage_intraday_alerts(team, {"action": "list"})["summary"]
    with pytest.raises(LocalSandboxError) as not_found:
        manage_intraday_alerts(team, {"action": "pause", "rule_id": rule["rule_id"]})
    assert not_found.value.code == "SANDBOX_ALERT_NOT_FOUND"


def test_invalid_rule_fields_are_rejected(tmp_path):
    team = SandboxMultiAgentStore(tmp_path)
    for payload, code in (
        ({"action": "create", "kind": "nope"}, "SANDBOX_ALERT_KIND_INVALID"),
        (_fields("price_range", low=None, high=None), "SANDBOX_ALERT_RANGE_INVALID"),
        (_fields("price_range", low=1500.0, high=1400.0), "SANDBOX_ALERT_RANGE_INVALID"),
        (_fields("intraday_pct", pct=0), "SANDBOX_ALERT_PCT_INVALID"),
        (_fields("short_window_pct", window_minutes=0), "SANDBOX_ALERT_WINDOW_INVALID"),
        (_fields("intraday_pct", symbol="ABC123"), "SANDBOX_ALERT_SYMBOL_INVALID"),
        (_fields("intraday_pct", cooldown_seconds=59), "SANDBOX_ALERT_COOLDOWN_INVALID"),
        (_fields("intraday_pct", name="密码 api_key=abcd1234"), "SANDBOX_ALERT_SENSITIVE_TEXT"),
    ):
        with pytest.raises(LocalSandboxError) as failure:
            manage_intraday_alerts(team, {"action": "create", **payload}, now=_OPEN)
        assert failure.value.code == code
    assert manage_intraday_alerts(team, {"action": "list"})["rules"] == []


def test_rule_limit_is_forty_and_keeps_the_newest(tmp_path):
    team = SandboxMultiAgentStore(tmp_path)
    created = []
    for index in range(40):
        created.append(_create(team, "price_range", low=100.0 + index, high=200.0 + index)["rule"]["rule_id"])
    with pytest.raises(LocalSandboxError) as failure:
        _create(team, "price_range", low=900.0, high=1000.0)
    assert failure.value.code == "SANDBOX_ALERT_LIMIT_REACHED"
    assert failure.value.args[0] == "最多保留 40 条盘中提醒。"
    rules = json.loads(team.file_path.read_text(encoding="utf-8"))["intraday_alerts"]
    assert len(rules) == 40
    assert [row["rule_id"] for row in rules] == created
    manage_intraday_alerts(team, {"action": "delete", "rule_id": created[0]})
    assert _create(team, "price_range", low=900.0, high=1000.0)["rule"]["rule_id"].startswith("ALERT-")


def test_price_range_triggers_on_break_and_respects_the_fifteen_minute_cooldown(tmp_path):
    team = SandboxMultiAgentStore(tmp_path)
    rule = _create(team, "price_range", low=1400.0, high=1500.0)["rule"]
    below = lambda symbol: {"last_price": 1380.0, "prev_close": 1390.0}  # noqa: E731
    first = evaluate_intraday_alerts(team, sandbox_store=None, quote_fetcher=below, now=_OPEN)
    assert len(first) == 1
    event = first[0]
    assert (event["rule_id"], event["symbol"], event["kind"]) == (rule["rule_id"], "600519.SH", "price_range")
    assert event["event_id"].startswith("ALERTEVT-")
    assert event["notify_weixin"] is True and event["notify_desktop"] is True
    assert event["observed_at"] == _OPEN.isoformat()
    assert "已跌破 ¥1400.00" in event["summary"]
    assert "1380.00" in event["summary"] and "600519.SH" in event["summary"]
    assert event["trigger_value"] == 1380.0

    assert evaluate_intraday_alerts(team, sandbox_store=None, quote_fetcher=below,
                                    now=_OPEN + timedelta(minutes=14)) == []
    assert len(_events(team)) == 1
    again = evaluate_intraday_alerts(team, sandbox_store=None, quote_fetcher=below,
                                     now=_OPEN + timedelta(minutes=15))
    assert len(again) == 1 and len(_events(team)) == 2

    above = lambda symbol: {"last_price": 1502.0, "prev_close": 1490.0}  # noqa: E731
    broke_out = evaluate_intraday_alerts(team, sandbox_store=None, quote_fetcher=above,
                                         now=_OPEN + timedelta(minutes=31))
    assert len(broke_out) == 1 and "已突破 ¥1500.00" in broke_out[0]["summary"]
    assert broke_out[0]["trigger_value"] == 1502.0

    manage_intraday_alerts(team, {"action": "pause", "rule_id": rule["rule_id"]})
    assert evaluate_intraday_alerts(team, sandbox_store=None, quote_fetcher=below,
                                    now=_OPEN + timedelta(hours=2)) == []


def test_intraday_pct_boundary_and_empty_symbol_covers_the_whole_watchlist(tmp_path):
    team = SandboxMultiAgentStore(tmp_path)
    _watchlist(team, "600519.SH", "000001.SZ")
    rule = _create(team, "intraday_pct", symbol="", pct=3.0)["rule"]
    assert rule["symbol"] == ""

    just_under = _quotes({"600519.SH": 10.29, "000001.SZ": 9.71})
    assert evaluate_intraday_alerts(team, sandbox_store=None, quote_fetcher=just_under, now=_OPEN) == []

    at_threshold = _quotes({"600519.SH": 10.30, "000001.SZ": 9.70})
    fired = evaluate_intraday_alerts(team, sandbox_store=None, quote_fetcher=at_threshold,
                                     now=_OPEN + timedelta(minutes=1))
    assert sorted(event["symbol"] for event in fired) == ["000001.SZ", "600519.SH"]
    by_symbol = {event["symbol"]: event for event in fired}
    assert "涨 3.00%" in by_symbol["600519.SH"]["summary"]
    assert "跌 3.00%" in by_symbol["000001.SZ"]["summary"]
    assert "达到阈值 3.00%" in by_symbol["600519.SH"]["summary"]
    assert "昨收 ¥10.00" in by_symbol["600519.SH"]["summary"]
    assert by_symbol["600519.SH"]["trigger_value"] == 3.0

    # Each symbol has its own cooldown: the new member is not suppressed by the other.
    _watchlist(team, "300750.SZ")
    extended = _quotes({"600519.SH": 10.30, "000001.SZ": 9.70, "300750.SZ": 10.4})
    later = evaluate_intraday_alerts(team, sandbox_store=None, quote_fetcher=extended,
                                     now=_OPEN + timedelta(minutes=2))
    assert [event["symbol"] for event in later] == ["300750.SZ"]
    assert "涨 4.00%" in later[0]["summary"]


def test_quote_failures_are_silently_skipped(tmp_path):
    team = SandboxMultiAgentStore(tmp_path)
    _watchlist(team, "600519.SH", "000001.SZ")
    _create(team, "intraday_pct", symbol="", pct=3.0)

    def raising(symbol):
        if symbol == "600519.SH":
            raise RuntimeError("行情服务超时")
        return {"last_price": 10.4, "prev_close": 10.0}

    fired = evaluate_intraday_alerts(team, sandbox_store=None, quote_fetcher=raising, now=_OPEN)
    assert [event["symbol"] for event in fired] == ["000001.SZ"]

    assert evaluate_intraday_alerts(team, sandbox_store=None, quote_fetcher=lambda symbol: None,
                                    now=_OPEN + timedelta(hours=1)) == []
    assert evaluate_intraday_alerts(team, sandbox_store=None, quote_fetcher=lambda symbol: {},
                                    now=_OPEN + timedelta(hours=1)) == []
    assert evaluate_intraday_alerts(team, sandbox_store=None, quote_fetcher=None,
                                    now=_OPEN + timedelta(hours=1)) == []
    assert len(_events(team)) == 1


def test_short_window_pct_skips_without_a_minute_reader_and_fires_from_the_window(tmp_path):
    team = SandboxMultiAgentStore(tmp_path)
    _create(team, "short_window_pct", pct=1.5, window_minutes=5)
    assert evaluate_intraday_alerts(team, sandbox_store=None, quote_fetcher=None,
                                    now=_OPEN) == []
    assert _events(team) == []

    calls = []

    def minutes(symbol, *, minutes):
        calls.append((symbol, minutes))
        return [{"high": 10.10, "low": 10.00}, {"high": 10.20, "low": 10.05}]

    fired = evaluate_intraday_alerts(team, sandbox_store=None, quote_fetcher=None,
                                     minute_reader=minutes, now=_OPEN)
    assert calls == [("600519.SH", 5)]
    assert len(fired) == 1 and fired[0]["kind"] == "short_window_pct"
    assert "近 5 分钟最高 ¥10.20、最低 ¥10.00" in fired[0]["summary"]
    assert "振幅 2.00% 达到阈值 1.50%" in fired[0]["summary"]

    def flat(symbol, *, minutes):
        return [{"high": 10.02, "low": 10.00}]

    assert evaluate_intraday_alerts(team, sandbox_store=None, quote_fetcher=None,
                                    minute_reader=flat, now=_OPEN + timedelta(hours=1)) == []

    def broken(symbol, *, minutes):
        raise RuntimeError("分钟线不可用")

    assert evaluate_intraday_alerts(team, sandbox_store=None, quote_fetcher=None,
                                    minute_reader=broken, now=_OPEN + timedelta(hours=2)) == []


def test_stop_take_hit_compares_positions_and_skips_without_any_line(tmp_path):
    team = SandboxMultiAgentStore(tmp_path)
    _create(team, "stop_take_hit", symbol="600519.SH")

    class Sandbox:
        def __init__(self, positions):
            self.positions = positions

        def status(self):
            return {"positions": self.positions}

    held = {"symbol": "600519.SH", "quantity": 100, "last_price": "1379.00",
            "stop_loss_price": "1380.00", "take_profit_price": "1500.00"}
    fired = evaluate_intraday_alerts(team, sandbox_store=Sandbox([held]),
                                     quote_fetcher=lambda symbol: {"last_price": 1379.5}, now=_OPEN)
    assert len(fired) == 1 and "已触及止损价 ¥1380.00" in fired[0]["summary"]
    assert fired[0]["symbol"] == "600519.SH"

    team_two = SandboxMultiAgentStore(tmp_path, "second-account")
    _create(team_two, "stop_take_hit", symbol="600519.SH")
    no_lines = {"symbol": "600519.SH", "quantity": 100, "last_price": "1379.00"}
    assert evaluate_intraday_alerts(team_two, sandbox_store=Sandbox([no_lines]),
                                    quote_fetcher=lambda symbol: {"last_price": 100.0},
                                    now=_OPEN) == []
    real = LocalSandboxStore(tmp_path)
    assert evaluate_intraday_alerts(team_two, sandbox_store=real,
                                    quote_fetcher=lambda symbol: {"last_price": 100.0},
                                    now=_OPEN) == []


def test_legacy_state_without_alert_keys_gains_them_without_failing(tmp_path):
    team = SandboxMultiAgentStore(tmp_path)
    team.update_config({})
    raw = json.loads(team.file_path.read_text(encoding="utf-8"))
    for key in ("intraday_alerts", "intraday_alert_events"):
        raw.pop(key)
    team.file_path.write_text(json.dumps(raw, ensure_ascii=False), encoding="utf-8")

    listing = manage_intraday_alerts(team, {"action": "list"})
    assert listing["rules"] == [] and listing["events"] == []
    assert "还没有盘中提醒" in listing["summary"]
    created = _create(team, "intraday_pct", pct=3.0)
    assert created["rule"]["status"] == "ACTIVE"
    fired = evaluate_intraday_alerts(team, sandbox_store=None,
                                     quote_fetcher=lambda symbol: {"last_price": 10.4, "prev_close": 10.0},
                                     now=_OPEN)
    assert len(fired) == 1
    written = json.loads(team.file_path.read_text(encoding="utf-8"))
    assert [row["rule_id"] for row in written["intraday_alerts"]] == [created["rule"]["rule_id"]]
    assert written["intraday_alert_events"][0]["event_id"] == fired[0]["event_id"]
    assert SandboxMultiAgentStore(tmp_path).status()["version"] >= 1


def test_event_history_keeps_the_newest_hundred(tmp_path):
    team = SandboxMultiAgentStore(tmp_path)
    _watchlist(team, "600519.SH", "000001.SZ", "300750.SZ")
    for index in range(40):
        _create(team, "intraday_pct", symbol="", pct=1.0 + index * 0.1)
    prices = {"600519.SH": 10.5, "000001.SZ": 10.5, "300750.SZ": 10.5}
    fired = evaluate_intraday_alerts(team, sandbox_store=None, quote_fetcher=_quotes(prices), now=_OPEN)
    assert len(fired) == 120
    events = _events(team)
    assert len(events) == 100
    assert [event["event_id"] for event in events] == [event["event_id"] for event in fired[-100:]]
    assert all(event["summary"] and event["observed_at"] == _OPEN.isoformat() for event in events)
