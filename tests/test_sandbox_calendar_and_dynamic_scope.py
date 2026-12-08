from datetime import date, datetime
import json

from aq_next.data.trading_calendar import CACHE_FILE_NAME, build_calendar, SOURCE_AKSHARE_SINA, GRADE_SOURCE_VERIFIED
from aq_next.sandbox_calendar import trading_day, next_trading_day, calendar_coverage_warning
from aq_next.sandbox_multi_agent import _eod_due, SandboxMultiAgentStore
from test_sandbox_watchlist_allocations import sandbox_chat


def test_exchange_day_drives_settlement_schedule_and_review(tmp_path):
    team = {"autopilot": {"eod_review_enabled": True}, "last_eod_review_day": None}
    assert next_trading_day(date(2026, 9, 30), tmp_path) == date(2026, 10, 8)
    assert not _eod_due(datetime(2026, 10, 6, 16), team, tmp_path)
    assert _eod_due(datetime(2026, 10, 8, 16), team, tmp_path)
    assert trading_day(date(2027, 1, 5), tmp_path) is True
    for holiday in (date(2027, 1, 1), date(2027, 2, 5), date(2027, 4, 5), date(2027, 5, 4),
                    date(2027, 6, 9), date(2027, 9, 15), date(2027, 10, 7), date(2027, 10, 9)):
        assert trading_day(holiday, tmp_path) is False
    assert next_trading_day(date(2027, 2, 4), tmp_path) == date(2027, 2, 15)
    assert calendar_coverage_warning(date(2027, 12, 15), tmp_path) is None
    assert "15 天" in calendar_coverage_warning(date(2027, 12, 16), tmp_path)
    assert "到期" in calendar_coverage_warning(date(2028, 1, 1), tmp_path)
    body = build_calendar(days=["2027-01-04", "2027-01-06"], market="CN", calendar_id="CN-EXCHANGE-SSE",
                          source=SOURCE_AKSHARE_SINA, source_grade=GRADE_SOURCE_VERIFIED,
                          acquired_at="2027-01-06T16:00:00+08:00").body()
    path = tmp_path / CACHE_FILE_NAME
    path.write_text(json.dumps(body), encoding="utf-8")
    assert next_trading_day(date(2027, 1, 4), tmp_path) == date(2027, 1, 6)
    body["days"].append("2027-01-08")
    path.write_text(json.dumps(body), encoding="utf-8")
    assert trading_day(date(2027, 1, 6), tmp_path) is True  # invalid cache falls back to sandbox baseline
    assert trading_day(date(2028, 1, 5), tmp_path) is None


def test_future_watchlist_is_explicit_bounded_persistent_and_revocable(sandbox_chat):
    sandbox, team, send = sandbox_chat
    card = send("今天海特高新低于8元就提醒我一次")
    receipt = send(card["confirmation"]["confirmation_text"], previous=card)
    request = send("以后加入自选的也照办，最多2只", previous=receipt)
    assert request["kind"] == "RULE_CONFIRM", request
    assert not team.status()["price_rules"]["watchlist_groups"]
    enabled = send(request["confirmation"]["confirmation_text"], previous=request)
    group_id = enabled["watchlist_group"]["id"]
    cold = SandboxMultiAgentStore(team.profile_root, team.account_id)
    cold.remove_watchlist_items(["002023.SZ"])
    cold.add_watchlist_items([{"symbol": "002023.SZ"}])
    cold.add_watchlist_items([{"symbol": "600519.SH"}])
    cold.remove_watchlist_items(["600519.SH"])
    cold.add_watchlist_items([{"symbol": "600519.SH"}, {"symbol": "000001.SZ"}])
    cold.add_watchlist_items([{"symbol": "300750.SZ"}])
    children = [r for r in cold.status()["price_rules"]["rules"] if r.get("watchlist_scope") == group_id]
    assert {(r["symbol"], r["status"]) for r in children} == {("600519.SH", "CANCELLED"), ("000001.SZ", "ACTIVE")}
    assert send("取消动态规则 " + group_id)["watchlist_group"]["cancelled"]
    assert not any(r["status"] == "ACTIVE" and r.get("watchlist_scope") for r in cold.status()["price_rules"]["rules"])
    assert sandbox.status()["orders"] == []
