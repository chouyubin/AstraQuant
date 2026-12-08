from datetime import datetime, timedelta, timezone
import json

import pytest

from aq_next.research.short_term_screener import hard_screen, run_short_term_research, screening_size

GOAL = "帮我找3支适合短线买入的股票"
SYMBOL = "002023.SZ"
NOW = datetime(2026, 12, 8, 7, tzinfo=timezone.utc)


def quote(**patch):
    return {"code": "SZ002023", "name": "样本公司", "price": "10.12", "volume": "99999", "amount": "250000000",
            "high": "10.18", "low": "9.9", "change_pct": "3.2", "turnover_pct": "5.1",
            "as_of": NOW.isoformat(), "source": "受控数据", "listing_date": "2025-01-01"} | patch


def evidence(count=6, now=NOW):
    return {"bars": [{"date": (now - timedelta(days=i + 1)).date().isoformat(), "close": "10.20", "volume": 100000}
                     for i in range(count)], "news": [{"title": "受控公告"}]}


@pytest.mark.parametrize("patch,key,cash,disciplines", [
    ({"name": "*ST样本"}, "DISCIPLINE_OR_SPECIAL_TREATMENT", 3000, []),
    ({"name": "样本退"}, "DISCIPLINE_OR_SPECIAL_TREATMENT", 3000, []),
    ({"suspended": True}, "SUSPENDED_OR_DELISTED", 3000, []),
    ({"volume": 0}, "SUSPENDED_OR_DELISTED", 3000, []),
    ({"listing_date": "2026-11-21"}, "NEW_LISTING", 3000, []),
    ({"as_of": "2026-12-07T16:00:00+08:00"}, "INSUFFICIENT_QUOTE_EVIDENCE", 3000, []),
    ({"as_of": "2026-12-08T16:00:00+08:00"}, "INSUFFICIENT_QUOTE_EVIDENCE", 3000, []),
    ({"as_of": "2026-12-08T14:55:00"}, "INSUFFICIENT_QUOTE_EVIDENCE", 3000, []),
    ({"amount": "199999999.99"}, "LOW_TURNOVER", 3000, []),
    ({"amount": "NaN"}, "INSUFFICIENT_QUOTE_EVIDENCE", 3000, []),
    ({"high": "10.12", "low": "10.12"}, "FLAT_OR_INVALID_RANGE", 3000, []),
    ({}, "CANNOT_AFFORD_LOT", 1000, []),
    ({}, "DISCIPLINE_OR_SPECIAL_TREATMENT", 3000, ["以后避开 002023.SZ"]),
    ({"code": "SH600519"}, "OUTSIDE_SCOPE", 3000, []),
])
def test_screen_deterministic_exclusions(patch, key, cash, disciplines):
    assert hard_screen([quote(**patch)], permitted={SYMBOL}, cash=cash, now=NOW, disciplines=disciplines) == ([], {key: 1})


@pytest.mark.parametrize("rsp,expected", [
    ({"picks": [{"symbol": SYMBOL}]}, [SYMBOL]),
    ({"picks": [{"symbol": SYMBOL}, {"symbol": SYMBOL}]}, [SYMBOL]),
    ({"picks": [{"symbol": "009999.SZ"}, {"symbol": SYMBOL}]}, [SYMBOL]),
    ({"picks": [{"symbol": "009999.SZ"}]}, []),
    ({"picks": [{"symbol": "009999.SZ"}], "reserve_symbols": ["SZ002023"]}, [SYMBOL]),
    ({"picks": [], "reserve_symbols": [SYMBOL]}, []),
    (None, []),
    ({"picks": "malformed"}, []),
])
def test_selection_uses_one_model_and_never_leaks_unverified_codes(rsp, expected):
    calls, checkpoints = [], []
    def model(data, limit):
        calls.append((data, limit))
        assert len(data.encode()) <= 3600
        return rsp
    result = run_short_term_research(goal=GOAL, quotes=[quote()], permitted={SYMBOL}, cash=3000,
                                     now=NOW, get_evidence=lambda _: evidence(), invoke=model, checkpoint=checkpoints.append)
    assert len(calls) == 1
    assert result["verified_symbols"] == expected and result["execution_authority"] is False
    assert checkpoints[0]["candidate_symbols"] == [SYMBOL]
    assert "009999.SZ" not in result["reply"]
    assert "未获全市场覆盖证明" in result["reply"]


@pytest.mark.parametrize("utterance,expected", [
    (GOAL, 3), ("请选两只短线股票", 2), ("找99只短线股票", 5),
    ("查询5只历史持仓", None), ("帮我找5只股票", None), ("请建立新闻任务", None),
])
def test_scoped_intent(utterance, expected):
    assert screening_size(utterance) == expected


@pytest.mark.parametrize("count,listing,eligible", [(3, "2025-01-01", False), (10, None, False), (65, None, True)])
def test_history_and_listing_are_required_before_model(count, listing, eligible):
    calls = []
    report = run_short_term_research(goal=GOAL, quotes=[quote(listing_date=listing)], permitted={SYMBOL}, cash=3000,
                                    now=NOW, get_evidence=lambda _: evidence(count),
                                    invoke=lambda *_: calls.append(1) or {"picks": [{"symbol": SYMBOL}]})
    assert bool(calls) == eligible == bool(report["verified_symbols"])


def test_configured_scheduler_calls_one_model_and_persists_structured_only(tmp_path):
    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.sandbox_agent_runtime import run_configured_sandbox_agent_turn
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
    from aq_next.sandbox_scheduled_tasks import manage_scheduled_tasks

    now = datetime.now(timezone.utc)
    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    team.add_watchlist_items([{"symbol": SYMBOL}])
    granted = []

    class Provider:
        def query_quotes(self, symbols):
            assert symbols == [SYMBOL]
            return {"items": [quote(as_of=now.isoformat())]}

        def query_kline(self, symbol, last_n):
            assert (symbol, last_n) == (SYMBOL, 60)
            return {"bars": evidence(now=now)["bars"]}

        def search_news(self, query, top_k):
            return evidence(now=now)["news"]

    def llm(*args):
        granted.append(args)
        return json.dumps({"picks": [{"symbol": SYMBOL}, {"symbol": "601899.SH"}]})

    task = manage_scheduled_tasks(team, {"action": "create", "goal": GOAL, "schedule_kind": "daily",
                                        "run_time": "15:00"})["task"]

    def run(task):
        return run_configured_sandbox_agent_turn(
            task["goal"], sandbox_store=store, team_store=team, read_only=True, task_mode="scheduled",
            runtime={"profile_root": tmp_path, "llm_invoker": llm, "pingan_client": Provider(),
                     "code_first_screening": True}, payload={"channel": "weixin"},
        )

    result = manage_scheduled_tasks(team, {"action": "run_now", "task_id": task["task_id"]}, run_agent=run)
    assert len(granted) == 1 and "601899.SH" not in result["summary"]
    assert result["run"]["screening_checkpoint"]["candidate_symbols"] == [SYMBOL]
    assert result["run"]["verified_symbols"] == [SYMBOL]
    assert store.status()["orders"] == []
