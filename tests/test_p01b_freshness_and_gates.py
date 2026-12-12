"""Controlled P0-1B projections and independent research/order gates."""
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

from aq_next.data.freshness import assess_market_freshness, summarize_freshness_records
from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.local_sandbox_paper import LocalSandboxStore
from aq_next.market_terminal import MarketTerminal
from aq_next.persistence.ledger import ClockReading
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
from aq_next.sandbox_scheduled_tasks import (
    execute_task_tier, manage_scheduled_tasks, run_due_scheduled_tasks, sweep_due_cooldowns,
)
from test_c2_valuation import _at, _valuation_market
from test_paper_observation_time import order


NOW = datetime.fromisoformat("2026-12-04T09:50:00+08:00")


def evidence(status="FRESH", **fields):
    return {"source": "CONTROLLED", "observed_at": NOW.isoformat(),
            "freshness_status": status, **fields}


def current_quote(symbol):
    return {"symbol": symbol, "last_price": "10.00", **evidence()}


def test_shared_freshness_boundaries_and_aggregation():
    fresh = assess_market_freshness(source=" feed ", observed_at=NOW.isoformat(), now=NOW, max_age_seconds=60)
    assert fresh == {"source": "feed", "observed_at": NOW.isoformat(),
                     "freshness_status": "FRESH", "age_seconds": 0.0}
    assert assess_market_freshness(source="feed", observed_at=NOW, now=NOW + timedelta(seconds=60),
                                   max_age_seconds=60)["freshness_status"] == "FRESH"
    stale = assess_market_freshness(source="feed", observed_at=NOW, now=NOW + timedelta(seconds=61),
                                    max_age_seconds=60)
    assert stale["freshness_status"] == "STALE"
    assert assess_market_freshness(source="feed", observed_at=NOW, now=NOW,
                                   trading_day_gap=2, max_trading_gap=1)["freshness_status"] == "STALE"
    for source, observed in ((None, NOW), (" ", NOW), ("feed", None), ("feed", "invalid")):
        assert assess_market_freshness(source=source, observed_at=observed, now=NOW)["freshness_status"] == "UNKNOWN"
    assert summarize_freshness_records([fresh, fresh]) == "FRESH"
    assert summarize_freshness_records([fresh, stale]) == "STALE"
    for rows in ([], [None], [fresh, {}], [stale, evidence("UNKNOWN")]):
        assert summarize_freshness_records(rows) == "UNKNOWN"


@pytest.mark.parametrize("source,expected", [("CONTROLLED", "STALE"), ("", "UNKNOWN")])
def test_terminal_projection_keeps_legacy_stale_label(source, expected):
    row = {"instrument_id": "CN.SH.600000", "event_time": (NOW - timedelta(minutes=10)).isoformat(),
           "open": "10", "high": "10", "low": "10", "close": "10", "volume": 100}
    provider = SimpleNamespace(provider_id=source, fetch_intraday=lambda *args, **kwargs: (row,))
    result = MarketTerminal(provider, wall_clock=lambda: NOW).read("600000.SH", interval="1m", limit=20)
    assert result["freshness"]["freshness_status"] == expected
    assert result["freshness"]["age_seconds"] == 600
    assert result["quote"]["observation_status"] == "STALE"
    assert result["data"]["execution_evidence"] is False


@pytest.mark.parametrize("status", ["FRESH", "STALE", "UNKNOWN", "legacy", "price_evidence"])
def test_runs_persist_evidence_and_auto_gate_leaves_research_complete(tmp_path, status):
    sandbox = LocalSandboxStore(tmp_path)
    sandbox.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, sandbox.account_id)
    manage_scheduled_tasks(team, {
        "action": "create", "goal": "行情研究", "schedule_kind": "daily", "run_time": "09:50",
        "execution_tier": "notify_then_auto_immediate", "max_amount_per_stock": 5000,
    }, now=NOW - timedelta(minutes=10))
    answer = {"reply": "研究完成", "verified_symbols": ["600000.SH"], "verified_prices": {"600000.SH": "10"},
              "screening_candidates": [{"symbol": "600000.SH", "action": "BUY"}]}
    if status == "price_evidence":
        answer["verified_prices"]["600000.SH"] = {"price": "10", **evidence("STALE")}
    elif status != "legacy":
        answer["market_freshness"] = evidence(status)
    run, = run_due_scheduled_tasks(team, run_agent=lambda _: answer, sandbox_store=sandbox,
                                   quote_fetcher=current_quote, now=NOW)
    expected = "UNKNOWN" if status == "legacy" else "STALE" if status == "price_evidence" else status
    assert run["status"] == "COMPLETED"
    assert run["market_freshness"]["freshness_status"] == expected
    assert run["verified_prices"] == {"600000.SH": "10.00"}
    stored = SandboxMultiAgentStore(tmp_path, sandbox.account_id).status()["scheduled_task_runs"][-1]
    assert stored["market_freshness"] == run["market_freshness"]
    blocked = status in {"STALE", "UNKNOWN", "price_evidence"}
    assert run["tier_outcome"]["status"] == ("DEGRADED" if blocked else "AUTO_SUBMITTED")
    assert len(sandbox.status()["orders"]) == (0 if blocked else 1)


@pytest.mark.parametrize("status", ["STALE", "UNKNOWN", None, "UNVERIFIED"])
def test_explicit_bad_evidence_blocks_auto_but_not_read_only_notification(tmp_path, status):
    sandbox = LocalSandboxStore(tmp_path)
    sandbox.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, sandbox.account_id)
    task = {"task_id": "CONTROLLED", "execution_tier": "notify_then_auto_cooldown",
            "max_amount_per_stock": 5000, "market_freshness": evidence(status),
            "run_decision": {"symbol": "600000.SH", "action": "BUY", "suggested_price": "10"}}
    blocked = execute_task_tier(team, task, run_summary="只读研究", sandbox_store=sandbox, now=NOW)
    assert blocked["status"] == "DEGRADED" and blocked["read_only"]
    assert "行情新鲜度" in blocked["degraded_reason"]
    notified = execute_task_tier(team, {**task, "execution_tier": "research_only"},
                                 run_summary="只读研究", sandbox_store=sandbox, now=NOW)
    assert notified["status"] == "NOTIFIED" and notified["read_only"]
    assert notified["market_freshness"]["freshness_status"] in {"STALE", "UNKNOWN"}
    assert sandbox.status()["orders"] == [] and team.status()["scheduled_cooldowns"] == []


def test_quote_gate_is_rechecked_after_cooldown_and_preserves_callback_error(tmp_path):
    sandbox = LocalSandboxStore(tmp_path)
    sandbox.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, sandbox.account_id)
    task = {"task_id": "CONTROLLED", "execution_tier": "notify_then_auto_cooldown",
            "max_amount_per_stock": 5000, "cooldown_seconds": 120,
            "run_decision": {"symbol": "600000.SH", "action": "BUY", "suggested_price": "10"}}
    quote = {"last_price": "10", "freshness": evidence("STALE")}
    missing = execute_task_tier(team, task, run_summary="研究", sandbox_store=sandbox, now=NOW)
    assert missing["status"] == "DEGRADED" and not team.status()["scheduled_cooldowns"]
    out = execute_task_tier(team, task, run_summary="研究", sandbox_store=sandbox,
                            quote_fetcher=lambda _: quote, now=NOW)
    assert out["status"] == "DEGRADED"
    for fetcher in (lambda _: quote, lambda _: (_ for _ in ()).throw(OSError("controlled quote error"))):
        assert execute_task_tier(team, task, run_summary="研究", sandbox_store=sandbox,
                                 quote_fetcher=current_quote, now=NOW)["status"] == "COOLDOWN_PENDING"
        settled, = sweep_due_cooldowns(team, sandbox, now=NOW + timedelta(minutes=3), quote_fetcher=fetcher)
        assert settled["status"] == "DEGRADED"
    assert "controlled quote error" in settled["detail"]
    immediate = execute_task_tier(
        team, {**task, "execution_tier": "notify_then_auto_immediate"}, run_summary="研究",
        sandbox_store=sandbox, quote_fetcher=lambda _: (_ for _ in ()).throw(OSError("quote down")), now=NOW)
    assert immediate["status"] == "DEGRADED" and sandbox.status()["orders"] == []
    assert sandbox.status()["orders"] == []


def test_paper_projection_retains_exact_expiry_and_unregistered_source_refusal():
    runtime = SimpleNamespace(
        _strategy_version=None,
        _ledger=SimpleNamespace(snapshot=lambda: {"account_id": "controlled-account", "version": 7}),
    )
    market, _ = _valuation_market(("600000.SH",), runtime=runtime)
    result = market.valuation_marks(("CN.SH.600000",), "2026-09-25")
    assert result["marks"][0]["freshness"] == {
        "source": "CONTROLLED_SINA", "observed_at": _at("10:00:00").isoformat(),
        "freshness_status": "FRESH", "age_seconds": 10.0,
    }
    expired, _ = _valuation_market(("600000.SH",), after=ClockReading(_at("10:04:59"), _at("10:05:00"), "TEST_CLOCK"), runtime=runtime)
    with pytest.raises(PaperMarketDataError, match="PAPER_VALUATION_MARK_STALE"):
        expired.valuation_marks(("CN.SH.600000",), "2026-09-25")
    assert market.minute_bar_source_contract() is None
    orig_fetch = market.provider.fetch_intraday
    market.provider.fetch_intraday = lambda requested, *, minutes=1, deadline=None: orig_fetch(
        requested, minutes=minutes, deadline=deadline
    )
    with pytest.raises(PaperMarketDataError, match="PAPER_REFERENCE_CONTRACT_UNAVAILABLE"):
        market.resolve_order(order(new=True))
