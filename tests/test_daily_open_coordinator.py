"""CONTROLLED original coordinator plans/Jobs, distinct from product UAT."""
import os
from dataclasses import replace
from datetime import datetime
from types import SimpleNamespace
import hashlib

import pytest

from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.daily_decision_valuation import (
    DAILY_DECISION_VALUATION_CONTRACT, DAILY_DECISION_VALUATION_PURPOSE,
)
from aq_next.execution.daily_open_simulation import DailyOpenBar
from aq_next.persistence.ledger import DAILY_NEXT_OPEN_TIMING, LedgerError, canonical
from aq_next.research.decision_pipeline import ResearchIntent
from aq_next.runtime import ApplicationRuntime
from test_daily_open_ledger import DAYS, daily, accept, event, terms


def coordinator(daily, **kwargs):
    store, policy, clock = daily
    return PaperCoordinator(
        store, store.path.parent / "daily-jobs.sqlite", profile_lease=store.profile_lease,
        price_resolver=lambda *args: "10.00", **kwargs,
    )


def intent(*, version=1):
    return ResearchIntent(
        "controlled-daily-task", "controlled-snapshot", "controlled-strategy", "CN.SH.600000",
        "BUY", "controlled rationale", ("controlled-evidence",), (), (),
        "2026-11-03T16:10:00+08:00", "a" * 64, "MODEL", "OBSERVED_FREE",
        decision_schema_version=version, target_weight_bps=1000 if version == 2 else None,
    )


def marks_for(daily, symbols, target_date, **binding):
    store, policy, clock = daily
    bar = DailyOpenBar(
        instrument_id="CN.SH.600000", trading_day=DAYS[0],
        open="10.00", high="11.00", low="9.00", close="10.00", volume=10000,
        amount_cny="100000.00", provider_contract_id="controlled-source-a/1",
        source_row_digest="b" * 64, response_digest="c" * 64,
        received_at=datetime.fromisoformat("2026-11-03T15:36:00+08:00"), daily_bar_complete=True,
    )
    body = {
        "schema": "AQN-PAPER-VALUATION-MARKS/1", "account_id": binding["account_id"],
        "ledger_version": binding["ledger_version"], "target_date": target_date,
        "instrument_ids": list(symbols), "provider_id": "controlled-source-a",
        "clock_origin": clock().origin, "clock_lower": clock.value, "clock_upper": clock.value,
        "daily_decision_contract_id": DAILY_DECISION_VALUATION_CONTRACT,
        "valuation_purpose": DAILY_DECISION_VALUATION_PURPOSE, "market_input_day": DAYS[0],
        "knowledge_cutoff": binding["knowledge_cutoff"], "decision_at": binding["decision_at"],
        "valid_until": "2026-11-04T09:30:00+08:00",
        "marks": [{
            "instrument_id": bar.instrument_id, "price": bar.close, "price_basis": "RAW",
            "event_time": "2026-11-03T15:00:00+08:00", "provider_id": "controlled-source-a",
            "raw_row_digest": bar.source_row_digest, "bar_interval": "1d",
            "daily_bar_complete": True, "received_at": bar.received_at.isoformat(),
            "provider_contract_id": bar.provider_contract_id, "response_body_sha256": bar.response_digest,
            "daily_bar": bar.as_dict(),
        }],
    }
    return {**body, "digest": hashlib.sha256(canonical(body).encode()).hexdigest()}


def test_auto_plan_keeps_intent_ttl_separate_from_next_day_order_open(daily):
    store, policy, clock = daily
    plan = coordinator(daily, valuation_resolver=lambda *args, **kwargs: marks_for(daily, *args, **kwargs))._plan(
        intent(), DAYS[1], policy.policy_id, "controlled-calendar",
        decision_at=clock.value, knowledge_cutoff=clock.value,
    )
    assert plan["terms"]["timing_policy_id"] == DAILY_NEXT_OPEN_TIMING
    assert plan["terms"]["expires_at"] == "2026-11-04T09:30:00+08:00"
    assert plan["terms"]["market_session_start"] == "2026-11-03T15:35:00+08:00"
    assert plan["terms"]["settle_by"] is None


def test_weighted_plan_uses_previous_complete_close_and_preserves_original_cash_sizing(daily):
    store, policy, clock = daily
    owner = coordinator(daily, valuation_resolver=lambda *args, **kwargs: marks_for(daily, *args, **kwargs))
    plan = owner._plan(
        intent(version=2), DAYS[1], policy.policy_id, "controlled-calendar",
        decision_at=clock.value, knowledge_cutoff=clock.value,
    )
    assert plan["sizing"]["net_equity"] == "100000.00"
    assert plan["sizing"]["planned_quantity"] > 0
    assert plan["valid_until"] == intent(version=2).expires_at
    assert plan["terms"]["expires_at"] == "2026-11-04T09:30:00+08:00"
    assert plan["valuation"]["market_input_day"] == DAYS[0]
    assert plan["terms"]["reference_interval_seconds"] is None


def test_manual_explicit_future_order_cold_job_and_stop_before_open_use_original_owners(daily):
    store, policy, clock = daily
    owner = coordinator(daily)
    receipt = owner.submit_manual_order(
        command_key="daily-manual", instrument_id="CN.SH.600000", side="BUY", quantity=100,
        limit_price="10.00", target_date=DAYS[1], policy_id=policy.policy_id,
        calendar_id="controlled-calendar",
    )
    assert receipt["state"] == "ACCEPTED"
    plans = owner.manual_order_plans(command_key="daily-manual")
    assert len(plans) == 1
    result = owner.stop("stop-before-open")
    assert result["cancellations"][0]["state"] == "CANCELLED"
    assert store.snapshot()["orders"][receipt["order_id"]]["reserved_cash"] == "0.00"


@pytest.mark.skipif(os.name != "nt", reason="Uses the original Windows trusted clock owner")
def test_stale_trusted_clock_blocks_daily_order_and_confirmation(daily, monkeypatch):
    from aq_next.paper_runtime_resources import PaperRuntimeResourceError, WindowsNtpClock
    from test_personal_research_task_permit import _install_original_clock_sampling

    store, policy, _ = daily
    samples = _install_original_clock_sampling(monkeypatch, initial_at="2026-11-03T16:01:00+08:00")
    clock = WindowsNtpClock()
    monkeypatch.setattr(store, "clock", clock)
    owner = coordinator(daily)
    order_request = {
        "instrument_id": "CN.SH.600000", "side": "BUY", "quantity": 100,
        "limit_price": "10.00", "target_date": DAYS[1], "policy_id": policy.policy_id,
        "calendar_id": "controlled-calendar",
    }
    order_terms = terms(policy)
    order_id = accept(store, policy, "accept-before-expiry", order_terms)
    before = store.snapshot()

    def expire_sample(patch):
        now = clock._monotonic()
        patch.setattr(clock, "_sampled_at_monotonic", now - clock._MAX_SAMPLE_AGE_SECONDS - 1)
        patch.setattr(clock, "_retry_after", float("inf"))
        assert clock.status()["code"] == "PAPER_TRUSTED_CLOCK_STALE"

    with monkeypatch.context() as patch:
        expire_sample(patch)
        with pytest.raises(PaperRuntimeResourceError) as rejected_order:
            owner.submit_manual_order(command_key="reject-stale-order", **order_request)
    assert rejected_order.value.code == "PAPER_TRUSTED_CLOCK_STALE"
    assert store.snapshot() == before

    samples.advance_to(clock, "2026-11-04T15:37:00+08:00")
    controlled_raw_open = event(policy, order_terms, opening="9.99")
    with monkeypatch.context() as patch:
        expire_sample(patch)
        with pytest.raises(PaperRuntimeResourceError) as rejected_fill:
            owner.confirm("reject-stale-confirmation", order_id, controlled_raw_open)
    assert rejected_fill.value.code == "PAPER_TRUSTED_CLOCK_STALE"
    assert store.snapshot() == before
    print("CONTROLLED_DAILY_STALE_CLOCK", rejected_order.value.code, rejected_fill.value.code,
          "UNCHANGED_BOOK", flush=True)


def test_runtime_uses_calendar_target_and_stop_after_open_retains_commitment(daily):
    store, policy, clock = daily
    runtime = SimpleNamespace(_ledger=store)
    assert ApplicationRuntime._manual_order_target_date(
        runtime, policy.policy_id, "controlled-calendar",
    ) == DAYS[1]
    order_id = accept(store, policy, "buy", terms(policy))
    clock.value = "2026-11-04T09:30:00+08:00"
    outcome = coordinator(daily).stop("stop-after-open")
    assert outcome["cancellations"] == [{"order_id": order_id, "state": "RETAINED", "reason": "FREEZE_REACHED"}]
    assert store.snapshot()["orders"][order_id]["reserved_cash"] != "0.00"


def test_nonweighted_daily_plan_uses_original_cutoff_marks_instead_of_quote_callback(daily):
    store, policy, clock = daily
    seen = []

    def resolve(symbols, target, **binding):
        seen.append(binding)
        return marks_for(daily, symbols, target, **binding)

    owner = coordinator(daily, valuation_resolver=resolve)
    owner._price_resolver = lambda *args: (_ for _ in ()).throw(AssertionError("minute quote used"))
    before = store.snapshot()
    plan = owner._plan(
        intent(), DAYS[1], policy.policy_id, "controlled-calendar",
        decision_at=clock.value, knowledge_cutoff=clock.value,
    )
    assert plan["terms"]["limit_price"] == "10.05"
    assert seen[0]["knowledge_cutoff"] == clock.value
    assert seen[0]["ledger_version"] == before["version"]
    assert store.snapshot() == before


def test_nonweighted_daily_plan_without_d013_marks_refuses_legacy_quote_fallback(daily):
    store, policy, clock = daily
    owner = coordinator(daily)
    with pytest.raises(LedgerError, match="PAPER_QUOTE_NOT_READY"):
        owner._plan(
            intent(), DAYS[1], policy.policy_id, "controlled-calendar",
            decision_at=clock.value, knowledge_cutoff=clock.value,
        )
