"""CONTROLLED D013/D014 risk clocks and immutable daily reference evidence."""
from copy import deepcopy
from datetime import datetime
from types import SimpleNamespace
import hashlib

import pytest

from aq_next.execution.paper_risk_gate import PaperRiskGate, RiskOrderContext
from aq_next.data.trading_calendar import TradingCalendar, GRADE_USER_DECLARED
from aq_next.execution.daily_nav_snapshot import DailyNavSnapshotStore
from aq_next.execution.risk_lock_store import RiskLockStore
from aq_next.execution.risk_policy_store import RiskPolicyStore
from aq_next.paper_application import _PolicyBoundGate
from aq_next.persistence.ledger import ClockReading, LedgerError, canonical
from test_daily_open_ledger import DAYS, daily, accept, terms
from test_daily_open_coordinator import marks_for, coordinator, intent


def capture(daily):
    store, policy, clock = daily
    snapshot = store.snapshot()
    order_terms = terms(policy)
    valuation = marks_for(
        daily, ("CN.SH.600000",), DAYS[1], account_id=snapshot["account_id"],
        ledger_version=snapshot["version"], knowledge_cutoff=clock.value, decision_at=clock.value,
    )
    inputs = RiskOrderContext.capture(
        snapshot, clock(), request={"terms": order_terms.persisted(),
                                   "expected_version": snapshot["version"], "round_key": "controlled-round"},
        policy_version=1, valuation=valuation, conclusion_at=clock.value,
    )
    return inputs, valuation


def evaluate(inputs, rules):
    template = PaperRiskGate(calendar=SimpleNamespace(is_trading_day=lambda day: day.isoformat() in DAYS))
    return template.evaluate(
        {"source": "MANUAL", "side": "BUY", "instrument_id": "CN.SH.600000", "quantity": 100,
         "limit_price": "10.00", "round_key": "controlled-round"},
        {"mode": "NORMAL", "rules": rules, "risk_inputs": inputs},
    )


def test_daily_reference_values_use_real_decision_clock_and_window_uses_target_open(daily):
    inputs, _ = capture(daily)
    facts = inputs.facts()
    assert facts["clock_lower"] == "2026-11-03T16:00:00+08:00"
    assert facts["daily_decision"]["execution_at"] == "2026-11-04T09:30:00+08:00"
    assert facts["daily_decision"]["market_input_day"] == DAYS[0]
    assert facts["nav"]["nav"] == "100000.00"
    assert evaluate(inputs, {
        "trading_window": {"start": "09:30", "end": "15:00"},
        "max_quote_age_s": 300, "max_snapshot_age_s": 30, "max_conclusion_age_s": 30,
    }) == {"allowed": True}
    assert evaluate(inputs, {"trading_window": {"start": "10:00", "end": "15:00"}})["code"] == "TRADING_WINDOW_CLOSED"


def test_cooldown_remains_on_actual_decision_clock(daily):
    store, policy, clock = daily
    accept(store, policy, "previous-order", terms(policy))
    inputs, _ = capture(daily)
    assert evaluate(inputs, {"order_cooldown_seconds": 60})["code"] == "ORDER_COOLDOWN_ACTIVE"
    clock.value = "2026-11-03T16:01:01+08:00"
    assert evaluate(inputs.at_clock(clock()), {"order_cooldown_seconds": 60}) == {"allowed": True}


def test_snapshot_and_conclusion_expire_without_renewing_daily_source_observation(daily):
    inputs, _ = capture(daily)
    clock = daily[2]
    clock.value = "2026-11-03T16:01:00+08:00"
    advanced = inputs.at_clock(clock())
    result = evaluate(advanced, {"max_snapshot_age_s": 30, "max_conclusion_age_s": 30, "max_quote_age_s": 300})
    codes = {row["code"] for row in result["reasons"]}
    assert {"STALE_SNAPSHOT", "STALE_CONCLUSION"} <= codes
    assert "STALE_QUOTE" not in codes
    assert advanced.facts()["valuation"] == inputs.facts()["valuation"]


@pytest.mark.parametrize("change", ["future_receipt", "wrong_close", "wrong_input_day"])
def test_resigned_but_changed_reference_still_cannot_qualify(daily, change):
    store, policy, clock = daily
    inputs, valuation = capture(daily)
    bad = deepcopy(valuation)
    if change == "future_receipt":
        bad["marks"][0]["received_at"] = "2026-11-03T16:01:00+08:00"
        bad["marks"][0]["daily_bar"]["received_at"] = bad["marks"][0]["received_at"]
    elif change == "wrong_close":
        bad["marks"][0]["price"] = "9.00"
    else:
        bad["market_input_day"] = "2026-11-02"
    bad["digest"] = hashlib.sha256(canonical({k: v for k, v in bad.items() if k != "digest"}).encode()).hexdigest()
    with pytest.raises(ValueError, match="DAILY_DECISION_VALUATION_INVALID"):
        RiskOrderContext.capture(
            store.snapshot(), clock(), request={"terms": terms(policy).persisted(),
                                              "expected_version": store.snapshot()["version"], "round_key": "controlled-round"},
            policy_version=1, valuation=bad,
        )


def test_reference_cannot_be_reused_after_target_open(daily):
    inputs, _ = capture(daily)
    opening = datetime.fromisoformat("2026-11-04T09:30:00+08:00")
    with pytest.raises(ValueError, match="DAILY_DECISION_VALUATION_INVALID"):
        inputs.at_clock(ClockReading(opening, opening, daily[2]().origin))


def test_original_policy_bound_threshold_still_locks_daily_auto_order(daily):
    store, policy, clock = daily
    path = store.path.parent / "daily-risk.sqlite"
    policies = RiskPolicyStore(path, profile_lease=store.profile_lease)
    locks = RiskLockStore(path, profile_lease=store.profile_lease)
    observations = DailyNavSnapshotStore(path, profile_lease=store.profile_lease)
    account_id = store.snapshot()["account_id"]
    policies.save(
        account_id, policies.read(account_id)["risk_policy_version"],
        {"rules": {"net_worth_floor": {"enabled": True, "threshold": "100000.00"}}},
        confirmation="USER_INTENT",
    )
    gate = _PolicyBoundGate(
        PaperRiskGate(
            calendar=TradingCalendar(
                market="CN", calendar_id="controlled-calendar", source="CONTROLLED",
                source_grade=GRADE_USER_DECLARED, coverage_start=DAYS[0], coverage_end=DAYS[-1],
                acquired_at="", content_version="1", days=DAYS,
            ),
            lock_checker=lambda rule: any(row["rule"] == rule for row in locks.active()),
        ),
        policies, account_id, ledger=store, round_resolver=lambda _: "controlled-round",
        snapshots=observations, locks=locks,
    )
    owner = coordinator(daily, valuation_resolver=lambda *args, **kwargs: marks_for(daily, *args, **kwargs), risk_gate=gate)
    owner.risk_gate_required = True
    store.require_risk_admission = True
    with pytest.raises(LedgerError, match="RISK_LOCK_ACTIVE"):
        owner.submit_intent(
            intent(version=2), target_date=DAYS[1], policy_id=policy.policy_id,
            calendar_id="controlled-calendar", decision_at=clock.value, knowledge_cutoff=clock.value,
        )
    assert store.snapshot()["orders"] == {}
    active = locks.active()
    assert len(active) == 1 and active[0]["rule"] == "R1"
    assert active[0]["metric_value"] == "100000.00"
