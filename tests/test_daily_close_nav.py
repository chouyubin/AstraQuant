"""CONTROLLED daily-close qualification; no live-data or Paper UAT claim."""
from copy import deepcopy
from datetime import datetime
import hashlib

import pytest

from aq_next.execution.daily_nav_snapshot import DailyNavSnapshotError, DailyNavSnapshotStore
from aq_next.execution.paper_risk_gate import (
    DAILY_CLOSE_NAV_CONTRACT_ID, DAILY_CLOSE_VALUATION_PURPOSE, RiskOrderContext,
)
from aq_next.persistence.ledger import PaperLedgerStore, canonical
from aq_next.research.account_review import AccountReviewService
from test_close_available import CALENDAR, _Clock, _policy
from test_paper_risk_chain_b import bind
from test_paper_risk_recovery_b import calendar, fill, marks


DAY = "2026-09-22"


@pytest.fixture
def daily_environment(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    clock, policy = _Clock(), _policy()
    clock.value = DAY + "T10:00:00+08:00"
    ledger = PaperLedgerStore(
        tmp_path / "paper.sqlite3", policies={policy.policy_id: policy},
        calendars={"calendar@close/1": CALENDAR}, clock=clock, profile_lease=lease,
    )
    ledger.initialize("controlled-cycle", "100000.00", origin="PAPER_DEFAULT")
    ledger.control("resume", 0, "resume")
    coordinator, _policies, _locks, snapshots = bind(
        isolated_profile_lease_factory, ledger, tmp_path, calendar=calendar(),
    )
    coordinator.risk_gate._round_resolver = lambda reading: "controlled-task:" + DAY
    fill(coordinator, ledger, clock, policy, "daily-close-buy", "BUY", DAY)
    clock.value = DAY + "T15:40:00+08:00"
    return ledger, clock, snapshots, lease


def _daily_marks(ledger, clock):
    value = marks(ledger, clock, closing=True)
    value["valuation_purpose"] = DAILY_CLOSE_VALUATION_PURPOSE
    value["daily_close_contract_id"] = DAILY_CLOSE_NAV_CONTRACT_ID
    for row in value["marks"]:
        row.update(
            bar_interval="1d", daily_bar_complete=True,
            received_at=DAY + "T15:36:00+08:00",
            provider_contract_id="controlled-daily-source/1",
        )
    return _rehash(value)


def _rehash(value):
    value.pop("digest", None)
    value["digest"] = hashlib.sha256(canonical(value).encode()).hexdigest()
    return value


def test_daily_close_after_confirmation_has_its_own_cold_verified_baseline(daily_environment):
    ledger, clock, snapshots, lease = daily_environment
    state = ledger.snapshot()
    inputs = RiskOrderContext.capture_daily_close(
        state, clock(), policy_version=1, valuation=_daily_marks(ledger, clock),
    )
    row = snapshots.store_risk_snapshot(inputs)
    cold = DailyNavSnapshotStore(snapshots.path, profile_lease=lease)
    facts = cold.qualified_facts(cold.read(DAY), "controlled-cycle")
    assert facts is not None
    assert facts["daily_close"]["contract_id"] == DAILY_CLOSE_NAV_CONTRACT_ID
    assert facts["daily_close"]["trading_day"] == DAY
    assert facts["daily_close"]["source_received_at"] == {
        inputs.facts()["valuation"]["marks"][0]["instrument_id"]: DAY + "T15:36:00+08:00",
    }
    confirmation = next(iter(state["orders"].values()))["result"]["confirmed_at"]
    assert datetime.fromisoformat(facts["daily_close"]["latest_confirmation_at"]) == datetime.fromisoformat(confirmation)
    assert facts["snapshot"]["version"] == state["version"]
    assert row["cash"] == state["cash"]
    assert row["nav"] == inputs.facts()["nav"]["nav"]
    assert ledger.snapshot() == state

    review = AccountReviewService(
        snapshots.path.parent, lease, account_id="controlled-cycle", ledger=ledger,
        daily_nav_store=cold, clock=lambda: clock().upper,
    ).generate(DAY)
    historical = review["sections"]["positions"]["historical_end_of_day"]
    assert historical["status"] == "KNOWN"
    assert historical["daily_close"] == facts["daily_close"]
    assert historical["trading_day"] == DAY

    changed = deepcopy(row)
    changed["nav"] = "999999.00"
    assert cold.qualified_facts(changed) is None
    assert cold.qualified_facts(row, "other-account") is None


@pytest.mark.parametrize("field,value", [
    ("daily_bar_complete", False),
    ("bar_interval", "1m"),
    ("event_time", DAY + "T14:59:00+08:00"),
    ("received_at", DAY + "T15:04:59+08:00"),
    ("received_at", DAY + "T15:41:00+08:00"),
])
def test_unclosed_wrong_interval_or_future_daily_marks_are_rejected(daily_environment, field, value):
    ledger, clock, _snapshots, _lease = daily_environment
    valuation = _daily_marks(ledger, clock)
    valuation["marks"][0][field] = value
    _rehash(valuation)
    with pytest.raises(ValueError, match="DAILY_CLOSE_SOURCE_INVALID"):
        RiskOrderContext.capture_daily_close(ledger.snapshot(), clock(), policy_version=1, valuation=valuation)


def test_old_minute_closing_window_stays_closed_after_1505(daily_environment):
    ledger, clock, snapshots, _lease = daily_environment
    clock.value = DAY + "T15:10:00+08:00"
    old = RiskOrderContext.capture(
        ledger.snapshot(), clock(), policy_version=1,
        valuation=marks(ledger, clock, closing=True), quote_max_age_s=600,
    )
    assert "daily_close" not in old.facts()
    with pytest.raises(DailyNavSnapshotError, match="SNAPSHOT_OBSERVATION_INVALID"):
        snapshots.store_risk_snapshot(old)
    assert snapshots.read(DAY) is None


def test_daily_close_earliest_boundary_is_1535_with_actual_source_receipt(daily_environment):
    ledger, clock, _snapshots, _lease = daily_environment
    state = ledger.snapshot()
    clock.value = DAY + "T15:34:59+08:00"
    with pytest.raises(ValueError, match="DAILY_CLOSE_NOT_READY"):
        RiskOrderContext.capture_daily_close(state, clock(), policy_version=1)
    with pytest.raises(ValueError, match="DAILY_CLOSE_SOURCE_INVALID"):
        RiskOrderContext.capture(
            state, clock(), policy_version=1, daily_close_trading_day=DAY,
        )
    clock.value = DAY + "T15:35:00+08:00"
    valuation = _daily_marks(ledger, clock)
    for mark in valuation["marks"]:
        mark["received_at"] = clock.value
    _rehash(valuation)
    context = RiskOrderContext.capture_daily_close(
        state, clock(), policy_version=1, valuation=valuation,
    )
    assert set(context.facts()["daily_close"]["source_received_at"].values()) == {clock.value}
    assert ledger.snapshot() == state


def test_unsettled_same_day_order_cannot_be_a_daily_closing_baseline(daily_environment):
    ledger, clock, _snapshots, _lease = daily_environment
    state = ledger.snapshot()
    order = next(iter(state["orders"].values()))
    order["state"] = "AWAITING_EVIDENCE"
    with pytest.raises(ValueError, match="DAILY_CLOSE_UNSETTLED_ORDERS"):
        RiskOrderContext.capture_daily_close(state, clock(), policy_version=1, valuation=_daily_marks(ledger, clock))
