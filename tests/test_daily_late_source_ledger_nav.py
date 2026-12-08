"""CONTROLLED cold source -> original late Ledger confirm -> original NAV store."""
import pytest

from aq_next.data.paper_daily_order_facts import resolve_daily_order_facts
from aq_next.data.paper_daily_risk_observation import build_daily_risk_observation_marks
from aq_next.data.paper_daily_valuation import build_daily_close_marks
from aq_next.execution.daily_nav_snapshot import DailyNavSnapshotStore
from aq_next.execution.paper_risk_gate import RiskOrderContext
from aq_next.execution.daily_risk_reference import daily_reference_from_facts
from aq_next.persistence.ledger import PaperLedgerStore
from test_paper_daily_order_facts import DAY, DAYS, INSTRUMENT_ID, ControlledClock, daily_facts


def test_original_late_confirmation_and_daily_close_share_the_actual_cold_source(daily_facts, tmp_path):
    clock = ControlledClock()
    clock.value = "2026-09-22T08:00:00+08:00"
    policy = daily_facts["policy"]
    lease = daily_facts["snapshot_lease"]
    ledger = PaperLedgerStore(
        tmp_path / "daily.sqlite", policies={policy.policy_id: policy},
        calendars={"controlled-calendar": DAYS}, clock=clock, profile_lease=lease,
    )
    order_id = daily_facts["order_id"]
    evidence = resolve_daily_order_facts(
        ledger_snapshot=ledger.snapshot(), order_id=order_id,
        source_snapshot=daily_facts["snapshot"], reading=clock(),
    )
    assert evidence["kind"] == "EVENT"
    receipt = ledger.confirm("controlled-late-cold-confirm", ledger.snapshot()["version"], order_id, evidence)
    assert receipt["state"] == "FILLED"
    state = ledger.snapshot()
    assert state["lots"][0]["quantity"] == 100
    assert state["orders"][order_id]["fill_progress"]["fills"][0]["confirmed_at"] == clock.value
    valuation = build_daily_close_marks(
        daily_facts["snapshot"], account_id=state["account_id"], ledger_version=state["version"],
        instrument_ids=(INSTRUMENT_ID,), trading_day=DAY, reading=clock(),
    )
    context = RiskOrderContext.capture_daily_close(
        state, clock(), policy_version=1, valuation=valuation, trading_day=DAY,
    )
    snapshots = DailyNavSnapshotStore(tmp_path / "daily-nav.sqlite", profile_lease=lease)
    row = snapshots.store_risk_snapshot(context)
    cold = DailyNavSnapshotStore(snapshots.path, profile_lease=lease)
    facts = cold.qualified_facts(cold.read(DAY), state["account_id"])
    assert facts is not None
    assert row["trading_day"] == "2026-09-21"
    assert facts["daily_close"]["latest_confirmation_at"] == clock.value
    assert facts["daily_close"]["recorded_at"] == clock.value
    assert facts["daily_close"]["source_received_at"][INSTRUMENT_ID] == "2026-09-21T16:00:00+08:00"
    assert valuation["marks"][0]["event_time"] == "2026-09-21T15:00:00+08:00"
    assert ledger.snapshot() == state

    observed_marks = build_daily_risk_observation_marks(
        daily_facts["snapshot"], account_id=state["account_id"], ledger_version=state["version"],
        instrument_ids=(INSTRUMENT_ID,), calendar_id="controlled-calendar", trading_days=DAYS,
        policy=policy, reading=clock(),
    )
    observation = RiskOrderContext.capture_daily_observation(
        state, clock(), policy_version=1, valuation=observed_marks,
    )
    reference = daily_reference_from_facts(observation.facts())
    assert observation.facts()["nav"] == context.facts()["nav"]
    assert observation.facts()["trading_day"] == "2026-09-22"
    assert reference["market_input_day"] == DAY
    assert reference["reference_valid_until"] == "2026-09-22T15:35:00+08:00"
    original_snapshot_time = observation.facts()["snapshot_at"]
    clock.value = "2026-09-22T08:00:01+08:00"
    committed = observation.at_clock(clock())
    assert committed.facts()["snapshot_at"] == original_snapshot_time
    assert committed.facts()["valuation"] == observed_marks
    assert daily_reference_from_facts(committed.facts())["reference_digest"] == reference["reference_digest"]
    clock.value = "2026-09-22T15:35:00+08:00"
    with pytest.raises(ValueError, match="DAILY_RISK_OBSERVATION_INVALID"):
        observation.at_clock(clock())
    assert ledger.snapshot() == state
