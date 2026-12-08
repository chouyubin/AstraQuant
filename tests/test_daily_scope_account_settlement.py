"""CONTROLLED actual App settlement on a published future account calendar.

An empty account needs no market/model request.  This exercises the original
Bootstrap, Ledger, Scheduler, risk stores and NAV writer with an explicit test
clock; it is not Source qualification, a holding valuation or final UAT.
"""

from aq_next.daily_scope_account import resolve_daily_scope_account_nav_candidate_days
from aq_next.persistence.ledger import canonical
from test_daily_preset_owner import daily_preset_host
from test_daily_scope_order import scope_order_env, _accept, _publish_calendar_scope
from test_daily_scope_preparation import _calendar_proposal
from test_daily_scope_source_view import _future_task
from test_daily_source_consumer_binding import ControlledClock


def test_original_cash_account_records_close_after_initial_calendar_tail(daily_preset_host):
    host = daily_preset_host
    app = host.application
    ledger = app._runtime._ledger
    draft, _task = _future_task(host)
    root = app.spec
    day = "2026-11-06"
    assert day not in root.calendar_days
    assert day in draft.schedule.trading_days
    clock = ControlledClock()
    clock.value = day + "T16:30:00+08:00"
    ledger.clock = clock  # Explicit CONTROLLED clock, no system clock change.
    before = canonical(ledger.snapshot())
    head = app._scheduler._read_verified()["head"]
    hub = app._ensure_risk_hub()
    assert hub is not None and ledger.snapshot()["lots"] == []
    assert hub["snapshots"].read(day) is None

    app._risk_settlement_tick(allow_external=True)

    row = hub["snapshots"].read(day)
    assert row is not None, app._risk_snapshot_error
    facts = hub["snapshots"].qualified_facts(row, root.account_id)
    assert facts is not None
    assert row["trading_day"] == day and row["nav"] == "100000.00"
    assert facts["daily_close"]["recorded_at"] == clock.value
    assert app._risk_snapshot_day == day and app._risk_snapshot_error is None
    assert app.spec is root and app._runtime._daily_research_spec is root
    assert canonical(ledger.snapshot()) == before
    assert app._scheduler._read_verified()["head"] == head
    assert host.resources.snapshot_resolver.__self__._qualification_source_rights_issued == {}
    assert host.owner._published is None


def test_original_frozen_order_close_survives_current_calendar_tail(scope_order_env):
    # This uses the supported bare original Ledger fixture for a data selector,
    # without claiming App risk admission or reopening it as a running account.
    env = scope_order_env
    target = "2026-11-04"
    order_id = _accept(
        env, key="controlled-nav-old-order", policy=env.spec.policy,
        calendar_id=env.spec.calendar_id, trading_days=env.spec.calendar_days,
        decision="2026-11-03T16:00:00+08:00", target=target,
    )
    _publish_calendar_scope(
        env, calendar=_calendar_proposal(current_id=env.spec.calendar_id),
        command_key="controlled-nav-calendar",
    )
    env.clock.value = "2026-11-07T16:00:00+08:00"
    before = canonical(env.ledger.snapshot())
    head = env.scheduler._read_verified()["head"]
    days = resolve_daily_scope_account_nav_candidate_days(
        ledger=env.ledger, scheduler=env.scheduler, snapshot_store=env.store,
        root_spec=env.spec, reading=env.clock(),
    )
    assert days == (target,)
    assert env.ledger.snapshot()["orders"][order_id]["terms"]["calendar_id"] == env.spec.calendar_id
    assert canonical(env.ledger.snapshot()) == before
    assert env.scheduler._read_verified()["head"] == head
