"""D028 calendar data selection; real source use and SAFE15 remain separate."""
from datetime import datetime

import pytest

from aq_next.daily_scope_account import DailyScopeAccountError, resolve_daily_scope_account_context
from aq_next.daily_scope_lineage import root_daily_scope_version
from aq_next.data.paper_daily_risk_observation import PaperDailyRiskObservationError
from aq_next.persistence.ledger import ClockReading, canonical
from test_daily_preset_owner import daily_preset_host
from test_daily_scope_source_view import _future_task


def _reading(text="2026-11-05T16:00:00+08:00"):
    instant = datetime.fromisoformat(text)
    return ClockReading(instant, instant, "CONTROLLED_ACCOUNT_CALENDAR_DATA_ONLY")


def _select(host, *, reading=None, trading_day=None):
    return resolve_daily_scope_account_context(
        ledger=host.application._runtime._ledger, scheduler=host.application._scheduler,
        snapshot_store=host.resources.snapshot_store, root_spec=host.application.spec,
        reading=reading or _reading(), trading_day=trading_day,
    )


def test_account_observation_uses_published_effective_calendar_after_root_tail(daily_preset_host):
    host = daily_preset_host
    draft, _task = _future_task(host)
    app = host.application
    before = canonical(app._runtime._ledger.snapshot())
    head = app._scheduler._read_verified()["head"]
    root = app.spec
    context = _select(host)
    assert context.scope.binding_json == draft.binding_json
    assert context.scope.calendar_id == draft.schedule.calendar_id
    assert context.reference_trading_day == "2026-11-05"
    assert context.observation_trading_day == "2026-11-05" and not context.closing
    assert context.read_symbols == tuple(sorted(context.scope.symbols))
    assert context.held_instrument_ids == ()  # Held-book union is not exercised by this fixture.
    assert context.root_configuration_digest == root.account_configuration_digest
    assert context.ledger_version == app._runtime._ledger.snapshot()["version"]
    assert context.scheduler_head == head
    assert app.spec is root and app._runtime._daily_research_spec is root
    assert canonical(app._runtime._ledger.snapshot()) == before
    assert app._scheduler._read_verified()["head"] == head
    assert host.owner._published is None


def test_late_day_end_uses_that_days_calendar_not_latest_future_version(daily_preset_host):
    host = daily_preset_host
    draft, _task = _future_task(host)
    root = root_daily_scope_version(host.application.spec)
    assert "2026-11-03" in root.trading_days
    assert "2026-11-03" not in draft.schedule.trading_days
    context = _select(host, trading_day="2026-11-03")
    assert context.closing
    assert context.reference_trading_day == context.observation_trading_day == "2026-11-03"
    assert context.scope.scope_id == root.scope_id
    assert context.scope.calendar_id == root.calendar_id
    assert context.scope.policy is host.application.spec.policy


def test_calendar_tail_future_day_and_foreign_owner_refuse_without_state_change(daily_preset_host):
    host = daily_preset_host
    _future_task(host)
    before = canonical(host.application._runtime._ledger.snapshot())
    with pytest.raises(PaperDailyRiskObservationError, match="DAILY_RISK_OBSERVATION_CALENDAR_TAIL_UNKNOWN"):
        _select(host, reading=_reading("2026-11-06T16:00:00+08:00"))
    with pytest.raises(DailyScopeAccountError) as future:
        _select(host, trading_day="2026-11-06")
    assert future.value.code == "DAILY_SCOPE_ACCOUNT_DAY_INVALID"
    with pytest.raises(DailyScopeAccountError) as foreign:
        resolve_daily_scope_account_context(
            ledger=None, scheduler=host.application._scheduler,
            snapshot_store=host.resources.snapshot_store, root_spec=host.application.spec,
            reading=_reading(),
        )
    assert foreign.value.code == "DAILY_SCOPE_ACCOUNT_OWNER_INVALID"
    assert canonical(host.application._runtime._ledger.snapshot()) == before
    assert host.resources.snapshot_resolver.__self__._qualification_source_rights_issued == {}
