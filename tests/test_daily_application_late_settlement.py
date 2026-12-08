"""CONTROLLED original host tick discovers a late original Ledger order day."""
from contextlib import nullcontext
from types import SimpleNamespace

import pytest

from aq_next.data.paper_daily_order_facts import resolve_daily_order_facts
from aq_next.data.paper_daily_valuation import build_daily_close_marks
from aq_next.execution.daily_nav_snapshot import DailyNavSnapshotStore
from aq_next.execution.risk_policy_store import RiskPolicyStore
from aq_next.paper_application import PaperApplication
from aq_next.persistence.ledger import PaperLedgerStore
from test_paper_daily_order_facts import DAY, DAYS, ControlledClock, daily_facts


@pytest.mark.parametrize("confirmed", [True, False])
def test_host_tick_uses_original_target_day_and_never_invents_unsettled_nav(daily_facts, tmp_path, confirmed):
    clock = ControlledClock()
    clock.value = "2026-09-22T08:00:00+08:00"
    policy = daily_facts["policy"]
    lease = daily_facts["snapshot_lease"]
    ledger = PaperLedgerStore(
        tmp_path / "daily.sqlite", policies={policy.policy_id: policy},
        calendars={"controlled-calendar": DAYS}, clock=clock, profile_lease=lease,
    )
    if confirmed:
        evidence = resolve_daily_order_facts(
            ledger_snapshot=ledger.snapshot(), order_id=daily_facts["order_id"],
            source_snapshot=daily_facts["snapshot"], reading=clock(),
        )
        ledger.confirm("controlled-host-late-confirm", ledger.snapshot()["version"], daily_facts["order_id"], evidence)
    state = ledger.snapshot()
    requested_days = []

    class Source:
        def valuation_marks(self, *_args):
            raise AssertionError("daily host must not call the old minute valuation")

        def daily_closing_valuation_marks(self, symbols, trading_day):
            requested_days.append(trading_day)
            return build_daily_close_marks(
                daily_facts["snapshot"], account_id=state["account_id"], ledger_version=state["version"],
                instrument_ids=symbols, trading_day=trading_day, reading=clock(),
            )

    snapshots = DailyNavSnapshotStore(tmp_path / "host-daily-nav.sqlite", profile_lease=lease)
    policies = RiskPolicyStore(tmp_path / "host-risk.sqlite", profile_lease=lease)
    hub = {"snapshots": snapshots, "risk_store": policies, "commit_guard": nullcontext}
    source = Source()
    app = PaperApplication.__new__(PaperApplication)
    app._spec = SimpleNamespace(
        account_id=state["account_id"], policy=policy, calendar_id="controlled-calendar",
        calendar_days=DAYS, account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/7",
    )
    app._runtime = SimpleNamespace(
        _ledger=ledger, _valuation_resolver=source.valuation_marks,
        _assert_emergency_stop_clear=lambda: None,
    )
    app._risk_components = hub
    app._ensure_risk_hub = lambda: hub
    app._risk_observation_reading = lambda **_kwargs: clock()
    claims = []
    app._risk_observation_backoff = SimpleNamespace(claim=lambda key: claims.append(key) or True)
    app._risk_snapshot_day = None
    app._risk_snapshot_error = None
    app._risk_settlement_tick(allow_external=True)
    assert claims == ["close:" + DAY], app._risk_snapshot_error
    assert snapshots.read("2026-09-22") is None
    if confirmed:
        row = snapshots.read(DAY)
        facts = snapshots.qualified_facts(row, state["account_id"])
        assert facts is not None
        assert requested_days == [DAY]
        assert row["trading_day"] == DAY
        assert facts["daily_close"]["recorded_at"] == clock.value
        assert app._risk_snapshot_day == DAY and app._risk_snapshot_error is None
        app._risk_settlement_tick(allow_external=True)
        assert requested_days == [DAY] and claims == ["close:" + DAY]
    else:
        assert snapshots.read(DAY) is None
        assert app._risk_snapshot_error is not None
    assert ledger.snapshot() == state
