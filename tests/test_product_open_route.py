from __future__ import annotations

from pathlib import Path
from datetime import date
from decimal import Decimal

from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
from aq_next.data.free_market_data import DailyQuote, EfinanceAshareProvider
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.workbench import Workbench


def test_normal_bootstrap_route_opens_and_binds_same_account(tmp_path: Path):
    # Reuse the existing C16 fixture to exercise the product factory rather
    # than injecting test-server dependencies into the normal route.
    from test_paper_open_assembled import _assemble

    profile = tmp_path / "profile"
    _assemble(profile)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    workbench = bootstrap_workbench_for(bootstrap)
    try:
        opened = workbench.execute("open_paper_application", {"command_key": "product-open"})
        assert opened["status"] == "NOT_READY"
        assert opened["mode"] == "PAPER"
        status = workbench.status()
        assert status["stage"] == "ENGINEERING_VALIDATION"
        assert status["runtime"]["ledger"]["origin"] == "PAPER_DEFAULT"
        assert status["runtime"]["ledger"]["cash"] == "90000.00"
        bound = workbench.execute("bind_execution_policy", {"command_key": "product-bind"})
        assert bound["status"] == "BOUND"
        after = workbench.status()
        assert "PAPER_DEFAULT_POLICY" in after["runtime"]["ledger"]["policy_bindings"]
        assert after["runtime"]["ledger"]["cash"] == "90000.00"
        assert after["broker_enabled"] is False
        assert after["live_enabled"] is False
    finally:
        bootstrap.close()
        lease.close()


def test_product_workbench_captures_observed_free_research_snapshot(tmp_path: Path, monkeypatch):
    from test_paper_open_assembled import _assemble

    profile = tmp_path / "profile"
    _assemble(profile)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    workbench = bootstrap_workbench_for(bootstrap)

    class FakeProvider:
        snapshot_document = staticmethod(EfinanceAshareProvider.snapshot_document)

        def fetch_daily(self, symbols, *, begin, end, adjusted=False):
            del begin, end
            return tuple(
                DailyQuote(
                    instrument_id="CN.SH.600000",
                    symbol="600000",
                    name="浦发银行",
                    trade_date=date(2026, 9, 16),
                    open=Decimal("10.00"),
                    high=Decimal("10.20"),
                    low=Decimal("9.90"),
                    close=Decimal("10.10"),
                    volume=100,
                    adjustment="EFINANCE_FQT1" if adjusted else "RAW_EFINANCE_FQT0",
                )
                for _symbol in symbols
            )

    monkeypatch.setattr("aq_next.workbench.EfinanceAshareProvider", FakeProvider)
    try:
        opened = workbench.execute("open_paper_application", {"command_key": "product-open"})
        assert opened["status"] == "NOT_READY"
        summary = workbench.execute(
            "capture_free_snapshot",
            {"command_key": "free-capture-1", "begin": "2026-09-16", "end": "2026-09-17"},
        )
        assert summary["origin"] == "OBSERVED_FREE"
        assert summary["research_eligible"] is True
        assert summary["real_data_eligible"] is False
        assert summary["status"] == "BLOCKED"
    finally:
        bootstrap.close()
        lease.close()
