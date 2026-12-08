from aq_next.account_launch import project_account_comparison


def _snapshot(*, account_id="acct-a", cash="9200.00", portfolio_status="INDICATIVE"):
    return {
        "schema": "AQN-ACCOUNT-COMPARISON-SNAPSHOT/2",
        "account_id": account_id,
        "runtime": {
            "strategy_version": "paper-default@1",
            "ledger": {
                "account_id": account_id,
                "initial_cash": "10000.00",
                "cash": cash,
                "version": 7,
            },
        },
        "portfolio": {
            "schema": "AQN-INDICATIVE-PORTFOLIO/1",
            "status": portfolio_status,
            "display_only": True,
            "execution_authority": False,
            "ledger_version": 7,
            "net_asset_estimate": "11750.00",
            "total_pnl_estimate": "-125.00",
            "unrealized_pnl_estimate": "250.00",
            "market_value_estimate": "2550.00",
            "position_count": 1,
            "missing_instrument_count": 0,
            "missing_instruments": [],
            "mark_observations": [{
                "instrument_id": "CN.SH.600000", "provider": "cached-test",
                "as_of": "2026-10-19T15:00:00+08:00",
                "observed_at": "2026-10-19T15:00:01+08:00",
                "cache_age_seconds": 1,
            }],
            "mark_observations_truncated": False,
            "valuation_reference": {"verified_at": "2026-10-19T15:00:00+08:00"},
        },
        "history": {
            "status": "AVAILABLE",
            "latest": {
                "trading_day": "2026-10-18", "nav": "11800.00", "cash": "9200.00",
                "market_value": "2600.00", "status": "INDICATIVE",
                "source": "PORTFOLIO_VIEW", "created_at": "2026-10-18T16:00:00+00:00",
            },
            "high_water_mark": "12000.00", "reason_code": None,
        },
        "application": {"status": "OPEN"},
        "scheduler": {
            "status": "AVAILABLE", "plan_state": "PAUSED", "process_state": "IDLE",
            "next_run_at": None, "last_run_at": "2026-10-18T15:00:00+08:00",
            "last_task_key": "task-7", "last_outcome_status": "COMPLETED",
            "reason_code": None,
        },
    }


def _account(account_id="acct-a"):
    return {"account_id": account_id, "initial_cash": "10000.00"}


def test_projection_maps_only_identity_bound_dto_fields_without_calculating_return():
    row = project_account_comparison(
        _account(), _snapshot(), host_status="RUNNING", host_identity_verified=True,
    )

    assert row["identity_verified"] is True
    assert row["status"] == "PARTIAL"
    assert row["values"] == {
        "initial_cash": "10000.00",
        "cash": "9200.00",
        "net_asset_estimate": "11750.00",
        "total_pnl_estimate": "-125.00",
        "unrealized_pnl_estimate": "250.00",
        "drawdown": None,
        "latest_nav_estimate": "11800.00",
        "high_water_mark": "12000.00",
        "history_reference": "2026-10-18 | INDICATIVE | PORTFOLIO_VIEW | 2026-10-18T16:00:00+00:00",
        "valuation_time": "2026-10-19T15:00:00+08:00",
        "valuation_provenance": "CN.SH.600000: cached-test @ 2026-10-19T15:00:00+08:00 (cached 2026-10-19T15:00:01+08:00, cache age 1s)",
        "strategy_version": "paper-default@1",
        "runtime_status": "OPEN",
        "scheduler_status": "AVAILABLE",
        "scheduler_plan_state": "PAUSED",
        "scheduler_process_state": "IDLE",
        "scheduler_next_run_at": None,
        "scheduler_last_run_at": "2026-10-18T15:00:00+08:00",
        "scheduler_last_outcome_status": "COMPLETED",
    }
    assert row["field_reasons"] == {"drawdown": "DRAWDOWN_NOT_PROVIDED"}


def test_projection_keeps_missing_or_incomplete_values_unknown():
    snapshot = _snapshot(portfolio_status="INCOMPLETE")
    snapshot["portfolio"]["total_pnl_estimate"] = "-125.00"
    snapshot["portfolio"]["net_asset_estimate"] = "11750.00"
    snapshot["portfolio"]["valuation_reference"] = {"verified_at": "2026-10-19T15:00:00+08:00"}
    row = project_account_comparison(
        _account(), snapshot, host_status="RUNNING", host_identity_verified=True,
    )

    assert row["status"] == "PARTIAL"
    assert row["values"]["net_asset_estimate"] is None
    assert row["values"]["total_pnl_estimate"] is None
    assert row["values"]["drawdown"] is None
    assert row["values"]["valuation_time"] is None
    assert row["field_reasons"]["net_asset_estimate"] == "PORTFOLIO_INCOMPLETE"
    assert row["field_reasons"]["total_pnl_estimate"] == "PORTFOLIO_INCOMPLETE"
    assert row["field_reasons"]["drawdown"] == "DRAWDOWN_NOT_PROVIDED"
    assert row["field_reasons"]["valuation_time"] == "PORTFOLIO_INCOMPLETE"


def test_projection_withholds_host_values_on_cross_account_identity_mismatch():
    row = project_account_comparison(
        _account(), _snapshot(account_id="acct-b", cash="999999.00"),
        host_status="RUNNING", host_identity_verified=True,
    )

    assert row["identity_verified"] is False
    assert row["status"] == "UNAVAILABLE"
    assert row["reason_code"] == "ACCOUNT_SNAPSHOT_IDENTITY_MISMATCH"
    assert row["values"]["initial_cash"] == "10000.00"
    assert all(
        row["values"][field] is None
        for field in (
            "cash", "net_asset_estimate", "total_pnl_estimate", "unrealized_pnl_estimate",
            "latest_nav_estimate", "high_water_mark", "history_reference",
            "valuation_time", "valuation_provenance",
            "strategy_version", "runtime_status", "scheduler_plan_state",
            "scheduler_process_state", "scheduler_status", "scheduler_next_run_at",
            "scheduler_last_run_at", "scheduler_last_outcome_status",
        )
    )


def test_projection_withholds_active_account_values_when_host_identity_is_unverified():
    row = project_account_comparison(
        _account(), _snapshot(), host_status="RUNNING", host_identity_verified=False,
    )

    assert row["identity_verified"] is False
    assert row["reason_code"] == "HOST_IDENTITY_UNVERIFIED"
    assert row["values"]["cash"] is None
    assert row["values"]["net_asset_estimate"] is None
    assert row["values"]["total_pnl_estimate"] is None
