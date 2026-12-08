"""Cold report routing without run recovery or financial runtime startup."""
import json

import pytest

from aq_next.backtest_runner import BacktestRunner, BacktestRequestError
from aq_next.paper_bootstrap import bootstrap_workbench_for
from aq_next.workbench import Workbench
from test_bootstrap_readonly_archive_routes import _bootstrap, _csrf_token, _post


RUN_ID = "bt-20261008T000000Z-abcdef12"


def prohibit_mutations(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("report read entered mutating run lifecycle")
    for name in ("recover_orphans", "enforce_retention", "submit", "run", "_write_reports"):
        monkeypatch.setattr(BacktestRunner, name, forbidden)
    monkeypatch.setattr(Workbench, "_backtest_runner", forbidden)


def test_cold_missing_and_invalid_requests_do_not_create_run_storage(tmp_path, monkeypatch):
    app, lease = _bootstrap(tmp_path / "profile")
    prohibit_mutations(monkeypatch)
    try:
        bench = bootstrap_workbench_for(app)
        with pytest.raises(ValueError) as caught:
            bench.execute("backtest_report", {"backtest_id": RUN_ID})
        assert caught.value.code == "BACKTEST_RUN_NOT_FOUND"
        for payload in ({}, {"backtest_id": RUN_ID, "account_id": "other"}):
            with pytest.raises(ValueError, match="BACKTEST_REQUEST_INVALID"):
                bench.execute("backtest_report", payload)
        assert app.paper_application is None
        assert not (app.profile_dir / "backtest").exists()
        assert bench._preset_workbench._backtest_runner_instance is None
    finally:
        app.close()
        lease.close()


def test_cold_running_run_is_not_recovered_or_rewritten(tmp_path, monkeypatch):
    profile = tmp_path / "profile"
    profile.mkdir()
    run = profile / "backtest" / RUN_ID
    run.mkdir(parents=True)
    entry = run / "backtest-run.json"
    content = json.dumps({"backtest_id": RUN_ID, "status": "RUNNING"}).encode()
    entry.write_bytes(content)
    app, lease = _bootstrap(profile)
    prohibit_mutations(monkeypatch)
    try:
        with pytest.raises(ValueError) as caught:
            bootstrap_workbench_for(app).execute("backtest_report", {"backtest_id": RUN_ID})
        assert caught.value.code == "BACKTEST_RUN_NOT_REPORTABLE"
        assert entry.read_bytes() == content
        assert not (run / "reports").exists()
        assert not (profile / "backtest" / "_archive").exists()
        assert app.paper_application is None
    finally:
        app.close()
        lease.close()


def test_cold_route_returns_complete_owner_report_and_preserves_owner_error(tmp_path, monkeypatch):
    app, lease = _bootstrap(tmp_path / "profile")
    prohibit_mutations(monkeypatch)
    calls = []
    report = {"backtest_id": RUN_ID, "status": "COMPLETED", "fees": None,
              "fills": [{"instrument_id": "CN.SZ.000001", "fees": None}],
              "coverage": {"unknown": None}, "custom_retained_field": [1, 2, 3]}
    def read(owner, run_id):
        assert owner.profile_lease is lease
        assert owner.data_root == app.profile_dir
        calls.append(run_id)
        return report
    monkeypatch.setattr(BacktestRunner, "report", read)
    try:
        bench = bootstrap_workbench_for(app)
        assert bench.execute("backtest_report", {"backtest_id": RUN_ID}) is report
        assert calls == [RUN_ID]
        def invalid(owner, run_id):
            raise BacktestRequestError("BACKTEST_RUN_NOT_REPORTABLE")
        monkeypatch.setattr(BacktestRunner, "report", invalid)
        with pytest.raises(ValueError) as caught:
            bench.execute("backtest_report", {"backtest_id": RUN_ID})
        assert caught.value.code == "BACKTEST_RUN_NOT_REPORTABLE"
        assert app.paper_application is None
    finally:
        app.close()
        lease.close()


def test_cold_eastmoney_submission_reports_paper_preparation_required(tmp_path):
    from aq_next.desktop import start_backend
    from aq_next.web import handler_for_bootstrap

    profile = tmp_path / "isolated-history-profile"
    app, lease = _bootstrap(profile)
    backend = start_backend(handler=handler_for_bootstrap(app))
    try:
        status, body = _post(backend.url, _csrf_token(backend.url), "backtest_run", {
            "symbols": ["002023.SZ", "601899.SH", "603992.SH"],
            "start_date": "2026-11-30",
            "end_date": "2026-12-01",
            "initial_cash": 100000,
            "clock_speed": 600,
            "data_binding_id": "EFINANCE",
        })
        assert (status, body) == (409, {
            "error": "BACKTEST_PAPER_PREPARATION_REQUIRED",
            "code": "BACKTEST_PAPER_PREPARATION_REQUIRED",
        })
        assert app.paper_application is None
        assert not (profile / "backtest").exists()
        assert not (profile / "paper.sqlite3").exists()
    finally:
        backend.close()
        app.close()
        lease.close()
