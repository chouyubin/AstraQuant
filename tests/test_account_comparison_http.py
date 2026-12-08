from __future__ import annotations

from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import json
from datetime import datetime
from pathlib import Path
import sqlite3
import threading
import time
from urllib.parse import urlparse

from aq_next.account_catalog import AccountCatalog
from aq_next.account_http import AccountHttpService
from aq_next.account_launch import AccountLauncher
from aq_next.paper_background_host import (
    BackgroundHostRegistry,
    bind_identity_handler,
    new_instance_id,
)
from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.web import Handler, handler_for_bootstrap


_SNAPSHOT_PATH = "/api/accounts/comparison-snapshot"


def _request(port: int, path: str) -> tuple[int, dict]:
    connection = HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        connection.request("GET", path, headers={"Host": f"127.0.0.1:{port}"})
        response = connection.getresponse()
        return response.status, json.loads(response.read())
    finally:
        connection.close()


def _profile_files(profile: Path, lease: ProfileLease) -> dict[str, bytes]:
    return {
        path.relative_to(profile).as_posix(): path.read_bytes()
        for path in sorted(profile.rglob("*"))
        if path.is_file() and path != lease.lock_path
    }


def _seed_readable_nav_history(profile: Path, account_id: str) -> None:
    """Stage existing owner rows before the read-only byte baseline."""
    path = profile / "paper-risk.sqlite3"
    with sqlite3.connect(path) as db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS daily_nav_snapshot ("
            "trading_day TEXT PRIMARY KEY, nav TEXT NOT NULL, cash TEXT NOT NULL, "
            "market_value TEXT NOT NULL, status TEXT NOT NULL, marks_digest TEXT, "
            "source TEXT NOT NULL, created_at TEXT NOT NULL, observation TEXT)"
        )
        db.execute(
            "CREATE TABLE IF NOT EXISTS high_water_mark ("
            "account_key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL)"
        )
        db.execute(
            "INSERT OR REPLACE INTO daily_nav_snapshot VALUES (?,?,?,?,?,?,?,?,?)",
            ("2026-10-18", "101100.00", "100000.00", "1100.00", "INDICATIVE",
             "controlled-readonly-history", "PORTFOLIO_VIEW", "2026-10-18T16:00:00+00:00", None),
        )
        db.execute(
            "INSERT OR REPLACE INTO high_water_mark VALUES (?,?,?)",
            (account_id, "102000.00", "2026-10-18T16:00:00+00:00"),
        )


def _serve(handler, *, profile: Path, slow_snapshot: bool = False):
    if slow_snapshot:
        base_handler = handler

        class SlowFaultHandler(base_handler):
            def do_GET(self):
                if urlparse(self.path).path == _SNAPSHOT_PATH:
                    time.sleep(1.5)
                    try:
                        return self._send(503, {"error": "CONTROLLED_TEST_FAULT"})
                    except OSError:
                        return None
                return super().do_GET()

        handler = SlowFaultHandler
    instance_id = new_instance_id()
    handler = bind_identity_handler(
        handler, profile_root=profile, instance_id=instance_id,
    )
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{server.server_port}/"
    registry = BackgroundHostRegistry(profile)
    registry.publish(url, instance_id=instance_id)
    return server, thread, registry, instance_id


def _open_catalog_account_owner(account, catalog, monkeypatch):
    import aq_next.paper_account_config as account_config
    import aq_next.paper_runtime_resources as resources
    from aq_next.paper_application import PaperApplication
    from test_paper_account_config_v6_static import _derive6

    profile = catalog.profile_path(account["account_id"])
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    monkeypatch.setattr(
        account_config, "validate_config4_current_bindings", lambda *_a, **_k: None,
    )
    configuration = _derive6(
        account_id=account["account_id"], initial_cash=account["initial_cash"],
    )
    bootstrap.issue_derived_configuration(configuration)
    configured = bootstrap.configure_account(
        command_key="comparison-configure-" + account["account_id"],
        configuration=configuration,
    )
    assembly = bootstrap_workbench_for(bootstrap).execute(
        "assemble_account",
        {"command_key": "comparison-assemble-" + account["account_id"]},
    )
    assert assembly["configuration_digest"] == configured["digest"]

    def unavailable_clock(**_kwargs):
        raise resources.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    monkeypatch.setattr(resources, "WindowsNtpClock", unavailable_clock)
    monkeypatch.setattr(resources, "_paper_provider_factories", lambda *_args: ())
    monkeypatch.setattr(
        resources, "_verify_model_inference",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("comparison setup must not make model calls")
        ),
    )
    # Keep this controlled original owner paused for the read-only boundary
    # check; the production open path may otherwise start its normal worker.
    monkeypatch.setattr(PaperApplication, "start_scheduler", lambda _self: None)
    opened = bootstrap.open_paper_application(
        command_key="comparison-open-" + account["account_id"],
    )
    assert opened["host_origin"] == "OPENED_NOW"
    app = bootstrap.paper_application
    assert app is not None
    return profile, lease, bootstrap, app


def test_comparison_original_http_read_is_isolated_and_side_effect_free(tmp_path, monkeypatch):
    root = tmp_path / "catalog"
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(tmp_path / "isolated-user-data"))
    catalog = AccountCatalog(root)
    healthy_account = catalog.create_account(
        name="Healthy isolated test account", initial_cash="100000.00",
        command_key="comparison-account-healthy",
    )
    fault_account = catalog.create_account(
        name="Fault isolated test account", initial_cash="260000.00",
        command_key="comparison-account-fault",
    )
    profile, lease, bootstrap, app = _open_catalog_account_owner(
        healthy_account, catalog, monkeypatch,
    )
    from aq_next.persistence.ledger import ClockReading

    controlled_reading = ClockReading(
        datetime.fromisoformat("2026-10-19T10:00:00+08:00"),
        datetime.fromisoformat("2026-10-19T10:00:00+08:00"),
        "CONTROLLED_COMPARISON_TEST",
    )
    # Keep the phase display seam local and deterministic. It never reaches a
    # provider; this fixture represents the continuous session where ordinary
    # cached marks are the existing portfolio input.
    monkeypatch.setattr(
        app._runtime._ledger.clock, "commit_reading", lambda: controlled_reading,
        raising=False,
    )
    monkeypatch.setattr(app._runtime, "phase_valuation_display_context", lambda _reading: None)
    _seed_readable_nav_history(profile, healthy_account["account_id"])

    service = AccountHttpService(root)
    launcher_starts = []

    def forbidden_launch(*args, **kwargs):
        launcher_starts.append((args, kwargs))
        raise AssertionError("comparison must never open or start an account")

    launcher = AccountLauncher(
        catalog,
        process_launcher=forbidden_launch,
        registry_timeout_seconds=0.5,
    )
    service._catalog, service._launcher = catalog, launcher

    class AccountsHandler(Handler):
        _aqn_account_directory = service

        def _restore_marker_status(self):
            return "ABSENT"

        def log_message(self, *_args):
            pass

    accounts_server = ThreadingHTTPServer(("127.0.0.1", 0), AccountsHandler)
    accounts_server.daemon_threads = True
    accounts_thread = threading.Thread(
        target=accounts_server.serve_forever, daemon=True,
    )
    accounts_thread.start()

    host_server = host_thread = fault_server = fault_thread = None
    healthy_registry = fault_registry = None
    monkeypatch.setattr(app, "status", lambda: (_ for _ in ()).throw(
        AssertionError("comparison GET called PaperApplication.status")
    ))
    monkeypatch.setattr(app, "_risk_settlement_tick", lambda **_kwargs: (_ for _ in ()).throw(
        AssertionError("comparison GET entered risk settlement")
    ))
    monkeypatch.setattr(app, "_ensure_risk_hub", lambda: (_ for _ in ()).throw(
        AssertionError("comparison GET initialized the risk owner")
    ))
    monkeypatch.setattr(app._runtime, "status", lambda: (_ for _ in ()).throw(
        AssertionError("comparison GET called runtime.status")
    ))
    scheduler_status_calls = []
    scheduler_status_reader = app._scheduler.status

    def observe_scheduler_status():
        scheduler_status_calls.append(True)
        return scheduler_status_reader()

    monkeypatch.setattr(app._scheduler, "status", observe_scheduler_status)

    try:
        host_server, host_thread, healthy_registry, healthy_instance = _serve(
            handler_for_bootstrap(bootstrap), profile=profile,
        )

        class CachedTerminal:
            def __init__(self):
                self.cached_reads = 0
                self.market_reads = 0
                self.marks = {
                    "CN.SH.600000": {
                        "instrument_id": "CN.SH.600000", "price": "12.00",
                        "as_of": "2026-10-18T15:00:00+08:00",
                        "provider": "controlled-cache", "observed_at": "2026-10-18T15:00:03+08:00",
                        "cache_age_seconds": 3, "display_only": True,
                        "execution_evidence": False,
                    },
                }

            def cached_marks(self):
                self.cached_reads += 1
                return dict(self.marks)

            def read(self, *_args, **_kwargs):
                self.market_reads += 1
                raise AssertionError("comparison must not fetch or refresh market data")

        cached_terminal = CachedTerminal()
        host_server.market_terminal = cached_terminal

        original_ledger_snapshot = app._runtime._ledger.snapshot

        def controlled_position_snapshot():
            # Add one controlled held lot to the read projection only; the
            # persistent ledger remains untouched and is checked below.
            state = original_ledger_snapshot()
            return {
                **state,
                "lots": [{
                    "instrument_id": "CN.SH.600000", "quantity": 100,
                    "cost": "1000.00", "order_id": "controlled-comparison-lot",
                    "sellable_date": "2026-10-20",
                }],
            }

        monkeypatch.setattr(app._runtime._ledger, "snapshot", controlled_position_snapshot)

        fault_profile = catalog.profile_path(fault_account["account_id"])
        fault_server, fault_thread, fault_registry, fault_instance = _serve(
            Handler, profile=fault_profile, slow_snapshot=True,
        )

        # Exercise the original running host GET before reading through Catalog.
        status, original_snapshot = _request(host_server.server_port, _SNAPSHOT_PATH)
        assert status == 200
        assert original_snapshot["schema"] == "AQN-ACCOUNT-COMPARISON-SNAPSHOT/2"
        assert original_snapshot["account_id"] == healthy_account["account_id"]
        assert original_snapshot["runtime"]["ledger"]["cash"] == "100000.00"
        assert original_snapshot["portfolio"]["status"] == "INDICATIVE"
        assert original_snapshot["portfolio"]["net_asset_estimate"] == "101200.00"
        assert original_snapshot["portfolio"]["unrealized_pnl_estimate"] == "200.00"
        assert original_snapshot["portfolio"]["mark_observations"] == [{
            "instrument_id": "CN.SH.600000", "provider": "controlled-cache",
            "as_of": "2026-10-18T15:00:00+08:00",
            "observed_at": "2026-10-18T15:00:03+08:00", "cache_age_seconds": 3,
        }]
        assert original_snapshot["history"]["latest"]["nav"] == "101100.00"
        assert original_snapshot["history"]["high_water_mark"] == "102000.00"
        assert original_snapshot["scheduler"]["status"] == "AVAILABLE"
        assert original_snapshot["application"]["status"] == "OPEN"

        cached_terminal.marks = {}
        status, no_mark_snapshot = _request(host_server.server_port, _SNAPSHOT_PATH)
        assert status == 200
        assert no_mark_snapshot["portfolio"]["status"] == "INCOMPLETE"
        assert no_mark_snapshot["portfolio"]["net_asset_estimate"] is None
        assert no_mark_snapshot["portfolio"]["missing_instrument_count"] == 1
        assert no_mark_snapshot["runtime"]["ledger"]["cash"] == "100000.00"
        cached_terminal.marks = {
            "CN.SH.600000": {
                "instrument_id": "CN.SH.600000", "price": "12.00",
                "as_of": "2026-10-18T15:00:00+08:00",
                "provider": "controlled-cache", "observed_at": "2026-10-18T15:00:03+08:00",
                "cache_age_seconds": 3, "display_only": True,
                "execution_evidence": False,
            },
        }

        ledger_before = original_ledger_snapshot()
        profile_before = _profile_files(profile, lease)

        original_reader = app.read_only_account_comparison_snapshot

        def mismatched_reader(**kwargs):
            snapshot = original_reader(**kwargs)
            snapshot["account_id"] = fault_account["account_id"]
            snapshot["runtime"]["ledger"]["account_id"] = fault_account["account_id"]
            return snapshot

        monkeypatch.setattr(
            app, "read_only_account_comparison_snapshot",
            mismatched_reader,
        )
        status, joined = _request(accounts_server.server_port, "/api/accounts")
        assert status == 200
        assert joined["comparison"]["schema"] == "AQN-ACCOUNT-COMPARISON/1"
        mismatch_rows = {
            row["account_id"]: row for row in joined["comparison"]["rows"]
        }
        mismatch = mismatch_rows[healthy_account["account_id"]]
        assert mismatch["identity_verified"] is False
        assert mismatch["reason_code"] == "ACCOUNT_SNAPSHOT_IDENTITY_MISMATCH"
        assert mismatch["values"]["cash"] is None
        assert mismatch["values"]["cash"] != "260000.00"

        monkeypatch.setattr(app, "read_only_account_comparison_snapshot", original_reader)
        status, joined = _request(accounts_server.server_port, "/api/accounts")
        assert status == 200
        assert [row["account_id"] for row in joined["accounts"]] == [
            healthy_account["account_id"], fault_account["account_id"],
        ]
        rows = {row["account_id"]: row for row in joined["comparison"]["rows"]}
        healthy = rows[healthy_account["account_id"]]
        fault = rows[fault_account["account_id"]]
        assert healthy["identity_verified"] is True
        assert healthy["values"]["cash"] == "100000.00"
        assert healthy["values"]["cash"] != fault_account["initial_cash"]
        assert healthy["values"]["net_asset_estimate"] == "101200.00"
        assert healthy["values"]["net_asset_estimate"] != healthy["values"]["cash"]
        assert healthy["values"]["total_pnl_estimate"] is None
        assert healthy["field_reasons"]["total_pnl_estimate"] == "TOTAL_PNL_NOT_PROVIDED"
        assert healthy["values"]["unrealized_pnl_estimate"] == "200.00"
        assert healthy["field_reasons"]["drawdown"] == "DRAWDOWN_NOT_PROVIDED"
        assert healthy["field_reasons"]["valuation_time"] == "COMMON_VALUATION_TIME_NOT_PROVIDED"
        assert "controlled-cache" in healthy["values"]["valuation_provenance"]
        assert "2026-10-18T15:00:00+08:00" in healthy["values"]["valuation_provenance"]
        assert healthy["values"]["latest_nav_estimate"] == "101100.00"
        assert healthy["values"]["high_water_mark"] == "102000.00"
        assert "PORTFOLIO_VIEW" in healthy["values"]["history_reference"]
        assert "2026-10-18T16:00:00+00:00" in healthy["values"]["history_reference"]
        assert healthy["values"]["scheduler_status"] == "AVAILABLE"
        assert healthy["values"]["scheduler_plan_state"] is not None
        assert healthy["values"]["scheduler_process_state"] is not None
        assert fault["identity_verified"] is False
        assert fault["reason_code"] == "COMPARISON_SNAPSHOT_REQUEST_DEADLINE_EXCEEDED"
        assert fault["values"]["cash"] is None
        assert fault["values"]["net_asset_estimate"] is None
        assert launcher_starts == []
        assert scheduler_status_calls
        assert cached_terminal.cached_reads >= 4
        assert cached_terminal.market_reads == 0

        ledger_after = original_ledger_snapshot()
        assert ledger_after == ledger_before
        assert ledger_after["version"] == ledger_before["version"]
        assert ledger_after["orders"] == ledger_before["orders"]
        profile_after = _profile_files(profile, lease)
        changed = {
            name: (
                len(profile_before[name]) if name in profile_before else None,
                len(profile_after[name]) if name in profile_after else None,
            )
            for name in set(profile_before) | set(profile_after)
            if profile_before.get(name) != profile_after.get(name)
        }
        assert not changed, changed
        risk_path = profile / "paper-risk.sqlite3"
        assert (risk_path.read_bytes() if risk_path.exists() else None) == (
            profile_before.get("paper-risk.sqlite3")
        )
    finally:
        monkeypatch.undo()
        if healthy_registry is not None:
            healthy_registry.remove_if_owned(instance_id=healthy_instance)
        if fault_registry is not None:
            fault_registry.remove_if_owned(instance_id=fault_instance)
        for server, thread in (
            (host_server, host_thread), (fault_server, fault_thread),
            (accounts_server, accounts_thread),
        ):
            if server is not None:
                server.shutdown()
                server.server_close()
            if thread is not None:
                thread.join(timeout=2)
        bootstrap.close()
        lease.close()
