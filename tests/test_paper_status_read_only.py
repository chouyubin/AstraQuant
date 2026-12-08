"""Controlled loopback GETs over the original App, Session, and Lease owners."""

from contextlib import closing, contextmanager
from datetime import datetime
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import json
import os
import sqlite3
from threading import Thread

import pytest

from aq_next.paper_application import (
    PaperApplicationError, create_paper_application, recover_paper_application,
)
from aq_next.paper_background_host import (
    BackgroundHostRecord, HostTransitionJournal, profile_digest,
)
from aq_next.paper_runtime_resources import PaperRuntimeReadinessCapability
from aq_next.persistence.ledger import ClockReading
from aq_next.web import handler_for_profile
from test_paper_application import _dependencies, _spec, _write_profile_manifest
from test_paper_v2_single_symbol_vertical import _spec as _supported_paper_spec


_DAY = "2026-09-15"


class _Clock:
    provider_id = "CONTROLLED_STATUS_CLOCK"
    value = _DAY + "T18:01:00+08:00"

    def __init__(self):
        self.calls = 0
        self.cached_reads = 0
        self.trusted = True

    def _reading(self):
        point = datetime.fromisoformat(self.value)
        return ClockReading(point, point, self.provider_id)

    def __call__(self):
        self.calls += 1
        return self._reading()

    def commit_reading(self):
        self.cached_reads += 1
        return self._reading()

    def status(self):
        return {"trusted": self.trusted, "provider": self.provider_id}


def _no_external(*_args, **_kwargs):
    pytest.fail("this controlled fixture must not query a model or market data")


def _journal(profile, identity="a" * 32):
    return HostTransitionJournal(BackgroundHostRecord(
        profile_digest(profile), identity, os.getpid(), "http://127.0.0.1:1",
    ))


@contextmanager
def _host(tmp_path, monkeypatch, *, suspended=False):
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(tmp_path / "isolated-user-data"))
    profile, lease, snapshots, client, _ = _dependencies(tmp_path, "http://127.0.0.1:1/v1")
    monkeypatch.setattr(client, "_opener", _no_external)
    clock = _Clock()
    spec = _spec(
        policy=_supported_paper_spec().policy, model_ready=True, real_data_ready=True,
        trusted_clock_ready=True, paper_fill_ready=True,
    )
    _write_profile_manifest(profile, spec)
    journal = _journal(profile) if suspended else None
    if journal is not None:
        lease._aqn_host_transition_journal = journal
        journal.observe("SUSPEND_BEGIN", source_event="controlled:test")
    arguments = {
        "profile_dir": profile, "profile_lease": lease, "spec": spec,
        "snapshot_store": snapshots, "budget_client": client,
        "ledger_clock": clock, "research_clock": lambda: datetime.fromisoformat(clock.value),
        "snapshot_resolver": _no_external, "price_resolver": _no_external,
        "valuation_resolver": _no_external,
        "readiness_capability": PaperRuntimeReadinessCapability(
            model_ready=True, data_ready=True, trusted_clock_ready=True,
            model_evidence="CONTROLLED", data_evidence="CONTROLLED", clock_evidence="CONTROLLED",
            paper_fill_ready=True, fill_evidence="CONTROLLED",
        ),
    }
    app = None
    try:
        app = create_paper_application(**arguments)
        yield app, clock, journal, arguments
    finally:
        if app is not None:
            app.close()
        lease.close()


@contextmanager
def _loopback(app):
    handler = handler_for_profile(
        app.profile_dir, application=app,
        history_export_temp_dir=app.profile_dir.parent / "exports-never-created",
    )
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
    thread.start()

    def get():
        with closing(HTTPConnection("127.0.0.1", server.server_port, timeout=3)) as request:
            request.request("GET", "/api/workbench")
            response = request.getresponse()
            payload = json.loads(response.read())
            assert response.status == 200, payload
            return payload["application"]

    try:
        yield get
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


def _sqlite_heads(profile):
    # Include full logical contents of all test-owned transactions, not WAL
    # byte timestamps or a view which might miss appended receipts.
    heads = {}
    for path in sorted(profile.glob("*.sqlite3")):
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            heads[path.name] = tuple(db.iterdump())
    return heads


def test_loopback_status_does_not_observe_closing_nav_or_change_existing_receipts(tmp_path, monkeypatch):
    with _host(tmp_path, monkeypatch) as (app, clock, _journal, _args):
        hub = app._risk_components
        assert hub is not None  # Explicit factory, before any Workbench exists.
        assert hub["snapshots"].read(_DAY) is None
        existing = dict(app.control("read-only-existing-pause", "PAUSE"))
        assert app._runtime._ledger.command_receipt("read-only-existing-pause")["status"] == "COMMITTED"
        with _loopback(app) as get:
            before = _sqlite_heads(app.profile_dir)
            clock_before = clock.calls, clock.cached_reads
            assert {"paper.sqlite3", "paper-session.sqlite3", "paper-scheduler.sqlite3",
                    "paper-risk.sqlite3", "jobs.sqlite3"} <= before.keys()
            for _ in range(3):
                state = get()
                assert state["status"] == "READY"
                assert state["scheduler"]["plan_state"] == "PAUSED"
                assert state["runtime"]["ledger"]["new_enabled"] is False
                assert state["risk_baseline"] == {"trading_day": None, "code": None}
            assert (clock.calls, clock.cached_reads) == clock_before
            assert _sqlite_heads(app.profile_dir) == before
            assert hub["snapshots"].read(_DAY) is None
            assert app._risk_components is hub
        assert dict(app.control("read-only-existing-pause", "PAUSE")) == existing


def test_suspend_and_wake_do_not_initialize_risk_until_original_pump(tmp_path, monkeypatch):
    with _host(tmp_path, monkeypatch, suspended=True) as (app, clock, journal, _args):
        with _loopback(app) as get:
            before = _sqlite_heads(app.profile_dir)
            clock_before = clock.calls, clock.cached_reads
            state = get()
            assert state["host_recovery"]["code"] == "PAPER_HOST_RECOVERY_SLEEP_PENDING"
            assert state["host_recovery"]["generation"] == 2
            journal.observe("RESUME", source_event="controlled:test")
            # The display must not take a busy preflight lock or attempt a
            # pending receipt before the original worker enters its fence.
            with app._host_recovery_lock:
                state = get()
            assert state["status"] == "NOT_READY"
            assert state["host_recovery"] == {
                "attached": True, "validated": False, "pending": True,
                "generation": 3, "verified_generation": 0,
                "recovery_required": True, "code": "PAPER_HOST_RECOVERY_REQUIRED",
            }
            assert state["paper_order_capability"]["submit"] is False
            assert app._risk_components is None
            assert "paper-risk.sqlite3" not in before
            assert _sqlite_heads(app.profile_dir) == before
            assert (clock.calls, clock.cached_reads) == clock_before

            # A real failed worker preflight remains visible without polling
            # the clock from status or manufacturing a successful generation.
            clock.trusted = False
            app._scheduler_iteration()
            clock_after_failed_check = clock.calls, clock.cached_reads
            failed = get()
            assert failed["host_recovery"]["code"] == "PAPER_HOST_RECOVERY_CLOCK_NOT_READY"
            assert failed["host_recovery"]["verified_generation"] == 0
            assert (clock.calls, clock.cached_reads) == clock_after_failed_check
            assert _sqlite_heads(app.profile_dir) == before
            clock.trusted = True

            actions = []
            fills = app._process_pending_fills
            preflight = app._host_recovery_preflight
            ensure = app._ensure_risk_hub
            settlement = app._risk_settlement_tick

            def observe_fills(*, receipt_first_only=False):
                actions.append("old-receipts" if receipt_first_only else "pending-fills")
                return fills(receipt_first_only=receipt_first_only)

            def observe_preflight():
                actions.append("host-preflight")
                return preflight()

            def observe_assembly():
                if app._risk_components is None:
                    actions.append("risk-assembly")
                return ensure()

            def observe_settlement(**kwargs):
                actions.append("risk-settlement")
                return settlement(**kwargs)

            with monkeypatch.context() as traced:
                traced.setattr(app, "_process_pending_fills", observe_fills)
                traced.setattr(app, "_host_recovery_preflight", observe_preflight)
                traced.setattr(app, "_ensure_risk_hub", observe_assembly)
                traced.setattr(app, "_risk_settlement_tick", observe_settlement)
                app._scheduler_iteration()
            assert actions[:5] == [
                "old-receipts", "host-preflight", "pending-fills", "risk-assembly", "risk-settlement",
            ]
            assert clock.calls > clock_before[0]
            afterwards = _sqlite_heads(app.profile_dir)
            # The active pump may record its original paused Team recovery
            # assessment, but must not create a research round or trade.
            assert app._scheduler.status()["last_task_key"] is None
            assert afterwards["paper.sqlite3"] == before["paper.sqlite3"]
            assert afterwards["paper-session.sqlite3"] == before["paper-session.sqlite3"]
            state = get()
            assert state["host_recovery"]["verified_generation"] == 3
            assert state["host_recovery"]["validated"] is True
            assert state["scheduler"]["plan_state"] == "PAUSED"
            assert state["risk_baseline"] == {"trading_day": _DAY, "code": None}
            assert _sqlite_heads(app.profile_dir) == afterwards
            hub = app._risk_components
            row = hub["snapshots"].read(_DAY)
            assert hub["snapshots"].qualified_facts(row, app.spec.account_id) is not None

            # A replacement (even at the same generation) or detached
            # observation cannot reuse the already verified original journal.
            replacement = _journal(app.profile_dir, "b" * 32)
            replacement.observe("SUSPEND_BEGIN", source_event="controlled:test")
            replacement.observe("RESUME", source_event="controlled:test")
            lease = app._profile_lease
            for invalid in (replacement, None):
                with monkeypatch.context() as changed:
                    changed.setattr(lease, "_aqn_host_transition_journal", invalid)
                    invalid_state = get()
                assert lease._aqn_host_transition_journal is journal
                assert invalid_state["status"] == "NOT_READY"
                assert invalid_state["host_recovery"]["code"] == "PAPER_HOST_RECOVERY_OWNER_CHANGED"
                assert invalid_state["host_recovery"]["verified_generation"] == 3
                assert invalid_state["host_recovery"]["pending"] is True
            original_snapshot = journal.snapshot()
            with monkeypatch.context() as changed:
                changed.setattr(journal, "snapshot", lambda: {**original_snapshot, "recovery_generation": None})
                assert get()["host_recovery"]["code"] == "PAPER_HOST_TRANSITION_SNAPSHOT_INVALID"

            runtime_status = app._runtime.status

            def suspend_during_local_reads():
                journal.observe("SUSPEND_BEGIN", source_event="controlled:test")
                return runtime_status()

            with monkeypatch.context() as changed:
                changed.setattr(app._runtime, "status", suspend_during_local_reads)
                suspending = get()
            assert suspending["status"] == "NOT_READY"
            assert suspending["host_recovery"]["generation"] == 4
            assert suspending["host_recovery"]["verified_generation"] == 3
            assert suspending["host_recovery"]["code"] == "PAPER_HOST_RECOVERY_SLEEP_PENDING"
            assert _sqlite_heads(app.profile_dir) == afterwards


def test_fresh_explicit_resume_recovers_direct_host_without_a_background_pump(tmp_path, monkeypatch):
    with _host(tmp_path, monkeypatch, suspended=True) as (app, _clock, journal, _args):
        with pytest.raises(PaperApplicationError, match="PAPER_HOST_RECOVERY_SLEEP_PENDING"):
            app.control("controlled-explicit-resume", "RESUME")
        assert app._risk_components is None
        journal.observe("RESUME", source_event="controlled:test")

        result = app.control("controlled-explicit-resume", "RESUME")

        assert result["runtime"]["new_enabled"] is True
        assert result["scheduler"]["plan_state"] == "ACTIVE"
        assert app._risk_components is not None
        assert app._scheduler_thread is None
        assert app._host_recovery_verified_generation == 3
        assert app._risk_components["snapshots"].read(_DAY) is None


def test_emergency_refuses_uninitialized_risk_across_get_explicit_pump_and_reopen(tmp_path, monkeypatch):
    with _host(tmp_path, monkeypatch, suspended=True) as (app, clock, journal, args):
        app._scheduler.assert_emergency_stop("controlled-emergency", "controlled-only")
        # Ordinary user stop remains possible while the original host is held.
        app.control("controlled-emergency-stop", "STOP")
        app.close()
        journal.observe("RESUME", source_event="controlled:test")

        reopened = recover_paper_application(**args)
        try:
            with _loopback(reopened) as get:
                before = _sqlite_heads(reopened.profile_dir)
                clock_before = clock.calls, clock.cached_reads
                state = get()
                assert state["status"] == "NOT_READY"
                assert "PAPER_EMERGENCY_STOP_ACTIVE" in state["reasons"]
                assert state["scheduler"]["plan_state"] == "STOPPED"
                assert reopened._host_recovery_verified_generation == 0
                assert (clock.calls, clock.cached_reads) == clock_before
                assert _sqlite_heads(reopened.profile_dir) == before
                reopened._scheduler_iteration()
                assert reopened._risk_components is None
                assert _sqlite_heads(reopened.profile_dir) == before
                assert "paper-risk.sqlite3" not in before
                assert reopened._scheduler.emergency_stop_status()["active"] is True
                assert reopened._runtime.read_ledger()["new_enabled"] is False
        finally:
            reopened.close()
