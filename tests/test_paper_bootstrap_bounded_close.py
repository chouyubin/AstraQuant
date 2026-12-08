from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from threading import Event
from pathlib import Path
from uuid import uuid4

import pytest

from aq_next.paper_bootstrap import (
    BootstrapApplicationError,
    create_bootstrap_application,
)
from aq_next.persistence.profile_lease import ProfileLease


def _empty_bootstrap(profile: Path):
    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    try:
        bootstrap = create_bootstrap_application(profile, lease)
    except BaseException:
        lease.close()
        raise
    return bootstrap, lease


def test_close_precondition_is_no_io_and_does_not_claim_pending_zero(tmp_path):
    profile = tmp_path / "empty-profile"
    bootstrap, lease = _empty_bootstrap(profile)
    close_id = str(uuid4())
    before_names = sorted(path.name for path in profile.iterdir())
    try:
        attempt = bootstrap.begin_close_bounded(close_id=close_id, timeout_seconds=1.0)
        assert attempt.schema == "AQN-PAPER-BOOTSTRAP-CLOSE/1"
        assert attempt.state == "BLOCKED_PRECONDITION"
        assert attempt.phase == "PRECONDITION"
        assert attempt.generation is None
        assert attempt.pending_paper_orders is None
        assert attempt.application_state == "ABSENT"
        assert attempt.resources_state == "ABSENT"
        assert attempt.reason_code == "PAPER_USER_INTENT_UNKNOWN"
        assert bootstrap.close_attempt_status(close_id=close_id) == attempt
        after_names = sorted(path.name for path in profile.iterdir())
        assert after_names == before_names
        assert not (profile / "paper.sqlite3").exists()
        assert not (profile / "paper-scheduler.sqlite3").exists()
        assert bootstrap.paper_application is None
    finally:
        bootstrap.close()
        lease.close()


@pytest.mark.parametrize(
    ("close_id", "timeout", "expected"),
    [
        ("not-a-uuid", 1.0, "PAPER_BOOTSTRAP_CLOSE_ID_INVALID"),
        (str(uuid4()), True, "PAPER_BOOTSTRAP_CLOSE_TIMEOUT_INVALID"),
        (str(uuid4()), 60.01, "PAPER_BOOTSTRAP_CLOSE_TIMEOUT_INVALID"),
    ],
)
def test_close_rejects_bad_identity_or_timeout_before_state_changes(
    tmp_path, close_id, timeout, expected
):
    bootstrap, lease = _empty_bootstrap(tmp_path / "profile")
    try:
        with pytest.raises(BootstrapApplicationError) as failure:
            bootstrap.begin_close_bounded(close_id=close_id, timeout_seconds=timeout)
        assert failure.value.code == expected
        assert bootstrap._close_admission.snapshot()["generation"] is None
    finally:
        bootstrap.close()
        lease.close()


def test_finish_is_not_available_before_a_verified_close_attempt(tmp_path):
    bootstrap, lease = _empty_bootstrap(tmp_path / "profile")
    try:
        with pytest.raises(BootstrapApplicationError) as failure:
            bootstrap.finish_close_bounded(close_id=str(uuid4()), lease_ticket=object())
        assert failure.value.code == "PAPER_BOOTSTRAP_CLOSE_NOT_FOUND"
        assert bootstrap._paper_application is None
        assert bootstrap._closed is False
    finally:
        bootstrap.close()
        lease.close()


class _ControlledBacktestTicket:
    backtest_id = "bt-controlled-close-01"
    request_key = "controlled-close-request-01"


class _ControlledBacktestRunner:
    """Only the bounded test worker is controlled; Workbench/Lease stay real."""

    def __init__(self):
        self.budget_client_factory = object()
        self.started = Event()
        self._state = "PREPARED"
        self._ticket = _ControlledBacktestTicket()

    def prepare_submission(self, **_kwargs):
        return self._ticket

    def commit_submission(self, ticket):
        assert ticket is self._ticket
        self._state = "RUNNING"
        return {
            "backtest_id": self._ticket.backtest_id,
            "status": "RUNNING",
            "request_key": self._ticket.request_key,
            "deduplicated": False,
            "evidence_label": "CONTROLLED/REPLAY",
        }

    def submission_status(self, ticket):
        assert ticket is self._ticket
        receipt = self.commit_submission(ticket) if self._state == "PREPARED" else {
            "backtest_id": self._ticket.backtest_id,
            "status": self._state,
            "request_key": self._ticket.request_key,
            "deduplicated": False,
            "evidence_label": "CONTROLLED/REPLAY",
        }
        return {"submission_status": "COMMITTED", "receipt": receipt}

    def abandon_submission(self, ticket):
        assert ticket is self._ticket
        self._state = "STOPPED"

    def run(self, backtest_id, *, stop_requested):
        assert backtest_id == self._ticket.backtest_id
        self.started.set()
        stop_requested.wait(5.0)
        self._state = "STOPPED"

    def status(self, backtest_id):
        assert backtest_id == self._ticket.backtest_id
        return {"status": self._state}

    def enforce_retention(self):
        return None


def test_controlled_real_runtime_lease_and_workbench_complete_bounded_close(
    tmp_path, monkeypatch
):
    """Exercise the published close chain with real Session/Ledger/Scheduler/Lease.

    The model-side backtest runner and source clock are controlled test inputs;
    no inference, market provider, or production profile is used.
    """
    from aq_next.paper_bootstrap import bootstrap_workbench_for
    from aq_next.paper_runtime_resources import build_product_runtime_resources
    from aq_next.persistence.ledger import ClockReading, PaperLedgerStore
    from aq_next.paper_scheduler import PaperScheduler
    from aq_next.paper_session import PaperSessionStore
    from aq_next.runtime import ApplicationRuntime
    from aq_next.workbench import Workbench

    profile = tmp_path / "controlled-temp-profile"
    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    point = datetime.now(timezone(timedelta(hours=8))).replace(microsecond=0)

    class ControlledClock:
        def __call__(self):
            return ClockReading(point, point, "CONTROLLED_TEMP_PROFILE")

    def resource_factory(profile_path, configuration, *, profile_lease):
        return build_product_runtime_resources(
            profile_path,
            configuration,
            profile_lease=profile_lease,
            clock_override=ControlledClock(),
            trusted_clock_ready_override=False,
        )

    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=resource_factory
    )
    workbench = bootstrap_workbench_for(bootstrap)
    runner = _ControlledBacktestRunner()
    try:
        workbench.execute(
            "initialize_account",
            {"command_key": "close-chain-init", "initial_cash": "100000.00"},
        )
        minimal = {
            "symbols": ["600519.SH"],
            "strategy_version": "paper-default@1",
            "model_name": "controlled-unavailable-model",
            "model_provider_id": "CONTROLLED_NO_MODEL_PROVIDER",
            "trading_days": [
                (point.date() + timedelta(days=1)).isoformat(),
                (point.date() + timedelta(days=2)).isoformat(),
            ],
            "data_binding_id": "CONTROLLED_TEMP_PROFILE",
            "clock_binding_id": "system-clock",
        }
        derived = workbench.execute(
            "derive_account_configuration", {"minimal": minimal}
        )["configuration"]
        workbench.execute(
            "configure_account",
            {"command_key": "close-chain-config", "configuration": derived},
        )
        workbench.execute("assemble_account", {"command_key": "close-chain-assemble"})
        opened = workbench.execute(
            "open_paper_application", {"command_key": "close-chain-open"}
        )
        assert opened["host_origin"] == "OPENED_NOW"

        app = bootstrap.paper_application
        assert type(app._runtime) is ApplicationRuntime
        assert type(app._runtime._ledger) is PaperLedgerStore
        assert type(app._runtime._session_store) is PaperSessionStore
        assert app._runtime._session_store._profile_lease is lease
        assert app._profile_lease is lease
        assert type(app._scheduler) is PaperScheduler
        assert app._runtime._session_metadata is not None

        original_read_ledger = app._runtime.read_ledger
        ledger_reads = []
        worker_record_ref = {"value": None}

        def read_ledger_with_trace():
            state = original_read_ledger()
            record = worker_record_ref["value"]
            thread = record.get("thread") if type(record) is dict else None
            ledger_reads.append({
                "state": state,
                "scheduler_thread_alive": bool(
                    app._scheduler_thread is not None and app._scheduler_thread.is_alive()
                ),
                "research_thread_alive": bool(
                    app._research_thread is not None and app._research_thread.is_alive()
                ),
                "workbench_thread_alive": bool(thread is not None and thread.is_alive()),
                "workbench_lease_scope": (
                    record.get("lease_scope_status") if type(record) is dict else None
                ),
                "scheduler_process_state": app._scheduler._process_state,
            })
            return state

        monkeypatch.setattr(app._runtime, "read_ledger", read_ledger_with_trace)
        assert app._runtime.read_ledger()["account_id"] == app._spec.account_id

        # Start the original pump/research workers in the user's paused state.
        # The controlled clock does not make the application model-ready.
        app.start_scheduler()
        assert app._scheduler_thread is not None
        assert app._scheduler_thread.is_alive()
        assert app._research_thread is not None
        assert app._research_thread.is_alive()

        # Create the original app-bound Workbench and launch its ordinary
        # admitted driver against a controlled runner. Its thread enters the
        # original ProfileLease operation and remains live until drain asks it
        # to stop.
        workbench.status()
        delegated = workbench._delegated_workbench
        assert type(delegated) is Workbench
        monkeypatch.setattr(delegated, "_backtest_runner", lambda: runner)
        workbench_drain_dtos = []
        original_drain_workers = delegated.drain_workers_bounded

        def drain_workers_with_trace(*, close_generation, deadline):
            result = original_drain_workers(
                close_generation=close_generation, deadline=deadline
            )
            workbench_drain_dtos.append(result.as_dict())
            return result

        monkeypatch.setattr(
            delegated, "drain_workers_bounded", drain_workers_with_trace
        )
        launched = workbench.execute(
            "backtest_run",
            {
                "symbols": ["600519"],
                "start_date": "2026-10-01",
                "end_date": "2026-10-02",
                "initial_cash": "10000.00",
                "clock_speed": 1,
            },
        )
        assert launched["backtest_id"] == runner._ticket.backtest_id
        assert runner.started.wait(2.0)
        worker_record = delegated._close_workers[runner._ticket.backtest_id]
        worker_record_ref["value"] = worker_record
        assert worker_record["lease_scope_status"] == "ACTIVE"
        assert worker_record["thread"].is_alive()

        paused = workbench.execute(
            "pause", {"command_key": "close-chain-user-pause"}
        )
        assert paused["runtime"]["new_enabled"] is False
        preclose_ledger = app._runtime.read_ledger()
        preclose_scheduler = app._scheduler.status()
        assert preclose_ledger["new_enabled"] is False
        assert preclose_scheduler["plan_state"] == "PAUSED"
        assert app._close_hint_matches(preclose_ledger, preclose_scheduler)
        session_anchor = app._runtime._session_store.verify_context(
            ledger_state=preclose_ledger,
            strategy_version=app._runtime._strategy_version,
            jobs_path=app._runtime._coordinator.jobs_path,
        )
        assert session_anchor == app._runtime._session_metadata

        close_id = str(uuid4())
        close_attempt_dtos = []
        attempt = bootstrap.begin_close_bounded(
            close_id=close_id, timeout_seconds=10.0
        )
        close_attempt_dtos.append(attempt.as_dict())
        if attempt.state != "READY_FOR_LEASE_RELEASE":
            attempt = bootstrap.begin_close_bounded(
                close_id=close_id, timeout_seconds=10.0
            )
            close_attempt_dtos.append(attempt.as_dict())
        assert attempt.state == "READY_FOR_LEASE_RELEASE", attempt.as_dict()
        assert attempt.pending_paper_orders == 0
        assert attempt.active_application_write_scopes == 0
        assert attempt.close_worker_alive is False
        assert attempt.resource_action_index == attempt.resource_action_count
        assert app._close_progress.pending_paper_orders == 0
        assert app._close_progress.state == "CLOSED"
        assert app._scheduler_thread.is_alive() is False
        assert app._research_thread.is_alive() is False
        assert app._scheduler._process_state == "EXITED"
        assert worker_record["thread"].is_alive() is False
        assert worker_record["lease_scope_status"] == "EXITED"
        assert runner.status(runner._ticket.backtest_id)["status"] == "STOPPED"
        assert app._resource_close_cursor.status(
            close_generation=app._close_generation
        ).state == "COMPLETE"
        final_ledger = app._runtime.read_ledger()
        orders = final_ledger.get("orders")
        assert type(orders) is dict
        assert all(
            order.get("state") not in {
                "ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED",
            }
            for order in orders.values()
        )
        assert len(ledger_reads) >= 3
        assert any(
            row["scheduler_thread_alive"] is False
            and row["research_thread_alive"] is False
            and row["workbench_thread_alive"] is False
            and row["workbench_lease_scope"] == "EXITED"
            and row["scheduler_process_state"] == "RUNNING"
            for row in ledger_reads
        )
        final_session_anchor = app._runtime._session_store.verify_context(
            ledger_state=final_ledger,
            strategy_version=app._runtime._strategy_version,
            jobs_path=app._runtime._coordinator.jobs_path,
        )
        assert final_session_anchor == app._runtime._session_metadata

        lease_attempt = lease.begin_close_bounded(
            close_id=close_id, timeout_seconds=5.0
        )
        assert lease_attempt.state == "READY_TO_RELEASE"
        assert lease_attempt.ticket is not None
        lease_ticket = lease_attempt.ticket
        released = lease.finish_close(lease_ticket)
        assert released.state == "RELEASED"
        assert released.close_id == close_id
        finished = bootstrap.finish_close_bounded(
            close_id=close_id, lease_ticket=lease_ticket
        )
        assert finished.state == "CLOSED"
        assert finished.pending_paper_orders == 0
        assert bootstrap._paper_application is None
        assert workbench_drain_dtos
        assert workbench_drain_dtos[-1]["state"] == "DRAINED"
        assert workbench_drain_dtos[-1]["running_threads"] == 0
        assert workbench_drain_dtos[-1]["unverified_scopes"] == 0

        def ledger_summary(row):
            state = row["state"]
            orders = state.get("orders") or {}
            pending = sum(
                1 for order in orders.values()
                if order.get("state") in {
                    "ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED",
                    "PARTIALLY_FILLED",
                }
            )
            return {
                "account_id": state.get("account_id"),
                "version": state.get("version"),
                "new_enabled": state.get("new_enabled"),
                "pending_orders": pending,
                "scheduler_thread_alive": row["scheduler_thread_alive"],
                "research_thread_alive": row["research_thread_alive"],
                "workbench_thread_alive": row["workbench_thread_alive"],
                "workbench_lease_scope": row["workbench_lease_scope"],
                "scheduler_process_state": row["scheduler_process_state"],
            }

        trace = {
            "schema": "AQN-CONTROLLED-BOOTSTRAP-CLOSE-TRACE/1",
            "evidence_type": "CONTROLLED_SOURCE",
            "close_id": close_id,
            "capability": {
                "generation_type": type(bootstrap._close_generation).__name__,
                "generation_matches_application": (
                    bootstrap._close_generation is app._close_generation
                ),
                "deadline_type": type(bootstrap._close_deadline).__name__,
                "deadline_matches_application": (
                    bootstrap._close_deadline is app._close_deadline
                ),
                "same_opaque_lease_ticket_forwarded": True,
            },
            "session_anchor": {
                "preclose_verified": session_anchor == app._runtime._session_metadata,
                "preclose_context": dict(session_anchor),
                "postclose_verified": final_session_anchor == app._runtime._session_metadata,
                "postclose_context": dict(final_session_anchor),
            },
            "ledger_reads": [ledger_summary(row) for row in ledger_reads],
            "close_attempts": close_attempt_dtos,
            "application_progress": app._close_progress.as_dict(),
            "workbench_drain": workbench_drain_dtos[-1],
            "resource_cursor": app._resource_close_cursor.status(
                close_generation=app._close_generation
            ).as_dict(),
            "lease_release": {
                "state": released.state,
                "close_id": released.close_id,
                "ticket_present": lease_ticket is not None,
                "bootstrap_state": finished.state,
            },
        }
        (tmp_path / "controlled-close-chain-trace.json").write_text(
            json.dumps(trace, indent=2, sort_keys=True, default=str) + "\n",
            encoding="utf-8",
        )
    finally:
        if not bootstrap._closed:
            # Ordinary cleanup remains valid when setup/assertions fail before
            # a bounded generation is established.
            try:
                bootstrap.close()
            except Exception:
                pass
        if getattr(lease, "_fd", -1) >= 0:
            lease.close()
