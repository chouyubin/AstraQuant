from __future__ import annotations

from datetime import date, timedelta
import time
from types import SimpleNamespace
from uuid import uuid4

import pytest

from aq_next.desktop import start_host_exit_backend
from aq_next.paper_background_host import request_safe_host_exit
from aq_next.paper_bootstrap import (
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease


def _assemble_without_opening(bootstrap):
    workbench = bootstrap_workbench_for(bootstrap)
    workbench.execute(
        "initialize_account",
        {"command_key": "unopened-exit-init", "initial_cash": "100000.00"},
    )
    minimal = {
        "symbols": ["600519.SH"],
        "strategy_version": "paper-default@1",
        "model_name": "controlled-unavailable-model",
        "model_provider_id": "CONTROLLED_NO_MODEL_PROVIDER",
        "trading_days": [
            (date.today() + timedelta(days=30)).isoformat(),
            (date.today() + timedelta(days=31)).isoformat(),
        ],
        "data_binding_id": "CONTROLLED_UNOPENED_HOST_EXIT",
        "clock_binding_id": "system-clock",
    }
    configuration = workbench.execute(
        "derive_account_configuration", {"minimal": minimal},
    )["configuration"]
    workbench.execute(
        "configure_account",
        {"command_key": "unopened-exit-configure", "configuration": configuration},
    )
    workbench.execute(
        "assemble_account", {"command_key": "unopened-exit-assemble"},
    )
    assert bootstrap.paper_application is None
    assert bootstrap._paper_runtime_open_state == "NOT_OPENED"


@pytest.mark.parametrize("assembled", [False, True], ids=["fresh-bootstrap", "assembled-account"])
def test_host_exit_releases_original_lease_when_paper_runtime_was_never_opened(
    tmp_path, assembled,
):
    profile = tmp_path / ("assembled-profile" if assembled else "fresh-profile")
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    backend = owner = None
    try:
        if assembled:
            _assemble_without_opening(bootstrap)
        assert bootstrap._paper_application is None
        assert bootstrap._paper_resources is None
        assert bootstrap._partial_resource_close_cursor is None

        backend, owner = start_host_exit_backend(
            bootstrap=bootstrap, profile_lease=lease,
        )
        csrf = backend.server.RequestHandlerClass._aqn_csrf_token
        result = request_safe_host_exit(
            backend.url, csrf, timeout_seconds=8.0,
        )
        assert result.get("reason_code") not in {
            "PAPER_CONTROL_REQUIRED", "PAPER_USER_INTENT_UNKNOWN",
            "PAPER_PENDING_STATE_UNKNOWN", "PAPER_ORDERS_PENDING",
        }, result

        deadline = time.monotonic() + 8.0
        status = owner.host_exit_status()
        while status["state"] != "CLOSED" and time.monotonic() < deadline:
            time.sleep(0.02)
            status = owner.host_exit_status()

        attempt = status.get("bootstrap") or {}
        assert status["state"] == "CLOSED", (
            status.get("state"), status.get("reason_code"),
            attempt.get("state"), attempt.get("phase"),
            attempt.get("reason_code"), attempt.get("pending_paper_orders"),
            attempt.get("close_worker_alive"), attempt.get("application_state"),
            attempt.get("resources_state"),
        )
        assert status["lease_state"] == "RELEASED"
        assert status["route_state"] == "DRAINED"
        assert status["active_profile_handlers"] == 0
        assert status["active_http_handlers"] == 0
        assert status["bootstrap"]["state"] == "CLOSED"
        assert status["bootstrap"]["application_state"] == "ABSENT"
        assert status["bootstrap"]["resources_state"] == "ABSENT"
        assert status["bootstrap"]["pending_paper_orders"] == 0
        assert bootstrap._paper_application is None
        assert lease._fd == -1
        assert not backend.thread.is_alive()
    finally:
        if backend is not None and backend.thread.is_alive():
            backend.server.shutdown()
            backend.thread.join(timeout=2.0)
            backend.server.server_close()
        if lease._fd >= 0:
            if bootstrap._close_generation is None:
                bootstrap.close()
            if lease._fd >= 0:
                lease.close()


def test_unopened_host_exit_stays_blocked_for_pending_orders_or_unknown_state(
    tmp_path, monkeypatch,
):
    profile = tmp_path / "pending-order-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    try:
        bootstrap.initialize_account(
            command_key="pending-order-init", initial_cash="100000.00",
        )
        monkeypatch.setattr(
            PaperLedgerStore,
            "snapshot",
            lambda _store: {
                "read_enabled": True,
                "hard_lock": False,
                "timing_pending": [],
                "orders": {"order-1": {"state": "ACCEPTED"}},
            },
        )
        pending = bootstrap.begin_close_bounded(
            close_id=str(uuid4()), timeout_seconds=1.0,
        )
        assert pending.state == "BLOCKED_PRECONDITION"
        assert pending.reason_code == "PAPER_ORDERS_PENDING"
        assert pending.pending_paper_orders == 1
        assert pending.generation is None

        monkeypatch.setattr(
            PaperLedgerStore, "snapshot", lambda _store: {"unexpected": True},
        )
        unknown = bootstrap.begin_close_bounded(
            close_id=str(uuid4()), timeout_seconds=1.0,
        )
        assert unknown.state == "BLOCKED_PRECONDITION"
        assert unknown.reason_code == "PAPER_PENDING_STATE_UNKNOWN"
        assert unknown.pending_paper_orders is None
        assert unknown.generation is None
    finally:
        if lease._fd >= 0:
            bootstrap.close()
            lease.close()


def test_unopened_host_exit_waits_for_workbench_drain_then_retries_same_owner(tmp_path):
    profile = tmp_path / "workbench-drain-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)

    class DelayedDrain:
        pending = True
        calls = 0

        def drain_workers_bounded(self, *, close_generation, deadline):
            assert close_generation is bootstrap._close_generation
            assert deadline is bootstrap._close_deadline
            self.calls += 1
            return SimpleNamespace(
                state="BUSY" if self.pending else "DRAINED",
                reason_code="BACKTEST_WORKERS_ACTIVE" if self.pending else None,
            )

    worker_owner = DelayedDrain()
    bootstrap._close_workbench = SimpleNamespace(_delegated_workbench=worker_owner)
    backend = owner = None
    try:
        backend, owner = start_host_exit_backend(
            bootstrap=bootstrap, profile_lease=lease,
        )
        csrf = backend.server.RequestHandlerClass._aqn_csrf_token
        first = request_safe_host_exit(
            backend.url, csrf, timeout_seconds=4.0,
        )
        assert first["state"] == "BUSY", first
        assert first["bootstrap"]["reason_code"] == "BACKTEST_WORKERS_ACTIVE"
        assert lease._fd >= 0
        assert worker_owner.calls == 1

        worker_owner.pending = False
        retried = request_safe_host_exit(
            backend.url, csrf, timeout_seconds=8.0,
        )
        assert retried.get("reason_code") != "BACKTEST_WORKERS_ACTIVE", retried

        deadline = time.monotonic() + 8.0
        status = owner.host_exit_status()
        while status["state"] != "CLOSED" and time.monotonic() < deadline:
            time.sleep(0.02)
            status = owner.host_exit_status()
        assert status["state"] == "CLOSED", status
        assert status["lease_state"] == "RELEASED"
        assert worker_owner.calls == 2
        assert lease._fd == -1
    finally:
        if backend is not None and backend.thread.is_alive():
            backend.server.shutdown()
            backend.thread.join(timeout=2.0)
            backend.server.server_close()
        if lease._fd >= 0 and bootstrap._close_generation is None:
            bootstrap._close_workbench = None
            bootstrap.close()
            lease.close()


@pytest.mark.parametrize(
    ("runtime_state", "application", "resources", "partial_cursor", "reason"),
    [
        ("OPEN", object(), None, None, "PAPER_CONTROL_REQUIRED"),
        ("PARTIAL", None, None, object(), "PAPER_USER_INTENT_UNKNOWN"),
        ("UNKNOWN", None, None, None, "PAPER_USER_INTENT_UNKNOWN"),
        ("NOT_OPENED", None, object(), None, "PAPER_USER_INTENT_UNKNOWN"),
    ],
)
def test_open_partial_or_unknown_runtime_states_cannot_use_unopened_close_path(
    tmp_path, runtime_state, application, resources, partial_cursor, reason,
):
    profile = tmp_path / f"blocked-{runtime_state.lower()}-{uuid4().hex[:8]}"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    try:
        bootstrap._paper_runtime_open_state = runtime_state
        bootstrap._paper_application = application
        bootstrap._paper_resources = resources
        bootstrap._partial_resource_close_cursor = partial_cursor
        attempt = bootstrap.begin_close_bounded(
            close_id=str(uuid4()), timeout_seconds=1.0,
        )
        assert attempt.state == "BLOCKED_PRECONDITION"
        assert attempt.reason_code == reason
        assert attempt.generation is None
    finally:
        bootstrap._paper_application = None
        bootstrap._paper_resources = None
        bootstrap._partial_resource_close_cursor = None
        if lease._fd >= 0:
            bootstrap.close()
            lease.close()
