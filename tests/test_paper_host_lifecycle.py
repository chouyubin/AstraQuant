from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest

from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.paper_host_lifecycle import HostExitError
from aq_next.persistence.profile_lease import ProfileLease


HOST_KEYS = {
    "schema", "close_id", "state", "phase", "reason_code", "bootstrap",
    "lease_state", "route_state", "active_profile_handlers", "active_http_handlers",
    "host_worker_alive", "http_worker_alive", "remaining_seconds", "can_cancel", "can_retry", "host_services",
}


def test_owner_is_exact_and_unknown_profile_precondition_is_cancelable(tmp_path):
    from aq_next.desktop import start_host_exit_backend
    from aq_next.web import handler_for_bootstrap

    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    backend = owner = None
    foreign_profile = tmp_path / "foreign-profile"
    foreign_profile.mkdir()
    foreign_lease = ProfileLease.acquire(foreign_profile)
    try:
        with pytest.raises(ValueError, match="TRUSTED_HOST_EXIT_OWNER_REQUIRED"):
            handler_for_bootstrap(bootstrap, host_owner=object())
        with pytest.raises(HostExitError) as failure:
            start_host_exit_backend(bootstrap=bootstrap, profile_lease=foreign_lease)
        assert failure.value.code == "PAPER_HOST_EXIT_OWNER_BINDING_INVALID"
        backend, owner = start_host_exit_backend(bootstrap=bootstrap, profile_lease=lease)
        with pytest.raises(HostExitError) as failure:
            backend.close()
        assert failure.value.code == "PAPER_HOST_EXIT_CONFIRM_REQUIRED"
        assert backend.thread.is_alive()
        issued_owner = backend._host_exit_owner
        backend._host_exit_owner = None
        with pytest.raises(HostExitError) as failure:
            backend.close()
        assert failure.value.code == "PAPER_HOST_EXIT_CONFIRM_REQUIRED"
        backend._host_exit_owner = issued_owner
        initial = owner.host_exit_status()
        assert set(initial) == HOST_KEYS
        assert initial["schema"] == "AQN-PAPER-HOST-EXIT/1"
        assert initial["state"] == "OPEN"
        assert initial["route_state"] == "OPEN"
        assert initial["bootstrap"] is None
        assert initial["active_profile_handlers"] == 0

        original_thread_snapshot = backend.server.actual_request_threads
        backend.server.actual_request_threads = lambda: (object(),)
        unknown = owner.host_exit_status()
        assert unknown["active_profile_handlers"] is None
        assert unknown["active_http_handlers"] is None
        backend.server.actual_request_threads = original_thread_snapshot

        with pytest.raises(HostExitError) as failure:
            owner.request_host_exit(timeout_seconds=True)
        assert failure.value.code == "PAPER_HOST_EXIT_TIMEOUT_INVALID"
        for invalid_timeout in (float("nan"), float("inf"), 0, -1, 60.0001, "1"):
            with pytest.raises(HostExitError) as failure:
                owner.request_host_exit(timeout_seconds=invalid_timeout)
            assert failure.value.code == "PAPER_HOST_EXIT_TIMEOUT_INVALID"
        assert owner.host_exit_status()["close_id"] is None

        # Empty unopened profiles now close normally. An orphan journal is
        # actual unknown durable work and must retain the cancellable gate.
        (profile / "paper.sqlite3-wal").write_bytes(b"controlled-orphan-journal")
        blocked = owner.request_host_exit(timeout_seconds=2.0)
        close_id = blocked["close_id"]
        assert blocked["state"] == "BLOCKED_PRECONDITION"
        assert blocked["reason_code"] == "PAPER_PENDING_STATE_UNKNOWN"
        assert blocked["bootstrap"]["generation"] is None
        assert blocked["bootstrap"]["pending_paper_orders"] is None
        assert blocked["route_state"] == "OPEN"
        assert blocked["can_cancel"] is True
        cancelled = owner.cancel_before_generation(close_id=close_id)
        assert cancelled["state"] == "OPEN"
        assert cancelled["close_id"] is None
        assert cancelled["route_state"] == "OPEN"
        with pytest.raises(HostExitError) as failure:
            owner.retry_host_exit(close_id=str(uuid4()), timeout_seconds=1.0)
        assert failure.value.code == "PAPER_HOST_EXIT_CLOSE_ID_NOT_FOUND"
        with pytest.raises(HostExitError) as failure:
            owner.retry_host_exit(close_id="not-a-uuid", timeout_seconds=1.0)
        assert failure.value.code == "PAPER_HOST_EXIT_CLOSE_ID_INVALID"
    finally:
        if backend is not None:
            backend.server.shutdown()
            backend.thread.join(timeout=2.0)
            backend.server.server_close()
        bootstrap.close()
        lease.close()
        foreign_lease.close()

