"""Controlled shutdown seams; no running product account or external service."""
from threading import Event, Thread
from types import SimpleNamespace
from uuid import uuid4

import pytest

from aq_next.notification_sources import AccountNotificationSources
from aq_next.paper_background_host import BackgroundHostPreferences
from aq_next.paper_host_lifecycle import _issue_host_exit_owner, _HOST_OWNER_ISSUER, _Deadline
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.profile_lease import ProfileLease
from test_close_available_notification_sources import center, host_for, adapter, page


def forbidden(*_args, **_kwargs):
    raise AssertionError("closing must not start another read, claim, or commit")


def test_blocked_source_return_after_stop_does_not_start_continuation_or_ingest(center, monkeypatch):
    entered, release = Event(), Event()
    calls = []
    def read(_self, cursor):
        calls.append(cursor)
        if len(calls) != 1:
            forbidden()
        entered.set()
        assert release.wait(3)
        return {"session_id": "original-session", "events": [], "next_cursor": "new-cursor"}
    _, app, _, _ = adapter(page())
    host = host_for(app, center)
    monkeypatch.setattr(AccountNotificationSources, "close_available_page", read)
    monkeypatch.setattr(center, "source_cursor", lambda _name: "retained-cursor")
    monkeypatch.setattr(center, "ingest_close_available_notifications", forbidden)
    worker = Thread(target=host._poll_notification_sources, args=("close_available",), daemon=True)
    host._notification_source_threads["close_available"] = worker
    worker.start()
    try:
        assert entered.wait(2)
        assert host.close(timeout_seconds=0.05) == {
            "state": "BUSY", "error": "HOST_NOTIFICATION_SOURCE_WORKER_ACTIVE", "source": "close_available"}
        assert not host._platform.closed
        center._lease.assert_owner()
        release.set()
        worker.join(2)
        assert not worker.is_alive() and calls == [None]
        assert host.close(timeout_seconds=0.2)["state"] == "CLOSED"
        center._lease.assert_owner()  # Host services do not release the profile Lease.
    finally:
        release.set()
        worker.join(2)


@pytest.mark.parametrize(("source", "reader"), [
    ("strategy_optimization", "strategy_pending_page"),
    ("risk_policy", "risk_policy_pending"),
    ("team_recovery", "team_recovery_events"),
    ("research_followup", "research_followup_events"),
])
def test_returning_source_respects_stop_before_next_read_or_commit(center, monkeypatch, source, reader):
    _, app, _, _ = adapter(page())
    host = host_for(app, center)
    monkeypatch.setattr(center, "source_cursor", lambda _name: "retained-cursor")
    monkeypatch.setattr(center, "ingest_source_notifications", forbidden)
    monkeypatch.setattr(center, "ingest_research_followup_notifications", forbidden)
    def read(*_args):
        host._stop.set()
        return {"events": [], "next_cursor": "new-cursor"} if source == "strategy_optimization" else []
    monkeypatch.setattr(AccountNotificationSources, reader, read)
    host._poll_notification_sources(source)
    assert host._stop.is_set()


def test_shutdown_does_not_claim_new_delivery_batch(center, monkeypatch):
    _, app, _, _ = adapter(page())
    host = host_for(app, center)
    host._stop.set()
    monkeypatch.setattr(center, "claim_windows_dispatches", forbidden)
    monkeypatch.setattr(center, "suppress_pending_windows", forbidden)
    assert host._dispatch_notification_items(center, True) is False
    assert host._dispatch_notification_items(center, False) is False


@pytest.mark.parametrize(("error", "source"), [
    ("HOST_NOTIFICATION_DISPATCH_WORKER_ACTIVE", None),
    ("HOST_SERVICES_OPERATION_ACTIVE", None),
    ("HOST_NOTIFICATION_SOURCE_WORKER_ACTIVE", "close_available"),
])
def test_original_exit_driver_exposes_busy_dependency_and_retains_lease(tmp_path, monkeypatch, error, source):
    with ProfileLease.acquire(tmp_path / "exit-profile") as lease:
        bootstrap = create_bootstrap_application(lease.profile_root, lease)
        try:
            owner = _issue_host_exit_owner(bootstrap, lease, _issuer=_HOST_OWNER_ISSUER)
            close_id = str(uuid4())
            owner._close_id = close_id
            owner._counts = lambda: (0, 0)
            owner._join_profile_handlers = lambda _deadline: True
            ready = SimpleNamespace(state="READY_FOR_LEASE_RELEASE", generation=object(),
                close_worker_alive=False, pending_paper_orders=0, active_bootstrap_calls=0,
                active_application_write_scopes=0, resources_state="ABSENT", as_dict=lambda: {})
            owner._bootstrap_attempt = lambda _close_id: ready
            monkeypatch.setattr(bootstrap, "begin_close_bounded", lambda **_kwargs: ready)
            monkeypatch.setattr(lease, "begin_close_bounded", forbidden)
            owner._host_preferences_service = SimpleNamespace(close=lambda **_kwargs: {
                "state": "BUSY", "error": error, "source": source, "runtime": "private-not-projected"})
            owner._run_host_exit(close_id, _Deadline.from_timeout(1))
            status = owner._status_dict()
            assert status["state"] == "BUSY" and status["phase"] == "LEASE_DRAIN"
            assert status["reason_code"] == error
            assert status["host_services"] == {"state": "BUSY", "error": error, "source": source}
            assert status["can_retry"] is True and status["lease_state"] == "NOT_STARTED"
            lease.assert_owner()
        finally:
            bootstrap.close()
