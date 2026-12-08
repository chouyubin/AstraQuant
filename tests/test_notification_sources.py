from __future__ import annotations

from datetime import datetime, timezone
import threading
from types import SimpleNamespace

from aq_next.notification_sources import AccountNotificationSources
from aq_next.paper_background_host import BackgroundHostPreferences


class _OptimizationService:
    _account_id = "account-a"

    def __init__(self):
        self.snapshots = {
            "ready-batch": {
                "account_id": "account-a",
                "batch_id": "ready-batch",
                "status": "WAITING_FOR_APPROVAL",
                "selected_preset_digest": None,
                "intervals": [{"interval_id": "interval-1"}],
                "candidates": [{"results": [{"status": "COMPLETED", "data_gap": []}]}],
                "title": "model output that must not escape",
            },
            "incomplete-batch": {
                "account_id": "account-a",
                "batch_id": "incomplete-batch",
                "status": "WAITING_FOR_APPROVAL",
                "selected_preset_digest": None,
                "intervals": [{"interval_id": "interval-1"}],
                "candidates": [{"results": [{"status": "RUNNING", "data_gap": None}]}],
            },
        }

    def list_batches_page(self, request):
        assert request == {"cursor": "cursor-in", "limit": 8}
        return {
            "account_id": "account-a",
            "integrity_status": "VERIFIED",
            "items": [
                {"batch_id": "ready-batch", "status": "WAITING_FOR_APPROVAL", "selected": False,
                 "integrity_status": "VERIFIED"},
                {"batch_id": "incomplete-batch", "status": "WAITING_FOR_APPROVAL", "selected": False,
                 "integrity_status": "VERIFIED"},
                {"batch_id": "running-batch", "status": "RUNNING", "selected": False,
                 "integrity_status": "VERIFIED"},
                {"batch_id": "selected-batch", "status": "WAITING_FOR_APPROVAL", "selected": True,
                 "integrity_status": "VERIFIED"},
            ],
            "next_cursor": "cursor-out",
            "has_more": True,
        }

    def status(self, batch_id):
        return self.snapshots[batch_id]


def test_strategy_source_notifies_only_complete_pending_approval(monkeypatch):
    service = _OptimizationService()
    workbench = SimpleNamespace(_strategy_optimization_service=lambda: service)
    bootstrap_workbench = SimpleNamespace(
        _workbench_for_current_state=lambda: workbench,
    )
    monkeypatch.setattr(
        "aq_next.paper_bootstrap.bootstrap_workbench_for",
        lambda application: bootstrap_workbench,
    )
    sources = AccountNotificationSources(object(), "account-a")

    page = sources.strategy_pending_page("cursor-in")

    assert page == {
        "events": [{
            "generation": "strategy-optimization:ready-batch",
            "event_id": 1,
            "type": "STRATEGY_CANDIDATE_PENDING",
        }],
        "next_cursor": "cursor-out",
        "has_more": True,
    }
    assert "model output that must not escape" not in repr(page)


def test_risk_source_reads_only_bound_pending_approval():
    class _RiskStore:
        def activation_status(self, account_id):
            assert account_id == "account-a"
            return {
                "pending": {
                    "approval_id": "approval-123",
                    "status": "PENDING",
                    "candidate_risk_policy_version": 7,
                },
            }

    application = SimpleNamespace(paper_application=SimpleNamespace(
        _risk_components={"account_id": "account-a", "risk_store": _RiskStore()},
    ))
    events = AccountNotificationSources(application, "account-a").risk_policy_pending()
    assert len(events) == 1
    assert events[0]["event_id"] == 7
    assert events[0]["type"] == "RISK_POLICY_APPROVAL_PENDING"
    assert events[0]["generation"].startswith("risk-policy:")


def _team_application(projection):
    scheduler = SimpleNamespace(team_recovery_status=lambda: projection)
    paper_application = SimpleNamespace(
        spec=SimpleNamespace(account_id="account-a"),
        _scheduler=scheduler,
    )
    return SimpleNamespace(paper_application=paper_application)


def test_team_source_notifies_recorded_resume_and_failure_only():
    sources = AccountNotificationSources
    resumed = {
        "status": "RESUMED",
        "subject": None,
        "attempt": {"attempt_id": "attempt-1", "attempt_number": 2, "status": "RESUMED"},
        "notification": {"subject_id": "subject-1", "status": "RESUMED"},
    }
    failed = {
        "status": "WAITING",
        "subject": {"subject_id": "subject-1"},
        "attempt": {"attempt_id": "attempt-2", "attempt_number": 3, "status": "FAILED"},
        "notification": {"subject_id": "subject-1", "status": "STAY_STOPPED"},
    }
    recommended = {
        "status": "RESUME_RECOMMENDED",
        "subject": {"subject_id": "subject-1"},
        "attempt": {"attempt_id": "attempt-3", "attempt_number": 4, "status": "RESUME_RECOMMENDED"},
        "notification": {"subject_id": "subject-1", "status": "RESUME_RECOMMENDED"},
    }

    resume_event = sources(_team_application(resumed), "account-a").team_recovery_events()
    failure_event = sources(_team_application(failed), "account-a").team_recovery_events()
    recommended_event = sources(_team_application(recommended), "account-a").team_recovery_events()
    empty_event = sources(_team_application({
        "status": "INACTIVE", "subject": None, "attempt": None, "notification": None,
    }), "account-a").team_recovery_events()

    assert resume_event[0]["type"] == "TEAM_RECOVERY_RESUMED"
    assert resume_event[0]["event_id"] == 2
    assert failure_event[0]["type"] == "TEAM_RECOVERY_ATTEMPT_FAILED"
    assert failure_event[0]["event_id"] == 3
    assert recommended_event == []
    assert empty_event == []


def test_host_auxiliary_source_failure_is_isolated_and_reported(monkeypatch):
    class _Center:
        def source_cursor(self, name):
            assert name == "strategy_optimization"
            return None

        def ingest_source_notifications(self, events, **kwargs):
            return {"ingested_count": 0}

    host = object.__new__(BackgroundHostPreferences)
    host._guard = threading.RLock()
    host._application = object()
    host._notification_center_account_id = "account-a"
    host._notification_clock = lambda: datetime.now(timezone.utc)
    host._store = SimpleNamespace(read=lambda: {"desired": {"windows_notifications": False}})
    host._notification_source_states = {
        name: {"state": "STARTING", "error": None, "updated_at": None}
        for name in ("strategy_optimization", "risk_policy", "team_recovery")
    }
    host._ensure_notification_center = lambda: _Center()

    def fail_strategy(self, cursor):
        raise RuntimeError("STRATEGY_SOURCE_NOT_READY")

    monkeypatch.setattr(AccountNotificationSources, "strategy_pending_page", fail_strategy)
    monkeypatch.setattr(AccountNotificationSources, "risk_policy_pending", lambda self: [])
    monkeypatch.setattr(AccountNotificationSources, "team_recovery_events", lambda self: [])

    host._poll_notification_sources()

    assert host._notification_source_states["strategy_optimization"]["state"] == "ERROR"
    assert host._notification_source_states["strategy_optimization"]["error"] == "NOTIFICATION_SOURCE_UNAVAILABLE"
    assert host._notification_source_states["risk_policy"]["state"] == "READY"
    assert host._notification_source_states["team_recovery"]["state"] == "READY"


def test_unbound_host_toasts_warn_recoverable_error_by_event_type():
    class _Store:
        def __init__(self):
            self.cursor = {"generation": "unbound-generation", "event_id": 0}

        def read(self):
            return {
                "desired": {"windows_notifications": True},
                "notification_cursor": dict(self.cursor),
            }

        def advance_notification_cursor(self, *, generation, event_id):
            self.cursor = {"generation": generation, "event_id": event_id}

    class _Stream:
        def query(self, *, since_event_id, generation, limit):
            assert (since_event_id, generation, limit) == (0, "unbound-generation", 100)
            return {
                "generation": "unbound-generation",
                "latest_event_id": 2,
                "events": [
                    {"event_id": 1, "type": "SCHEDULE_TASK_FINISHED", "severity": "WARN"},
                    {"event_id": 2, "type": "ERROR_RECOVERABLE", "severity": "WARN"},
                ],
            }

    class _Platform:
        def __init__(self):
            self.calls = []

        def notify(self, *args):
            self.calls.append(args)
            return {"state": "sent"}

    host = object.__new__(BackgroundHostPreferences)
    host._guard = threading.RLock()
    host._store = _Store()
    host._platform = _Platform()
    host._stream_state = "STARTING"
    host._stream_error = None

    host._poll_unbound_notifications(_Stream())

    assert len(host._platform.calls) == 1
    assert host._platform.calls[0][0] == host._notification_id("unbound-generation", 2)
    assert host._store.cursor == {"generation": "unbound-generation", "event_id": 2}
    assert host._stream_state == "READY"
