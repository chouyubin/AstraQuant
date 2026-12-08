"""New consumer seams; raw temporary stores, no Bootstrap/product account startup."""
from copy import deepcopy
from datetime import datetime, timezone
from threading import Condition, Event, RLock
from types import SimpleNamespace

import pytest

from aq_next.notification_sources import AccountNotificationSources, NotificationSourceError
from aq_next.notifications import AccountNotificationCenter, NotificationCenterError
from aq_next.paper_background_host import BackgroundHostPreferences, _NOTIFICATION_SOURCE_NAMES
from aq_next.paper_scheduler import PaperScheduler
from aq_next.research.team_binding import MODEL_ROLE_IDS
from test_research_followup_notification_snapshot import ACCOUNT, CONFIG, SCHEMA, owned_app


NOW = datetime(2026, 10, 25, 1, tzinfo=timezone.utc)


def checkpoint(report, cursor=1):
    return {"next_run_at": "2026-10-25T09:10:00+08:00", "cursor": cursor,
            "report": report, "observation_state": None}


def saved(*limitations):
    return {"status": "SAVED", "snapshot_id": "durable-source-snapshot",
            "snapshot_content_hash": "c" * 64,
            "knowledge_cutoff": "2026-10-25T09:00:00+08:00",
            "limitations": list(limitations)}


def completed():
    return {"status": "LIMITED_ANALYSIS", "state": "COMPLETED",
            "role_views": [{"role_id": role, "status": "LIMITED_ANALYSIS", "error_code": None}
                           for role in MODEL_ROLE_IDS],
            "unexecuted_roles": [], "limitations": ["NOT_FULL_RESEARCH", "NOT_EXECUTION_QUALIFIED"]}


def snapshot(report, *, kind="SOURCE_REFRESH"):
    return {"schema_id": SCHEMA, "account_id": ACCOUNT, "configuration_digest": CONFIG,
            "plan_state": "ACTIVE", "emergency_stop": False,
            "checkpoints": {key: checkpoint(report) if key == kind else None
                            for key in ("SOURCE_REFRESH", "ANALYSIS_ONLY")}}


def adapter(value):
    app = SimpleNamespace(spec=SimpleNamespace(account_id=ACCOUNT, account_configuration_digest=CONFIG),
                          read_research_followup_notifications=lambda: deepcopy(value))
    bootstrap = SimpleNamespace(paper_application=app)
    return AccountNotificationSources(bootstrap, ACCOUNT), app, bootstrap


class Platform:
    def __init__(self):
        self.calls = []
        self.delivered = Event()
        self.closed = False

    def apply_preferences(self, *_args, **_kwargs):
        return {}

    def notify(self, *args):
        self.calls.append(args)
        self.delivered.set()
        return {"state": "sent"}

    def close(self):
        self.closed = True
        return self.status()

    def status(self):
        return {"closed": self.closed}


def host_for(app, center, *, windows=True):
    # Only the existing notification loops are exercised, with no issued
    # Bootstrap, financial owner or model/source service construction.
    host = object.__new__(BackgroundHostPreferences)
    host._application = SimpleNamespace(paper_application=app)
    host._guard = RLock()
    host._operation_lock = RLock()
    host._stop = Event()
    host._poll_interval = 0.05
    host._notification_clock = lambda: NOW
    host._notification_center_account_id = ACCOUNT
    host._notification_center_error = None
    host._ensure_notification_center = lambda: center
    host._store = SimpleNamespace(
        read=lambda: {"desired": {"windows_notifications": windows}},
        read_notification_config=lambda: {"digest_interval_minutes": 30})
    host._platform = Platform()
    host._started = host._closing = host._closed = False
    host._start_error = host._stream_error = host._notification_dispatch_error = None
    host._stream_state = host._notification_dispatch_state = "STARTING"
    host._thread = host._notification_dispatch_thread = None
    host._review_thread = host._backup_thread = host._strategy_summary_thread = None
    host._review_schedule = host._backup_schedule = host._strategy_summary_schedule = None
    host._backup_prepare_inflight = 0
    host._backup_prepare_condition = Condition(host._guard)
    host._notification_source_threads = {}
    host._notification_source_states = {
        name: {"state": "STARTING", "error": None, "updated_at": None}
        for name in _NOTIFICATION_SOURCE_NAMES}
    host._start_profile_backup_schedule = lambda: None
    host._start_account_review_schedule = lambda: None
    host._start_strategy_summary_schedule = lambda: None
    host.status = lambda: {"state": "CONTROLLED"}
    return host


def items(center):
    return center.list_notifications(limit=100)["items"]


@pytest.mark.parametrize("initial_code", [
    "ANALYSIS_SOURCE_TRUSTED_CLOCK_REQUIRED", "ANALYSIS_SOURCE_REFRESH_UNAVAILABLE",
    "ANALYSIS_SOURCE_ENTITLEMENT_PREFLIGHT_REQUIRED", "ANALYSIS_SOURCE_ENTITLEMENT_NOT_READY",
    "ANALYSIS_SOURCE_ENTITLEMENT_CHANGED", "ANALYSIS_SOURCE_DATA_USAGE_OWNER_REQUIRED",
    "ANALYSIS_SOURCE_DATA_USAGE_NOT_READY",
])
def test_original_journal_to_host_center_partial_recovery_and_cold_dedup(owned_app, monkeypatch, initial_code):
    app, scheduler, lease, calls = owned_app
    center = AccountNotificationCenter(lease.profile_root, lease, ACCOUNT)
    host = host_for(app, center)

    def forbidden(*_args, **_kwargs):
        pytest.fail("consumer must not probe status, fetch sources or invoke model work")

    monkeypatch.setattr(app, "status", forbidden)
    monkeypatch.setattr(app, "_research_observation_clock", forbidden)
    monkeypatch.setattr(app, "_run_source_refresh_if_due", forbidden)
    monkeypatch.setattr(scheduler, "status", forbidden)
    for cursor in (1, 2):
        scheduler.record_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG, checkpoint({
            "status": "BACKOFF", "reason_code": initial_code,
            "limitations": ["MODEL_INPUT_RIGHTS_UNVERIFIED"]}, cursor))
        host._poll_notification_sources("research_followup")
        assert len(items(center)) == 2
        assert host._notification_source_states["research_followup"]["state"] == "READY"
    assert host._dispatch_notification_items(center, True) is False
    assert len(host._platform.calls) == 2

    scheduler.record_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG,
                                      checkpoint(saved("MODEL_INPUT_RIGHTS_UNVERIFIED"), 3))
    host._poll_notification_sources("research_followup")
    assert len(items(center)) == 3
    recovery = items(center)[0]
    assert recovery["source_events"][0]["type"] == "RESEARCH_SOURCE_RECOVERED"
    assert initial_code in recovery["message"]
    assert "不代表完整研究、数据授权或交易已就绪" in recovery["message"]
    assert host._dispatch_notification_items(center, True) is False
    assert len(host._platform.calls) == 3

    scheduler.close()
    reopened = PaperScheduler.open(lease.profile_root, profile_lease=lease, runner=forbidden)
    app._scheduler = reopened
    try:
        cold_center = AccountNotificationCenter(lease.profile_root, lease, ACCOUNT)
        host._ensure_notification_center = lambda: cold_center
        host._poll_notification_sources("research_followup")
        assert len(items(cold_center)) == 3
        assert host._dispatch_notification_items(cold_center, True) is False
        assert len(host._platform.calls) == 3
        reopened.record_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG, checkpoint({
            "status": "BACKOFF", "reason_code": initial_code,
            "limitations": ["MODEL_INPUT_RIGHTS_UNVERIFIED"]}, 4))
        host._poll_notification_sources("research_followup")
        assert len(items(cold_center)) == 4
        assert initial_code in items(cold_center)[0]["message"]
        assert items(cold_center)[0]["source_events"][0]["type"] == "RESEARCH_SOURCE_BLOCKED"
        assert calls == []
    finally:
        reopened.close()


def test_quiet_control_and_running_observations_never_clear_existing_issue(owned_app):
    app, scheduler, lease, _ = owned_app
    center = AccountNotificationCenter(lease.profile_root, lease, ACCOUNT)
    host = host_for(app, center, windows=False)
    scheduler.record_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG, checkpoint({
        "status": "BACKOFF", "reason_code": "FREE_DATA_OPERATION_TIMEOUT"}))
    host._poll_notification_sources("research_followup")
    before = center.path.read_bytes()
    for cursor, status in enumerate(("PAUSE", "PAUSED", "STOP", "STOPPED", "WAITING", "RUNNING",
                                    "NOT_CHECKED", "LIMITED_ANALYSIS_WAITING"), 2):
        scheduler.record_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG, checkpoint({
            "status": status, "reason_code": "FREE_DATA_OPERATION_TIMEOUT"}, cursor))
        host._poll_notification_sources("research_followup")
        assert center.path.read_bytes() == before
    scheduler.record_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG, checkpoint(saved(), 12))
    scheduler.control("quiet-pause", "PAUSE")
    host._poll_notification_sources("research_followup")
    assert center.path.read_bytes() == before
    scheduler.assert_emergency_stop("quiet-stop", "controlled notification check")
    host._poll_notification_sources("research_followup")
    assert center.path.read_bytes() == before
    assert host._dispatch_notification_items(center, False) is False
    assert host._platform.calls == []
    assert items(center)[0]["windows_delivery"] == "SUPPRESSED"
    assert "退避" in items(center)[0]["message"]


def test_model_failure_complete_and_remaining_permission_use_persisted_report(owned_app):
    app, scheduler, lease, _ = owned_app
    center = AccountNotificationCenter(lease.profile_root, lease, ACCOUNT)
    host = host_for(app, center)
    report = completed()
    report["state"] = "PARTIAL"
    report["role_views"][0].update(status="FAILED", error_code="LIMITED_ANALYSIS_ROLE_FAILED")
    scheduler.record_research_followup("ANALYSIS_ONLY", ACCOUNT, CONFIG, checkpoint(report))
    host._poll_notification_sources("research_followup")
    assert len(items(center)) == 1 and "模型角色未完成" in items(center)[0]["message"]
    report = completed()
    report["limitations"].append("MODEL_INPUT_RIGHTS_UNVERIFIED")
    scheduler.record_research_followup("ANALYSIS_ONLY", ACCOUNT, CONFIG, checkpoint(report, 2))
    host._poll_notification_sources("research_followup")
    # Five successful roles resolve their former failure; input permission is
    # independent and remains blocked instead of requiring full qualification.
    assert len(items(center)) == 3
    recovery = [row for row in items(center)
                if row["source_events"][0]["type"] == "RESEARCH_ANALYSIS_RECOVERED"]
    assert len(recovery) == 1 and "LIMITED_ANALYSIS_ROLE_FAILED" in recovery[0]["message"]
    scheduler.record_research_followup("ANALYSIS_ONLY", ACCOUNT, CONFIG, checkpoint(completed(), 3))
    host._poll_notification_sources("research_followup")
    assert len(items(center)) == 4
    assert sum(row["source_events"][0]["type"] == "RESEARCH_ANALYSIS_RECOVERED" for row in items(center)) == 2
    source, _, _ = adapter(snapshot(completed(), kind="ANALYSIS_ONLY"))
    assert source.research_followup_events()[0]["state"] == "RECOVERED"


def test_saved_partial_source_keeps_current_acquisition_blocker_and_model_rights(owned_app):
    _, _, lease, _ = owned_app
    center = AccountNotificationCenter(lease.profile_root, lease, ACCOUNT)
    value = snapshot({"status": "BACKOFF", "reason_code": "FREE_DATA_OPERATION_TIMEOUT"})
    source, _, _ = adapter(value)
    center.ingest_research_followup_notifications(source.research_followup_events(), now=NOW, windows_enabled=False)
    value["checkpoints"]["SOURCE_REFRESH"] = checkpoint(saved(
        "FREE_DATA_OPERATION_TIMEOUT", "MODEL_INPUT_RIGHTS_UNVERIFIED", "SOURCE_AUTHENTICITY_UNVERIFIED"), 2)
    events = source.research_followup_events()
    assert "FREE_DATA_OPERATION_TIMEOUT" not in events[0]["resolved_reason_codes"]
    assert 32 < len(events[0]["resolved_reason_codes"]) <= 64
    center.ingest_research_followup_notifications(events, now=NOW, windows_enabled=False)
    assert len(items(center)) == 3
    assert all(row["source_events"][0]["type"] == "RESEARCH_SOURCE_BLOCKED" for row in items(center))
    value["checkpoints"]["SOURCE_REFRESH"] = checkpoint(saved(
        "MODEL_INPUT_RIGHTS_UNVERIFIED", "SOURCE_AUTHENTICITY_UNVERIFIED"), 3)
    center.ingest_research_followup_notifications(source.research_followup_events(), now=NOW, windows_enabled=False)
    assert len(items(center)) == 4
    assert "FREE_DATA_OPERATION_TIMEOUT" in items(center)[0]["message"]
    assert items(center)[0]["source_events"][0]["type"] == "RESEARCH_SOURCE_RECOVERED"
    invalid = source.research_followup_events()
    invalid[0]["resolved_reason_codes"] = [f"COLLECTION_REASON_{index}" for index in range(65)]
    before = center.path.read_bytes()
    with pytest.raises(NotificationCenterError):
        center.ingest_research_followup_notifications(invalid, now=NOW, windows_enabled=False)
    assert center.path.read_bytes() == before


@pytest.mark.parametrize("role_code", ["LIMITED_ANALYSIS_OUTPUT_INVALID", "ROLE_ROUTE_CONCURRENCY_TIMEOUT"])
def test_partial_analysis_recovery_is_exact_and_does_not_clear_unknown_outcome(owned_app, role_code):
    _, _, lease, _ = owned_app
    center = AccountNotificationCenter(lease.profile_root, lease, ACCOUNT)
    value = snapshot({"status": "NOT_READY", "reason_code": role_code}, kind="ANALYSIS_ONLY")
    source, _, _ = adapter(value)
    for index, code in enumerate((role_code, "ROLE_ATTEMPT_OUTCOME_UNCERTAIN", "UNKNOWN_ANALYSIS_FAULT"), 1):
        value["checkpoints"]["ANALYSIS_ONLY"] = checkpoint({"status": "NOT_READY", "reason_code": code}, index)
        center.ingest_research_followup_notifications(source.research_followup_events(), now=NOW, windows_enabled=False)
    report = completed()
    report["limitations"].append("MODEL_INPUT_RIGHTS_UNVERIFIED")
    # A claimed COMPLETED report with one failed/missing role is not success.
    report["role_views"][0].update(status="FAILED", error_code=role_code)
    value["checkpoints"]["ANALYSIS_ONLY"] = checkpoint(report, 4)
    events = source.research_followup_events()
    assert "resolved_reason_codes" not in events[0]
    center.ingest_research_followup_notifications(events, now=NOW, windows_enabled=False)
    report["role_views"][0].update(status="LIMITED_ANALYSIS", error_code=None)
    value["checkpoints"]["ANALYSIS_ONLY"] = checkpoint(report, 5)
    events = source.research_followup_events()
    assert role_code in events[0]["resolved_reason_codes"]
    assert "ROLE_ATTEMPT_OUTCOME_UNCERTAIN" not in events[0]["resolved_reason_codes"]
    assert "UNKNOWN_ANALYSIS_FAULT" not in events[0]["resolved_reason_codes"]
    assert "MODEL_INPUT_RIGHTS_UNVERIFIED" not in events[0]["resolved_reason_codes"]
    center.ingest_research_followup_notifications(events, now=NOW, windows_enabled=False)
    recovered = [row for row in items(center)
                 if row["source_events"][0]["type"] == "RESEARCH_ANALYSIS_RECOVERED"]
    assert len(recovered) == 1 and role_code in recovered[0]["message"]
    cold = AccountNotificationCenter(lease.profile_root, lease, ACCOUNT)
    before = cold.path.read_bytes()
    cold.ingest_research_followup_notifications(events, now=NOW, windows_enabled=False)
    assert cold.path.read_bytes() == before


@pytest.mark.parametrize("change", ["account", "configuration", "owner", "read_error"])
def test_adapter_refuses_stale_scope_and_reader_error(change):
    value = snapshot({"status": "BACKOFF", "reason_code": "FREE_DATA_OPERATION_TIMEOUT"})
    source, app, bootstrap = adapter(value)
    if change == "account":
        value["account_id"] = "wrong-scope"
    elif change == "configuration":
        app.spec.account_configuration_digest = "d" * 64
    elif change == "owner":
        def replaced():
            bootstrap.paper_application = object()
            return deepcopy(value)
        app.read_research_followup_notifications = replaced
    else:
        def broken():
            raise NotificationSourceError("SCHEDULER_EVENT_INTEGRITY_FAILURE")
        app.read_research_followup_notifications = broken
    with pytest.raises(NotificationSourceError):
        source.research_followup_events()


@pytest.mark.parametrize("field,value", [
    ("snapshot_content_hash", "bad"), ("knowledge_cutoff", "2026-10-25T09:00:00"), ("snapshot_id", ""),
])
def test_unverified_saved_report_cannot_emit_recovery(field, value):
    report = saved()
    report[field] = value
    source, _, _ = adapter(snapshot(report))
    with pytest.raises(NotificationSourceError, match="RESEARCH_FOLLOWUP_SNAPSHOT_UNVERIFIED"):
        source.research_followup_events()


def test_actual_worker_start_isolates_blocked_read_dispatch_and_close(owned_app, monkeypatch):
    app, scheduler, lease, _ = owned_app
    center = AccountNotificationCenter(lease.profile_root, lease, ACCOUNT)
    host = host_for(app, center)
    scheduler.record_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG, checkpoint({
        "status": "BACKOFF", "reason_code": "FREE_DATA_OPERATION_TIMEOUT"}))
    host._poll_notification_sources("research_followup")
    entered, release, risk_read, stream_poll = Event(), Event(), Event(), Event()
    original_reader = app.read_research_followup_notifications

    def blocked_reader():
        entered.set()
        assert release.wait(5)
        return original_reader()

    monkeypatch.setattr(app, "read_research_followup_notifications", blocked_reader)
    monkeypatch.setattr(AccountNotificationSources, "strategy_pending_page",
                        lambda self, cursor: {"events": [], "next_cursor": None})
    monkeypatch.setattr(AccountNotificationSources, "risk_policy_pending", lambda self: risk_read.set() or [])
    monkeypatch.setattr(AccountNotificationSources, "team_recovery_events", lambda self: [])
    host._poll_notifications = stream_poll.set
    try:
        host.start()
        assert entered.wait(2)
        assert set(host._notification_source_threads) == set(_NOTIFICATION_SOURCE_NAMES)
        assert risk_read.wait(2) and stream_poll.wait(2)
        assert host._platform.delivered.wait(2)
        assert len(host._platform.calls) == 1
        result = host.close(timeout_seconds=0.1)
        assert result == {"state": "BUSY", "error": "HOST_NOTIFICATION_SOURCE_WORKER_ACTIVE",
                          "source": "research_followup"}
        assert not host._platform.closed
    finally:
        release.set()
        result = host.close(timeout_seconds=2)
    assert result["state"] == "CLOSED" and host._platform.closed
    assert not any(thread.is_alive() for thread in host._notification_source_threads.values())
    assert not host._thread.is_alive() and not host._notification_dispatch_thread.is_alive()


def test_research_reader_error_leaves_sibling_and_other_host_operational(owned_app, monkeypatch):
    app, _, lease, _ = owned_app
    center = AccountNotificationCenter(lease.profile_root, lease, ACCOUNT)
    host = host_for(app, center)

    def broken():
        raise NotificationSourceError("SCHEDULER_EVENT_INTEGRITY_FAILURE")

    monkeypatch.setattr(app, "read_research_followup_notifications", broken)
    monkeypatch.setattr(AccountNotificationSources, "risk_policy_pending", lambda self: [])
    host._poll_notification_sources("research_followup")
    host._poll_notification_sources("risk_policy")
    assert host._notification_source_states["research_followup"]["error"] == "SCHEDULER_EVENT_INTEGRITY_FAILURE"
    assert host._notification_source_states["risk_policy"]["state"] == "READY"
    source, independent_app, _ = adapter(snapshot({"status": "NOT_READY", "reason_code": "SOURCE_REFRESH_CONFIG6_REQUIRED"}))
    independent_host = host_for(independent_app, center)
    independent_host._poll_notification_sources("research_followup")
    assert independent_host._notification_source_states["research_followup"]["state"] == "READY"
    assert len(items(center)) == 1


@pytest.mark.parametrize("code", ["ANALYSIS_SOURCE_ENTITLEMENT_NOT_READY", "ANALYSIS_SOURCE_ENTITLEMENT_CHANGED"])
def test_actual_entitlement_codes_have_actionable_chinese_copy(owned_app, code):
    _, _, lease, _ = owned_app
    center = AccountNotificationCenter(lease.profile_root, lease, ACCOUNT)
    source, _, _ = adapter(snapshot({"status": "NOT_READY", "reason_code": code}))
    center.ingest_research_followup_notifications(source.research_followup_events(), now=NOW, windows_enabled=False)
    assert "权限" in items(center)[0]["message"]


@pytest.mark.parametrize("field", ["kind", "state"])
def test_new_center_type_guard_rejects_unhashable_dto_without_write(owned_app, field):
    _, _, lease, _ = owned_app
    center = AccountNotificationCenter(lease.profile_root, lease, ACCOUNT)
    source, _, _ = adapter(snapshot({"status": "BACKOFF", "reason_code": "FREE_DATA_OPERATION_TIMEOUT"}))
    values = source.research_followup_events()
    values[0][field] = []
    before = center.path.read_bytes() if center.path.exists() else None
    with pytest.raises(NotificationCenterError):
        center.ingest_research_followup_notifications(values, now=NOW, windows_enabled=True)
    assert (center.path.read_bytes() if center.path.exists() else None) == before
