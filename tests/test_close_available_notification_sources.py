"""Close directory consumer seams; no issued account or financial startup."""
from copy import deepcopy
from datetime import datetime, timezone
from threading import Condition, Event, RLock
from types import MappingProxyType, SimpleNamespace

import pytest

from aq_next.execution.close_available_directory import list_close_available_results_from_session
from aq_next.notification_sources import AccountNotificationSources, NotificationSourceError
from aq_next.notifications import AccountNotificationCenter
from aq_next.paper_background_host import BackgroundHostPreferences, _NOTIFICATION_SOURCE_NAMES
from aq_next.persistence.profile_lease import ProfileLease


ACCOUNT = "close-source-account"
NOW = datetime(2026, 10, 26, 1, tzinfo=timezone.utc)


def row(sequence=1, **changes):
    key = f"close-{sequence}"
    return {"sequence": sequence, "command_key": key, "record_status": "VALID",
            "status": "PARTIAL", "completion_state": "AWAITING_FILLS",
            "current_result_available": True, "ledger_version": 7,
            "requires_new_preview": True, "read_only": True,
            "result_locator": {"command_key": key}, "summary": {}, "error_code": None,
            "state_digest": "b" * 64, "attention_digest": "a" * 64, **changes}


def page(*rows, **changes):
    return {"schema": "AQN-CLOSE-AVAILABLE-RESULT-PAGE/1", "account_id": ACCOUNT,
            "session_id": "original-session", "read_only": True, "order": "SEQUENCE_DESC",
            "through": {"sequence": 1000, "digest": "f" * 64},
            "financial_state_scope": "CURRENT_READ_NOT_CUT_SNAPSHOT", "items": list(rows),
            "next_cursor": None, "limit": 20, "scanned_count": len(rows), "scan_limit": 256,
            **changes}


def forbidden(*_args, **_kwargs):
    pytest.fail("notification reader must not probe status or execute financial work")


def adapter(read):
    calls = []

    def reader(*, cursor, limit):
        calls.append((cursor, limit))
        return read(cursor) if callable(read) else deepcopy(read)

    app = SimpleNamespace(spec=SimpleNamespace(account_id=ACCOUNT),
                          list_close_available_results=reader, status=forbidden,
                          close_available=forbidden, prepare=forbidden, execute=forbidden)
    bootstrap = SimpleNamespace(paper_application=app)
    return AccountNotificationSources(bootstrap, ACCOUNT), app, bootstrap, calls


class Platform:
    def __init__(self):
        self.delivered = Event()
        self.closed = False

    def apply_preferences(self, *_args, **_kwargs):
        return {}

    def notify(self, *_args):
        self.delivered.set()
        return {"state": "sent"}

    def close(self):
        self.closed = True
        return self.status()

    def status(self):
        return {"closed": self.closed}


def host_for(app, center, *, windows=True):
    # Assemble only the existing notification loop seams, without Bootstrap
    # construction, financial Runtime, model services, or a product account.
    host = object.__new__(BackgroundHostPreferences)
    host._application = SimpleNamespace(paper_application=app)
    host._guard = RLock()
    host._operation_lock = RLock()
    host._stop = Event()
    host._poll_interval = 0.02
    host._notification_clock = lambda: NOW
    host._notification_center_account_id = ACCOUNT
    host._notification_center_error = None
    host._ensure_notification_center = lambda: center
    host._store = SimpleNamespace(read=lambda: {"desired": {"windows_notifications": windows}},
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


@pytest.fixture
def center(tmp_path):
    root = tmp_path / "notification-only-profile"
    root.mkdir()
    with ProfileLease.acquire(root) as lease:
        yield AccountNotificationCenter(root, lease, ACCOUNT)
        assert not list(root.rglob("*.sqlite3"))
        assert not (root / "paper-profile.json").exists()


def set_cursor(center, cursor):
    center.ingest_close_available_notifications([], now=NOW, windows_enabled=True, source_cursor=cursor)


def test_mapping_page_projects_original_attention_and_corrupt_unknown():
    raw = page(row(3), row(2, status="RECOVERY_REQUIRED", completion_state="RECOVERY_REQUIRED"),
               row(1, command_key=None, result_locator=None, record_status="CORRUPT",
                   status="UNKNOWN", completion_state=None, current_result_available=False,
                   error_code="CLOSE_AVAILABLE_PLAN_INVALID", summary=None))
    source, _, _, calls = adapter(lambda _cursor: MappingProxyType(raw))
    projected = source.close_available_page(None)
    assert calls == [(None, 20)]
    assert [event["status"] for event in projected["events"]] == ["PARTIAL", "RECOVERY_REQUIRED", "UNKNOWN"]
    assert projected["events"][-1]["completion_state"] is None
    assert projected["events"][-1]["command_key"] is None
    assert all(set(event) == {"account_id", "session_id", "sequence", "command_key", "status",
                              "completion_state", "attention_digest"} for event in projected["events"])
    assert projected["events"][0]["attention_digest"] == "a" * 64


@pytest.mark.parametrize("mutate", [
    lambda p: p.update(account_id="another-account"),
    lambda p: p.update(financial_state_scope="CUT_SNAPSHOT"),
    lambda p: p.update(limit=50),
    lambda p: p.update(scanned_count=257),
    lambda p: p.update(items=[row(1), row(2)]),
    lambda p: p.update(items=[row(True)]),
    lambda p: p["items"][0].update(read_only=False),
    lambda p: p["items"][0].update(attention_digest="invalid"),
    lambda p: p["items"][0].update(result_locator={"command_key": "another-batch"}),
])
def test_invalid_page_cannot_be_converted_to_events(mutate):
    raw = page(row())
    mutate(raw)
    source, *_ = adapter(raw)
    with pytest.raises(NotificationSourceError):
        source.close_available_page(None)


def test_owner_change_during_read_rejects_snapshot_and_wrong_owner_is_not_read():
    source, app, bootstrap, calls = adapter(page(row()))
    app.spec.account_id = "another-account"
    with pytest.raises(NotificationSourceError, match="CLOSE_AVAILABLE_SCOPE_CHANGED"):
        source.close_available_page(None)
    assert calls == []
    app.spec.account_id = ACCOUNT

    def replaced(*, cursor, limit):
        bootstrap.paper_application = SimpleNamespace(spec=app.spec)
        return page(row())

    app.list_close_available_results = replaced
    with pytest.raises(NotificationSourceError, match="CLOSE_AVAILABLE_SCOPE_CHANGED"):
        source.close_available_page(None)


@pytest.mark.parametrize("key", ["legacy-" + "x" * 300, "legacy-\x01-key"])
def test_legacy_command_key_is_preserved_for_history_directory(center, key):
    source, app, _, _ = adapter(page(row(command_key=key, result_locator={"command_key": key})))
    assert source.close_available_page(None)["events"][0]["command_key"] == key
    host = host_for(app, center)
    host._poll_notification_sources("close_available")
    assert center.list_notifications(limit=10)["items"][0]["close_available_locator"]["command_key"] == key


@pytest.mark.parametrize("status", ["RECOVERY_REQUIRED", "UNKNOWN"])
def test_current_uncertain_result_remains_actionable_with_unknown_quantities(center, status):
    source, app, _, _ = adapter(page(row(status=status, completion_state=None if status == "UNKNOWN" else status,
                                        error_code="CLOSE_AVAILABLE_RESULT_UNKNOWN",
                                        summary={name: None for name in (
                                            "submitted_quantity", "filled_quantity", "pending_fill_quantity",
                                            "terminal_without_fill_quantity", "residual_quantity")})))
    host = host_for(app, center)
    host._poll_notification_sources("close_available")
    assert source.close_available_page(None)["events"][0]["status"] == status
    assert len(center.list_notifications(limit=10)["items"]) == 1
    assert host._notification_source_states["close_available"]["state"] == "READY"


@pytest.mark.parametrize(("code", "state", "expected"), [
    ("CURRENT_RESULT_UNAVAILABLE", "UNAVAILABLE", "CLOSE_AVAILABLE_CURRENT_RESULT_UNAVAILABLE"),
    ("CLOSE_AVAILABLE_RESULT_UNAVAILABLE", "ERROR", "CLOSE_AVAILABLE_RESULT_UNAVAILABLE"),
    ("CLOSE_AVAILABLE_PLAN_NOT_FOUND", "ERROR", "CLOSE_AVAILABLE_PLAN_NOT_FOUND"),
])
def test_absent_or_unreadable_projection_never_notifies_or_advances(center, code, state, expected):
    set_cursor(center, "saved-cut")
    before = center.path.read_bytes()
    source, app, _, _ = adapter(page(row(status="UNKNOWN", completion_state=None,
                                        current_result_available=False, error_code=code)))
    host = host_for(app, center)
    host._poll_notification_sources("close_available")
    assert center.path.read_bytes() == before
    health = host._notification_source_states["close_available"]
    assert (health["state"], health["error"]) == (state, expected)
    with pytest.raises(NotificationSourceError, match=expected):
        source.close_available_page(None)


def test_bounded_poll_merges_forty_items_once_and_prefers_fresh_head():
    ingests = []
    center = SimpleNamespace(source_cursor=lambda _name: "older-cut",
                             ingest_close_available_notifications=lambda events, **kw:
                             ingests.append((events, kw)) or {"ingested": len(events)})
    head = page(*(row(index) for index in range(40, 20, -1)), next_cursor="head-cut")
    tail = page(*(row(index, attention_digest="c" * 64) for index in range(21, 1, -1)),
                next_cursor="tail-cut")
    _, app, _, calls = adapter(lambda cursor: head if cursor is None else tail)
    host = host_for(app, center)
    host._poll_notification_sources("close_available")
    assert calls == [(None, 20), ("older-cut", 20)]
    assert len(ingests) == 1 and len(ingests[0][0]) == 39
    assert next(event for event in ingests[0][0] if event["sequence"] == 21)["attention_digest"] == "a" * 64
    assert ingests[0][1]["source_cursor"] == "tail-cut"


@pytest.mark.parametrize("failure", [
    "PAPER_SESSION_EVENTS_INTEGRITY_FAILURE", "PAPER_SESSION_JOBS_BINDING_MISMATCH",
    "CLOSE_AVAILABLE_PLAN_NOT_FOUND", "CLOSE_AVAILABLE_DIRECTORY_UNAVAILABLE", "different-session",
])
def test_failed_continuation_keeps_head_uncommitted_and_cursor_unchanged(center, failure):
    set_cursor(center, "saved-cut")
    before = center.path.read_bytes()

    def read(cursor):
        if cursor is None:
            return page(row(5), next_cursor="new-head-cut")
        if failure == "different-session":
            return page(row(1), session_id="different-session")
        raise NotificationSourceError(failure)

    _, app, _, calls = adapter(read)
    host = host_for(app, center)
    host._poll_notification_sources("close_available")
    assert calls == [(None, 20), ("saved-cut", 20)]
    assert center.path.read_bytes() == before
    assert host._notification_source_states["close_available"]["state"] == "ERROR"


def test_only_invalid_continuation_can_restart_cut_from_valid_head(center):
    set_cursor(center, "obsolete-cut")

    def read(cursor):
        if cursor is None:
            return page(row(5), session_id="current-session", next_cursor="current-cut")
        raise NotificationSourceError("PAPER_SESSION_CLOSE_CURSOR_INVALID")

    _, app, _, calls = adapter(read)
    host = host_for(app, center)
    host._poll_notification_sources("close_available")
    assert calls == [(None, 20), ("obsolete-cut", 20)]
    assert center.source_cursor("close_available") == "current-cut"
    items = center.list_notifications(limit=10)["items"]
    assert len(items) == 1
    assert items[0]["close_available_locator"]["session_id"] == "current-session"
    assert host._notification_source_states["close_available"]["state"] == "READY"


def test_repeated_bounded_sweeps_discover_old_changed_batch_and_ignore_progress(center):
    old = row(1)

    def read(cursor):
        if cursor is None:
            return page(row(100, status="SUBMITTED"), next_cursor="middle")
        if cursor == "middle":
            # Session may scan a full bounded window without finding a plan.
            return page(next_cursor="tail", scanned_count=256)
        assert cursor == "tail"
        return page(deepcopy(old))

    _, app, _, calls = adapter(read)
    host = host_for(app, center)
    for sweep in range(3):
        if sweep == 1:
            old.update(ledger_version=500, state_digest="c" * 64,
                       summary={"filled_quantity": 100, "pending_fill_quantity": 100})
        if sweep == 2:
            old.update(status="RECOVERY_REQUIRED", completion_state="RECOVERY_REQUIRED",
                       attention_digest="d" * 64)
        for _ in range(3):
            host._poll_notification_sources("close_available")
        assert center.source_cursor("close_available") is None
        assert len(center.list_notifications(limit=10)["items"]) == (2 if sweep == 2 else 1)
    assert calls == [(None, 20), (None, 20), ("middle", 20), (None, 20), ("tail", 20)] * 3


def test_original_projection_attention_digest_reaches_adapter_without_fill_churn(center):
    plan = {"schema": "AQN-CLOSE-AVAILABLE/1", "account_id": ACCOUNT, "command_key": "original-key",
            "items": [{"instrument_id": "CN.SH.600000", "held_quantity": 300, "planned_quantity": 200}]}
    stored = {"sequence": 1, "command_key": "original-key", "record_status": "VALID", "plan": plan}
    result = {"schema": "AQN-CLOSE-AVAILABLE-RESULT/1", "account_id": ACCOUNT,
              "command_key": "original-key", "status": "PARTIAL", "completion_state": "AWAITING_FILLS",
              "ledger_version": 2, "requires_new_preview": True, "items": [{
                  "instrument_id": "CN.SH.600000", "planned_quantity": 200,
                  "submitted_quantity": 200, "filled_quantity": 0, "pending_fill_quantity": 200,
                  "terminal_without_fill_quantity": 0, "residual_quantity": 100,
                  "residual_reasons": ["T_PLUS_ONE"], "order_states": [{"state": "ACCEPTED"}]}]}
    session = SimpleNamespace(list_close_available_plans=lambda **kw: page(stored, **kw))

    def read(cursor):
        return list_close_available_results_from_session(session, cursor=cursor, limit=20,
                                                         result_reader=lambda _plan: result)

    source, app, _, _ = adapter(read)
    host = host_for(app, center)
    first = source.close_available_page(None)["events"]
    host._poll_notification_sources("close_available")
    result["ledger_version"] = 200
    result["items"][0].update(filled_quantity=100, pending_fill_quantity=100,
                               order_states=[{"state": "PARTIALLY_FILLED"}])
    assert source.close_available_page(None)["events"] == first
    result["completion_state"] = "ORDERS_TERMINAL"
    result["items"][0].update(filled_quantity=200, pending_fill_quantity=0,
                               order_states=[{"state": "FILLED"}])
    assert source.close_available_page(None)["events"][0]["attention_digest"] == first[0]["attention_digest"]
    host._poll_notification_sources("close_available")
    assert len(center.list_notifications(limit=10)["items"]) == 1
    result["items"][0]["residual_reasons"] = ["T_PLUS_ONE", "ORDER_CANCELLED"]
    assert source.close_available_page(None)["events"][0]["attention_digest"] != first[0]["attention_digest"]


def test_original_empty_session_genesis_is_ready_silent_and_read_only(tmp_path):
    from contextlib import closing
    import sqlite3

    from aq_next.execution.coordinator import PaperCoordinator
    from aq_next.paper_session import PaperSessionStore

    root = tmp_path / "raw-empty-session"
    root.mkdir()
    with ProfileLease.acquire(root) as lease:
        jobs = root / "raw-jobs.sqlite3"
        with closing(sqlite3.connect(jobs)) as connection:
            PaperCoordinator._ensure_schema(connection)
            connection.commit()
        # Original Session ownership and jobs sentinel, with raw metadata only:
        # no financial Ledger, Runtime, Bootstrap, or account registry exists.
        session = PaperSessionStore.create(
            root, profile_lease=lease, jobs_path=jobs, strategy_version="NOTIFICATION-SEAM@1",
            configuration_digest="c" * 64, ledger_state={"account_id": ACCOUNT,
                "initial_cash": "1000.00", "origin": "PAPER_DEFAULT", "version": 0,
                "policy_bindings": {}, "calendar_bindings": {}},
        )
        center = AccountNotificationCenter(root, lease, ACCOUNT)
        set_cursor(center, None)
        before = {path: path.read_bytes() if path.exists() else None
                  for path in (session.path, jobs, center.path)}
        source, app, _, _ = adapter(lambda cursor: list_close_available_results_from_session(
            session, cursor=cursor, limit=20))
        result = source.close_available_page(None)
        assert result["through"] == {"sequence": 0, "digest": "GENESIS"}
        assert result["events"] == [] and result["next_cursor"] is None
        host = host_for(app, center)
        host._poll_notification_sources("close_available")
        assert host._notification_source_states["close_available"]["state"] == "READY"
        assert center.source_cursor("close_available") is None
        assert center.list_notifications(limit=10)["items"] == []
        assert {path: path.read_bytes() if path.exists() else None for path in before} == before
        assert not (root / "paper-profile.json").exists()


@pytest.mark.parametrize("changes", [
    {}, {"record_status": "CORRUPT"}, {"current_result_available": True},
    {"status": "RECOVERY_REQUIRED"}, {"error_code": "CURRENT_RESULT_UNAVAILABLE"},
])
def test_exact_legacy_key_limitation_skips_only_new_alert_and_preserves_old_ack(center, changes):
    key = "legacy-" + "x" * 300
    original, *_ = adapter(page(row(5, command_key=key, result_locator={"command_key": key})))
    center.ingest_close_available_notifications(original.close_available_page(None)["events"],
                                                now=NOW, windows_enabled=True, source_cursor=None)
    notification_id = center.list_notifications(limit=10)["items"][0]["notification_id"]
    center.ack([notification_id])
    old = center.list_notifications(limit=10)["items"][0]
    before = center.path.read_bytes()
    legacy = row(5, command_key=key, result_locator={"command_key": key}, status="UNKNOWN",
                 completion_state=None, current_result_available=False,
                 error_code="CLOSE_AVAILABLE_LEGACY_KEY_UNSUPPORTED")
    legacy.update(changes)
    _, app, _, _ = adapter(page(legacy, row(4), next_cursor="next-cut"))
    host = host_for(app, center)
    host._poll_notification_sources("close_available")
    current = center.list_notifications(limit=10)["items"]
    assert next(item for item in current if item["notification_id"] == notification_id) == old
    if changes:
        assert center.path.read_bytes() == before
        assert host._notification_source_states["close_available"]["state"] in {"ERROR", "UNAVAILABLE"}
    else:
        assert len(current) == 2
        assert center.source_cursor("close_available") == "next-cut"
        assert host._notification_source_states["close_available"]["state"] == "READY"


def test_blocked_close_reader_is_own_worker_and_original_close_waits(center, monkeypatch):
    entered, release, financial_poll, risk_poll = Event(), Event(), Event(), Event()

    def read(_cursor):
        entered.set()
        assert release.wait(5), "test did not release bounded reader"
        return page()

    source, app, _, _ = adapter(read)
    seed, *_ = adapter(page(row()))
    center.ingest_close_available_notifications(seed.close_available_page(None)["events"],
                                                now=NOW, windows_enabled=True, source_cursor=None)
    host = host_for(app, center)
    host._poll_notifications = financial_poll.set
    monkeypatch.setattr(AccountNotificationSources, "strategy_pending_page",
                        lambda *_: {"events": [], "next_cursor": None})
    monkeypatch.setattr(AccountNotificationSources, "risk_policy_pending",
                        lambda *_: risk_poll.set() or [])
    monkeypatch.setattr(AccountNotificationSources, "team_recovery_events", lambda *_: [])
    monkeypatch.setattr(AccountNotificationSources, "research_followup_events", lambda *_: [])
    try:
        host.start()
        assert entered.wait(2) and risk_poll.wait(2) and financial_poll.wait(2)
        assert host._platform.delivered.wait(2)
        assert host._notification_source_threads["close_available"].name.endswith("-close_available")
        assert host.close(timeout_seconds=0.1) == {
            "state": "BUSY", "error": "HOST_NOTIFICATION_SOURCE_WORKER_ACTIVE", "source": "close_available"}
        assert not host._platform.closed
    finally:
        release.set()
        assert host.close(timeout_seconds=2)["state"] == "CLOSED"
    assert host._platform.closed
    assert all(not thread.is_alive() for thread in host._notification_source_threads.values())
