"""Controlled read-only notification projection over the real Scheduler journal."""
import json
import sqlite3
from threading import Event, RLock, Thread
from types import SimpleNamespace

import pytest

from aq_next.paper_application import PaperApplication, PaperApplicationError
from aq_next.paper_scheduler import PaperScheduler, PaperSchedulerError, ScheduleManifest
from aq_next.persistence.profile_lease import ProfileLease


ACCOUNT = "notification-account"
CONFIG = "a" * 64
SCHEMA = "AQN-RESEARCH-FOLLOWUP-NOTIFICATION-SNAPSHOT/1"


def _checkpoint(status, *, run_id=None):
    report = {"status": status, "orders_created": 0}
    if run_id is not None:
        report.update(run_id=run_id, state="PARTIAL", details_in_archive=True)
    return {"next_run_at": "2026-10-24T18:10:00+08:00", "cursor": 7,
            "report": report, "observation_state": None}


@pytest.fixture
def owned_app(tmp_path):
    profile = tmp_path / "notification-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    calls = []
    scheduler = PaperScheduler.create(
        profile, profile_lease=lease, command_key="create",
        manifest=ScheduleManifest(
            schedule_id="notifications", version=1, calendar_id="controlled",
            trading_days=("2026-10-24",), run_times=("09:00:00",),
            window_start="09:00:00", window_end="10:00:00", freeze_time="10:00:00",
        ),
        runner=lambda task: calls.append(task.task_key) or {},
    )
    # The read method needs only existing App identities. No model, source or
    # financial owner is fabricated or invoked by this focused reader fixture.
    app = PaperApplication.__new__(PaperApplication)
    app._lock = RLock()
    app._spec = SimpleNamespace(account_id=ACCOUNT, account_configuration_digest=CONFIG)
    app._profile_dir, app._profile_lease = profile, lease
    app._scheduler, app._runtime = scheduler, object()
    app._closed = app._closing = app._close_research_quiesced = False
    try:
        yield app, scheduler, lease, calls
    finally:
        scheduler.close()
        lease.close()


def _events(scheduler):
    with sqlite3.connect(f"file:{scheduler.path.as_posix()}?mode=ro", uri=True) as db:
        return db.execute("SELECT seq,kind,body FROM events ORDER BY seq").fetchall()


def test_one_verified_read_returns_exact_scoped_checkpoints_without_writes(owned_app, monkeypatch):
    app, scheduler, _, calls = owned_app
    source = _checkpoint("BACKOFF")
    source["report"]["reason_code"] = "FREE_DATA_OPERATION_TIMEOUT"
    analysis = _checkpoint("LIMITED_ANALYSIS", run_id="durable-limited-run")
    for kind, value in (("SOURCE_REFRESH", source), ("ANALYSIS_ONLY", analysis)):
        scheduler.record_research_followup(kind, ACCOUNT, CONFIG, value)
    scheduler.record_research_followup("SOURCE_REFRESH", "other-account", CONFIG, _checkpoint("SAVED"))
    scheduler.record_research_followup("ANALYSIS_ONLY", ACCOUNT, "b" * 64, _checkpoint("RUNNING"))
    before = _events(scheduler)
    original_read, reads = scheduler._read_verified, []

    def verified_once():
        reads.append(True)
        return original_read()

    def forbidden(*_args, **_kwargs):
        pytest.fail("notification reads must not invoke status, refresh, clock or journal writes")

    monkeypatch.setattr(scheduler, "_read_verified", verified_once)
    monkeypatch.setattr(scheduler, "_append_event", forbidden)
    monkeypatch.setattr(scheduler, "status", forbidden)
    monkeypatch.setattr(app, "status", forbidden)
    monkeypatch.setattr(app, "_research_observation_clock", forbidden)
    monkeypatch.setattr(app, "_run_source_refresh_if_due", forbidden)
    app._source_refresh_status = {"status": "SAVED", "unpersisted": True}
    app._limited_analysis_status = {"status": "RUNNING", "unpersisted": True}

    actual = app.read_research_followup_notifications()
    assert actual == {
        "schema_id": SCHEMA, "account_id": ACCOUNT, "configuration_digest": CONFIG,
        "plan_state": "ACTIVE", "emergency_stop": False,
        "checkpoints": {"SOURCE_REFRESH": source, "ANALYSIS_ONLY": analysis},
    }
    assert reads == [True]
    assert _events(scheduler) == before and calls == []
    actual["checkpoints"]["ANALYSIS_ONLY"]["report"]["run_id"] = "caller-mutation"
    assert app.read_research_followup_notifications()["checkpoints"]["ANALYSIS_ONLY"] == analysis


def test_absence_is_none_and_plan_and_emergency_are_original_journal_facts(owned_app):
    app, scheduler, _, calls = owned_app
    first = app.read_research_followup_notifications()
    assert first["checkpoints"] == {"SOURCE_REFRESH": None, "ANALYSIS_ONLY": None}
    scheduler.control("pause", "PAUSE")
    paused = app.read_research_followup_notifications()
    assert paused["plan_state"] == "PAUSED" and paused["emergency_stop"] is False
    scheduler.assert_emergency_stop("emergency", "controlled test stop")
    stopped = app.read_research_followup_notifications()
    assert stopped["plan_state"] == "STOPPED" and stopped["emergency_stop"] is True
    assert stopped["checkpoints"] == first["checkpoints"] and calls == []


def test_cold_open_preserves_checkpoint_without_app_cache(owned_app):
    app, scheduler, lease, calls = owned_app
    value = _checkpoint("LIMITED_ANALYSIS", run_id="cold-limited-run")
    scheduler.record_research_followup("ANALYSIS_ONLY", ACCOUNT, CONFIG, value)
    scheduler.close()
    reopened = PaperScheduler.open(scheduler.profile_dir, profile_lease=lease, runner=lambda task: {})
    app._scheduler = reopened
    try:
        actual = app.read_research_followup_notifications()
        assert actual["checkpoints"] == {"SOURCE_REFRESH": None, "ANALYSIS_ONLY": value}
        assert calls == []
    finally:
        reopened.close()


def test_corrupt_journal_raises_instead_of_returning_empty_notifications(owned_app):
    app, scheduler, _, _ = owned_app
    scheduler.record_research_followup("ANALYSIS_ONLY", ACCOUNT, CONFIG, _checkpoint("LIMITED_ANALYSIS"))
    with sqlite3.connect(scheduler.path) as db:
        raw = json.loads(db.execute("SELECT body FROM events WHERE seq=2").fetchone()[0])
        raw["command"]["request"]["checkpoint"]["cursor"] += 1
        db.execute("UPDATE events SET body=? WHERE seq=2", (json.dumps(raw),))
    with pytest.raises(PaperSchedulerError, match="SCHEDULER_EVENT_INTEGRITY_FAILURE"):
        app.read_research_followup_notifications()


@pytest.mark.parametrize("change", [None, "account", "configuration", "scheduler", "lease", "runtime", "close"])
def test_app_lock_is_free_during_read_and_changed_identity_is_not_published(owned_app, monkeypatch, change):
    app, scheduler, _, _ = owned_app
    entered, release = Event(), Event()
    original = scheduler.read_research_followup_notifications
    results, errors = [], []

    def paused_read(*args):
        result = original(*args)
        entered.set()
        assert release.wait(3)
        return result

    def reader():
        try:
            results.append(app.read_research_followup_notifications())
        except Exception as exc:
            errors.append(exc)

    monkeypatch.setattr(scheduler, "read_research_followup_notifications", paused_read)
    worker = Thread(target=reader, name="controlled-notification-reader")
    worker.start()
    try:
        assert entered.wait(3)
        acquired = app._lock.acquire(timeout=1)
        assert acquired, "App lock was held across the Scheduler read"
        try:
            if change == "account":
                app._spec.account_id = "other-account"
            elif change == "configuration":
                app._spec.account_configuration_digest = "b" * 64
            elif change in {"scheduler", "lease", "runtime"}:
                setattr(app, {"scheduler": "_scheduler", "lease": "_profile_lease", "runtime": "_runtime"}[change], object())
            elif change == "close":
                app._closing = True
        finally:
            app._lock.release()
    finally:
        release.set()
        worker.join(3)
    assert not worker.is_alive()
    if change is None:
        assert len(results) == 1 and errors == []
    else:
        assert results == [] and len(errors) == 1
        assert isinstance(errors[0], PaperApplicationError)
        assert errors[0].code == ("PAPER_APPLICATION_CLOSED" if change == "close"
                                  else "PAPER_RESEARCH_FOLLOWUP_NOTIFICATION_CONTEXT_CHANGED")


def test_initial_wrong_owner_and_closed_scheduler_fail_closed(owned_app):
    app, scheduler, lease, _ = owned_app
    app._profile_lease = object()
    with pytest.raises(PaperApplicationError, match="PAPER_RESEARCH_FOLLOWUP_NOTIFICATION_BINDING_INVALID"):
        app.read_research_followup_notifications()
    app._profile_lease = lease
    scheduler.close()
    with pytest.raises(PaperSchedulerError, match="SCHEDULER_PROCESS_NOT_RUNNING"):
        app.read_research_followup_notifications()


def test_invalid_scope_is_not_an_absent_checkpoint(owned_app):
    app, _, _, _ = owned_app
    app._spec.account_configuration_digest = "invalid"
    with pytest.raises(PaperSchedulerError, match="SCHEDULER_RESEARCH_FOLLOWUP_SCOPE_INVALID"):
        app.read_research_followup_notifications()
