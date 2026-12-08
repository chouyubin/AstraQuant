"""Controlled source-refresh pacing through the original Scheduler journal."""
from copy import deepcopy
from datetime import datetime
from threading import Event, Thread

import pytest

from aq_next.paper_scheduler import BoundedClock, PaperScheduler, PaperSchedulerError
from aq_next.persistence.profile_lease import ProfileLease
from test_paper_research_followup_checkpoint import (
    ACCOUNT, CONFIG, checkpoint, owned_scheduler,
)


def test_source_refresh_checkpoint_reopens_and_stays_scoped_without_tasks(owned_scheduler):
    scheduler, lease, calls = owned_scheduler
    before = scheduler.status()
    value = checkpoint()
    value["report"] = {
        "status": "NOT_READY", "reason_code": "SOURCE_REGISTRATION_REQUIRED",
        "consecutive_failures": 2, "orders_created": 0,
    }
    assert scheduler.record_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG, value) == value
    assert scheduler.read_research_followup("SOURCE_REFRESH", "other-account", CONFIG) is None
    assert scheduler.read_research_followup("SOURCE_REFRESH", ACCOUNT, "b" * 64) is None
    assert scheduler.read_research_followup("ANALYSIS_ONLY", ACCOUNT, CONFIG) is None
    assert scheduler.read_research_followup("NEWS_FOLLOWUP", ACCOUNT, CONFIG) is None
    assert scheduler.status() == before
    scheduler.close()
    lease.close()
    reopened_lease = ProfileLease.acquire(scheduler.profile_dir)
    reopened = PaperScheduler.open(
        scheduler.profile_dir, profile_lease=reopened_lease,
        runner=lambda task: calls.append(task.task_key) or {},
    )
    try:
        restored = reopened.read_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG)
        assert restored == value
        restored["report"]["consecutive_failures"] = 0
        assert reopened.read_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG) == value
        assert reopened.status() == before
        assert calls == []
    finally:
        reopened.close()
        reopened_lease.close()


def test_source_refresh_rejects_news_observation_state(owned_scheduler):
    scheduler, _, calls = owned_scheduler
    with pytest.raises(PaperSchedulerError, match="SCHEDULER_RESEARCH_FOLLOWUP_CHECKPOINT_INVALID"):
        scheduler.record_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG, checkpoint(news=True))
    assert scheduler.read_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG) is None
    assert calls == []


def test_source_refresh_preserves_original_checkpoint_validation(owned_scheduler):
    scheduler, _, calls = owned_scheduler
    value = checkpoint()
    scheduler.record_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG, value)
    for field, invalid_value in (
        ("cursor", True), ("cursor", -1),
        ("next_run_at", "2026-10-24T18:00:00"),
        ("report", {str(index): "x" * 4096 for index in range(17)}),
        ("in_flight", True),
    ):
        invalid = deepcopy(value)
        invalid[field] = invalid_value
        with pytest.raises(PaperSchedulerError, match="SCHEDULER_RESEARCH_FOLLOWUP_CHECKPOINT_INVALID"):
            scheduler.record_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG, invalid)
    for account, configuration in ((" invalid ", CONFIG), (ACCOUNT, "not-a-digest")):
        with pytest.raises(PaperSchedulerError, match="SCHEDULER_RESEARCH_FOLLOWUP_SCOPE_INVALID"):
            scheduler.record_research_followup("SOURCE_REFRESH", account, configuration, value)
    assert scheduler.read_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG) == value
    assert calls == []


def test_source_checkpoint_completes_while_model_waits_without_enabling_reentry(owned_scheduler):
    scheduler, _, _ = owned_scheduler
    entered, release, checkpoint_done = Event(), Event(), Event()
    tick_results, checkpoint_results, failures = [], [], []
    value = checkpoint()
    now = datetime.fromisoformat("2026-10-23T09:00:00+08:00")
    clock = BoundedClock(now, now, "controlled-source-refresh-clock")

    def runner(_task):
        for operation in (
            lambda: scheduler.tick(clock),
            lambda: scheduler.control("callback-pause", "PAUSE"),
            lambda: scheduler.read_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG),
            lambda: scheduler.record_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG, value),
        ):
            with pytest.raises(PaperSchedulerError, match="SCHEDULER_REENTRANT_OPERATION"):
                operation()
        entered.set()
        assert release.wait(10), "controlled model was never released"
        return {}

    def run_tick():
        try:
            tick_results.append(scheduler.tick(clock))
        except BaseException as exc:
            failures.append(exc)

    def write_checkpoint():
        try:
            scheduler.record_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG, value)
            checkpoint_results.append(scheduler.read_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG))
        except BaseException as exc:
            failures.append(exc)
        finally:
            checkpoint_done.set()

    scheduler._runner = runner
    model_thread = Thread(target=run_tick)
    source_thread = Thread(target=write_checkpoint)
    model_thread.start()
    try:
        assert entered.wait(3), "controlled model did not enter its wait"
        source_thread.start()
        assert checkpoint_done.wait(3), "source checkpoint waited for the model"
        assert model_thread.is_alive()
        assert checkpoint_results == [value]
        assert failures == []
        assert scheduler.status()["last_task"]["status"] == "RUNNING"
    finally:
        release.set()
        model_thread.join(timeout=3)
        if source_thread.ident is not None:
            source_thread.join(timeout=3)
    assert not model_thread.is_alive() and not source_thread.is_alive()
    assert failures == []
    assert tick_results[0]["status"] == "SUCCEEDED"
    assert scheduler.read_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG) == value
    assert scheduler.status()["last_task"]["status"] == "SUCCEEDED"
