"""Controlled durability and isolation of non-trading research checkpoints."""
from copy import deepcopy
from datetime import datetime
import json
import sqlite3

import pytest

from aq_next.paper_scheduler import BoundedClock, PaperScheduler, PaperSchedulerError, ScheduleManifest
from aq_next.persistence.profile_lease import ProfileLease


ACCOUNT = "followup-account"
CONFIG = "a" * 64


def manifest():
    return ScheduleManifest(
        schedule_id="followup", version=1, calendar_id="controlled",
        trading_days=("2026-10-23",), run_times=("09:00:00",),
        window_start="09:00:00", window_end="10:00:00", freeze_time="10:00:00",
    )


def checkpoint(*, news=False, count=1):
    return {
        "next_run_at": "2026-10-23T18:10:00+08:00", "cursor": 17,
        "report": {"status": "LIMITED_ANALYSIS", "run_id": "controlled-followup",
                   "details_in_archive": True, "orders_created": 0},
        "observation_state": {
            "schema_id": "AQN-PAPER-NEWS-FOLLOWUP-STATE/1", "account_id": ACCOUNT,
            "configuration_digest": CONFIG,
            "fingerprints": {f"CN.SH.{number:06d}": "b" * 64 for number in range(count)},
        } if news else None,
    }


@pytest.fixture
def owned_scheduler(tmp_path):
    profile = tmp_path / "followup-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    calls = []
    scheduler = PaperScheduler.create(
        profile, profile_lease=lease, manifest=manifest(), command_key="create",
        runner=lambda task: calls.append(task.task_key) or {},
    )
    try:
        yield scheduler, lease, calls
    finally:
        scheduler.close()
        lease.close()


def read(scheduler, kind="NEWS_FOLLOWUP", account=ACCOUNT, config=CONFIG):
    return scheduler.read_research_followup(kind, account, config)


def record(scheduler, value, kind="NEWS_FOLLOWUP", account=ACCOUNT, config=CONFIG):
    return scheduler.record_research_followup(kind, account, config, value)


def test_real_lease_reopen_restores_whole_market_fingerprints_and_due_without_tasks(owned_scheduler):
    scheduler, lease, calls = owned_scheduler
    before = scheduler.status()
    value = checkpoint(news=True, count=20_000)
    reserve = checkpoint()
    reserve["report"]["status"] = "RUNNING"
    record(scheduler, reserve)
    record(scheduler, value)
    record(scheduler, checkpoint(), kind="ANALYSIS_ONLY")
    with sqlite3.connect(scheduler.path) as db:
        rows = db.execute("SELECT kind,body FROM events ORDER BY seq").fetchall()
    record(scheduler, value)  # unchanged checkpoints do not grow the journal
    with sqlite3.connect(scheduler.path) as db:
        assert db.execute("SELECT COUNT(*) FROM events").fetchone()[0] == len(rows)
    original_state = json.loads(rows[0][1])["state"]
    assert all(json.loads(raw)["state"] == original_state for _, raw in rows)
    assert all(json.loads(raw)["task"] is None for _, raw in rows)
    assert [kind for kind, _ in rows[1:]] == ["RESEARCH_FOLLOWUP_RECORDED"] * 3
    assert scheduler.status() == before
    scheduler.close()
    lease.close()
    reopened_lease = ProfileLease.acquire(scheduler.profile_dir)
    reopened = PaperScheduler.open(
        scheduler.profile_dir, profile_lease=reopened_lease,
        runner=lambda task: calls.append(task.task_key) or {},
    )
    try:
        restored = read(reopened)
        assert restored["next_run_at"] == value["next_run_at"]
        assert restored["cursor"] == 17
        assert restored["report"]["status"] == "LIMITED_ANALYSIS"
        assert len(restored["observation_state"]["fingerprints"]) == 20_000
        assert restored["observation_state"]["fingerprints"]["CN.SH.019999"] == "b" * 64
        assert read(reopened, "ANALYSIS_ONLY") == checkpoint()
        assert reopened.status() == before
        assert calls == []
    finally:
        reopened.close()
        reopened_lease.close()


def test_scope_isolation_and_return_values_cannot_mutate_persisted_checkpoint(owned_scheduler):
    scheduler, _, calls = owned_scheduler
    record(scheduler, checkpoint(news=True))
    assert read(scheduler, account="another-account") is None
    assert read(scheduler, config="c" * 64) is None
    assert read(scheduler, kind="ANALYSIS_ONLY") is None
    other = checkpoint()
    other["cursor"] = 81
    returned = record(scheduler, other, kind="ANALYSIS_ONLY", account="another-account")
    returned["report"]["status"] = "MUTATED"
    returned["cursor"] = 92
    assert read(scheduler, kind="ANALYSIS_ONLY", account="another-account") == other
    assert read(scheduler)["cursor"] == 17
    assert calls == []


@pytest.mark.parametrize("field,value", [
    ("cursor", True), ("cursor", -1), ("cursor", 1.5),
    ("next_run_at", "2026-10-23T18:10:00"), ("next_run_at", None),
    ("running", True),
    ("report", {f"part{n}": "x" * 4096 for n in range(17)}),
])
def test_invalid_or_oversize_checkpoint_cannot_append(owned_scheduler, field, value):
    scheduler, _, calls = owned_scheduler
    invalid = checkpoint()
    invalid[field] = value
    with pytest.raises(PaperSchedulerError, match="SCHEDULER_RESEARCH_FOLLOWUP_CHECKPOINT_INVALID"):
        record(scheduler, invalid)
    assert read(scheduler) is None
    assert calls == []


@pytest.mark.parametrize("field,value", [
    ("schema_id", "SOURCE_BODY"), ("account_id", "another-account"),
    ("configuration_digest", "c" * 64),
    ("fingerprints", {"CN.SH.600000": "news article text"}),
    ("fingerprints", {" not canonical ": "b" * 64}),
    ("article", "source body is forbidden"),
])
def test_news_observation_accepts_only_bound_fingerprints(owned_scheduler, field, value):
    scheduler, _, _ = owned_scheduler
    invalid = checkpoint(news=True)
    invalid["observation_state"][field] = value
    with pytest.raises(PaperSchedulerError, match="SCHEDULER_RESEARCH_FOLLOWUP_CHECKPOINT_INVALID"):
        record(scheduler, invalid)
    with pytest.raises(PaperSchedulerError, match="SCHEDULER_RESEARCH_FOLLOWUP_CHECKPOINT_INVALID"):
        record(scheduler, checkpoint(news=True), kind="ANALYSIS_ONLY")
    assert read(scheduler) is None


def test_news_fingerprint_limit_is_independent_of_report_limit(owned_scheduler):
    scheduler, _, _ = owned_scheduler
    with pytest.raises(PaperSchedulerError, match="SCHEDULER_RESEARCH_FOLLOWUP_CHECKPOINT_INVALID"):
        record(scheduler, checkpoint(news=True, count=20_001))
    assert read(scheduler) is None


def test_closed_and_callback_reentrant_access_fail_closed(owned_scheduler):
    scheduler, _, calls = owned_scheduler
    errors = []

    def runner(task):
        for operation in (lambda: read(scheduler), lambda: record(scheduler, checkpoint())):
            with pytest.raises(PaperSchedulerError) as error:
                operation()
            errors.append(error.value.code)
        calls.append(task.task_key)
        return {}

    scheduler._runner = runner
    instant = datetime.fromisoformat("2026-10-23T09:00:00+08:00")
    scheduler.tick(BoundedClock(instant, instant, "controlled-clock"))
    assert errors == ["SCHEDULER_REENTRANT_OPERATION"] * 2
    assert len(calls) == 1
    assert read(scheduler) is None
    scheduler.close()
    for operation in (lambda: read(scheduler), lambda: record(scheduler, checkpoint())):
        with pytest.raises(PaperSchedulerError, match="SCHEDULER_PROCESS_NOT_RUNNING"):
            operation()


def test_cold_read_rechecks_original_hash_chain_after_write(owned_scheduler):
    scheduler, lease, _ = owned_scheduler
    record(scheduler, checkpoint(news=True))
    with sqlite3.connect(scheduler.path) as db:
        raw = db.execute("SELECT body FROM events WHERE seq=2").fetchone()[0]
        damaged = json.loads(raw)
        damaged["command"]["request"]["checkpoint"]["cursor"] = 999
        db.execute("UPDATE events SET body=? WHERE seq=2", (json.dumps(damaged),))
    with pytest.raises(PaperSchedulerError, match="SCHEDULER_EVENT_INTEGRITY_FAILURE"):
        read(scheduler)
    with pytest.raises(PaperSchedulerError, match="SCHEDULER_EVENT_INTEGRITY_FAILURE"):
        read(scheduler, account="another-account")
    scheduler.close()
    with pytest.raises(PaperSchedulerError, match="SCHEDULER_EVENT_INTEGRITY_FAILURE"):
        PaperScheduler.open(scheduler.profile_dir, profile_lease=lease, runner=lambda task: {})


@pytest.mark.parametrize("damage", ["state", "checkpoint", "receipt", "kind"])
def test_valid_hashes_cannot_hide_invalid_followup_event_semantics(owned_scheduler, damage):
    scheduler, _, _ = owned_scheduler
    record(scheduler, checkpoint(news=True))
    verified = scheduler._read_verified()
    with sqlite3.connect(scheduler.path) as db:
        body = json.loads(db.execute("SELECT body FROM events WHERE seq=2").fetchone()[0])
    state, command = deepcopy(body["state"]), deepcopy(body["command"])
    kind = "RESEARCH_FOLLOWUP_RECORDED"
    if damage == "state":
        state["plan_state"] = "PAUSED"
    elif damage == "checkpoint":
        command["request"]["checkpoint"]["observation_state"]["account_id"] = "another-account"
    elif damage == "receipt":
        command["result"]["status"] = "SUCCEEDED"
    elif damage == "kind":
        kind = "CONTROLLED"
    from aq_next.paper_scheduler import _digest
    command["key"] = "research-followup-" + _digest({
        "request": command["request"], "previous": verified["head"][1],
    })
    # Append adversarial, correctly chained content through the real journal/anchor.
    scheduler._append_event(kind, state, command=command, expected_head=verified["head"])
    with pytest.raises(PaperSchedulerError, match="SCHEDULER_RESEARCH_FOLLOWUP_INTEGRITY_FAILURE"):
        read(scheduler)
