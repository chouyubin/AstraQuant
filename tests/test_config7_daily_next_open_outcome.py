"""Isolated Scheduler journal tests, not Model, Source, Book, or order evidence."""
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timedelta
import json
import shutil
import sqlite3
from types import SimpleNamespace

import pytest

from aq_next.paper_application import PaperApplicationError, _ScheduledResearchRunner
from aq_next.paper_scheduler import (
    BoundedClock,
    PaperScheduler,
    PaperSchedulerError,
    ScheduleManifest,
    _automatic_outcome_status,
    _RootDailyNextOpenOutcome,
)
from aq_next.persistence.profile_lease import ProfileLease


FRIDAY = "2026-11-20"
MONDAY = "2026-11-23"
TUESDAY = "2026-11-24"
DAYS = (FRIDAY, MONDAY, TUESDAY)
CUTOFF = FRIDAY + "T15:52:00+08:00"
DECISION = FRIDAY + "T16:35:00+08:00"
RESULT = "a" * 64
TEAM = ("TEAMRUN2-" + "b" * 24, "c" * 64)
POLICY = "controlled-policy@1"
WITNESS = "root_daily_next_open"
INVALID = "PAPER_RESEARCH_OUTCOME_INVALID"


def _manifest(*, days=DAYS, slot="16:30:00"):
    return ScheduleManifest(
        "controlled-schedule", 1, "controlled-calendar", days, (slot,),
        "13:00:00", "16:40:00", "17:00:00",
    )


def _clock(slot="16:30:00", seconds=1):
    lower = datetime.fromisoformat(FRIDAY + "T" + slot + "+08:00") + timedelta(seconds=seconds)
    return BoundedClock(lower, lower + timedelta(seconds=1), "CONTROLLED_SCHEDULER_TEST")


def _outcome(task, *, target=MONDAY, team=True):
    rows = [
        {"instrument_id": "CN.SH.600519", "action": "BUY", "status": "ACCEPTED",
         "receipt": {"state": "ACCEPTED", "order_id": "fixture-order", "version": 3}},
        {"instrument_id": "CN.SZ.000001", "action": "BUY", "status": "NO_ORDER",
         "receipt": {"state": "NO_ORDER", "reason_code": "LOT_BELOW_MIN", "orders_created": 0}},
    ]
    value = {
        "task_id": task.task_key, "mode": "PAPER", "acceptable_for_paper": True,
        "research_completed_at": DECISION, "actions": ["BUY", "BUY"],
        "automatic_acceptance": "COMPLETED", "automatic_acceptances": rows,
        "acceptance_binding": {
            "task_key": task.task_key, "schedule_id": task.schedule_id,
            "manifest_version": task.manifest_version, "calendar_id": task.calendar_id,
            "target_date": target, "policy_id": POLICY,
        },
    }
    if team:
        value.update(result_id=RESULT, team_run_id=TEAM[0], team_binding_hash=TEAM[1])
    return value


def _resolve_team(result_id):
    return TEAM if result_id == RESULT else None


def _witness(task):
    return {
        "schema": "AQN-PAPER-SCHEDULED-NEXT-OPEN/1",
        "manifest_digest": task.manifest_digest,
        "policy_digest": "d" * 64,
        "snapshot_cutoff": CUTOFF,
    }


def _signed(owner, runner, task, raw, **changes):
    binding = raw["acceptance_binding"]
    # Controlled producer-side input at the original callback seam. No App,
    # Session or Ledger state is fabricated or written by these Scheduler tests.
    proof = _RootDailyNextOpenOutcome(
        raw, owner, runner, task, raw["result_id"], raw["research_completed_at"],
        binding["policy_id"], "d" * 64, CUTOFF, binding["target_date"],
    )
    return replace(proof, **changes)


@pytest.fixture
def make_scheduler(tmp_path, monkeypatch):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    instances = []

    def make(produce, *, manifest=None, bind=True):
        runner = object.__new__(_ScheduledResearchRunner)
        calls = []

        def controlled(original, task):
            assert original is runner
            calls.append(task)
            return produce(scheduler, original, task)

        monkeypatch.setattr(_ScheduledResearchRunner, "__call__", controlled)
        scheduler = PaperScheduler.create(
            profile, profile_lease=lease, manifest=manifest or _manifest(),
            runner=runner, command_key="controlled-create", team_reference_resolver=_resolve_team,
        )
        instances.append(scheduler)
        if bind:
            scheduler._bind_root_daily_outcome_runner(runner)
        return scheduler, calls

    try:
        yield make, profile, lease, instances
    finally:
        for instance in reversed(instances):
            instance.close()
        lease.close()


def test_unwitnessed_legitimate_next_open_reproduces_the_old_failure(make_scheduler):
    make, _profile, _lease, _instances = make_scheduler
    scheduler, _ = make(lambda _scheduler, _runner, task: _outcome(task))
    result = scheduler.tick(_clock())
    assert result["status"] == "FAILED"
    assert result["outcome"] == {"code": INVALID, "runner_reason": INVALID}


def test_original_calendar_next_open_is_journaled_once_and_replayed(make_scheduler, tmp_path):
    make, profile, lease, instances = make_scheduler
    scheduler, calls = make(lambda owner, runner, task: _signed(owner, runner, task, _outcome(task)))
    first = scheduler.tick(_clock())
    (request,) = calls
    expected = _outcome(request)
    expected["acceptance_binding"][WITNESS] = _witness(request)
    assert first == {"status": "SUCCEEDED", "task_key": request.task_key, "outcome": expected}
    assert scheduler.status()["last_task"]["outcome"] == expected
    assert scheduler.tick(_clock(seconds=3))["status"] == "NO_DUE_TASK"
    assert len(calls) == 1

    # A new calendar at the head cannot reinterpret the original TaskFinished.
    scheduler.install_manifest("controlled-later-manifest", replace(
        _manifest(), version=2, calendar_id="new-controlled-calendar", trading_days=(TUESDAY,),
    ))
    assert scheduler.status()["manifest_version"] == 2
    scheduler.close()
    cold_path = tmp_path / "cold.sqlite3"
    shutil.copyfile(profile / PaperScheduler.FILE_NAME, cold_path)
    anchor = (profile / PaperScheduler.ANCHOR_FILE_NAME).read_bytes()
    cold_inputs = dict(
        expected_profile_binding=PaperScheduler.profile_binding_for_lease(lease), anchor_bytes=anchor,
    )
    cold = PaperScheduler.inspect_cold_copy(cold_path, **cold_inputs)
    # No cold Session/Team copy was supplied, so don't claim independent Team verification.
    assert cold["result"] == "UNVERIFIED"
    assert cold["facts"]["task_status_counts"] == {"SUCCEEDED": 1}

    def unexpected(_task):
        pytest.fail("an already recorded slot was rerun")

    reopened = PaperScheduler.open(
        profile, profile_lease=lease, runner=unexpected, team_reference_resolver=_resolve_team,
    )
    instances.append(reopened)
    assert reopened.status()["last_task"]["outcome"] == expected
    assert reopened.status()["manifest_version"] == 2
    assert reopened.tick(_clock(seconds=4))["status"] == "SKIPPED_NON_TRADING_DAY"

    # A persisted stamp is an event/anchor fact, not trusted mutable JSON.
    with sqlite3.connect(cold_path) as db:
        seq, encoded = db.execute(
            "SELECT seq, body FROM events WHERE kind = 'TASK_FINISHED'"
        ).fetchone()
        body = json.loads(encoded)
        body["task"]["outcome"]["acceptance_binding"][WITNESS]["snapshot_cutoff"] = FRIDAY + "T15:53:00+08:00"
        db.execute("UPDATE events SET body=? WHERE seq=?", (
            json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False), seq,
        ))
    with pytest.raises(PaperSchedulerError, match="SCHEDULER_EVENT_INTEGRITY_FAILURE"):
        PaperScheduler.inspect_cold_copy(cold_path, **cold_inputs)


def test_existing_same_day_receipt_is_unchanged(make_scheduler):
    make, profile, lease, instances = make_scheduler
    scheduler, calls = make(lambda _owner, _runner, task: _outcome(task, target=FRIDAY, team=False),
                            manifest=_manifest(slot="14:00:00"), bind=False)
    first = scheduler.tick(_clock("14:00:00"))
    expected = _outcome(calls[0], target=FRIDAY, team=False)
    assert first["status"] == "SUCCEEDED"
    assert first["outcome"] == expected
    assert WITNESS not in first["outcome"]["acceptance_binding"]
    with sqlite3.connect(profile / PaperScheduler.FILE_NAME) as db:
        encoded, = db.execute("SELECT body FROM events WHERE kind='TASK_FINISHED'").fetchone()
    scheduler.close()
    reopened = PaperScheduler.open(profile, profile_lease=lease, runner=lambda _: {})
    instances.append(reopened)
    assert reopened.status()["last_task"]["outcome"] == expected
    with sqlite3.connect(profile / PaperScheduler.FILE_NAME) as db:
        assert db.execute("SELECT body FROM events WHERE kind='TASK_FINISHED'").fetchone() == (encoded,)


def _corrupt(raw, case):
    binding = raw["acceptance_binding"]
    rows = raw["automatic_acceptances"]
    if case == "same_day":
        binding["target_date"] = FRIDAY
    elif case == "weekend":
        binding["target_date"] = "2026-11-21"
    elif case == "skip_open":
        binding["target_date"] = TUESDAY
    elif case == "wrong_calendar":
        binding["calendar_id"] = "different-control-calendar"
    elif case == "wrong_version":
        binding["manifest_version"] = True
    elif case == "decision_at_freeze":
        raw["research_completed_at"] = FRIDAY + "T17:00:00+08:00"
    elif case == "decision_before_claim":
        raw["research_completed_at"] = FRIDAY + "T16:30:00+08:00"
    elif case == "duplicate_instrument":
        rows[1]["instrument_id"] = rows[0]["instrument_id"]
    elif case == "duplicate_order":
        rows[1].update(status="ACCEPTED", receipt=deepcopy(rows[0]["receipt"]))
    return raw


@pytest.mark.parametrize("case", [
    "same_day", "weekend", "skip_open", "wrong_calendar", "wrong_version",
    "decision_at_freeze", "decision_before_claim", "duplicate_instrument", "duplicate_order",
    "outside_market_completion", "no_tail", "wrong_policy", "wrong_result", "wrong_owner",
    "stale_request", "no_bound_runner", "forged_raw_stamp",
])
def test_live_rejects_impossible_unowned_or_duplicate_projection(make_scheduler, case):
    make, _profile, _lease, _instances = make_scheduler

    def produce(owner, runner, task):
        raw = _corrupt(_outcome(task), case)
        if case == "forged_raw_stamp":
            raw["acceptance_binding"][WITNESS] = _witness(task)
            return raw
        changes = {
            "outside_market_completion": {"snapshot_cutoff": FRIDAY + "T15:34:59+08:00"},
            "wrong_policy": {"policy_id": "another-policy"},
            "wrong_result": {"result_id": "e" * 64},
            "wrong_owner": {"scheduler": object()},
            "stale_request": {"request": replace(task)},
        }.get(case, {})
        return _signed(owner, runner, task, raw, **changes)

    scheduler, calls = make(
        produce, manifest=_manifest(days=(FRIDAY,) if case == "no_tail" else DAYS),
        bind=case != "no_bound_runner",
    )
    result = scheduler.tick(_clock())
    assert result["status"] == "FAILED"
    assert result["outcome"] == {"code": INVALID, "runner_reason": INVALID}
    assert scheduler.status()["last_task"]["outcome"] == result["outcome"]
    assert len(calls) == 1


@pytest.mark.parametrize("case", ["skip_open", "duplicate_instrument", "duplicate_order"])
def test_cold_task_validator_rejects_bad_facts_before_bundle_team_verification(make_scheduler, case):
    make, _profile, _lease, _instances = make_scheduler
    scheduler, _ = make(lambda owner, runner, task: _signed(owner, runner, task, _outcome(task)))
    assert scheduler.tick(_clock())["status"] == "SUCCEEDED"
    journal = scheduler._read_verified()
    key = journal["state"]["last_task_key"]
    task = deepcopy(journal["tasks"][key])
    _corrupt(task["outcome"], case)
    with pytest.raises(PaperSchedulerError, match=INVALID):
        PaperScheduler._validate_task(task, journal["manifests"])


@pytest.mark.parametrize("field", ["daily_scope_binding_json", "preset_activation_binding"])
def test_root_stamp_cannot_reclassify_scoped_or_preset_request(make_scheduler, field):
    make, _profile, _lease, _instances = make_scheduler
    scheduler, _ = make(lambda owner, runner, task: _signed(owner, runner, task, _outcome(task)))
    assert scheduler.tick(_clock())["status"] == "SUCCEEDED"
    task = scheduler.status()["last_task"]
    task[field] = "not-the-root-request"
    with pytest.raises(PaperSchedulerError, match=INVALID):
        _automatic_outcome_status(task["outcome"], task, manifest=_manifest())


def test_application_outcome_producer_refuses_untyped_inputs():
    runner = object.__new__(_ScheduledResearchRunner)
    runner._runtime = SimpleNamespace(_ledger=object())
    with pytest.raises(PaperApplicationError, match=INVALID):
        runner._root_daily_next_open_outcome(
            task=None, result=object(), snapshot=object(), spec=SimpleNamespace(policy=SimpleNamespace(policy_id=POLICY)),
            target_date=MONDAY, outcome={}, application=object(), execution=object(),
        )
