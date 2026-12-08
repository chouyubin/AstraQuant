"""CONTROLLED actual Bootstrap/worker/Risk/SQLite recovery, never natural UAT."""
from contextlib import contextmanager
import hashlib
import json
from threading import Event, Thread, current_thread
from time import monotonic, sleep

import pytest

from aq_next.execution.daily_nav_snapshot import DailyNavSnapshotStore
from aq_next.execution.paper_risk_gate import RiskOrderContext
from aq_next.execution.risk_lock_store import RiskLockStore
from aq_next.persistence.ledger import ClockReading
from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
from test_paper_start_application import _ready_resource_factory, _reviewed_start_payload
from test_research_now_route import started


def halt_test_pump(app):
    # A host that opened into a paused plan never started its workers, so there
    # is no pump to halt; that is a valid state, not a missing precondition.
    if app._scheduler_thread is None:
        return
    app._scheduler_stop.set()
    app._scheduler_wake.set()
    app._scheduler_thread.join(3)
    assert not app._scheduler_thread.is_alive()
    app._scheduler_thread = None
    app._scheduler_stop.clear()


def restart_test_pump(app):
    """Bring the real pump back after ``halt_test_pump``.

    ``start_scheduler()`` deliberately refuses to create any worker while one
    of the three is still alive (it cannot replace the handles without
    orphaning the live threads), so a halted pump is only restartable once the
    research and source-refresh workers have been quiesced as well.  The
    pump that comes back is the ordinary product thread driving the ordinary
    pump pass, not a test double.
    """
    for stop, wake, worker in (
        (app._research_stop, app._research_wake, app._research_thread),
        (app._source_stop, app._source_wake, app._source_thread),
    ):
        stop.set()
        wake.set()
        if worker is None:
            continue
        worker.join(3)
        assert not worker.is_alive(), "worker did not quiesce for the pump restart"
    app.start_scheduler()
    assert app._scheduler_thread is not None and app._scheduler_thread.is_alive()


@contextmanager
def recovery_host(tmp_path, *, baseline=True, rules=None):
    with started(tmp_path) as (bootstrap, _bench, clock, _entered, _finish):
        app = bootstrap.paper_application
        # Halt only the test-owned pump to make private recovery evaluations
        # deterministic. The issued application and all domain stores stay real.
        halt_test_pump(app)
        hub = app._ensure_risk_hub()
        hub["risk_store"].save(app.spec.account_id, 1, {"rules": rules or {
            "net_worth_floor": {"enabled": True, "threshold": "50000"},
            "profit_target": {"enabled": True, "basis": "DAILY_REALIZED", "target": "1000"},
            "max_daily_loss": {"enabled": True, "max_daily_loss": "1000"},
            "max_drawdown_pct": {"enabled": True, "max_drawdown_pct": "0.1"},
        }}, confirmation="USER_INTENT")
        if baseline:
            clock.value = "2026-09-15T15:01:00+08:00"
            row = hub["snapshots"].store_risk_snapshot(RiskOrderContext.capture(
                app._runtime._ledger.snapshot(), clock(), policy_version=2))
            assert hub["snapshots"].qualified_facts(row, app.spec.account_id) is not None
        yield app, clock, hub


def trigger(hub, rule, *, recovery="NEXT_TRADING_DAY_RECHECK"):
    # Constructing the historical lock tests recovery, not a natural trigger.
    return hub["lock_store"].trigger(rule=rule, trading_day="2026-09-15", mode="RESEARCH_ONLY",
        risk_policy_version=2, recovery=recovery, triggered_at="2026-09-15T14:00:00+08:00")


def test_next_day_recheck_releases_with_bound_server_facts_and_preserves_receipt(tmp_path):
    with recovery_host(tmp_path) as (app, clock, hub):
        locks = [trigger(hub, rule) for rule in ("R2", "R11")]
        financial_before = app._runtime._ledger.snapshot()
        clock.value = "2026-09-16T09:59:00+08:00"
        app._risk_next_day_recheck()
        reopened = RiskLockStore(hub["lock_store"].path, profile_lease=app._profile_lease)
        for lock in locks:
            row = reopened.get(lock["lock_id"])
            assert row["status"] == "RELEASED"
            outer = json.loads(row["release_evidence"])
            assert outer["released_by"] == "SYSTEM_RECOVERY"
            facts = json.loads(outer["evidence"])
            assert facts["recovery"] == "NEXT_TRADING_DAY_RECHECK"
            assert facts["risk_policy_version"] == 2
            assert facts["ledger_version"] == financial_before["version"]
            assert hashlib.sha256(facts["inputs"].encode()).hexdigest() == facts["input_digest"]
            assert json.loads(facts["inputs"])["trading_day"] == "2026-09-16"
            replay = app.release_risk_lock(lock_id=lock["lock_id"], base_risk_policy_version=2)
            assert replay["released"] is False and replay["release_evidence"] == row["release_evidence"]
        app._risk_next_day_recheck()
        assert len(reopened.history()) == 2
        assert app._runtime._ledger.snapshot() == financial_before


def test_existing_worker_performs_first_new_trading_day_recheck(tmp_path):
    with recovery_host(tmp_path) as (app, clock, hub):
        lock = trigger(hub, "R11")
        clock.value = "2026-09-16T09:59:00+08:00"
        restart_test_pump(app)
        app._scheduler_wake.set()
        deadline = monotonic() + 3
        while hub["lock_store"].get(lock["lock_id"])["status"] == "ACTIVE" and monotonic() < deadline:
            sleep(0.02)
        assert hub["lock_store"].get(lock["lock_id"])["status"] == "RELEASED"
        assert app._scheduler.status()["last_task"] is None
        assert app._runtime._ledger.snapshot()["orders"] == {}


@pytest.mark.parametrize("day", ["2026-09-15T15:02:00+08:00", "2026-09-17T09:59:00+08:00"])
def test_same_day_or_unknown_calendar_day_never_releases(tmp_path, day):
    with recovery_host(tmp_path) as (app, clock, hub):
        lock = trigger(hub, "R2")
        clock.value = day
        app._risk_next_day_recheck()
        assert hub["lock_store"].get(lock["lock_id"])["status"] == "ACTIVE"
        assert app._risk_recovery_checks == ()


def test_user_only_and_explicit_recovery_locks_are_not_automatically_released(tmp_path):
    with recovery_host(tmp_path) as (app, clock, hub):
        locks = [trigger(hub, "R1"), trigger(hub, "R12"),
                 trigger(hub, "R2", recovery="EXPLICIT_RELEASE_RECHECK"),
                 trigger(hub, "R11", recovery="USER_ACKNOWLEDGE")]
        clock.value = "2026-09-16T09:59:00+08:00"
        app._risk_next_day_recheck()
        assert {row["lock_id"] for row in hub["lock_store"].active()} == {row["lock_id"] for row in locks}


def test_missing_daily_baseline_retains_lock_and_reports_recheck_reason(tmp_path):
    with recovery_host(tmp_path, baseline=False) as (app, clock, hub):
        lock = trigger(hub, "R11")
        clock.value = "2026-09-16T09:59:00+08:00"
        app._risk_next_day_recheck()
        assert hub["lock_store"].get(lock["lock_id"])["status"] == "ACTIVE"
        result = app.status()["risk_recovery"]
        assert result["code"] == "RISK_UNLOCK_CONDITIONS_UNMET"
        assert result["last_recheck"][0]["recheck"] == ["DATA_STALE"]
        assert DailyNavSnapshotStore(
            hub["snapshots"].path, profile_lease=app._profile_lease
        ).read("2026-09-15") is None
        app._risk_next_day_recheck()
        attempts = [row for row in app._risk_observation_backoff.snapshot() if row["order_id"].startswith("unlock:")]
        assert len(attempts) == 1 and attempts[0]["attempt_count"] == 1


def test_all_monetary_rules_are_rechecked_before_next_day_unlock(tmp_path):
    with recovery_host(tmp_path, rules={"net_worth_floor": {"enabled": True, "threshold": "100000"}}) as (app, clock, hub):
        lock = trigger(hub, "R2")
        clock.value = "2026-09-16T09:59:00+08:00"
        app._risk_next_day_recheck()
        assert hub["lock_store"].get(lock["lock_id"])["status"] == "ACTIVE"
        assert app._risk_recovery_checks[0]["recheck"] == ["R1"]


@pytest.mark.parametrize("action", ["PAUSE", "STOP"])
def test_operator_control_prevents_next_day_recovery(tmp_path, action):
    with recovery_host(tmp_path) as (app, clock, hub):
        lock = trigger(hub, "R11")
        app.control("operator-control", action)
        clock.value = "2026-09-16T09:59:00+08:00"
        app._risk_next_day_recheck()
        assert hub["lock_store"].get(lock["lock_id"])["status"] == "ACTIVE"
        assert app._risk_recovery_checks == ()


@pytest.mark.parametrize("race,expected", [
    ("policy", "RISK_POLICY_VERSION_CONFLICT"),
    ("clock", "TRADING_WINDOW_CLOSED"),
    ("uncertainty", "CLOCK_UNCERTAINTY_EXCEEDED"),
    ("trust", "CLOCK_NOT_TRUSTED"),
    ("pause", "AUTO_RESEARCH_SUPERSEDED"),
])
def test_final_recheck_fences_policy_clock_and_queued_operator(tmp_path, race, expected):
    with recovery_host(tmp_path) as (app, clock, hub):
        lock = trigger(hub, "R11")
        hub["risk_store"].save(app.spec.account_id, 2, {"rules": {
            "trading_window": {"start": "09:30", "end": "10:00"}}}, confirmation="USER_INTENT")
        clock.value = "2026-09-16T09:59:00+08:00"
        original = app._account_risk_observation
        def observed(**kwargs):
            inputs = original(**kwargs)
            if race == "policy":
                hub["risk_store"].save(app.spec.account_id, 3, {"mode": "RESEARCH_ONLY"}, confirmation="USER_INTENT")
            elif race == "clock":
                clock.value = "2026-09-16T10:00:00+08:00"
            elif race == "uncertainty":
                original_read = clock()
                from datetime import timedelta
                clock.commit_reading = lambda: ClockReading(original_read.lower, original_read.upper + timedelta(seconds=2), original_read.origin)
            elif race == "pause":
                # Actual operator registration advances the gate's epoch.
                app.control("racing-pause", "PAUSE")
            elif race == "trust":
                from dataclasses import replace
                app._spec = replace(app.spec, trusted_clock_ready=False)
            return inputs
        app._account_risk_observation = observed  # wrap, do not replace real facts
        app._risk_next_day_recheck()
        assert hub["lock_store"].get(lock["lock_id"])["status"] == "ACTIVE"
        result = app._risk_recovery_checks[0]
        assert result["code"] == expected or expected in result["recheck"]


def test_concurrent_explicit_release_retains_first_receipt_without_duplicate_migration(tmp_path):
    with recovery_host(tmp_path) as (app, clock, hub):
        lock = trigger(hub, "R11")
        clock.value = "2026-09-16T09:59:00+08:00"
        entered, finish = Event(), Event()
        original = app._account_risk_observation
        def observed(**kwargs):
            inputs = original(**kwargs)
            if current_thread().name == "controlled-auto-recheck":
                entered.set()
                assert finish.wait(3)
            return inputs
        app._account_risk_observation = observed
        worker = Thread(target=app._risk_next_day_recheck, name="controlled-auto-recheck")
        worker.start()
        try:
            assert entered.wait(3)
            receipt = app.release_risk_lock(lock_id=lock["lock_id"], base_risk_policy_version=2)
            assert receipt["released"] is True
        finally:
            finish.set()
            worker.join(3)
        assert not worker.is_alive()
        assert hub["lock_store"].get(lock["lock_id"])["release_evidence"] == receipt["release_evidence"]
        assert json.loads(receipt["release_evidence"])["released_by"] == "USER_SESSION"
        assert len(hub["lock_store"].history()) == 1


def test_full_application_reopen_preserves_pause_lock_and_prior_then_rechecks(tmp_path):
    with recovery_host(tmp_path) as (app, clock, hub):
        lock = trigger(hub, "R11")
        prior = hub["snapshots"].read("2026-09-15")
        app.control("pause-before-reopen", "PAUSE")
        profile, lease = app._profile_dir, app._runtime._session_store._profile_lease
        cash = app._runtime._ledger.snapshot()["cash"]
        app.close()
        factory = _ready_resource_factory()
        def next_day_resources(path, configuration, *, profile_lease):
            # The Bootstrap calls every resource factory with the exact Lease it
            # holds; forwarding it is what lets the reopened host build real
            # stores instead of failing the open.
            resources = factory(path, configuration, profile_lease=profile_lease)
            resources.ledger_clock.value = "2026-09-16T09:59:00+08:00"
            return resources
        bootstrap = create_bootstrap_application(profile, lease, resource_factory=next_day_resources)
        try:
            bootstrap.open_paper_application(command_key="reopen-controlled")
            reopened = bootstrap.paper_application
            halt_test_pump(reopened)
            reopened_hub = reopened._ensure_risk_hub()
            assert reopened_hub["lock_store"].get(lock["lock_id"])["status"] == "ACTIVE"
            assert reopened_hub["snapshots"].read("2026-09-15") == prior
            reopened._risk_next_day_recheck()
            assert reopened_hub["lock_store"].get(lock["lock_id"])["status"] == "ACTIVE"
            # A host opened from configuration is a deferred host: it requires
            # the reviewed Start, and a bare RESUME is refused with
            # PAPER_START_REQUIRED.  Resume the way the product does.
            bench = bootstrap_workbench_for(bootstrap)
            identity = bench.status()["paper_start_review"]
            started = bench.execute("start_paper_application", _reviewed_start_payload(identity))
            assert started["status"] == "STARTED"
            assert started["steps"]["resume"] == {"status": "ACTIVE"}
            reopened._risk_next_day_recheck()
            assert reopened_hub["lock_store"].get(lock["lock_id"])["status"] == "RELEASED"
            ledger = reopened._runtime._ledger.snapshot()
            assert ledger["cash"] == cash and ledger["orders"] == {} and ledger["lots"] == []
        finally:
            bootstrap.close()


def test_startup_gap_day_uses_shanghai_day_when_trusted_clock_is_utc(tmp_path):
    with recovery_host(tmp_path, baseline=False) as (app, clock, hub):
        clock.value = "2026-09-15T16:01:00+00:00"  # Shanghai 09/16 00:01
        app._risk_recovery_pass()
        row = hub["snapshots"].read("2026-09-15")
        assert row["status"] == "INCOMPLETE"
        assert hub["snapshots"].qualified_facts(row, app.spec.account_id) is None
