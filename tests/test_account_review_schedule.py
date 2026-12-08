from __future__ import annotations

from datetime import date, datetime, time as day_time, timedelta
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import threading
import time
from zoneinfo import ZoneInfo

import pytest

from aq_next.paper_background_host import BackgroundHostPreferences
from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.research.account_review import AccountReviewError, AccountReviewService
from aq_next.research.account_review_schedule import AccountReviewSchedule


_SHANGHAI = ZoneInfo("Asia/Shanghai")


class _Clock:
    def __init__(self, value: datetime):
        self._lock = threading.Lock()
        self._value = value

    def __call__(self) -> datetime:
        with self._lock:
            return self._value

    def set(self, value: datetime) -> None:
        with self._lock:
            self._value = value


class _ExecutionAdapter:
    def request_keep_awake(self):
        return True

    def release_keep_awake(self):
        return True


class _RegistryAdapter:
    def __init__(self):
        self.values = {}

    def read_run_value(self, name):
        return self.values.get(name)

    def write_run_value(self, name, command):
        self.values[name] = command

    def remove_run_value(self, name, expected_command):
        if self.values.get(name) == expected_command:
            self.values.pop(name, None)


class _NotificationAdapter:
    def show(self, *_args):
        return True


def _launch_command(profile: Path) -> list[str]:
    return [sys.executable, "-m", "aq_next.desktop", "--profile-root", str(profile)]


def _wait_for(predicate, *, timeout: float = 5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.01)
    raise AssertionError("condition was not reached before timeout")


def _open_account(profile: Path, *, command_key: str):
    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    workbench = bootstrap_workbench_for(bootstrap)
    initialized = workbench.execute(
        "initialize_account",
        {"command_key": command_key, "initial_cash": "100000.00"},
    )
    account_id = initialized.get("account_id")
    assert type(account_id) is str and account_id
    return lease, bootstrap, workbench, account_id


def _bind_review_calendar(bootstrap, account_id: str, *days: date) -> None:
    bootstrap.account_configuration = lambda: {
        "status": "CONFIGURED",
        "configuration": {
            "account_id": account_id,
            "schedule": {"trading_days": [day.isoformat() for day in days]},
        },
    }


def _financial_hashes(profile: Path) -> dict[str, str]:
    names = (
        "paper.sqlite3", "paper-risk.sqlite3", "paper-scheduler.sqlite3",
        "paper-scheduler.anchor",
    )
    return {
        name: hashlib.sha256((profile / name).read_bytes()).hexdigest()
        for name in names if (profile / name).is_file()
    }


def _fake_report(account_id: str, review_date: str) -> dict:
    return {
        "schema": "AQN-ACCOUNT-DAILY-REVIEW/1",
        "review_id": f"AR-{account_id}-{review_date}",
        "account_id": account_id,
        "date": review_date,
        "status": "NO_ACTIVITY",
        "sections": {
            "orders_and_fills": {"activity": "NO_LEDGER_ACTIVITY_OBSERVED"},
        },
    }


def _model_explanation_report(
    account_id: str, review_date: str, version: int, *, busy: bool,
) -> dict:
    judgment = (
        {"status": "BLOCKED", "reason": "MODEL_BUSY_RETRY"}
        if busy else {
            "status": "GENERATED",
            "text": "Facts reviewed; no strategy change recommended.",
            "advisory_only": True,
            "strategy_change_requires_user_approval": True,
        }
    )
    return {
        "schema": "AQN-ACCOUNT-DAILY-REVIEW/1",
        "review_id": f"AR-{account_id}-{review_date}-v{version}",
        "account_id": account_id,
        "date": review_date,
        "status": "PARTIAL",
        "sections": {
            "orders_and_fills": {"activity": "NO_LEDGER_ACTIVITY_OBSERVED"},
            "judgment_and_deviations": judgment,
        },
    }


def _model_retry_workbench(account_id: str, calls, *, successful_on_attempt=None):
    guard = threading.Lock()
    saved_reports: list[dict] = []
    generation_count = 0

    def execute(action, payload):
        nonlocal generation_count
        with guard:
            calls.append((action, dict(payload)))
            if action == "account_review_list":
                return {"reports": [dict(report) for report in saved_reports], "next_cursor": None}
            if action == "account_review_generate":
                generation_count += 1
                busy = (
                    successful_on_attempt is None
                    or generation_count < successful_on_attempt
                )
                report = _model_explanation_report(
                    account_id, payload["date"], generation_count, busy=busy,
                )
                saved_reports[:] = [report]
                return {"report": report}
            raise AssertionError(f"unexpected workbench action: {action}")

    return execute, saved_reports, guard


def _create_review_report_store(profile: Path) -> None:
    with sqlite3.connect(profile / "account-review.sqlite3"):
        pass


def _fake_workbench(account_id: str, calls: list[tuple[str, dict]], lock=None):
    guard = lock or threading.Lock()

    def execute(action, payload):
        with guard:
            calls.append((action, dict(payload)))
        if action == "account_review_list":
            return {"reports": [], "next_cursor": None}
        if action == "account_review_generate":
            return {"report": _fake_report(account_id, payload["date"])}
        raise AssertionError(f"unexpected workbench action: {action}")

    return execute


@pytest.fixture
def refresh_host(tmp_path):
    """Original generator with persisted controlled facts, never a live account/model."""
    profile = tmp_path / "refresh-profile"
    profile.mkdir()
    clock = _Clock(datetime(2026, 11, 13, 16, 0, tzinfo=_SHANGHAI))
    account_id = "controlled-refresh-account"
    facts_path = profile / "controlled-ledger-facts.json"
    facts_path.write_text(json.dumps({
        "account_id": account_id, "version": 1, "orders": {}, "lots": [],
        "cash": "10000.00", "realized_pnl": "0.00",
    }), encoding="utf-8")
    calls, model_calls, schedules = [], [], []
    model_mode = ["success"]
    account = [account_id]
    lease = ProfileLease.acquire(profile)

    class StoredFacts:
        def snapshot(self):
            return json.loads(facts_path.read_text(encoding="utf-8"))

    def explain(facts):
        model_calls.append(facts["_account_review_request_id"])
        if model_mode[0] == "failed":
            raise OSError("controlled model failure; no transport")
        if model_mode[0] == "busy":
            raise AccountReviewError("MODEL_BUSY_RETRY")
        return "Controlled advisory; no execution authority."

    service = AccountReviewService(
        profile, lease, account_id=account_id, ledger=StoredFacts(),
        model_explainer=explain, clock=clock,
    )

    def execute(action, payload):
        calls.append((action, dict(payload)))
        return service.execute(action.removeprefix("account_review_"), payload)

    def make_schedule(executor=execute):
        schedule = AccountReviewSchedule(
            profile, lease, account_setup=lambda: {
                "status": "INITIALIZED", "account": {"account_id": account[0]},
            }, execute_workbench=executor, clock=clock,
        )
        schedules.append(schedule)
        return schedule

    def add_fact(number):
        facts = json.loads(facts_path.read_text(encoding="utf-8"))
        facts["version"] += 1
        facts["orders"][f"controlled-late-{number}"] = {
            "state": "ACCEPTED", "accepted_at": "2026-11-13T16:10:00+08:00",
            "terms": {"target_date": "2026-11-13", "instrument_id": "CN.SH.600000",
                      "side": "BUY", "quantity": 100, "limit_price": "10.00"},
        }
        facts_path.write_text(json.dumps(facts), encoding="utf-8")

    yield {
        "profile": profile, "clock": clock, "service": service, "calls": calls,
        "model_calls": model_calls, "model_mode": model_mode, "account": account,
        "make_schedule": make_schedule, "execute": execute, "add_fact": add_fact,
    }
    for schedule in schedules:
        schedule.close()
        _wait_for(lambda: not schedule.status()["in_flight"])
    lease.close()


def _tick_complete(schedule):
    schedule.tick()
    _wait_for(lambda: not schedule.status()["in_flight"])
    return schedule.status()


def _complete_after_authority_contention(schedule, clock, errors, target_date, *, account_id):
    """Advance only the real scheduler's bounded retry, never a gate override."""
    for _ in range(4):
        _wait_for(lambda: not schedule.status()["in_flight"])
        status = schedule.status()
        if status.get("last_success", {}) and status["last_success"]["date"] == target_date:
            return status
        assert status["state"] == "RETRY_WAIT", status
        assert status["last_error"] == "PROFILE_TRANSFER_STATE_INVALID", status
        assert status["last_attempt_date"] == target_date, status
        assert status["last_attempt_at"] is not None, status
        current_errors = [
            record for record in errors
            if record["account_id"] == account_id
            and record["attempt_at"] == status["last_attempt_at"]
            and record["action"] in {"account_review_generate", "account_review_list"}
        ]
        assert len(current_errors) == 1, "current account/attempt error required"
        error, codes = current_errors[0]["error"], []
        while error is not None:
            codes.append(getattr(error, "code", None))
            error = error.__cause__
        assert "PROFILE_CUT_AUTHORITY_BUSY" in codes, codes
        assert "PROFILE_IN_USE" in codes, codes
        clock.set(datetime.fromisoformat(status["next_due"]))
        schedule.tick()
    raise AssertionError(f"original authority retry did not complete: {schedule.status()}")


def test_original_transfer_authority_contention_precedes_review_generation(tmp_path, isolated_user_data_dir):
    from aq_next.persistence.profile_cut_authority import ProfileCutAuthority

    profile = tmp_path / "profile"
    lease, bootstrap, workbench, account_id = _open_account(profile, command_key="controlled-authority-contention")
    authority = ProfileCutAuthority.open()
    assert authority.root.is_relative_to(isolated_user_data_dir)
    # A lease alone would create an uninitialized authority directory. Use the
    # original owner API inside the isolated fixture before testing contention.
    authority.initialize()
    today = datetime.now(_SHANGHAI).date()
    clock = _Clock(datetime.combine(today, day_time(16, 0), tzinfo=_SHANGHAI))
    errors = []

    def execute(action, payload):
        attempt_at = clock().isoformat()
        try:
            return workbench.execute(action, payload)
        except Exception as exc:
            errors.append({
                "account_id": account_id, "action": action,
                "attempt_at": attempt_at, "error": exc,
            })
            raise

    schedule = AccountReviewSchedule(profile, lease, account_setup=bootstrap.account_setup,
                                     execute_workbench=execute, clock=clock)
    finance_before = _financial_hashes(profile)
    try:
        # The original authority lease is genuinely held; no qualified/ready stub.
        with ProfileLease.acquire(authority.root):
            blocked = _tick_complete(schedule)
            assert blocked["state"] == "RETRY_WAIT"
            assert blocked["attempt_count"] == 1
            assert blocked["last_error"] == "PROFILE_TRANSFER_STATE_INVALID"
            assert not (profile / "account-review.sqlite3").exists()
            assert _financial_hashes(profile) == finance_before
            # Capture another real failed attempt so stale evidence is distinct
            # from the current attempt, even though the cause codes are equal.
            clock.set(datetime.fromisoformat(blocked["next_due"]))
            blocked = _tick_complete(schedule)
            assert blocked["state"] == "RETRY_WAIT"
            assert blocked["attempt_count"] == 2
        assert len(errors) == 2
        assert errors[0]["attempt_at"] != errors[1]["attempt_at"]
        before_clock, before_status = clock(), schedule.status()
        for unrelated_errors in (
            [{**errors[-1], "account_id": "another-account"}],
            [errors[0]],
            [{**errors[-1], "action": "account_review_get"}],
        ):
            with pytest.raises(AssertionError, match="current account/attempt error required"):
                _complete_after_authority_contention(
                    schedule, clock, unrelated_errors, today.isoformat(), account_id=account_id,
                )
            assert clock() == before_clock
            assert schedule.status() == before_status
            assert len(errors) == 2
            assert not (profile / "account-review.sqlite3").exists()
        completed = _complete_after_authority_contention(
            schedule, clock, errors, today.isoformat(), account_id=account_id,
        )
        report = workbench.execute("account_review_get", {"review_id": completed["last_success"]["report_id"]})["report"]
        assert report["account_id"] == account_id and report["revision"] == 1
        assert _financial_hashes(profile) == finance_before
    finally:
        schedule.close()
        bootstrap.close()
        lease.close()


@pytest.mark.parametrize("flag", [None, 0, 1, "true", "false", "UNKNOWN", [], {}])
def test_refresh_flag_is_strict_bool_before_collection(refresh_host, flag):
    host = refresh_host
    with pytest.raises(AccountReviewError, match="REFRESH_IF_CHANGED_INVALID"):
        host["service"].execute("generate", {"date": "2026-11-13", "refresh_if_changed": flag})
    with pytest.raises(AccountReviewError, match="REFRESH_IF_CHANGED_INVALID"):
        host["service"].generate("2026-11-13", refresh_if_changed=flag)
    assert host["model_calls"] == []
    assert not (host["profile"] / "account-review.sqlite3").exists()


def test_refresh_reuses_failed_facts_but_preserves_explicit_model_retry(refresh_host):
    host = refresh_host
    host["model_mode"][0] = "failed"
    service = host["service"]
    first = service.generate("2026-11-13")
    assert first["sections"]["judgment_and_deviations"]["reason"] == "MODEL_EXPLANATION_UNAVAILABLE"
    host["clock"].set(datetime(2026, 11, 13, 16, 30, tzinfo=_SHANGHAI))
    repeated = service.execute("generate", {"date": "2026-11-13", "refresh_if_changed": True})["report"]
    assert repeated == first
    assert len(host["model_calls"]) == len(service.list_reports()["reports"]) == 1
    retried = service.generate("2026-11-13", refresh_if_changed=False)
    assert retried["facts_digest"] == first["facts_digest"]
    assert retried["revision"] == 2 and len(host["model_calls"]) == 2
    host["add_fact"](1)
    changed = service.generate("2026-11-13", refresh_if_changed=True)
    assert changed["facts_digest"] != first["facts_digest"]
    assert changed["revision"] == 3
    assert service.generate("2026-11-13", refresh_if_changed=True) == changed
    assert len(host["model_calls"]) == 3
    assert service.get(first["review_id"]) == first


def test_scheduled_refresh_versions_late_facts_only_at_fixed_observation_points(refresh_host):
    host = refresh_host
    schedule = host["make_schedule"]()
    first = _tick_complete(schedule)["last_success"]
    first_report = host["service"].get(first["report_id"])
    assert schedule.status()["next_due"] == "2026-11-13T16:30:00+08:00"
    host["clock"].set(datetime(2026, 11, 13, 16, 29, 59, tzinfo=_SHANGHAI))
    for _ in range(5):
        schedule.tick()
    assert len(host["model_calls"]) == 1
    assert len(host["calls"]) == 1
    host["clock"].set(datetime(2026, 11, 13, 16, 30, tzinfo=_SHANGHAI))
    assert _tick_complete(schedule)["last_success"] == first
    assert len(host["model_calls"]) == len(host["service"].list_reports()["reports"]) == 1
    assert host["calls"][-1] == ("account_review_generate", {"date": "2026-11-13", "refresh_if_changed": True})
    host["add_fact"](1)
    host["clock"].set(datetime(2026, 11, 13, 20, 0, tzinfo=_SHANGHAI))
    second = _tick_complete(schedule)["last_success"]
    second_report = host["service"].get(second["report_id"])
    assert second_report["revision"] == 2 and len(host["model_calls"]) == 2
    assert second_report["sections"]["orders_and_fills"]["order_count"] == 1
    schedule.close()
    schedule = host["make_schedule"]()
    calls_before = list(host["calls"])
    _tick_complete(schedule)
    assert host["calls"] == calls_before
    host["clock"].set(datetime(2026, 11, 12, 20, 0, tzinfo=_SHANGHAI))
    assert _tick_complete(schedule)["state"] == "CLOCK_ROLLBACK"
    assert host["calls"] == calls_before
    host["add_fact"](2)
    host["clock"].set(datetime(2026, 11, 14, 10, 0, tzinfo=_SHANGHAI))
    third = _tick_complete(schedule)["last_success"]
    assert host["service"].get(third["report_id"])["revision"] == 3
    assert len(host["model_calls"]) == 3
    assert schedule.status()["next_due"] == "2026-11-14T16:00:00+08:00"
    host["add_fact"](3)
    host["clock"].set(datetime(2026, 11, 14, 15, 59, tzinfo=_SHANGHAI))
    _tick_complete(schedule)
    assert len(host["model_calls"]) == 3  # after the final observation is not automatically covered
    host["clock"].set(datetime(2026, 11, 14, 16, 0, tzinfo=_SHANGHAI))
    assert _tick_complete(schedule)["last_success"]["date"] == "2026-11-14"
    old_reports = [r for r in host["service"].list_reports()["reports"] if r["date"] == "2026-11-13"]
    assert len(old_reports) == 3
    assert host["service"].get(first["report_id"]) == first_report


@pytest.mark.parametrize("status", ["NO_ACTIVITY", "PARTIAL", "SOURCE_UNAVAILABLE", "COMPLETE"])
def test_refresh_revisits_each_saved_status_instead_of_reusing_old_history(refresh_host, status):
    host = refresh_host
    reports, calls = [], []
    _create_review_report_store(host["profile"])

    def execute(action, payload):
        calls.append((action, dict(payload)))
        if action == "account_review_list":
            return {"reports": reports, "next_cursor": None}
        report = _fake_report(host["account"][0], payload["date"])
        report.update(status=status, review_id=f"controlled-{status}-{len(reports)}")
        reports.append(report)
        return {"report": report}

    schedule = host["make_schedule"](execute)
    first = _tick_complete(schedule)["last_success"]
    host["clock"].set(datetime(2026, 11, 13, 16, 30, tzinfo=_SHANGHAI))
    second = _tick_complete(schedule)["last_success"]
    assert second["report_id"] != first["report_id"]
    assert calls[-1] == ("account_review_generate", {"date": "2026-11-13", "refresh_if_changed": True})
    assert [action for action, _ in calls].count("account_review_list") == 1


def test_refresh_concurrent_instances_reload_the_persisted_slot(refresh_host):
    host = refresh_host
    started, release = threading.Event(), threading.Event()

    def execute(action, payload):
        if payload.get("refresh_if_changed"):
            started.set()
            assert release.wait(2.0)
        return host["execute"](action, payload)

    one, two = host["make_schedule"](execute), host["make_schedule"](execute)
    _tick_complete(one)
    _tick_complete(two)
    host["clock"].set(datetime(2026, 11, 13, 16, 30, tzinfo=_SHANGHAI))
    try:
        one.tick()
        assert started.wait(2.0)
        two.tick()
        assert two.status()["state"] == "RUNNING"
    finally:
        release.set()
    _wait_for(lambda: not one.status()["in_flight"])
    _tick_complete(two)  # its old in-memory cursor must not issue another check
    assert [action for action, _ in host["calls"]].count("account_review_generate") == 2
    assert len(host["model_calls"]) == 1


@pytest.mark.parametrize("failure", ["exception", "busy"])
def test_refresh_failures_and_restart_share_the_original_daily_hard_cap(refresh_host, failure):
    host = refresh_host
    calls = []
    fail = [False]

    def execute(action, payload):
        calls.append((action, dict(payload)))
        if fail[0]:
            if failure == "busy":
                return {"report": _model_explanation_report(host["account"][0], payload["date"], len(calls), busy=True)}
            raise RuntimeError("controlled refresh failure")
        return host["execute"](action, payload)

    schedule = host["make_schedule"](execute)
    success = _tick_complete(schedule)["last_success"]
    fail[0] = True
    host["clock"].set(datetime(2026, 11, 13, 16, 30, tzinfo=_SHANGHAI))
    assert _tick_complete(schedule)["state"] == "RETRY_WAIT"
    schedule.close()
    schedule = host["make_schedule"](execute)
    assert _tick_complete(schedule)["state"] == "RETRY_WAIT"
    assert len(calls) == 2
    for _ in range(2):
        host["clock"].set(datetime.fromisoformat(schedule.status()["next_due"]))
        _tick_complete(schedule)
    assert schedule.status()["state"] == "FAILED"
    assert schedule.status()["last_success"] == success
    assert len(calls) == 4
    if failure == "busy":
        assert schedule.status()["last_error"] == "MODEL_BUSY_RETRY_LIMIT"
        assert "refresh_if_changed" not in calls[-1][1]
    for at in (datetime(2026, 11, 13, 20, tzinfo=_SHANGHAI), datetime(2026, 11, 14, 10, tzinfo=_SHANGHAI)):
        host["clock"].set(at)
        assert _tick_complete(schedule)["state"] == "FAILED"
    assert len(calls) == 4


def test_refresh_account_change_is_rejected_before_generator_dispatch(refresh_host):
    host = refresh_host
    schedule = host["make_schedule"]()
    success = _tick_complete(schedule)["last_success"]
    calls_before = list(host["calls"])
    host["account"][0] = "another-account"
    host["clock"].set(datetime(2026, 11, 13, 16, 30, tzinfo=_SHANGHAI))
    status = _tick_complete(schedule)
    assert status["last_error"] == "ACCOUNT_REVIEW_ACCOUNT_BINDING_CHANGED"
    assert status["last_success"] == success
    assert host["calls"] == calls_before


def test_refresh_legacy_success_cursor_is_not_a_fresh_attempt_budget(refresh_host):
    host = refresh_host
    schedule = host["make_schedule"]()
    host["model_mode"][0] = "busy"
    for _ in range(3):
        status = _tick_complete(schedule)
        assert status["state"] == "RETRY_WAIT"
        host["clock"].set(datetime.fromisoformat(status["next_due"]))
    host["model_mode"][0] = "success"
    success = _tick_complete(schedule)["last_success"]
    original_report = host["service"].get(success["report_id"])
    assert original_report["revision"] == 4
    assert len(host["model_calls"]) == 4
    assert schedule.status()["attempt_count"] == 0
    schedule.close()
    path = schedule._path
    saved = json.loads(path.read_text(encoding="utf-8"))
    assert saved["observation_attempts"] == 4
    # The old success writer cleared its retry count and had no observation
    # cursor. Recreate that exact loss of history after four real attempts.
    for key in ("observation_date", "observation_attempts", "refresh_slot"):
        saved.pop(key)
    path.write_text(json.dumps(saved), encoding="utf-8")
    legacy_bytes = path.read_bytes()
    schedule = host["make_schedule"]()
    calls_before = list(host["calls"])
    host["add_fact"](1)
    for at in (
        datetime(2026, 11, 13, 16, 30, tzinfo=_SHANGHAI),
        datetime(2026, 11, 13, 20, tzinfo=_SHANGHAI),
        datetime(2026, 11, 14, 10, tzinfo=_SHANGHAI),
    ):
        host["clock"].set(at)
        for _ in range(2):
            status = _tick_complete(schedule)
            assert len(host["model_calls"]) == 4
            assert host["calls"] == calls_before
            assert len(host["service"].list_reports()["reports"]) == 4
            assert status["last_success"] == success
            assert status["attempt_count"] == 0  # no invented historical count
            assert status["next_due"] == "2026-11-14T16:00:00+08:00"
            assert path.read_bytes() == legacy_bytes
            schedule.close()
            schedule = host["make_schedule"]()

    # Manual generation is still available; the original saved report stays.
    manual = host["execute"]("account_review_generate", {"date": "2026-11-13"})["report"]
    assert manual["revision"] == 5 and len(host["model_calls"]) == 5
    assert host["service"].get(success["report_id"]) == original_report
    host["clock"].set(datetime(2026, 11, 14, 16, 0, tzinfo=_SHANGHAI))
    status = _tick_complete(schedule)
    assert status["last_success"]["date"] == "2026-11-14"
    assert status["next_due"] == "2026-11-14T16:30:00+08:00"
    assert len(host["model_calls"]) == 6
    saved = json.loads(path.read_text(encoding="utf-8"))
    assert saved["observation_date"] == "2026-11-14"
    assert saved["observation_attempts"] == 1 and saved["refresh_slot"] == 0

    # The new date can observe normally; missed points still coalesce once.
    host["clock"].set(datetime(2026, 11, 14, 21, tzinfo=_SHANGHAI))
    _tick_complete(schedule)
    assert host["calls"][-1] == (
        "account_review_generate", {"date": "2026-11-14", "refresh_if_changed": True},
    )
    saved = json.loads(path.read_text(encoding="utf-8"))
    assert saved["observation_attempts"] == 2 and saved["refresh_slot"] == 2
    assert schedule.status()["next_due"] == "2026-11-15T10:00:00+08:00"
    assert len(host["model_calls"]) == 6


def test_background_host_generates_at_shanghai_close_and_restart_does_not_repeat(tmp_path):
    today = datetime.now(_SHANGHAI).date()
    yesterday = today - timedelta(days=1)
    # Leave room for all original 60/300/900s backoffs before the 16:00 rollover.
    clock = _Clock(datetime.combine(today, day_time(15, 30), tzinfo=_SHANGHAI))
    profile = tmp_path / "profile"
    lease, bootstrap, workbench, account_id = _open_account(
        profile, command_key="review-schedule-init",
    )
    _bind_review_calendar(bootstrap, account_id, yesterday, today)
    calls: list[tuple[str, dict]] = []
    guard = threading.Lock()
    execute = workbench.execute
    dispatch_errors = []
    successful_calls = []

    def record_workbench(action, payload):
        attempt_at = clock().isoformat()
        if action.startswith("account_review_"):
            with guard:
                calls.append((action, dict(payload)))
        try:
            result = execute(action, payload)
            with guard:
                successful_calls.append((action, dict(payload)))
            return result
        except Exception as exc:
            dispatch_errors.append({
                "account_id": account_id, "action": action,
                "attempt_at": attempt_at, "error": exc,
            })
            raise

    workbench.execute = record_workbench
    service = BackgroundHostPreferences(
        bootstrap,
        _launch_command(profile),
        execution_adapter=_ExecutionAdapter(),
        registry_adapter=_RegistryAdapter(),
        notification_adapter=_NotificationAdapter(),
        poll_interval_seconds=0.05,
        account_review_clock=clock,
    )
    finance_before = _financial_hashes(profile)
    service.start()
    try:
        _wait_for(lambda: service._review_schedule.status()["state"] != "STARTING")
        first = _complete_after_authority_contention(
            service._review_schedule, clock, dispatch_errors, yesterday.isoformat(), account_id=account_id,
        )
        assert first.get("last_success") is not None, first
        assert first["enabled"] is True
        assert first["timezone"] == "Asia/Shanghai"
        assert first["daily_time"] == "16:00"
        assert first["last_success"]["date"] == yesterday.isoformat()
        assert first["state"] == "SUCCESS_PARTIAL"
        assert [
            payload["date"] for action, payload in successful_calls
            if action == "account_review_generate"
        ] == [yesterday.isoformat()]

        # Crossing Shanghai 16:00 schedules today's report once.
        clock.set(datetime.combine(today, day_time(16, 0), tzinfo=_SHANGHAI))
        service._review_schedule.tick()
        second = _complete_after_authority_contention(
            service._review_schedule, clock, dispatch_errors, today.isoformat(), account_id=account_id,
        )
        assert second["last_success"]["report_id"]
        assert [
            payload["date"] for action, payload in successful_calls
            if action == "account_review_generate"
        ] == [yesterday.isoformat(), today.isoformat()]
        assert _financial_hashes(profile) == finance_before

        schedule_path = service._review_schedule._path
        assert schedule_path is not None
        persisted_before_close = schedule_path.read_bytes()
    finally:
        closed = service.close(timeout_seconds=2.0)
        bootstrap.close()
        lease.close()
    assert closed["state"] == "CLOSED"

    # Closed schedules cannot start another generation or rewrite their cursor.
    clock.set(datetime.combine(today + timedelta(days=1), day_time(17, 0), tzinfo=_SHANGHAI))
    service._review_schedule.tick()
    assert schedule_path.read_bytes() == persisted_before_close
    assert [
        payload["date"] for action, payload in successful_calls
        if action == "account_review_generate"
    ] == [yesterday.isoformat(), today.isoformat()]

    # A new host loads the durable success and does not repeat the same date.
    clock.set(datetime.combine(today, day_time(16, 0), tzinfo=_SHANGHAI))
    lease2 = ProfileLease.acquire(profile)
    bootstrap2 = create_bootstrap_application(profile, lease2)
    workbench2 = bootstrap_workbench_for(bootstrap2)
    _bind_review_calendar(bootstrap2, account_id, yesterday, today)
    restart_calls: list[tuple[str, dict]] = []
    original_execute = workbench2.execute

    def record_restart(action, payload):
        if action.startswith("account_review_"):
            restart_calls.append((action, dict(payload)))
        return original_execute(action, payload)

    workbench2.execute = record_restart
    service2 = BackgroundHostPreferences(
        bootstrap2,
        _launch_command(profile),
        execution_adapter=_ExecutionAdapter(),
        registry_adapter=_RegistryAdapter(),
        notification_adapter=_NotificationAdapter(),
        poll_interval_seconds=0.05,
        account_review_clock=clock,
    )
    try:
        service2.start()
        restarted = _wait_for(lambda: service2.status()["account_review_schedule"].get("last_success"))
        assert restarted["date"] == today.isoformat()
        assert restart_calls == []
    finally:
        service2.close(timeout_seconds=2.0)
        bootstrap2.close()
        lease2.close()


def test_manual_report_after_close_is_found_before_generation(tmp_path):
    trading_day = datetime.now(_SHANGHAI).date() - timedelta(days=1)
    clock = _Clock(datetime.combine(trading_day, day_time(17, 0), tzinfo=_SHANGHAI))
    profile = tmp_path / "profile"
    lease, bootstrap, workbench, account_id = _open_account(
        profile, command_key="review-manual-init",
    )
    _bind_review_calendar(bootstrap, account_id, trading_day)
    manual = workbench.execute(
        "account_review_generate", {"date": trading_day.isoformat()},
    )["report"]
    calls: list[tuple[str, dict]] = []
    original_execute = workbench.execute

    def record_workbench(action, payload):
        if action.startswith("account_review_"):
            calls.append((action, dict(payload)))
        return original_execute(action, payload)

    workbench.execute = record_workbench
    service = BackgroundHostPreferences(
        bootstrap,
        _launch_command(profile),
        execution_adapter=_ExecutionAdapter(),
        registry_adapter=_RegistryAdapter(),
        notification_adapter=_NotificationAdapter(),
        poll_interval_seconds=0.05,
        account_review_clock=clock,
    )
    try:
        status = service.start()["account_review_schedule"]
        def completed_success():
            value = service.status()["account_review_schedule"]
            return value if value.get("last_success") is not None else None

        completed = _wait_for(completed_success)
        assert status["enabled"] is True
        assert completed["last_success"]["date"] == trading_day.isoformat()
        assert completed["last_success"]["report_id"] == manual["review_id"]
        assert [action for action, _payload in calls] == ["account_review_list"]
        assert completed["in_flight"] is False
    finally:
        service.close(timeout_seconds=2.0)
        bootstrap.close()
        lease.close()


def test_failure_retry_is_backed_off_and_bounded(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    today = date.today()
    clock = _Clock(datetime.combine(today, day_time(17, 0), tzinfo=_SHANGHAI))
    calls: list[tuple[str, dict]] = []
    guard = threading.Lock()

    def fail_workbench(action, payload):
        with guard:
            calls.append((action, dict(payload)))
        raise RuntimeError("controlled workbench failure")

    schedule = AccountReviewSchedule(
        profile,
        lease,
        account_setup=lambda: {
            "status": "INITIALIZED", "account": {"account_id": "paper-account-a"},
        },
        execute_workbench=fail_workbench,
        clock=clock,
    )
    try:
        schedule.tick()
        _wait_for(lambda: not schedule.status()["in_flight"])
        first = schedule.status()
        assert first["state"] == "RETRY_WAIT"
        assert first["attempt_count"] == 1
        assert first["last_error"] == "ACCOUNT_REVIEW_GENERATE_FAILED"
        schedule.tick()
        assert len(calls) == 1

        for attempt_number in range(2, 5):
            retry_at = datetime.fromisoformat(schedule.status()["next_due"])
            clock.set(retry_at + timedelta(seconds=1))
            schedule.tick()
            _wait_for(lambda: not schedule.status()["in_flight"])
            assert schedule.status()["attempt_count"] == attempt_number
            assert len(calls) == attempt_number

        final = schedule.status()
        assert final["state"] == "FAILED"
        assert final["next_due"] is not None
        schedule.tick()
        assert len(calls) == 4
    finally:
        schedule.close()
        lease.close()


def test_model_busy_retry_reuses_saved_facts_across_restart_and_completes(tmp_path):
    today = datetime.now(_SHANGHAI).date()
    profile = tmp_path / "profile"
    profile.mkdir()
    _create_review_report_store(profile)
    lease = ProfileLease.acquire(profile)
    clock = _Clock(datetime.combine(today, day_time(17, 0), tzinfo=_SHANGHAI))
    account_id = "paper-account-model-retry"
    calls: list[tuple[str, dict]] = []
    execute, saved_reports, guard = _model_retry_workbench(
        account_id, calls, successful_on_attempt=2,
    )

    def make_schedule():
        return AccountReviewSchedule(
            profile,
            lease,
            account_setup=lambda: {
                "status": "INITIALIZED", "account": {"account_id": account_id},
            },
            execute_workbench=execute,
            clock=clock,
        )

    first_schedule = make_schedule()
    restarted_schedule = None
    try:
        first_schedule.tick()
        _wait_for(lambda: not first_schedule.status()["in_flight"])
        first = first_schedule.status()
        assert first["state"] == "RETRY_WAIT"
        assert first["last_error"] == "MODEL_BUSY_RETRY"
        assert first["attempt_count"] == 1
        assert first["last_success"] is None
        with guard:
            facts_report = dict(saved_reports[0])
            calls_before_restart = len(calls)
        assert facts_report["sections"]["judgment_and_deviations"] == {
            "status": "BLOCKED", "reason": "MODEL_BUSY_RETRY",
        }
        assert facts_report["sections"]["orders_and_fills"]["activity"] == (
            "NO_LEDGER_ACTIVITY_OBSERVED"
        )

        first_schedule.close()
        restarted_schedule = make_schedule()
        restarted_schedule.tick()
        with guard:
            assert len(calls) == calls_before_restart
        assert restarted_schedule.status()["state"] == "RETRY_WAIT"
        assert restarted_schedule.status()["attempt_count"] == 1

        retry_at = datetime.fromisoformat(first["next_due"])
        clock.set(retry_at + timedelta(seconds=1))
        restarted_schedule.tick()
        _wait_for(lambda: not restarted_schedule.status()["in_flight"])
        completed = restarted_schedule.status()
        assert completed["state"] == "SUCCESS_PARTIAL"
        assert completed["last_error"] is None
        assert completed["attempt_count"] == 0
        assert completed["last_success"]["date"] == today.isoformat()
        with guard:
            generate_calls = [
                payload for action, payload in calls
                if action == "account_review_generate"
            ]
            final_report = dict(saved_reports[0])
        assert [payload["date"] for payload in generate_calls] == [
            today.isoformat(), today.isoformat(),
        ]
        assert completed["last_success"]["report_id"] == final_report["review_id"]
        assert final_report["sections"]["judgment_and_deviations"]["status"] == "GENERATED"
        assert final_report["sections"]["judgment_and_deviations"]["text"]
        assert final_report["sections"]["orders_and_fills"] == facts_report["sections"]["orders_and_fills"]

        restarted_schedule.tick()
        with guard:
            assert len([
                1 for action, _payload in calls
                if action == "account_review_generate"
            ]) == 2
    finally:
        first_schedule.close()
        if restarted_schedule is not None:
            restarted_schedule.close()
        lease.close()


def test_model_busy_retry_surfaces_failure_after_max_attempts(tmp_path):
    today = datetime.now(_SHANGHAI).date()
    profile = tmp_path / "profile"
    profile.mkdir()
    _create_review_report_store(profile)
    lease = ProfileLease.acquire(profile)
    clock = _Clock(datetime.combine(today, day_time(17, 0), tzinfo=_SHANGHAI))
    account_id = "paper-account-model-busy"
    calls: list[tuple[str, dict]] = []
    execute, saved_reports, guard = _model_retry_workbench(account_id, calls)
    schedule = AccountReviewSchedule(
        profile,
        lease,
        account_setup=lambda: {
            "status": "INITIALIZED", "account": {"account_id": account_id},
        },
        execute_workbench=execute,
        clock=clock,
    )
    try:
        for attempt_number in range(1, 5):
            if attempt_number > 1:
                retry_at = datetime.fromisoformat(schedule.status()["next_due"])
                clock.set(retry_at + timedelta(seconds=1))
            schedule.tick()
            _wait_for(lambda: not schedule.status()["in_flight"])
            assert schedule.status()["attempt_count"] == attempt_number

        final = schedule.status()
        assert final["state"] == "FAILED"
        assert final["last_error"] == "MODEL_BUSY_RETRY_LIMIT"
        assert final["attempt_count"] == 4
        assert final["last_success"] is None
        assert final["next_due"] is not None
        with guard:
            generate_calls = [
                payload for action, payload in calls
                if action == "account_review_generate"
            ]
            saved_report = dict(saved_reports[0])
        assert len(generate_calls) == 4
        assert all(payload["date"] == today.isoformat() for payload in generate_calls)
        assert saved_report["sections"]["orders_and_fills"]["activity"] == (
            "NO_LEDGER_ACTIVITY_OBSERVED"
        )
        assert saved_report["sections"]["judgment_and_deviations"] == {
            "status": "BLOCKED", "reason": "MODEL_BUSY_RETRY",
        }

        schedule.tick()
        with guard:
            assert len([
                1 for action, _payload in calls
                if action == "account_review_generate"
            ]) == 4
    finally:
        schedule.close()
        lease.close()


def test_two_initialized_accounts_are_isolated_through_original_workbenches(tmp_path):
    today = datetime.now(_SHANGHAI).date()
    clock_a = _Clock(datetime.combine(today, day_time(17, 0), tzinfo=_SHANGHAI))
    clock_b = _Clock(datetime.combine(today, day_time(17, 0), tzinfo=_SHANGHAI))
    profile_a = tmp_path / "profile-a"
    profile_b = tmp_path / "profile-b"
    lease_a, bootstrap_a, workbench_a, account_a = _open_account(
        profile_a, command_key="review-schedule-account-a",
    )
    lease_b, bootstrap_b, workbench_b, account_b = _open_account(
        profile_b, command_key="review-schedule-account-b",
    )
    assert account_a != account_b
    dispatch_errors = []

    def execute(workbench, account_id, clock, action, payload):
        attempt_at = clock().isoformat()
        try:
            return workbench.execute(action, payload)
        except Exception as exc:
            dispatch_errors.append({
                "account_id": account_id, "action": action,
                "attempt_at": attempt_at, "error": exc,
            })
            raise

    schedule_a = AccountReviewSchedule(
        profile_a,
        lease_a,
        account_setup=bootstrap_a.account_setup,
        execute_workbench=lambda action, payload: execute(workbench_a, account_a, clock_a, action, payload),
        clock=clock_a,
    )
    schedule_b = AccountReviewSchedule(
        profile_b,
        lease_b,
        account_setup=bootstrap_b.account_setup,
        execute_workbench=lambda action, payload: execute(workbench_b, account_b, clock_b, action, payload),
        clock=clock_b,
    )
    try:
        schedule_a.tick()
        schedule_b.tick()
        _wait_for(lambda: not schedule_a.status()["in_flight"] and not schedule_b.status()["in_flight"])
        success_a = _complete_after_authority_contention(
            schedule_a, clock_a, dispatch_errors, today.isoformat(), account_id=account_a,
        )["last_success"]
        success_b = _complete_after_authority_contention(
            schedule_b, clock_b, dispatch_errors, today.isoformat(), account_id=account_b,
        )["last_success"]
        assert success_a["date"] == today.isoformat()
        assert success_b["date"] == today.isoformat()
        assert success_a["report_id"] != success_b["report_id"]
        report_a = workbench_a.execute(
            "account_review_get", {"review_id": success_a["report_id"]},
        )["report"]
        report_b = workbench_b.execute(
            "account_review_get", {"review_id": success_b["report_id"]},
        )["report"]
        assert report_a["account_id"] == account_a
        assert report_b["account_id"] == account_b
    finally:
        schedule_a.close()
        schedule_b.close()
        bootstrap_a.close()
        bootstrap_b.close()
        lease_a.close()
        lease_b.close()


def test_clock_rollback_and_sleep_resume_are_bounded(tmp_path):
    first_day = date(2026, 10, 19)
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    clock = _Clock(datetime.combine(first_day, day_time(17, 0), tzinfo=_SHANGHAI))
    account_id = "paper-account-resume"
    calls: list[tuple[str, dict]] = []
    execute = _fake_workbench(account_id, calls)

    def make_schedule():
        return AccountReviewSchedule(
            profile,
            lease,
            account_setup=lambda: {
                "status": "INITIALIZED", "account": {"account_id": account_id},
            },
            execute_workbench=execute,
            clock=clock,
        )

    initial = make_schedule()
    rolled_back = None
    resumed = None
    try:
        initial.tick()
        _wait_for(lambda: not initial.status()["in_flight"])
        assert initial.status()["last_success"]["date"] == "2026-10-19"

        clock.set(datetime(2026, 10, 18, 17, 0, tzinfo=_SHANGHAI))
        rolled_back = make_schedule()
        rolled_back.tick()
        assert rolled_back.status()["state"] == "CLOCK_ROLLBACK"
        assert rolled_back.status()["last_success"]["date"] == "2026-10-19"

        # Resume after several missed dates; only the latest closed date is due.
        clock.set(datetime(2026, 10, 25, 10, 0, tzinfo=_SHANGHAI))
        resumed = make_schedule()
        resumed.tick()
        _wait_for(lambda: not resumed.status()["in_flight"])
        generated = [
            payload["date"] for action, payload in calls
            if action == "account_review_generate"
        ]
        assert generated == ["2026-10-19", "2026-10-24"]
        assert resumed.status()["last_success"]["date"] == "2026-10-24"
    finally:
        initial.close()
        if rolled_back is not None:
            rolled_back.close()
        if resumed is not None:
            resumed.close()
        lease.close()


def test_uninitialized_and_closed_schedule_do_not_generate_or_create_finance(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    clock = _Clock(datetime(2026, 10, 19, 17, 0, tzinfo=_SHANGHAI))
    calls: list[tuple[str, dict]] = []
    schedule = AccountReviewSchedule(
        profile,
        lease,
        account_setup=lambda: {
            "status": "NOT_INITIALIZED", "account": None,
        },
        execute_workbench=_fake_workbench("paper-account-empty", calls),
        clock=clock,
    )
    try:
        schedule.tick()
        assert schedule.status()["state"] == "ACCOUNT_NOT_INITIALIZED"
        assert schedule.status()["last_error"] == "ACCOUNT_NOT_INITIALIZED"
        assert schedule.status()["enabled"] is True
        assert not (profile / "paper.sqlite3").exists()
        assert not (profile / "account-review.sqlite3").exists()
        schedule.close()
        schedule.tick()
        clock.set(datetime(2026, 10, 20, 17, 0, tzinfo=_SHANGHAI))
        schedule.tick()
        assert schedule.status()["state"] == "CLOSED"
        assert schedule.status()["next_due"] is None
        assert calls == []
        assert not (profile.parent / ".aqn-account-review-schedules").exists()
    finally:
        schedule.close()
        lease.close()


def test_close_during_read_only_history_check_skips_generation_and_state_write(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    account_id = "paper-account-close"
    clock = _Clock(datetime(2026, 10, 19, 17, 0, tzinfo=_SHANGHAI))
    started = threading.Event()
    release = threading.Event()
    calls: list[tuple[str, dict]] = []

    def slow_history(action, payload):
        calls.append((action, dict(payload)))
        if action == "account_review_list":
            started.set()
            assert release.wait(2.0)
            return {"reports": [], "next_cursor": None}
        if action == "account_review_generate":
            return {"report": _fake_report(account_id, payload["date"])}
        raise AssertionError(action)

    schedule = AccountReviewSchedule(
        profile,
        lease,
        account_setup=lambda: {
            "status": "INITIALIZED", "account": {"account_id": account_id},
        },
        execute_workbench=slow_history,
        clock=clock,
    )
    (profile / "account-review.sqlite3").write_bytes(b"")
    try:
        schedule.tick()
        assert started.wait(2.0)
        schedule.tick()
        assert [action for action, _payload in calls] == ["account_review_list"]
        assert schedule.status()["in_flight"] is True
        state_path = schedule._path
        assert state_path is not None and state_path.is_file()
        state_before_close = state_path.read_bytes()
        close_started = time.monotonic()
        schedule.close()
        assert time.monotonic() - close_started < 0.5
        release.set()
        _wait_for(lambda: not schedule.status()["in_flight"])
        assert [action for action, _payload in calls] == ["account_review_list"]
        assert state_path.read_bytes() == state_before_close
        assert schedule.status()["state"] == "CLOSED"
    finally:
        release.set()
        schedule.close()
        lease.close()

def test_archived_news_requires_a_match_beyond_the_search_query():
    from aq_next.research.after_close_research import _collect_news

    day = "2026-11-03"
    matching = {
        "symbol": "603992.SH", "instrument_id": "CN.SH.603992", "evidence_id": "matched",
        "kind": "OFFICIAL_ANNOUNCEMENT", "title": "Controlled issuer match",
        "source_url": "https://example.com/notice", "source_host": "example.com",
        "reported_publisher": "Issuer", "publication_date": day,
        "publication_date_status": "OFFICIAL_SOURCE_LABEL", "relevance": "ISSUER_CODE_MATCH",
    }

    def reader(payload):
        return {
            "schema_id": "AQN-PUBLIC-STOCK-NEWS/1", "symbols": payload["symbols"],
            "model_input_authorized": False, "execution_authorized": False,
            "sources": [{"symbol": "603992.SH", "search_provider": "CNINFO",
                         "status": "OBSERVED", "reason_code": None}],
            "items": [
                matching,
                dict(matching, evidence_id="foreign", instrument_id="CN.SH.603378"),
                dict(matching, evidence_id="query", relevance="SEARCH_QUERY_MATCH_ONLY"),
            ],
        }

    result = _collect_news(reader, ("603992.SH",), day, day)["603992.SH"]
    assert result["status"] == "PARTIAL"
    assert [row["evidence_id"] for row in result["items"]] == ["matched"]


def test_after_close_news_timeout_drains_source_scope_without_sending_or_archiving_again(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    from types import SimpleNamespace

    from aq_next import paper_application
    from aq_next.data import public_stock_news
    from aq_next.data.cninfo_disclosure_adapter import CNInfoPublicObservationAcquirer
    from aq_next.data.eastmoney_content_observation import PublicContentObservationAcquirer
    from aq_next.data.equity_disclosures import SnapshotDisclosureEvidenceArchive
    from aq_next.paper_resource_close import PaperCloseAdmission
    from aq_next.persistence.display_preferences import DisplayPreferences
    from aq_next.paper_scheduler import BoundedClock
    from aq_next.research.account_review import service_for_bound_host

    from test_disclosure_source_archive import _FakeCNInfoPublicSource
    from test_eastmoney_content_observation import _Response

    transfer_root = tmp_path / "transfer-scope"
    transfer_root.mkdir()
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(transfer_root))
    profile = tmp_path / "bounded-review"
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    gate = PaperCloseAdmission()
    symbols = ("600519.SH", "300750.SZ")
    observed = datetime.now(_SHANGHAI)
    day = observed.date().isoformat()
    close_reading = observed.replace(hour=18).astimezone(ZoneInfo("UTC"))
    spec = SimpleNamespace(
        account_id="bounded-review", account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/7",
        account_configuration_digest="controlled", calendar_days=(day,), symbols=symbols,
        exclude_symbols=(), schedule=SimpleNamespace(max_clock_uncertainty_seconds=1),
    )
    application = SimpleNamespace(
        spec=spec, _profile_lease=lease, _profile_dir=profile, _close_admission=gate,
        _closed=False, _closing=False, _close_research_quiesced=False,
        _runtime=SimpleNamespace(_assert_emergency_stop_clear=lambda: None),
        _runtime_qualification_resources=None, _config7_advisory_model_client=lambda **_: None,
        _research_observation_clock=lambda: BoundedClock(close_reading, close_reading, "CONTROLLED"),
    )
    monkeypatch.setattr(paper_application, "require_issued_paper_application", lambda owner: owner)
    monkeypatch.setattr(DisplayPreferences, "read", lambda self: {})
    monkeypatch.setattr(public_stock_news, "_NEWS_TIMEOUT_SECONDS", 0.6)
    monkeypatch.delenv("AQ_NEXT_SEARXNG_URL", raising=False)

    blocked, release, response_closed = threading.Event(), threading.Event(), threading.Event()
    methods, admission, archive_writes = [], [], []
    fake_notices = _FakeCNInfoPublicSource({})
    write_attempt = SnapshotDisclosureEvidenceArchive.record_unqualified_source_attempt

    def record_attempt(archive, *args, **kwargs):
        archive_writes.append(archive)
        return write_attempt(archive, *args, **kwargs)

    def notice_wire(request, timeout):
        methods.append(request.method)
        scope = getattr(gate._local, "scope", None)
        admission.append(scope is not None and scope._operation == "PUBLIC_STOCK_NEWS_SOURCE")
        blocked.set()
        if not release.wait(5):
            raise TimeoutError("controlled release")
        response = fake_notices(request, timeout)
        response.close = response_closed.set
        return response

    def media_wire(request, *, timeout):
        from urllib.parse import parse_qs, urlsplit

        code = json.loads(parse_qs(urlsplit(request.full_url).query)["param"][0])["keyword"]
        body = {"code": 0, "bizCode": "", "hitsTotal": 1, "result": {"cmsArticleWebOld": [{
            "code": code, "date": day, "title": f"{code} 受控新闻", "content": "",
            "mediaName": "受控媒体", "image": "", "url": f"https://media.example/{code}",
        }]}}
        return _Response(json.dumps(body).encode(), request.full_url)

    original_init = PublicContentObservationAcquirer.__init__

    def media_init(acquirer, archive):
        original_init(acquirer, archive, _opener=media_wire)

    monkeypatch.setattr(PublicContentObservationAcquirer, "__init__", media_init)
    monkeypatch.setattr(CNInfoPublicObservationAcquirer, "_open_https", staticmethod(notice_wire))
    monkeypatch.setattr(SnapshotDisclosureEvidenceArchive, "record_unqualified_source_attempt", record_attempt)
    service = service_for_bound_host(profile, lease, spec.account_id, paper_application=application)
    try:
        with gate.enter("APPLICATION", "ACCOUNT_REVIEW_GENERATE"):
            started = time.monotonic()
            section, _ = service.close_research_reader(day)
            elapsed = time.monotonic() - started
            assert blocked.is_set() and 0.5 <= elapsed < 2, (elapsed, section)
            assert admission == [True]
            assert not response_closed.is_set() and section["status"] == "PARTIAL"
            assert all(row["news"]["status"] == "PARTIAL" and len(row["news"]["items"]) == 1
                       for row in section["symbols"])
            assert all(any(source["reason_code"] == "NEWS_SEARCH_TIME_LIMIT" for source in row["news"]["sources"])
                       for row in section["symbols"])
            assert methods == ["GET"] and archive_writes == []
        release.set()
        assert response_closed.wait(2)
        _wait_for(lambda: gate.snapshot()["active_workbench_scopes"] == 0)
        assert methods == ["GET"] and archive_writes == []
        assert not list((profile / "imports" / "disclosures").rglob("*.json"))
    finally:
        release.set()



@pytest.mark.parametrize("case", ["local", "stale_rights", "later_capture", "remote", "trusted_after_close", "trusted_before_close",
    "local_before_close", "revoked", "emergency_stop", "lease_expired"])
def test_daily_review_retained_inputs_under_clock_loss(
    tmp_path, monkeypatch, isolated_profile_lease_factory, case, request,
):
    from datetime import timezone
    from types import SimpleNamespace

    from aq_next import paper_application
    from aq_next.data import public_stock_news
    from aq_next.data.snapshot_model_input import (
        SnapshotModelInputRegistry, build_eastmoney_snapshot_model_input_registrations,
    )
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.market_terminal import MarketTerminalError
    from aq_next.paper_runtime_resources import PaperRuntimeResourceError, PaperRuntimeResources
    from aq_next.paper_scheduler import BoundedClock
    from aq_next.persistence.display_preferences import DisplayPreferences
    from aq_next.providers.budgeted import ModelLocation
    from aq_next.research import after_close_research
    from aq_next.research.account_review import service_for_bound_host

    from test_snapshot_model_input import _ControlledVerifier
    from test_snapshot_source_evidence import _case, CUTOFF, STAMP

    day = CUTOFF.date().isoformat()
    local_now = CUTOFF - timedelta(hours=1) if case == "local_before_close" else CUTOFF + timedelta(hours=19)
    symbols = ["600000.SH", "000001.SZ", "000002.SZ", "002023.SZ"]
    scope = {**dict.fromkeys(symbols, "PENDING"), "300750.SZ": "EXCLUDED"}
    lease = isolated_profile_lease_factory(tmp_path)
    store = SnapshotStore(tmp_path / "imports", profile_lease=lease)
    document, _, _ = _case()
    original_cutoff = CUTOFF + timedelta(days=1) if case == "later_capture" else CUTOFF
    saved = store.import_json(json.dumps(document, ensure_ascii=False), knowledge_cutoff=original_cutoff)
    verifier = _ControlledVerifier()
    if case == "stale_rights":
        verifier.failure = "PAPER_TRUSTED_CLOCK_STALE"
    registry = SnapshotModelInputRegistry(
        snapshot_store=store, profile_lease=lease,
        registrations=build_eastmoney_snapshot_model_input_registrations(market_verify=verifier),
    )
    resources = object.__new__(PaperRuntimeResources)
    resources.snapshot_store = store
    resources.snapshot_model_input_registry = registry
    account_id = "CONTROLLED-REVIEW-CLOCK"
    configuration_digest = "d" * 64
    ledger = SimpleNamespace(profile_lease=lease, snapshot=lambda: {"account_id": account_id, "orders": {}})
    model_client = SimpleNamespace(
        model_location=ModelLocation.REMOTE if case == "remote" else ModelLocation.LOCAL,
    )
    application = object.__new__(paper_application.PaperApplication)
    application._profile_lease = lease
    application._profile_dir = tmp_path
    application._runtime = SimpleNamespace(
        _ledger=ledger, _snapshot_store=store, profile_lease=lease, _assert_emergency_stop_clear=lambda: None,
    )
    application._runtime_qualification_resources = resources
    application._account_configuration_digest = configuration_digest
    application._spec = SimpleNamespace(
        account_id=account_id, account_configuration_digest=configuration_digest,
        account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/7", calendar_days=(day,),
        symbols=tuple(scope), exclude_symbols=("300750.SZ",),
        schedule=SimpleNamespace(max_clock_uncertainty_seconds=1),
    )
    application._closed = application._closing = application._close_research_quiesced = False
    application._close_admission = None
    application._config7_advisory_model_client = lambda **_: model_client
    application._limited_analysis_snapshot_context = lambda _: {
        "snapshot_store": store, "snapshot_hashes": (saved.content_hash,),
        "snapshot_ids": {saved.content_hash: saved.snapshot_id},
        "snapshot_cutoffs": {saved.content_hash: original_cutoff},
    }

    def read_clock():
        if case == "trusted_before_close":
            before = (CUTOFF - timedelta(hours=1)).astimezone(timezone.utc)
            return BoundedClock(before, before, "CONTROLLED")
        if case == "trusted_after_close":
            trusted = local_now.astimezone(timezone.utc)
            return BoundedClock(trusted, trusted, "CONTROLLED")
        raise PaperRuntimeResourceError("PAPER_TRUSTED_CLOCK_STALE", "controlled contract")

    def read_news(payload, **kwargs):
        assert payload == {"symbols": symbols, "days": 1 if case == "local_before_close" else 2}
        return {
            "schema_id": "AQN-PUBLIC-STOCK-NEWS/1", "symbols": symbols,
            "model_input_authorized": False, "execution_authorized": False,
            "sources": [{"symbol": symbol, "search_provider": "CNINFO", "status": "OBSERVED", "reason_code": None}
                        for symbol in symbols],
            "items": [{
                "symbol": "600000.SH", "instrument_id": "CN.SH.600000", "evidence_id": "notice",
                "kind": "OFFICIAL_ANNOUNCEMENT", "title": "DISPLAY_ONLY_NEWS",
                "source_url": "https://notice.example/citation", "source_host": "notice.example",
                "reported_publisher": None, "publication_date": day, "publication_date_status": "KNOWN",
                "relevance": "ISSUER_CODE_MATCH", "body": "DISPLAY_ONLY_NEWS_BODY",
            }],
        }

    def read_display(symbol, *, profile_root, profile_lease, limit):
        assert profile_root == tmp_path and profile_lease is lease
        if symbol not in {"000001.SZ", "000002.SZ", "002023.SZ"}:
            raise MarketTerminalError("MARKET_TENCENT_HISTORY_NOT_RETAINED")
        stamp = (CUTOFF + timedelta(days=1)).isoformat() if symbol == "000002.SZ" else STAMP
        bar_day = (CUTOFF - timedelta(days=1)).date().isoformat() if symbol == "002023.SZ" else day
        return {
            "bars": [{"time": bar_day, "open": "19.70", "high": "20", "low": "19",
                      "close": "19.99", "volume": 1200}],
            "data": {"retrieved_at": stamp, "price_basis": "RAW", "model_input_authorized": False,
                     "display_only": True, "snapshot_content_hash": "test-only", "provider_id": "controlled-tencent",
                     "upstream": "TENCENT", "clock_basis": "CONTROLLED_CAPTURE"},
        }

    dispatched = []

    def explain(*, request_id, facts, source_guard, expected_client):
        assert expected_client is model_client
        if case == "revoked":
            verifier.failure = "CONTROLLED_REVOKED"
        if case == "emergency_stop":
            def assert_emergency_stop():
                raise AccountReviewError("EMERGENCY_STOP_ACTIVE")

            application._runtime._assert_emergency_stop_clear = assert_emergency_stop
        if case == "lease_expired":
            def assert_lease_closed():
                raise AccountReviewError("PROFILE_LEASE_NOT_HELD")

            with monkeypatch.context() as closed:
                closed.setattr(lease, "assert_owner", assert_lease_closed)
                source_guard()
        source_guard()
        dispatched.append(facts)
        return {"text": "受控本机模型的只读解释", "usage": {"model_location": "LOCAL", "request_id": request_id}}

    application._research_observation_clock = read_clock
    application.research_observation_only = lambda **_: pytest.fail("review refreshed upstream")
    application.explain_account_review = explain
    monkeypatch.setattr(paper_application, "require_issued_paper_application", lambda owner: owner)
    monkeypatch.setattr(DisplayPreferences, "read", lambda _: {"chart_watchlist": list(scope)})
    monkeypatch.setattr(public_stock_news, "observe_profile_stock_news", read_news)
    monkeypatch.setattr(after_close_research, "read_retained_tencent_daily", read_display)
    current_time = _Clock(local_now)
    if case == "local":
        from aq_next.desktop import start_backend
        from aq_next.paper_session import PaperSessionStore
        from aq_next.web import handler_for_workbench
        from test_account_review_http import _csrf_token, _post

        application._runtime._session_store = PaperSessionStore(
            tmp_path, profile_lease=lease, configuration_digest=configuration_digest,
        )
        application.status = lambda: {"runtime": {"broker_capability": False, "live_capability": False}}
        application.recovered_results = lambda: ()
        monkeypatch.setattr(AccountReviewService, "_now", lambda _: current_time())
        backend = start_backend(handler=handler_for_workbench(application=application))
        request.addfinalizer(backend.close)
        token = _csrf_token(backend.url)

        def execute(action, payload):
            status, result = _post(backend.url, token, "account_review_" + action, payload)
            assert status == 200, result
            return result
    else:
        service = service_for_bound_host(tmp_path, lease, account_id, paper_application=application)
        service.clock = current_time
        execute = service.execute

    report = execute("generate", {"date": day})["report"]
    archived = execute("get", {"review_id": report["review_id"]})["report"]
    section = archived["sections"]["close_research"]
    assert archived["status"] == section["status"] == "PARTIAL"
    assert section["execution_authority"] is False
    assert [row["symbol"] for row in section["symbols"]] == symbols
    assert section["symbols"][0]["news"]["items"][0]["title"] == "DISPLAY_ONLY_NEWS"
    judgment = archived["sections"]["judgment_and_deviations"]
    if case == "trusted_after_close":
        assert "observation_clock_basis" not in section
        assert section["symbols"][0]["daily"]["status"] == "AVAILABLE"
        assert all(not row["daily"].get("fields") for row in section["symbols"][1:])
        assert judgment["status"] == "GENERATED" and len(dispatched) == 1
        return
    if case == "trusted_before_close":
        assert section["reason"] == "ACCOUNT_REVIEW_CLOSE_NOT_REACHED"
        assert "observation_clock_basis" not in section
        assert not verifier.requests and not dispatched and judgment["status"] == "BLOCKED"
        return

    assert section["observation_clock_basis"] == section["clock_basis"] == "LOCAL_SYSTEM_CLOCK_UNVERIFIED"
    assert section["clock_trust"] == "UNVERIFIED" and section["clock_fallback_reason"] == "PAPER_TRUSTED_CLOCK_STALE"
    assert {"source": "TrustedClock", "reason": "PAPER_TRUSTED_CLOCK_STALE"} in archived["missing"]
    if case == "local_before_close":
        assert section["reason"] == "ACCOUNT_REVIEW_CLOSE_NOT_REACHED"
        assert not verifier.requests and not dispatched and judgment["status"] == "BLOCKED"
        return
    assert section["observed_at"] == local_now.isoformat()
    assert section["daily_finality"] == "UNVERIFIED" and section["point_in_time_qualified"] is False
    permitted, display_only, late, wrong_day = [row["daily"] for row in section["symbols"]]
    assert display_only["fields"]["close"]["value"] == "19.99"
    assert display_only["model_input_authorized"] is False and display_only["source_received_at"] == STAMP
    assert not late.get("fields") and "ACCOUNT_REVIEW_DAILY_SAME_DAY_CAPTURE_UNAVAILABLE" in late["reasons"]
    assert not wrong_day.get("fields") and "ACCOUNT_REVIEW_DAILY_SAME_DAY_CAPTURE_UNAVAILABLE" in wrong_day["reasons"]
    if case in {"local", "revoked", "emergency_stop", "lease_expired"}:
        assert permitted["model_input_authorized"] is True and permitted["status"] == "PARTIAL"
        assert permitted["fields"]["close"]["source_received_at"] == STAMP
        assert permitted["fields"]["close"]["trade_date"] == day
        assert verifier.requests and {request.knowledge_cutoff for request in verifier.requests} == {STAMP}
    else:
        assert not permitted.get("fields")
    if case in {"remote", "later_capture"}:
        assert not verifier.requests
    if case == "local":
        assert judgment["status"] == "GENERATED" and len(dispatched) == 1
        assert archived["research_only"] and not archived["execution_authority"]
        assert archived["market_input_day"] == day and archived["daily_finality"] == "UNVERIFIED"
        assert archived["clock_trust"] == "UNVERIFIED" and archived["clock_degraded"]
        sent = dispatched[0]["sections"]["close_research"]
        serialized = json.dumps(dispatched[0])
        assert "DISPLAY_ONLY_NEWS" not in serialized and "19.99" not in serialized
        assert all(not row["daily_values"] for row in sent["symbols"][1:])
        assert sent["symbols"][0]["daily_values"].get("close") == ("10.5" if case == "local" else None)
        current_time.set(local_now + timedelta(minutes=5))
        assert execute("generate", {"date": day, "refresh_if_changed": True})["report"]["review_id"] == (
            report["review_id"]
        )
        assert len(dispatched) == 1
    elif case in {"stale_rights", "later_capture"}:
        assert judgment["status"] == "BLOCKED" and not dispatched
        assert judgment["reason"] == "ACCOUNT_RESEARCH_MODEL_INPUT_NOT_QUALIFIED"
    else:
        assert judgment["status"] in {"FAILED", "BLOCKED"} and not dispatched
