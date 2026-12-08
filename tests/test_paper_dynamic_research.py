from contextlib import contextmanager
from datetime import datetime
from threading import RLock
from types import SimpleNamespace

import pytest

from aq_next.paper_application import PaperApplication, PaperApplicationError
from aq_next.paper_scheduler import BoundedClock, PaperScheduler, ScheduleManifest
from aq_next.persistence.profile_lease import ProfileLease


def clock(value):
    instant = datetime.fromisoformat(value)
    return BoundedClock(instant, instant, "controlled-clock")


def manifest():
    return ScheduleManifest(
        schedule_id="dynamic", version=1, calendar_id="controlled",
        trading_days=("2026-10-23", "2026-10-26"),
        run_times=("09:00:00", "09:10:00", "09:20:00", "09:30:00"),
        window_start="09:00:00", window_end="10:00:00", freeze_time="10:00:00",
    )


def test_team_due_survives_reopen_and_defers_only_admitted_slots(tmp_path):
    profile = tmp_path / "timing"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    calls = []

    def run(task):
        calls.append(task.task_key)
        return {"next_research": {"next_research_delay_seconds": 900, "reason": "等待新信息"}}

    scheduler = PaperScheduler.create(profile, profile_lease=lease, manifest=manifest(),
                                      command_key="create", runner=run)
    try:
        assert scheduler.tick(clock("2026-10-23T09:00:00+08:00"))["status"] == "SUCCEEDED"
        assert scheduler.status()["next_run_at"] == "2026-10-23T09:20:00+08:00"
        scheduler.close()
        scheduler = PaperScheduler.open(profile, profile_lease=lease, runner=run)
        assert scheduler.status()["dynamic_research"]["source"] == "TEAM"
        assert scheduler.tick(clock("2026-10-23T09:10:00+08:00"))["status"] == "NO_DUE_TASK"
        assert scheduler.tick(clock("2026-10-23T09:20:00+08:00"))["status"] == "SUCCEEDED"
        assert len(calls) == 2
        assert scheduler.research_window_state(clock("2026-10-24T12:00:00+08:00")) == {
            "active": True, "outside_research_window": True, "trading_day": False,
        }
        scheduler.assert_emergency_stop("stop", "controlled stop")
        assert scheduler.research_window_state(clock("2026-10-24T12:00:00+08:00"))["active"] is False
    finally:
        scheduler.close()
        lease.close()


@pytest.mark.parametrize("delay,expected", [(60, 600), (86400, 86400), (True, None), (86401, None)])
def test_advice_cannot_escape_frequency_boundary(delay, expected):
    task = {"schedule_id": "dynamic", "manifest_version": 1, "status": "SUCCEEDED",
            "scheduled_for": "2026-10-23T09:00:00+08:00", "clock_upper": "2026-10-23T09:00:00+08:00",
            "task_key": "task", "outcome": {"next_research": {"next_research_delay_seconds": delay, "reason": "reason"}}}
    assert PaperScheduler._dynamic_research_plan(manifest(), {"task": task})["effective_delay_seconds"] == expected


def test_limited_analysis_is_durable_and_never_success_or_hold(tmp_path):
    profile = tmp_path / "limited"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    outcome = {"status": "LIMITED_ANALYSIS", "limited_run_id": "TEAMRUN2-" + "a" * 24,
               "limitations": ["NEWS_SOURCE_UNAVAILABLE"], "research_scope": {},
               "acceptable_for_paper": False, "orders_created": 0}
    scheduler = PaperScheduler.create(profile, profile_lease=lease, manifest=manifest(),
                                      command_key="create", runner=lambda task: outcome)
    try:
        assert scheduler.tick(clock("2026-10-23T09:00:00+08:00"))["status"] == "LIMITED_ANALYSIS"
        scheduler.close()
        scheduler = PaperScheduler.open(profile, profile_lease=lease, runner=lambda task: {})
        assert scheduler.status()["last_task"]["outcome"] == outcome
    finally:
        scheduler.close()
        lease.close()


class Gate:
    @contextmanager
    def automatic_run(self):
        yield "permit"

    def assert_permit(self, permit):
        assert permit == "permit"


def test_news_worker_uses_holdings_and_rotates_without_order_methods():
    calls = []

    def run(**kwargs):
        kwargs["assert_current"]()
        calls.append(kwargs["instrument_ids"])
        return {"status": "NO_CHANGE", "trade_eligible": False, "hold_eligible": False,
                "observation_state": {"sample": 1}}

    app = object.__new__(PaperApplication)
    app._lock = RLock()
    app._runtime = SimpleNamespace(_assert_emergency_stop_clear=lambda: None)
    app._research_team_runner_factory = SimpleNamespace(run_news_followup=run)
    app._scheduler = SimpleNamespace(research_window_state=lambda c: {
        "active": True, "outside_research_window": True})
    app._profile_lease = object()
    app._intervention_gate = Gate()
    app._spec = SimpleNamespace(symbols=tuple(f"{600000+i}.SH" for i in range(25)))
    app._news_followup_due = None
    app._news_followup_state = None
    app._news_followup_running = False
    app._news_followup_cursor = 0
    ledger = {"lots": [{"instrument_id": "CN.BJ.920001", "quantity": 100}], "orders": {}}
    first = app._run_news_followup_if_due(clock("2026-10-24T12:00:00+08:00"), ledger)
    assert first["news_followup"]["orders_created"] == 0
    assert first["news_followup"]["research_scope"]["not_scanned_this_batch"] == 10
    assert app._run_news_followup_if_due(clock("2026-10-24T12:00:01+08:00"), ledger)["status"] == "NEWS_WAITING"
    app._run_news_followup_if_due(clock(first["news_followup"]["next_run_at"]), ledger)
    assert len(calls) == 2 and calls[0][0] == calls[1][0] == "CN.BJ.920001"
    assert set(calls[0]) | set(calls[1]) == {"CN.BJ.920001"} | {f"CN.SH.{600000+i}" for i in range(25)}
    app._scheduler.research_window_state = lambda c: {"active": False, "outside_research_window": True}
    assert app._run_news_followup_if_due(clock("2026-10-24T12:10:00+08:00"), ledger) is None
    assert len(calls) == 2


def test_limited_worker_uses_authorized_account_and_explicit_missing_inputs(monkeypatch):
    calls = []
    boundaries = []
    ticks = iter((100.0, 130.0))
    monkeypatch.setattr("aq_next.paper_application.monotonic", lambda: next(ticks))

    @contextmanager
    def dispatch(**kwargs):
        assert kwargs["application"] is app
        assert kwargs["profile_lease"] is app._profile_lease
        boundaries.append("open")
        try:
            yield "original-owned-dispatcher"
        finally:
            boundaries.append("close")

    def run(**kwargs):
        kwargs["assert_current"]()
        calls.append(kwargs)
        return {"status": "LIMITED_ANALYSIS", "state": "COMPLETED", "trade_eligible": False,
                "hold_eligible": False, "orders_created": 0,
                "next_research": {"next_research_delay_seconds": 60, "reason": "missing source"}}

    monkeypatch.setattr("aq_next.research.limited_analysis.run_limited_analysis", run)
    app = object.__new__(PaperApplication)
    app._lock = RLock()
    app._runtime = SimpleNamespace(_assert_emergency_stop_clear=lambda: None)
    app._runtime_qualification_resources = SimpleNamespace(analysis_only_dispatcher=dispatch)
    app._research_team_runner_factory = SimpleNamespace(record_store="original-store")
    app._scheduler = SimpleNamespace(research_window_state=lambda c: {"active": True})
    app._profile_lease = object()
    app._intervention_gate = Gate()
    app._spec = SimpleNamespace(symbols=("600000.SH",), account_id="original-account",
                                account_configuration_digest="a" * 64)
    app._limited_analysis_due = None
    app._limited_analysis_running = False
    app._limited_analysis_cursor = 0
    ledger = {"account_id": "original-account", "cash": 9000, "frozen_cash": 1000, "version": 7,
              "lots": [{"instrument_id": "CN.BJ.920001", "quantity": 100, "cost": 33}], "orders": {}}
    result = app._run_limited_analysis_if_due(clock("2026-10-23T12:00:00+08:00"), ledger, {
        "reasons": ["FULL_RESEARCH_NOT_QUALIFIED"],
        "scheduler": {"dynamic_research": {"minimum_delay_seconds": 600}},
    })
    assert result["status"] == "LIMITED_ANALYSIS"
    assert result["limited_analysis"]["next_run_at"] == "2026-10-23T12:10:30+08:00"
    assert result["limited_analysis"]["qualification_reasons"] == ["FULL_RESEARCH_NOT_QUALIFIED"]
    assert boundaries == ["open", "close"] and len(calls) == 1
    request = calls[0]
    assert request["record_store"] == "original-store"
    bundle = request["source_bundle"]
    assert bundle["account_id"] == "original-account"
    assert bundle["configuration_digest"] == "a" * 64
    entries = {row["kind"]: row for row in bundle["entries"]}
    assert entries["ACCOUNT_SUMMARY"]["value"] == {
        "cash": 9000, "frozen_cash": 1000, "version": 7,
        "holdings": [{"instrument_id": "CN.BJ.920001", "quantity": 100}],
    }
    for kind in ("MARKET", "FINANCIAL", "NEWS_ANNOUNCEMENT"):
        assert entries[kind]["status"] == "NOT_PROVIDED"
        assert entries[kind]["value"] is None
        assert entries[kind]["model_input_authorized"] is False
    assert not app._limited_analysis_running
    app._closing = True
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_CLOSED"):
        request["assert_current"]()


def test_switch_receipt_survives_later_model_failure_and_empty_replay(tmp_path):
    profile = tmp_path / "switch"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    rows = [{"order_id": "original-order", "status": "RETAINED",
             "reason": "CANCELLATION_NOT_ACCEPTED_IN_AUCTION"}]

    def run(task):
        receipt = {"status": "APPLIED", "task_key": task.task_key,
                   "strategy_version": "strategy@2", "strategy_digest": "a" * 64,
                   "activation_generation": 1, "ledger_version": 2,
                   "old_order_disposition": "CANCEL_PENDING_OLD_ORDERS", "old_order_outcomes": rows}
        assert scheduler.record_strategy_switch_application(task.task_key, receipt)["old_order_outcomes"] == rows
        assert scheduler.record_strategy_switch_application(task.task_key, {
            **receipt, "ledger_version": 3, "old_order_outcomes": [],
        })["old_order_outcomes"] == rows
        raise RuntimeError("controlled model failure after applied switch")

    scheduler = PaperScheduler.create(profile, profile_lease=lease, manifest=manifest(),
                                      command_key="create", runner=run)
    try:
        reading = clock("2026-10-23T09:00:00+08:00")
        target = scheduler.next_unclaimed_task(reading)
        scheduler.reserve_next_unclaimed_task(
            command_key="approve", expected_head=target["expected_head"],
            expected_task_key=target["task_key"], preset_ref={"preset_id": "preset", "version": 1},
            preset_digest="b" * 64, configuration_digest="c" * 64,
            qualification_report_digest="d" * 64, request_digest="e" * 64, clock=reading,
            strategy_switch={"schema_id": "AQN-PAPER-APPROVED-STRATEGY-SWITCH/1",
                             "strategy_version": "strategy@2", "strategy_digest": "a" * 64,
                             "expected_ledger_version": 1, "old_order_snapshot_digest": "f" * 64,
                             "old_order_disposition": "CANCEL_PENDING_OLD_ORDERS"},
        )
        assert scheduler.tick(reading)["status"] == "FAILED"
        scheduler.close()
        scheduler = PaperScheduler.open(profile, profile_lease=lease, runner=lambda task: {})
        persisted = scheduler.status()["last_task"]
        assert persisted["status"] == "FAILED"
        assert persisted["strategy_switch_application"]["old_order_outcomes"] == rows
    finally:
        scheduler.close()
        lease.close()


def test_news_followup_restart_restores_due_cursor_and_original_fingerprints(tmp_path):
    profile = tmp_path / "news-restart"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    calls = []

    def run(**kwargs):
        calls.append(kwargs)
        state = {"schema_id": "AQN-PAPER-NEWS-FOLLOWUP-STATE/1", "account_id": "account",
                 "configuration_digest": "c" * 64,
                 "fingerprints": {symbol: "a" * 64 for symbol in kwargs["instrument_ids"]}}
        return {"status": "OBSERVED", "trade_eligible": False, "hold_eligible": False,
                "analysis_status": "NOT_NEEDED", "observation_state": state, "run_id": "NEWS-controlled"}

    def app_for(scheduler):
        app = object.__new__(PaperApplication)
        app._lock = RLock()
        app._runtime = SimpleNamespace(_assert_emergency_stop_clear=lambda: None)
        app._research_team_runner_factory = SimpleNamespace(run_news_followup=run)
        app._scheduler = scheduler
        app._profile_lease = lease
        app._intervention_gate = Gate()
        app._spec = SimpleNamespace(symbols=tuple(f"{600000+i}.SH" for i in range(25)),
                                    account_id="account", account_configuration_digest="c" * 64)
        app._news_followup_due = None
        app._news_followup_state = None
        app._news_followup_status = {"status": "NOT_CHECKED"}
        app._news_followup_running = False
        app._news_followup_cursor = 0
        app._limited_analysis_due = None
        app._limited_analysis_status = {"status": "NOT_CHECKED"}
        app._limited_analysis_cursor = 0
        app._restore_research_followups()
        return app

    scheduler = PaperScheduler.create(profile, profile_lease=lease, manifest=manifest(),
                                      command_key="create", runner=lambda task: {})
    try:
        app = app_for(scheduler)
        ledger = {"lots": [], "orders": {}}
        app._run_news_followup_if_due(clock("2026-10-24T12:00:00+08:00"), ledger)
        saved_due, saved_cursor, saved_state = app._news_followup_due, app._news_followup_cursor, app._news_followup_state
        scheduler.close()
        scheduler = PaperScheduler.open(profile, profile_lease=lease, runner=lambda task: {})
        app = app_for(scheduler)
        assert app._news_followup_due == saved_due and app._news_followup_cursor == saved_cursor
        assert app._news_followup_state == saved_state
        assert app._news_followup_status["restored_from_checkpoint"] is True
        assert app._news_followup_status["details_in_archive"] is True
        assert app._run_news_followup_if_due(clock("2026-10-24T12:00:01+08:00"), ledger)["status"] == "NEWS_WAITING"
        assert len(calls) == 1
        app._run_news_followup_if_due(clock(saved_due.isoformat()), ledger)
        assert calls[1]["previous_state"] == saved_state
        assert calls[0]["instrument_ids"] != calls[1]["instrument_ids"]
        assert scheduler.status()["last_task"] is None
        app._spec.account_configuration_digest = "d" * 64
        app._ensure_research_followup_scope()
        assert app._news_followup_due is None and app._news_followup_state is None
        assert app._news_followup_cursor == 0
        assert app._news_followup_status == {"status": "NOT_CHECKED"}
    finally:
        scheduler.close()
        lease.close()
