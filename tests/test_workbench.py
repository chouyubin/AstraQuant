from datetime import datetime
from pathlib import Path
import hashlib
import json

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.workbench import Workbench
from test_runtime_chain import _snapshot_payload


def _profile_tree(root, *, lease_paths=()):
    active_lease_paths = {Path(path).absolute() for path in lease_paths}
    entries = []
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root).as_posix()
        if path.absolute() in active_lease_paths:
            entries.append((relative, "lease-marker", None))
        elif path.is_dir():
            entries.append((relative, "directory", None))
        else:
            entries.append((relative, "file", hashlib.sha256(path.read_bytes()).hexdigest()))
    return tuple(entries)


@pytest.fixture
def lease_factory():
    leases = []

    def acquire(root):
        lease = ProfileLease.acquire(root)
        leases.append(lease)
        return lease

    yield acquire
    for lease in reversed(leases):
        lease.close()


@pytest.fixture
def issued_application(tmp_path):
    from test_paper_application import _create, _spec, model_url

    server = model_url.__wrapped__()
    _unused, url = next(server)
    application, _profile, lease, _snapshots, _client, _clock = _create(
        tmp_path, url, spec=_spec()
    )
    try:
        yield application
    finally:
        application.close()
        lease.close()
        try:
            next(server)
        except StopIteration:
            pass


def test_status_is_side_effect_free_and_import_never_elevates_trust(tmp_path, lease_factory):
    root = tmp_path / "untouched"
    lease = lease_factory(root)
    bench = Workbench(root, profile_lease=lease)
    assert lease.lock_path.is_file()
    before_status = _profile_tree(root, lease_paths=(lease.lock_path,))
    status = bench.status()
    assert status["user_paper_uat"] == "NOT_READY"
    assert status["model_settings"]["max_output_tokens"] == 512
    assert lease.lock_path.is_file()
    assert _profile_tree(root, lease_paths=(lease.lock_path,)) == before_status
    # The fixture document declares source.origin OBSERVED, a higher trust than
    # the import path grants.  That self-declaration must be ignored: only the
    # caller-supplied origin counts, and the HTTP import action never supplies
    # one, so the snapshot lands as IMPORTED_UNVERIFIED.
    summary = bench.execute("import", {"cutoff": "2026-09-14T18:00:00+08:00",
        "document": json.dumps(_snapshot_payload())})
    assert summary["origin"] == "IMPORTED_UNVERIFIED"
    assert summary["real_data_eligible"] is False
    assert summary["status"] == "READY"
    assert bench.status()["snapshots"][0] == summary
    # Smuggling a trust field is refused outright rather than quietly ignored.
    with pytest.raises(ValueError, match="IMPORT_REQUEST_INVALID"):
        bench.execute("import", {"cutoff": "2026-09-14T18:00:00+08:00",
            "document": json.dumps(_snapshot_payload()), "synthetic": True})
    with pytest.raises(ValueError, match="RUNTIME_RESOURCES_REQUIRED"):
        bench.execute("research", {})
    assert [path.name for path in root.glob("*.sqlite*")] == ["import_views.sqlite3"]
    assert not list(root.rglob("paper.sqlite3"))
    assert not list(root.rglob("model-budget.sqlite3"))


def test_runtime_with_live_capability_never_reaches_web_commands(tmp_path, lease_factory):
    class Unsafe:
        def status(self): return {"broker_capability": True, "live_capability": True}
        def accept_intent(self, *_args, **_kwargs): pytest.fail("must never call")
    lease = lease_factory(tmp_path)
    with pytest.raises(ValueError, match="UNTRUSTED_RUNTIME_TYPE"):
        Workbench(tmp_path, runtime=Unsafe(), profile_lease=lease)
    bench = Workbench(tmp_path, profile_lease=lease)
    bench.runtime = Unsafe()
    with pytest.raises(ValueError, match="UNTRUSTED_RUNTIME_TYPE"):
        bench.execute("accept", {})


def test_issued_paper_application_exposes_closed_readiness_and_coordinates_controls(tmp_path, issued_application, monkeypatch):
    application = issued_application
    calls = []
    for target, name, label in (
        (application._runtime, "pause", "runtime:pause"),
        (application._runtime, "stop", "runtime:stop"),
        (application._scheduler, "control", "scheduler"),
    ):
        original = getattr(target, name)
        def wrapped(*args, original=original, label=label, **kwargs):
            calls.append(label if label != "scheduler" else "scheduler:" + args[1])
            return original(*args, **kwargs)
        monkeypatch.setattr(target, name, wrapped)
    bench = Workbench(application.profile_dir, application=application)
    state = bench.status()
    assert state["application"]["status"] == "NOT_READY"
    assert state["scheduler"]["plan_state"] == "PAUSED"
    # The issued fixture has bound its policy, while its external resources
    # remain unavailable. The UI must report these gates independently.
    assert state["readiness"] == {
        "model": False,
        "data": False,
        "clock": False,
        "fill": True,
        "policy": True,
    }
    assert bench.runtime is None
    assert state["broker_enabled"] is state["live_enabled"] is False
    bench.execute("pause", {"command_key": "pause-1"})
    with pytest.raises(ValueError, match="PAPER_APPLICATION_NOT_READY"):
        bench.execute("resume", {"command_key": "resume-1"})
    bench.execute("stop", {"command_key": "stop-1"})
    assert calls == [
        "runtime:pause", "scheduler:PAUSE",
        "runtime:stop", "scheduler:STOP",
    ]


def test_workbench_clock_readiness_follows_dynamic_clock_status(issued_application, monkeypatch):
    application = issued_application
    original_status = application.status

    def stale_clock_status():
        state = original_status()
        state["reasons"] = [
            reason for reason in state["reasons"] if reason != "TRUSTED_CLOCK_NOT_READY"
        ]
        state["reasons"].append("PAPER_TRUSTED_CLOCK_STALE")
        state["clock"] = {
            "trusted": False,
            "provider": "WINDOWS_NTP_TIME_WINDOWS_COM@1",
            "code": "PAPER_TRUSTED_CLOCK_STALE",
        }
        return state

    monkeypatch.setattr(application, "status", stale_clock_status)
    bench = Workbench(application.profile_dir, application=application)

    state = bench.status()

    assert state["readiness"]["clock"] is False
    assert "PAPER_TRUSTED_CLOCK_STALE" in state["resource_gaps"]


def test_current_daily_rights_refusal_leads_recovery_with_a_recent_ntp_sample(
    issued_application, monkeypatch,
):
    application = issued_application
    report = application.status()
    source_code = "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"
    original_reasons = [
        "MODEL_CAPABILITY_NOT_READY", "TRUSTED_CLOCK_NOT_READY",
        "REAL_DATA_NOT_READY", source_code,
    ]
    report["status"] = "NOT_READY"
    report["reasons"] = original_reasons
    report["scheduler"] = {
        **report["scheduler"], "plan_state": "ACTIVE", "process_state": "RUNNING",
        "last_task": None, "next_task_key": "paper-task-56be68b59597f4d3d2dc73ef195f5af7",
    }
    report["scheduler_worker"] = {"running": True, "last_error": None}
    report["personal_research_admission"] = {
        "schema": "AQN-PERSONAL-RESEARCH-CONTROL/1",
        "status": "ADMISSIBLE", "execution_authority": False,
        "execution_mode": "PER_TASK_VALIDATION", "reason_codes": [],
    }
    report["clock"] = {
        "trusted": False, "provider": "WINDOWS_NTP_TIME_ALIYUN_COM@1",
        "code": "TRUSTED_CLOCK_NOT_READY", "calibration_generation": 6,
        "sample_age_seconds": 19.031, "max_sample_age_seconds": 60.0,
    }
    source = {
        "status": "BACKOFF", "reason_code": source_code, "orders_created": 0,
        "request_id": "SOURCE-REFRESH-current", "checked_at": "2026-12-03T01:00:59+08:00",
    }
    report["research_team"] = {**report["research_team"], "source_refresh": source}
    monkeypatch.setattr(application, "status", lambda: report)
    bench = Workbench(application.profile_dir, application=application)

    public = bench.status()
    view = public["application"]
    assert view["reasons"] == [source_code, *original_reasons[:-1]]
    assert view["recovery_summary"]["primary_reason_code"] == source_code
    assert public["resource_gaps"] == view["reasons"]
    assert view["research_team"]["source_refresh"] == {
        **source, "required_purposes": ["DAILY_PAPER_FACTS", "MODEL_QUALIFICATION"],
    }
    assert view["status"] == "NOT_READY"
    assert public["readiness"]["clock"] is False and public["readiness"]["data"] is False
    assert view["clock"] == report["clock"]
    assert view["personal_research_admission"]["execution_authority"] is False
    assert public["broker_enabled"] is public["live_enabled"] is False
    assert report["reasons"] == original_reasons and "required_purposes" not in source

    # A real NTP failure, or a checkpoint replay, is a different situation.
    report["clock"]["code"] = "PAPER_TRUSTED_CLOCK_STALE"
    assert bench.status()["application"]["reasons"] == original_reasons
    report["clock"]["code"] = "TRUSTED_CLOCK_NOT_READY"
    source["restored_from_checkpoint"] = True
    assert bench.status()["application"]["reasons"] == original_reasons


@pytest.mark.parametrize("personal_mode", [True, False], ids=["config7-personal", "config6-strict"])
def test_status_uses_personal_clock_refusal_without_changing_qualification(
    issued_application, monkeypatch, personal_mode,
):
    application = issued_application
    report = application.status()
    original_reasons = [
        "MODEL_CAPABILITY_NOT_READY", "REAL_DATA_NOT_READY",
        "PAPER_TRUSTED_CLOCK_STALE", "PAPER_CONFIG6_ROLE_INFERENCE_NOT_QUALIFIED",
    ]
    report.update(status="NOT_READY", reasons=list(original_reasons))
    report["clock"] = {"trusted": False, "code": "PAPER_TRUSTED_CLOCK_STALE"}
    if personal_mode:
        report["personal_research_admission"] = {
            "schema": "AQN-PERSONAL-RESEARCH-CONTROL/1",
            "status": "UNAVAILABLE", "execution_mode": "PER_TASK_VALIDATION",
            "resume_candidate": False, "execution_authority": False,
            "reason_codes": ["PAPER_TRUSTED_CLOCK_STALE"],
        }
    else:
        report.pop("personal_research_admission", None)
    monkeypatch.setattr(application, "status", lambda: report)

    public = Workbench(application.profile_dir, application=application).status()
    view = public["application"]
    if personal_mode:
        assert view["reasons"][0] == "TRUSTED_CLOCK_NOT_READY"
        assert view["reasons"][1] == "PAPER_TRUSTED_CLOCK_STALE"
        assert view["recovery_summary"] == {
            "execution_mode": "PER_TASK_VALIDATION",
            "global_model_qualification_required_for_personal_admission": False,
            "primary_reason_code": "PAPER_TRUSTED_CLOCK_STALE",
        }
        assert view["personal_research_admission"] == report["personal_research_admission"]
    else:
        assert view["reasons"] == original_reasons
        assert "recovery_summary" not in view

    assert view["status"] == report["status"] == "NOT_READY"
    assert report["reasons"] == original_reasons
    assert set(original_reasons) <= set(view["reasons"])
    assert public["readiness"]["model"] is public["readiness"]["clock"] is False
    assert view["runtime"] == report["runtime"]
    assert public["broker_enabled"] is public["live_enabled"] is False


def test_application_status_does_not_mix_account_versions_across_control(issued_application, monkeypatch):
    application = issued_application
    bench = Workbench(application.profile_dir, application=application)
    original_status = application.status
    interleaved = False
    status_calls = []

    def status_then_pause():
        nonlocal interleaved
        status_calls.append(True)
        snapshot = original_status()
        if not interleaved:
            interleaved = True
            application.control("read-interleaved-pause", "PAUSE")
        return snapshot

    monkeypatch.setattr(application, "status", status_then_pause)
    result = bench.status()
    assert status_calls == [True]
    assert result["runtime"] == result["application"]["runtime"]
    assert result["scheduler"] == result["application"]["scheduler"]
    bench.strategy_workspace()
    assert status_calls == [True, True]
    # The concurrent pause really committed; the response is an earlier,
    # coherent observation, never an invented combination of both versions.
    assert original_status()["runtime"]["ledger"]["version"] > result["runtime"]["ledger"]["version"]


def test_issued_paper_application_control_failures_do_not_compensate(issued_application, monkeypatch):
    application = issued_application
    calls = []
    original_pause = application._runtime.pause
    def pause(key, **kwargs):
        calls.append("runtime:pause")
        return original_pause(key, **kwargs)
    monkeypatch.setattr(application._runtime, "pause", pause)
    def failing_scheduler(key, action):
        calls.append("scheduler:" + action)
        raise RuntimeError("scheduler failure")
    monkeypatch.setattr(application._scheduler, "control", failing_scheduler)
    bench = Workbench(application.profile_dir, application=application)
    with pytest.raises(RuntimeError, match="scheduler failure"):
        bench.execute("pause", {"command_key": "pause-1"})
    assert calls == ["runtime:pause", "scheduler:PAUSE"]

def test_application_root_mismatch_fails_before_workbench_writes(tmp_path, issued_application):
    wrong_root = tmp_path / "wrong-root"
    with pytest.raises(ValueError, match="UNTRUSTED_PAPER_APPLICATION"):
        Workbench(wrong_root, application=issued_application)
    assert not wrong_root.exists()


def test_workbench_rejects_forged_and_closed_exact_application(issued_application):
    from aq_next.paper_application import PaperApplication

    forged = object.__new__(PaperApplication)
    forged.__dict__.update(issued_application.__dict__)
    with pytest.raises(AttributeError):
        issued_application.spec = issued_application.spec
    assert not hasattr(issued_application, "runtime")
    assert not hasattr(issued_application, "scheduler")
    with pytest.raises(ValueError, match="UNTRUSTED_PAPER_APPLICATION"):
        Workbench(issued_application.profile_dir, application=forged)

    bench = Workbench(issued_application.profile_dir, application=issued_application)
    issued_application.close()
    with pytest.raises(ValueError, match="UNTRUSTED_PAPER_APPLICATION"):
        Workbench(issued_application.profile_dir, application=issued_application)
    with pytest.raises(ValueError, match="UNTRUSTED_PAPER_APPLICATION"):
        bench.status()
    with pytest.raises(ValueError, match="UNTRUSTED_PAPER_APPLICATION"):
        bench.execute("pause", {"command_key": "closed-application"})


def test_mutated_application_workbench_cannot_become_handler(issued_application):
    from aq_next.web import handler_for_workbench

    bench = Workbench(issued_application.profile_dir, application=issued_application)
    bench.root = issued_application.profile_dir / "mismatch"
    with pytest.raises(ValueError, match="PAPER_APPLICATION_PROFILE_MISMATCH"):
        handler_for_workbench(bench)


def test_application_profile_handler_disables_legacy_surface(issued_application):
    from aq_next.web import handler_for_profile

    handler = handler_for_profile(issued_application.profile_dir, application=issued_application)
    assert handler.legacy_enabled is False


def test_application_rejects_generic_web_commands_and_not_ready_resume(tmp_path):
    from test_paper_application import _create, _spec, model_url

    server = model_url.__wrapped__()
    _unused, url = next(server)
    application, _profile, lease, _snapshots, _client, _clock = _create(tmp_path, url, spec=_spec())
    try:
        bench = Workbench(application.profile_dir, application=application)
        for action in ("import", "research", "accept"):
            with pytest.raises(ValueError, match="PAPER_APPLICATION_SCHEDULED_COMMAND_REQUIRED"):
                bench.execute(action, {})
        with pytest.raises(ValueError, match="PAPER_APPLICATION_NOT_READY"):
            bench.execute("resume", {"command_key": "not-ready"})
        assert application.status()["scheduler"]["plan_state"] == "PAUSED"
    finally:
        application.close()
        lease.close()
        try:
            next(server)
        except StopIteration:
            pass


def test_snapshot_summaries_do_not_iterate_live_mutating_map(tmp_path, lease_factory):
    bench = Workbench(tmp_path, profile_lease=lease_factory(tmp_path))
    bench.snapshots["one"] = "one"
    def render(value):
        bench.snapshots["two"] = "two"
        return value
    bench.summary = render
    assert bench.status()["snapshots"] == ["one"]


@pytest.mark.parametrize("field,value", [("open", "1e1000000000"), ("volume", "1e100000"), ("volume", "1000000000000001"), ("close", "1e-100000")])
def test_extreme_numbers_rejected_before_snapshot_write(tmp_path, field, value, lease_factory):
    payload = _snapshot_payload()
    payload["prices"]["raw"][0][field] = value
    bench = Workbench(tmp_path, profile_lease=lease_factory(tmp_path))
    with pytest.raises(ValueError):
        bench.execute("import", {"cutoff": "2026-09-14T18:00:00+08:00", "document": json.dumps(payload)})
    assert not list(tmp_path.rglob("*.json"))


def test_finance_archive_workbench_returns_bounded_ledger_references(issued_application):
    from aq_next.persistence.ledger import PaperLedgerStore

    application = issued_application
    ledger = application._runtime._ledger
    assert type(ledger) is PaperLedgerStore
    before = ledger.event_facts(limit=200)

    bench = Workbench(application.profile_dir, application=application)
    page = bench.execute("finance_archive_page", {"limit": 1})

    assert page["schema"] == "AQN-FINANCE-ARCHIVE-REFS/1"
    assert page["execution_authority"] is False
    assert page["source_owner"] == "Ledger"
    assert page["account_id"] == before["account_id"]
    assert page["through_seq"] == before["head_seq"]
    assert page["through_digest"] == before["head_digest"]
    assert len(page["rows"]) <= 1
    assert page["has_more"] is (page["cursor"]["seq"] < page["through_seq"])

    after = ledger.event_facts(limit=200)
    assert (after["head_seq"], after["head_digest"], after["account_id"]) == (
        before["head_seq"], before["head_digest"], before["account_id"]
    )
    with pytest.raises(ValueError, match="FINANCE_ARCHIVE_INPUT_INVALID"):
        bench.execute("finance_archive_page", {"limit": 201})
def test_restore_attempt_history_page_is_read_only_and_uses_issued_profile(
    issued_application, monkeypatch,
):
    import aq_next.persistence.profile_restore_attempt_history as history_owner

    application = issued_application
    bench = Workbench(application.profile_dir, application=application)
    monkeypatch.setattr(application, "_safe15_identity", lambda: {"profile_id": "issued-profile"})
    monkeypatch.setattr(application, "status", lambda: pytest.fail("query must not read runtime status"))
    calls = []
    page = {
        "schema_id": "AQN-PROFILE-RESTORE-ATTEMPT-PAGE/1",
        "profile_id": "issued-profile",
        "through_seq": 0,
        "through_digest": None,
        "events": [],
        "next_cursor": None,
    }

    def query_attempts(**kwargs):
        calls.append(kwargs)
        return dict(page)

    monkeypatch.setattr(history_owner, "query_attempts", query_attempts)
    result = bench.execute("restore_attempt_history_page", {"limit": 7})
    assert result == {**page, "execution_authority": False}
    assert calls == [{"target_profile_id": "issued-profile", "cursor": None, "limit": 7}]
    with pytest.raises(ValueError, match="PROFILE_RESTORE_ATTEMPT_REQUEST_INVALID"):
        bench.execute("restore_attempt_history_page", {"profile_id": "caller-choice"})
    assert len(calls) == 1
def test_archived_backtest_workbench_wraps_list_and_preserves_report(tmp_path, monkeypatch, lease_factory):
    bench = Workbench(tmp_path, profile_lease=lease_factory(tmp_path))
    report = {
        "backtest_id": "bt-20261008T000000Z-abcdef12",
        "status": "COMPLETED",
        "evidence_label": "CONTROLLED/REPLAY",
        "original_extension": {"preserve": [1, 2, 3]},
    }
    summaries = [{
        "backtest_id": report["backtest_id"],
        "status": report["status"],
        "period": {"start_date": "2026-10-01", "end_date": "2026-10-07"},
        "return_pct": "1.25",
        "finished_at": "2026-10-08T00:00:00Z",
        "evidence_label": "CONTROLLED/REPLAY",
    }]
    calls = []

    class ArchiveReader:
        def archived_reports(self):
            calls.append(("list", None))
            return summaries

        def archived_report(self, backtest_id):
            calls.append(("report", backtest_id))
            return report

        def report(self, *args, **kwargs):
            pytest.fail("archived reads must not call the report/replay path")

    reader = ArchiveReader()
    monkeypatch.setattr(bench, "_runtime_status", lambda: None)
    monkeypatch.setattr(bench, "_backtest_archive_reader", lambda: reader)

    listed = bench.execute("backtest_archived_list", {})
    assert listed == {"evidence_label": "CONTROLLED/REPLAY", "reports": summaries}
    loaded = bench.execute(
        "backtest_archived_report", {"backtest_id": report["backtest_id"]}
    )
    assert loaded is report
    assert loaded == report
    assert calls == [
        ("list", None),
        ("report", report["backtest_id"]),
    ]
    with pytest.raises(ValueError, match="BACKTEST_REQUEST_INVALID"):
        bench.execute("backtest_archived_list", {"write": True})


@pytest.mark.parametrize("live_owner", [False, True])
def test_backtest_status_reads_original_entry_without_recovery(
    tmp_path, monkeypatch, lease_factory, live_owner,
):
    from aq_next.backtest_runner import BacktestRunner
    from test_backtest_runner import make_runner, SYMBOL, RANGE_START, RANGE_END

    lease = lease_factory(tmp_path)
    runner = make_runner(tmp_path, data_root=tmp_path, profile_lease=lease)
    submitted = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=600,
    )
    run_id = submitted["backtest_id"]
    expected = runner.status(run_id)
    bench = Workbench(tmp_path, profile_lease=lease)
    if live_owner:
        bench._backtest_runner_instance = runner

    def forbidden(*args, **kwargs):
        pytest.fail("read-only status must not initialize or recover an execution owner")

    monkeypatch.setattr(BacktestRunner, "recover_orphans", forbidden)
    monkeypatch.setattr(BacktestRunner, "enforce_retention", forbidden)
    monkeypatch.setattr(bench, "_backtest_team_factories", forbidden)
    before = _profile_tree(tmp_path, lease_paths=(lease.lock_path,))
    assert bench.execute("backtest_status", {"backtest_id": run_id}) == expected
    assert bench._optimization_backtest_status(run_id) == expected
    assert expected["status"] == "RUNNING"  # Recorded state, not liveness proof.
    assert bench._backtest_runner_instance is (runner if live_owner else None)
    with pytest.raises(ValueError, match="BACKTEST_RUN_NOT_FOUND"):
        bench.execute("backtest_status", {"backtest_id": "bt-20261001T000000Z-00000000"})
    with pytest.raises(ValueError, match="BACKTEST_REQUEST_INVALID"):
        bench.execute("backtest_status", {"backtest_id": run_id, "recover": True})
    assert _profile_tree(tmp_path, lease_paths=(lease.lock_path,)) == before


def test_backtest_stop_requires_real_cancellation_receiver(tmp_path, lease_factory):
    from threading import Event
    from aq_next.web import _backtest_http_status
    from test_backtest_runner import make_runner, SYMBOL, RANGE_START, RANGE_END

    lease = lease_factory(tmp_path)
    runner = make_runner(tmp_path, data_root=tmp_path, profile_lease=lease)
    submitted = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=600,
    )
    run_id = submitted["backtest_id"]
    bench = Workbench(tmp_path, profile_lease=lease)
    bench._backtest_runner_instance = runner
    payload = {"backtest_id": run_id, "command_key": "stop-owner-check"}
    before = runner.status(run_id)
    with pytest.raises(ValueError, match="BACKTEST_STOP_OWNER_UNAVAILABLE") as refused:
        bench.execute("backtest_stop", payload)
    assert _backtest_http_status(refused.value) == (409, "BACKTEST_STOP_OWNER_UNAVAILABLE")
    assert runner.status(run_id) == before
    receiver = Event()
    bench._backtest_stops[run_id] = receiver
    receipt = bench.execute("backtest_stop", payload)
    assert receiver.is_set()
    assert receipt["stop_accepted"] is True
    assert receipt["stop_requested"] is True
    assert receipt["status"] == "RUNNING"  # Signal acknowledgement is not terminalization.
