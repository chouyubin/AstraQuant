"""SOURCE/CONTROLLED: original scheduled Runner's phase deadline calculation.

Uses the original Runtime, issued snapshot/results and Ledger with a local
controlled HOLD model. Component readiness flags are a test seam only: no
CONFIG6 owner, production source catalog, real model or five roles are qualified.
"""
from dataclasses import replace
from datetime import datetime
import hashlib
import pytest

from aq_next.paper_application import _ScheduledResearchRunner, PaperApplicationError
from aq_next.paper_scheduler import ScheduleManifest, ScheduledPaperResearch
from aq_next.persistence.ledger import LedgerError, canonical
import aq_next.data.paper_phase_evidence as phase
from test_paper_application import _spec
from test_automatic_phase_intent_binding import _build_owned_runtime
from test_paper_phase_order_v2_consumer import TARGET, CALENDAR_ID


def _setup(tmp_path, isolated_profile_lease_factory, monkeypatch, lower, upper=None, *, layered=True):
    phase_id = {
        "14:58:00": "CLOSE_AUCTION",
        "15:07:00": "FIXED_PRICE_MATCH",
    }.get(lower, "OPEN_AUCTION")
    runtime, coordinator, store, clock, policy, gate, result, _terms = _build_owned_runtime(
        tmp_path, isolated_profile_lease_factory, monkeypatch, phase_id=phase_id,
        action="HOLD", intent_expiry="15:35:00",
    )
    clock.set(lower)
    # Read the exact in-process object already retained by its original issuer.
    snapshot, _fingerprint, _path = next(iter(runtime._issued_snapshots.values()))
    assert snapshot.content_hash == result.provenance.snapshot_content_hash
    runtime._verify_issued_snapshot(snapshot)
    calls = {"snapshot": [], "model": [], "qualification": []}
    model_complete = runtime._budget_client.complete
    def complete(*args, **kwargs):
        calls["model"].append(args[0])
        return model_complete(*args, **kwargs)
    monkeypatch.setattr(runtime._budget_client, "complete", complete)
    def resolve(task):
        calls["snapshot"].append(task.task_key)
        return snapshot
    schedule = ScheduleManifest(
        "controlled-phase-runner@1", 1, CALENDAR_ID, store.calendars[CALENDAR_ID],
        (lower,), "09:15:00", "15:35:00", "15:35:00", max_lateness_seconds=60,
    ).validated()
    spec = _spec(
        account_id=store.snapshot()["account_id"], initial_cash="100000.00",
        strategy_version=runtime._strategy_version, policy=policy,
        calendar_id=CALENDAR_ID, calendar_days=store.calendars[CALENDAR_ID], schedule=schedule,
        symbols=("600000.SH",), real_data_ready=True, trusted_clock_ready=True,
        model_ready=True, paper_fill_ready=True,
        universe_mode="ALL_MARKET" if layered else "SELECTED",
        research_mode="LAYERED" if layered else "TEAM",
    )
    runner = _ScheduledResearchRunner(runtime, spec, lambda: clock.value, resolve)
    task = ScheduledPaperResearch(
        "controlled-runner:"+lower, schedule.schedule_id, schedule.version,
        hashlib.sha256(canonical(schedule.body()).encode()).hexdigest(), CALENDAR_ID,
        f"{TARGET}T{lower}+08:00", f"{TARGET}T{lower}+08:00", f"{TARGET}T{upper or lower}+08:00",
        clock().origin,
    )
    return runner, runtime, store, clock, calls, task


@pytest.mark.parametrize("lower,expected_end", [
    ("09:18:00", "09:25:00"),
    ("10:01:00", "11:30:00"),
    ("14:58:00", "15:00:00"),
    ("15:07:00", "15:30:00"),
])
def test_original_layered_runner_issues_phase_bounded_research_only(
    tmp_path, isolated_profile_lease_factory, monkeypatch, lower, expected_end,
):
    runner, runtime, store, clock, calls, task = _setup(
        tmp_path, isolated_profile_lease_factory, monkeypatch, lower,
    )
    before = store.snapshot()
    outcome = runner(task)
    assert calls["snapshot"] == [task.task_key]
    assert len(calls["model"]) == 1
    assert outcome["actions"] == ["HOLD"]
    assert datetime.fromisoformat(outcome["intent_summaries"][0]["expires_at"]) == datetime.fromisoformat(
        f"{TARGET}T{expected_end}+08:00"
    )
    assert store.snapshot() == before
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}


@pytest.mark.parametrize("lower,upper", [
    ("09:24:59", "09:25:00"),
    ("09:25:00", None),
    ("12:00:00", None),
    ("14:56:59", "14:57:00"),
    ("15:00:00", None),
    ("15:29:59", "15:30:00"),
    ("15:30:00", None),
])
def test_original_layered_runner_refuses_closed_or_crossing_route_before_snapshot(
    tmp_path, isolated_profile_lease_factory, monkeypatch, lower, upper,
):
    runner, runtime, store, clock, calls, task = _setup(
        tmp_path, isolated_profile_lease_factory, monkeypatch, lower, upper,
    )
    before = store.snapshot()
    with pytest.raises(PaperApplicationError):
        runner(task)
    assert calls["snapshot"] == calls["model"] == []
    assert store.snapshot() == before


def test_original_runner_checks_qualification_before_any_phase_or_snapshot(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    runner, runtime, store, clock, calls, task = _setup(
        tmp_path, isolated_profile_lease_factory, monkeypatch, "09:18:00",
    )
    def refused():
        calls["qualification"].append("checked")
        raise LedgerError("PAPER_RUNTIME_QUALIFICATION_REQUIRED")
    runner._runtime_qualification_check = refused
    before = store.snapshot()
    with pytest.raises(LedgerError, match="PAPER_RUNTIME_QUALIFICATION_REQUIRED"):
        runner(task)
    assert calls["qualification"] == ["checked"]
    assert calls["snapshot"] == calls["model"] == []
    assert store.snapshot() == before


def test_selected_runner_keeps_original_deadline_behavior(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    runner, runtime, store, clock, calls, task = _setup(
        tmp_path, isolated_profile_lease_factory, monkeypatch, "09:18:00", layered=False,
    )
    before = store.snapshot()
    outcome = runner(task)
    assert len(calls["model"]) == 1
    assert outcome["intent_summaries"][0]["expires_at"] == f"{TARGET}T15:35:00+08:00"
    assert store.snapshot() == before
