"""The Workbench must serve the persisted research decision before the runtime opens.

The home page reads application.research_team.limited_analysis on its first
frame. That projection has to come from the Scheduler's read-only checkpoints
when no PaperApplication exists, and it must never grant trading authority.
"""
import json
import sqlite3

import pytest

from aq_next import paper_bootstrap
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.paper_scheduler import PaperScheduler, PaperSchedulerError, ScheduleManifest
from aq_next.persistence.profile_lease import ProfileLease


ACCOUNT = "paper-account-projection"
CONFIG = "b" * 64
RUN_ID = "LIMITED-02ad861798e13fdb64f342a9b6f29f90aef70fae7bfc86d53c5ae4b4ea8e17af"


def manifest():
    return ScheduleManifest(
        schedule_id="research-projection", version=1, calendar_id="controlled",
        trading_days=("2026-12-01",), run_times=("09:00:00",),
        window_start="09:00:00", window_end="10:00:00", freeze_time="10:00:00",
    )


def limited_report(**overrides):
    report = {
        "schema_id": "AQN-RESEARCH-LIMITED-ANALYSIS/1",
        "status": "LIMITED_ANALYSIS",
        "state": "PARTIAL",
        "run_id": RUN_ID,
        "decision_schema_id": "AQN-RESEARCH-DECISION/1",
        "decisions": [{
            "decision_id": "decision-1",
            "direction": "ABSTAIN",
            "confidence": 0.2,
            "rationale": "local model evidence unavailable",
            "trade_eligible": False,
            "hold_eligible": False,
            "missing_inputs": ["MODEL_EVIDENCE_UNAVAILABLE"],
        }],
        "roles": [],
        "unexecuted_roles": [{"role_id": "fundamental", "status": "UNAVAILABLE"}],
        "limitations": ["LOCAL_MODEL_UNAVAILABLE"],
        "trade_eligible": False,
        "hold_eligible": False,
        "orders_created": 0,
        "details_in_archive": True,
    }
    report.update(overrides)
    return report


def checkpoint(report=None, next_run_at="2026-12-02T09:00:00+08:00"):
    return {
        "next_run_at": next_run_at,
        "cursor": 3,
        "report": limited_report() if report is None else report,
        "observation_state": None,
    }


@pytest.fixture
def environment(tmp_path, monkeypatch):
    """A configured scope read through Bootstrap.status() without an open owner."""
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    monkeypatch.setattr(
        paper_bootstrap,
        "inspect_account_configuration",
        lambda _profile: {
            "status": "CONFIGURED",
            "configuration": {
                "account_id": ACCOUNT,
                "digest": CONFIG,
                "research_team_role_spec_version": "research-team-roles@2",
            },
        },
    )
    application = create_bootstrap_application(profile, lease)
    try:
        yield profile, lease, application
    finally:
        application.close()
        lease.close()


def open_scheduler(profile, lease):
    return PaperScheduler.create(
        profile, profile_lease=lease, manifest=manifest(),
        command_key="create", runner=lambda task: {},
    )


def journal_state(profile):
    """Read the journal and the anchor without opening a Scheduler."""
    path = profile / PaperScheduler.FILE_NAME
    anchor = (profile / PaperScheduler.ANCHOR_FILE_NAME).read_bytes()
    with sqlite3.connect(f"file:{path}?mode=ro", uri=True) as db:
        events = db.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    return events, anchor


def test_status_projects_persisted_limited_analysis(environment):
    profile, lease, application = environment
    scheduler = open_scheduler(profile, lease)
    try:
        scheduler.record_research_followup(
            "ANALYSIS_ONLY", ACCOUNT, CONFIG, checkpoint(),
        )
        scheduler.record_research_followup(
            "SOURCE_REFRESH", ACCOUNT, CONFIG,
            checkpoint(
                {"status": "SAVED", "consecutive_failures": 0,
                 "checked_at": "2026-12-02T08:00:00+08:00"},
                next_run_at="2026-12-02T20:00:00+08:00",
            ),
        )
    finally:
        scheduler.close()
    assert application.paper_application is None
    research_team = application.status()["research_team"]
    limited = research_team["limited_analysis"]
    assert limited["status"] == "LIMITED_ANALYSIS"
    assert limited["state"] == "PARTIAL"
    assert limited["run_id"] == RUN_ID
    assert limited["decision_schema_id"] == "AQN-RESEARCH-DECISION/1"
    assert limited["decisions"] == limited_report()["decisions"]
    assert limited["decisions"][0]["direction"] == "ABSTAIN"
    assert limited["unexecuted_roles"] == [{"role_id": "fundamental", "status": "UNAVAILABLE"}]
    assert limited["limitations"] == ["LOCAL_MODEL_UNAVAILABLE"]
    assert limited["restored_from_checkpoint"] is True
    assert limited["next_run_at"] == "2026-12-02T09:00:00+08:00"
    assert research_team["source_refresh"]["status"] == "SAVED"
    assert research_team["source_refresh"]["restored_from_checkpoint"] is True
    assert research_team["source_refresh"]["next_run_at"] == "2026-12-02T20:00:00+08:00"
    assert research_team["news_followup"] == {"status": "NOT_CHECKED"}
    assert research_team["role_spec_version"] == "research-team-roles@2"


@pytest.mark.parametrize("journal", [False, True])
def test_status_reports_not_checked_without_limited_analysis(environment, journal):
    profile, lease, application = environment
    if journal:
        scheduler = open_scheduler(profile, lease)
        try:
            scheduler.record_research_followup(
                "SOURCE_REFRESH", ACCOUNT, CONFIG,
                checkpoint({"status": "SAVED", "consecutive_failures": 0}),
            )
        finally:
            scheduler.close()
    research_team = application.status()["research_team"]
    assert research_team["limited_analysis"] == {"status": "NOT_CHECKED"}
    assert research_team["source_refresh"]["status"] == (
        "SAVED" if journal else "NOT_CHECKED"
    )


def test_projection_keeps_capabilities_read_only(environment):
    profile, lease, application = environment
    scheduler = open_scheduler(profile, lease)
    try:
        scheduler.record_research_followup(
            "ANALYSIS_ONLY", ACCOUNT, CONFIG,
            checkpoint(limited_report(trade_eligible=True, orders_created=5)),
        )
    finally:
        scheduler.close()
    status = application.status()
    limited = status["research_team"]["limited_analysis"]
    assert status["mode"] == "PAPER"
    assert status["broker_capability"] is False
    assert status["live_capability"] is False
    assert limited["trade_eligible"] is False
    assert limited["orders_created"] == 0
    # The decision itself is projected verbatim, not rewritten.
    assert limited["decisions"][0]["direction"] == "ABSTAIN"
    assert limited["run_id"] == RUN_ID
    assert application.paper_application is None


def test_projection_does_not_advance_the_journal(environment):
    profile, lease, application = environment
    scheduler = open_scheduler(profile, lease)
    try:
        scheduler.record_research_followup("ANALYSIS_ONLY", ACCOUNT, CONFIG, checkpoint())
    finally:
        scheduler.close()
    before = journal_state(profile)
    first = application.status()["research_team"]["limited_analysis"]
    second = application.status()["research_team"]["limited_analysis"]
    assert journal_state(profile) == before
    assert first == second
    assert first["restored_from_checkpoint"] is True


def test_running_checkpoint_is_projected_as_interrupted(environment):
    profile, lease, application = environment
    scheduler = open_scheduler(profile, lease)
    try:
        scheduler.record_research_followup(
            "ANALYSIS_ONLY", ACCOUNT, CONFIG,
            checkpoint(limited_report(status="RUNNING", decisions=[], state="RUNNING")),
        )
    finally:
        scheduler.close()
    limited = application.status()["research_team"]["limited_analysis"]
    assert limited["status"] == "INTERRUPTED"
    assert limited["reason_code"] == "FOLLOWUP_INTERRUPTED_BEFORE_CHECKPOINT"
    assert limited["restored_from_checkpoint"] is True


def test_checkpoint_reader_is_read_only_and_the_running_reader_stays_gated(environment):
    profile, lease, _application = environment
    scheduler = open_scheduler(profile, lease)
    try:
        scheduler.record_research_followup(
            "ANALYSIS_ONLY", ACCOUNT, CONFIG, checkpoint(),
        )
        with sqlite3.connect(f"file:{scheduler.path}?mode=ro", uri=True) as db:
            events = db.execute("SELECT COUNT(*) FROM events").fetchone()[0]
        reader = PaperScheduler(profile, profile_lease=lease, runner=lambda task: {})
        # A Scheduler this process never started can still project the store…
        checkpoints = reader.read_research_followup_checkpoints(ACCOUNT, CONFIG)
        assert checkpoints["ANALYSIS_ONLY"]["report"]["run_id"] == RUN_ID
        assert checkpoints["SOURCE_REFRESH"] is None
        # …while the operating reader of a live process keeps its process gate.
        with pytest.raises(PaperSchedulerError, match="SCHEDULER_PROCESS_NOT_RUNNING"):
            reader.read_research_followup("ANALYSIS_ONLY", ACCOUNT, CONFIG)
        with sqlite3.connect(f"file:{scheduler.path}?mode=ro", uri=True) as db:
            assert db.execute("SELECT COUNT(*) FROM events").fetchone()[0] == events
    finally:
        scheduler.close()


def test_projection_rejects_scope_that_does_not_match_the_configuration(environment):
    profile, lease, application = environment
    scheduler = open_scheduler(profile, lease)
    try:
        scheduler.record_research_followup(
            "ANALYSIS_ONLY", "paper-account-other", CONFIG, checkpoint(),
        )
    finally:
        scheduler.close()
    assert application.status()["research_team"]["limited_analysis"] == {
        "status": "NOT_CHECKED",
    }
