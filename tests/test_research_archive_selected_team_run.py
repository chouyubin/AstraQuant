"""Controlled checks for exact, read-only original TeamRun lookup only."""
from dataclasses import replace
import sqlite3

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.research.archives import ResearchArchives, dispatch
from aq_next.research.team_records import TeamRecordStore
from aq_next.strategy_workspace import StrategyWorkspaceError
from test_research_team_records import _role_record, _run_record
from test_team_binding_records_v2 import _binding


@pytest.fixture
def owned(tmp_path):
    with ProfileLease.acquire(tmp_path / "selected-profile") as lease:
        yield lease, TeamRecordStore(lease.profile_root, profile_lease=lease)


def seed(team, *, status="FAILED", mismatch=None):
    binding = _binding("TEAMRUN2-selected")
    team.put_binding(binding)
    run = _run_record(run_id=binding["run_id"], task_id=binding["task_id"],
        snapshot_ref=binding["snapshot_id"], snapshot_hash=binding["snapshot_hash"],
        strategy_version=binding["strategy_version"], role_spec_version=binding["role_spec_version"],
        team_binding_hash=binding["binding_hash"], role_order=("market_analyst",),
        status=status, intent_actions=(), completed_at=None,
        error="TEAM_ROLE_CAPACITY_UNAVAILABLE" if status == "BLOCKED" else "TEAM_MODEL_FAILED")
    role = _role_record(run_id=run.run_id, task_id=run.task_id, record_id="selected-role",
        snapshot_hash=run.snapshot_hash, config_version="research-team-roles@2",
        team_binding_hash=binding["binding_hash"], status="FAILED", conclusion=None,
        error="MODEL_UNAVAILABLE", usage={"calls": 0, "cost": None})
    if mismatch == "snapshot":
        run = replace(run, snapshot_hash="e" * 64)
    if mismatch == "role_task":
        role = replace(role, task_id="another-task")
    team.put_role(role)
    team.put_run(run)
    return binding, run


def request(lease, run_id):
    return dispatch("research_archives", {"team_run_id": run_id}, profile=lease.profile_root, lease=lease)


@pytest.mark.parametrize("status", ["FAILED", "BLOCKED"])
def test_selected_run_reads_exact_original_records_without_catalogue_or_mutation(owned, monkeypatch, status):
    lease, team = owned
    binding, run = seed(team, status=status)
    team.put_run(_run_record(run_id="TEAMRUN-newer", created_at="2026-10-31T12:00:00+08:00"))
    before = team.path.read_bytes()
    names = set(lease.profile_root.iterdir())
    def forbidden(*_args, **_kwargs):
        raise AssertionError("selected lookup must not scan or write")
    monkeypatch.setattr(ResearchArchives, "sources", forbidden)
    monkeypatch.setattr(ResearchArchives, "_archives", forbidden)
    monkeypatch.setattr(TeamRecordStore, "list_runs", forbidden)
    monkeypatch.setattr(TeamRecordStore, "archive_records", forbidden)
    monkeypatch.setattr(TeamRecordStore, "_ensure", forbidden)
    reply = request(lease, run.run_id)
    assert reply["selected_team_run_status"] == "FOUND"
    selected = reply["selected_team_run"]
    assert selected["run_id"] == run.run_id and selected["task_id"] == run.task_id
    assert selected["status"] == status and selected["error"] == run.error
    assert selected["team_binding_hash"] == selected["binding_hash"] == binding["binding_hash"]
    assert selected["account_id"] == binding["account_id"]
    assert reply["verification_status"] == "UNVERIFIED" and reply["execution_authority"] is False
    assert reply["trace_scope"] == "SELECTED_TEAM_RUN" and "latest_team_run" not in reply
    assert reply["trace"][0]["evidence"]["usage"]["cost"] is None
    assert team.path.read_bytes() == before and set(lease.profile_root.iterdir()) == names
    assert not (lease.profile_root / "strategy-workspace.sqlite3").exists()


def test_selected_missing_never_falls_back_or_creates_empty_stores(owned):
    lease, team = owned
    names = set(lease.profile_root.iterdir())
    empty = request(lease, "TEAMRUN2-absent")
    assert empty["selected_team_run_status"] == "MISSING" and empty["trace"] == []
    assert set(lease.profile_root.iterdir()) == names and not team.path.exists()
    seed(team)
    missing = request(lease, "TEAMRUN2-absent")
    assert missing["selected_team_run_status"] == "MISSING" and missing["selected_team_run"] is None


@pytest.mark.parametrize("mismatch", ["snapshot", "role_task"])
def test_selected_inconsistent_original_identity_is_unavailable(owned, mismatch):
    lease, team = owned
    _binding_value, run = seed(team, mismatch=mismatch)
    reply = request(lease, run.run_id)
    assert reply["selected_team_run_status"] == "UNAVAILABLE"
    assert reply["selected_team_run"] is None and reply["trace"] == []
    assert reply["reason"] == "RESEARCH_ARCHIVE_SOURCE_INVALID"


def test_selected_corrupt_payload_is_not_reported_missing(owned):
    lease, team = owned
    _, run = seed(team)
    with sqlite3.connect(team.path) as db:
        for name, in db.execute("SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name='team_run_records'").fetchall():
            db.execute('DROP TRIGGER "' + name.replace('"', '""') + '"')
        db.execute("UPDATE team_run_records SET payload='{}' WHERE run_id=?", (run.run_id,))
    reply = request(lease, run.run_id)
    assert reply["selected_team_run_status"] == "UNAVAILABLE"
    assert reply["reason"] == "TEAM_RECORD_IMMUTABILITY_VIOLATION"


def test_selected_legacy_unknown_binding_stays_unverified(owned):
    lease, team = owned
    team.put_role(_role_record())
    team.put_run(_run_record())
    reply = request(lease, "TEAMRUN-x")
    assert reply["selected_team_run_status"] == "FOUND"
    assert reply["verification_status"] == "UNVERIFIED"
    assert reply["selected_team_run"]["account_id"] is None
    assert reply["selected_team_run"]["team_binding_hash"] is None
    assert reply["reason"] == "RESEARCH_ARCHIVE_TEAM_BINDING_UNVERIFIED"


def test_selected_request_rejects_invalid_selector_and_wrong_profile(owned, tmp_path):
    lease, _ = owned
    for bad in (None, "", "a\n", [], 1, "x" * 513):
        with pytest.raises(StrategyWorkspaceError, match="RESEARCH_ARCHIVE_REQUEST_INVALID"):
            request(lease, bad)
    with pytest.raises((StrategyWorkspaceError, ValueError, RuntimeError)):
        dispatch("research_archives", {"team_run_id": "TEAMRUN2-absent"}, profile=tmp_path / "other", lease=lease)
