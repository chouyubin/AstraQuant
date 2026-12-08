"""Original notification-center fault episodes, without product/Paper accounts."""
from __future__ import annotations

from datetime import datetime, timezone
import json

import pytest

from aq_next.notifications import AccountNotificationCenter, NotificationCenterError
from aq_next.persistence.profile_lease import ProfileLease


NOW = datetime(2026, 10, 24, 1, 0, tzinfo=timezone.utc)
CONFIG_A = "a" * 64
CONFIG_B = "b" * 64


def event(*, kind="SOURCE_REFRESH", account="account-a", config=CONFIG_A,
          checkpoint="c" * 64, state="BLOCKED", reasons=None):
    return {
        "kind": kind, "account_id": account, "configuration_digest": config,
        "state": state,
        "reason_codes": (["SOURCE_TIMEOUT"] if state == "BLOCKED" else [])
        if reasons is None else reasons,
        "checkpoint_digest": checkpoint,
    }


def ingest(center, *events, windows=True):
    before = len(items(center))
    center.ingest_research_followup_notifications(list(events), now=NOW, windows_enabled=windows)
    return len(items(center)) - before


def items(center):
    return center.list_notifications(limit=100)["items"]


def types(center):
    return [item["source_events"][0]["type"] for item in items(center)]


@pytest.fixture
def center(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    with ProfileLease.acquire(profile) as lease:
        result = AccountNotificationCenter(profile, lease, "account-a")
        yield result
        # The notification state and its lease are the only stores used here.
        assert not list(tmp_path.rglob("*.sqlite3"))
        assert not (profile / "paper-profile.json").exists()


def test_checkpoint_churn_and_true_cold_reopen_do_not_repeat_fault(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    with ProfileLease.acquire(profile) as lease:
        center = AccountNotificationCenter(profile, lease, "account-a")
        assert ingest(center, event()) == 1
        original = items(center)[0]
        assert ingest(center, event(checkpoint="d" * 64)) == 0
        assert items(center) == [original]
    with ProfileLease.acquire(profile) as lease:
        reopened = AccountNotificationCenter(profile, lease, "account-a")
        assert ingest(reopened, event(checkpoint="e" * 64)) == 0
        assert items(reopened) == [original]
        assert original["kind"] == "IMPORTANT"
        assert original["importance"] == "HIGH"
        assert original["source_events"][0]["type"] == "RESEARCH_SOURCE_BLOCKED"
    assert not list(tmp_path.rglob("*.sqlite3"))


def test_recovery_resolves_only_matching_kind_and_configuration(center):
    assert ingest(center, event(), event(kind="ANALYSIS_ONLY")) == 2
    assert ingest(center, event(config=CONFIG_B)) == 1
    assert ingest(center, event(state="RECOVERED")) == 1
    assert types(center).count("RESEARCH_SOURCE_RECOVERED") == 1
    assert ingest(center, event(kind="ANALYSIS_ONLY", checkpoint="d" * 64),
                  event(config=CONFIG_B, checkpoint="e" * 64)) == 0
    assert ingest(center, event(state="RECOVERED", checkpoint="f" * 64)) == 0
    # An unknown scope is not evidence that any known fault recovered.
    assert ingest(center, event(config="1" * 64, state="RECOVERED")) == 0
    assert ingest(center, event(kind="ANALYSIS_ONLY", state="RECOVERED")) == 1
    assert types(center).count("RESEARCH_ANALYSIS_RECOVERED") == 1
    assert ingest(center, event(config=CONFIG_B, checkpoint="2" * 64)) == 0


def test_recurrence_after_explicit_recovery_creates_new_episode(center):
    assert ingest(center, event()) == 1
    first_fault = items(center)[0]
    assert ingest(center, event(state="RECOVERED")) == 1
    recovery = items(center)[0]
    assert recovery["kind"] == "IMPORTANT"
    assert recovery["source_events"][0]["type"] == "RESEARCH_SOURCE_RECOVERED"
    # Reusing the same original checkpoint cannot suppress a new fault episode.
    assert ingest(center, event()) == 1
    recurrence = items(center)[0]
    assert recurrence["notification_id"] != first_fault["notification_id"]
    assert recurrence["source_events"][0]["generation"] != first_fault["source_events"][0]["generation"]
    assert ingest(center, event(checkpoint="d" * 64)) == 0


def test_alternating_reasons_are_not_an_implicit_recovery(center):
    assert ingest(center, event(reasons=["SOURCE_TIMEOUT"])) == 1
    assert ingest(center, event(reasons=["SOURCE_UNAVAILABLE"], checkpoint="d" * 64)) == 1
    assert ingest(center, event(reasons=["SOURCE_TIMEOUT"], checkpoint="e" * 64)) == 0
    assert ingest(center, event(reasons=["SOURCE_UNAVAILABLE", "SOURCE_TIMEOUT", "SOURCE_TIMEOUT"])) == 0
    assert "RESEARCH_SOURCE_RECOVERED" not in types(center)
    assert ingest(center, event(state="RECOVERED")) == 2
    assert types(center).count("RESEARCH_SOURCE_RECOVERED") == 2
    assert ingest(center, event()) == 1


def test_accounts_and_configurations_keep_separate_fault_state(center):
    other = AccountNotificationCenter(center._root, center._lease, "account-b")
    assert ingest(center, event(), event(config=CONFIG_B)) == 2
    assert ingest(other, event(account="account-b")) == 1
    assert center.path != other.path
    assert ingest(center, event(state="RECOVERED")) == 1
    assert ingest(center, event(config=CONFIG_B, checkpoint="d" * 64)) == 0
    assert ingest(other, event(account="account-b", checkpoint="d" * 64)) == 0
    assert "RESEARCH_SOURCE_RECOVERED" not in types(other)
    other_before = other.path.read_bytes()
    with pytest.raises(NotificationCenterError):
        ingest(other, event(account="account-a"))
    assert other.path.read_bytes() == other_before


@pytest.mark.parametrize("change", [
    {"account_id": "wrong-account"},
    {"kind": "TRADE"},
    {"state": "WAITING"},
    {"state": "PAUSED"},
    {"configuration_digest": "not-a-digest"},
    {"checkpoint_digest": "F" * 64},
    {"reason_codes": []},
    {"state": "RECOVERED", "reason_codes": ["SOURCE_TIMEOUT"]},
    {"reason_codes": ["arbitrary private text"]},
    {"unexpected": "field"},
])
def test_invalid_event_rejects_entire_batch_without_state_write(center, change):
    assert ingest(center, event()) == 1
    before = center.path.read_bytes()
    invalid = {**event(kind="ANALYSIS_ONLY"), **change}
    with pytest.raises(NotificationCenterError):
        center.ingest_research_followup_notifications(
            [event(config=CONFIG_B), invalid], now=NOW, windows_enabled=True)
    assert center.path.read_bytes() == before
    assert len(items(center)) == 1


@pytest.mark.parametrize("version", [1, 2])
def test_old_schema_preserves_existing_inbox_and_accepts_fault_episode(center, version):
    center.ingest_source_notifications([{
        "generation": "existing-strategy-generation", "event_id": 7,
        "type": "STRATEGY_CANDIDATE_PENDING",
    }], now=NOW, windows_enabled=False)
    original_item = items(center)[0]
    state = json.loads(center.path.read_bytes())
    common = {
        "schema", "profile_digest", "account_digest", "cursor", "cursor_initialized",
        "next_sequence", "items", "pending_fills", "orders", "updated_at",
    }
    if version == 2:
        common |= {"source_cursors", "history_gap_count", "archive_item_count",
                   "archive_first_sequence", "archive_last_sequence", "archive_dispatch_page"}
    legacy = {key: value for key, value in state.items() if key in common}
    legacy["schema"] = f"AQN-ACCOUNT-NOTIFICATION-CENTER/{version}"
    center.path.write_text(json.dumps(legacy), encoding="utf-8")
    reopened = AccountNotificationCenter(center._root, center._lease, "account-a")
    assert items(reopened) == [original_item]
    assert ingest(reopened, event(kind="ANALYSIS_ONLY")) == 1
    assert original_item in items(reopened)
    assert types(reopened)[0] == "RESEARCH_ANALYSIS_BLOCKED"
    assert ingest(AccountNotificationCenter(center._root, center._lease, "account-a"),
                  event(kind="ANALYSIS_ONLY", checkpoint="d" * 64)) == 0


def test_existing_windows_dispatch_claim_complete_and_cold_dedup(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    with ProfileLease.acquire(profile) as lease:
        center = AccountNotificationCenter(profile, lease, "account-a")
        assert ingest(center, event()) == 1
        dispatch = center.claim_windows_dispatches()
        assert len(dispatch) == 1
        blocked_id = dispatch[0]["notification_id"]
        assert dispatch[0]["source_events"][0]["type"] == "RESEARCH_SOURCE_BLOCKED"
        center.complete_windows_dispatch(blocked_id, "SENT")
        assert center.claim_windows_dispatches() == []
    with ProfileLease.acquire(profile) as lease:
        reopened = AccountNotificationCenter(profile, lease, "account-a")
        assert ingest(reopened, event(checkpoint="d" * 64)) == 0
        assert reopened.claim_windows_dispatches() == []
        assert items(reopened)[0]["windows_delivery"] == "SENT"
        assert ingest(reopened, event(state="RECOVERED")) == 1
        assert ingest(reopened, event()) == 1
        dispatch = reopened.claim_windows_dispatches()
        assert len(dispatch) == 2
        assert blocked_id not in {row["notification_id"] for row in dispatch}
        assert {row["source_events"][0]["type"] for row in dispatch} == {
            "RESEARCH_SOURCE_RECOVERED", "RESEARCH_SOURCE_BLOCKED"}
        for row in dispatch:
            reopened.complete_windows_dispatch(row["notification_id"], "SENT")
        assert ingest(reopened, event(kind="ANALYSIS_ONLY"), windows=False) == 1
        assert items(reopened)[0]["windows_delivery"] == "SUPPRESSED"
        assert reopened.claim_windows_dispatches() == []
    assert not list(tmp_path.rglob("*.sqlite3"))


def test_mixed_observation_recovers_acquisition_failure_and_retains_rights_fault(center):
    assert ingest(center, event(reasons=["SOURCE_TIMEOUT"])) == 1
    mixed = {
        **event(reasons=["SOURCE_RIGHTS_UNKNOWN"], checkpoint="d" * 64),
        "resolved_reason_codes": ["SOURCE_TIMEOUT"],
    }
    # One new rights alert and one recovery for the previous acquisition fault.
    assert ingest(center, mixed) == 2
    assert types(center).count("RESEARCH_SOURCE_BLOCKED") == 2
    assert types(center).count("RESEARCH_SOURCE_RECOVERED") == 1
    assert ingest(center, {**mixed, "checkpoint_digest": "e" * 64}) == 0
    assert ingest(center, event(reasons=["SOURCE_RIGHTS_UNKNOWN"], checkpoint="f" * 64)) == 0
    # Only the rights failure remains active; an explicit complete recovery
    # must not resolve the already recovered acquisition failure again.
    assert ingest(center, event(state="RECOVERED")) == 1
    assert types(center).count("RESEARCH_SOURCE_RECOVERED") == 2


def test_reason_episodes_recur_independently_while_sibling_fault_stays_active(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    with ProfileLease.acquire(profile) as lease:
        center = AccountNotificationCenter(profile, lease, "account-a")
        assert ingest(center, event(reasons=["SOURCE_TIMEOUT", "SOURCE_RIGHTS_UNKNOWN"])) == 2
        original_blocked_ids = {item["notification_id"] for item in items(center)}
        assert ingest(center, {
            **event(reasons=["SOURCE_RIGHTS_UNKNOWN"], checkpoint="d" * 64),
            "resolved_reason_codes": ["SOURCE_TIMEOUT"],
        }) == 1
    with ProfileLease.acquire(profile) as lease:
        reopened = AccountNotificationCenter(profile, lease, "account-a")
        # The first fault recurs while the second has never recovered.
        assert ingest(reopened, event(reasons=["SOURCE_TIMEOUT"])) == 1
        first_recurrence_id = items(reopened)[0]["notification_id"]
        assert first_recurrence_id not in original_blocked_ids
        assert ingest(reopened, event(reasons=["SOURCE_TIMEOUT", "SOURCE_RIGHTS_UNKNOWN"],
                                      checkpoint="e" * 64)) == 0
        # Now resolve only the second, then let it recur with the first active.
        assert ingest(reopened, {
            **event(reasons=["SOURCE_TIMEOUT"], checkpoint="f" * 64),
            "resolved_reason_codes": ["SOURCE_RIGHTS_UNKNOWN"],
        }) == 1
        assert ingest(reopened, event(reasons=["SOURCE_RIGHTS_UNKNOWN"])) == 1
        second_recurrence_id = items(reopened)[0]["notification_id"]
        assert second_recurrence_id not in original_blocked_ids | {first_recurrence_id}
        assert ingest(reopened, event(reasons=["SOURCE_TIMEOUT", "SOURCE_RIGHTS_UNKNOWN"])) == 0
        assert ingest(reopened, event(state="RECOVERED")) == 2
    assert not list(tmp_path.rglob("*.sqlite3"))


@pytest.mark.parametrize("resolved", [
    "SOURCE_TIMEOUT", [1], ["arbitrary private text"], ["SOURCE_TIMEOUT"],
])
def test_invalid_partial_recovery_rejects_entire_batch_without_write(center, resolved):
    assert ingest(center, event()) == 1
    before = center.path.read_bytes()
    invalid = {**event(), "resolved_reason_codes": resolved}
    with pytest.raises(NotificationCenterError):
        center.ingest_research_followup_notifications(
            [event(config=CONFIG_B), invalid], now=NOW, windows_enabled=True)
    assert center.path.read_bytes() == before
    assert len(items(center)) == 1
