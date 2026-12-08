"""Focused owner tests; these do not authorize or qualify profile restoration."""

from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path
import sqlite3

import pytest

from aq_next.persistence import profile_restore_attempt_history as history


def _bind_data_root(monkeypatch, root: Path) -> None:
    monkeypatch.setattr(history.runtime_paths, "user_data_dir", lambda: root)


def _closed_attempt(profile_id: str, outcome: str = "SUCCEEDED"):
    started = history.begin_attempt(
        target_profile_id=profile_id,
        source_manifest_sha256="a" * 64,
    )
    reason = {
        "SUCCEEDED": "RESTORE_COMPLETED",
        "FAILED": "RESTORE_STAGE_FAILED",
        "REJECTED": "RESTORE_NOT_ELIGIBLE",
        "TIMED_OUT": "RESTORE_TIMEOUT",
    }[outcome]
    terminal = history.append_outcome(
        target_profile_id=profile_id,
        attempt_id=started.attempt_id,
        outcome=outcome,
        reason_code=reason,
    )
    return started, terminal


def _rechain(snapshot: dict) -> None:
    previous = None
    for event in snapshot["events"]:
        event["prev_digest"] = previous
        event["digest"] = hashlib.sha256(
            json.dumps(
                {key: value for key, value in event.items() if key != "digest"},
                ensure_ascii=True,
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        previous = event["digest"]
    snapshot["through_seq"] = len(snapshot["events"])
    snapshot["through_digest"] = previous


def test_empty_snapshot_is_profile_bound_and_cold_verifiable(tmp_path, monkeypatch):
    _bind_data_root(monkeypatch, tmp_path / "application-data")

    snapshot = history.export_backup_snapshot(target_profile_id="empty-profile")

    assert set(snapshot) == {
        "schema_id", "owner_id", "profile_id", "through_seq", "through_digest", "events",
    }
    assert snapshot == {
        "schema_id": "AQN-PROFILE-RESTORE-ATTEMPT-SNAPSHOT/1",
        "owner_id": "ProfileRestoreAttemptHistory/1",
        "profile_id": "empty-profile",
        "through_seq": 0,
        "through_digest": None,
        "events": [],
    }
    cold = history.verify_backup_snapshot(snapshot, expected_profile_id="empty-profile")
    assert cold["status"] == "PASS"
    assert cold["restore_eligible"] is False
    assert (tmp_path / "application-data").exists() is False


def test_owner_is_per_profile_and_sidecar_contains_no_app_data_path(tmp_path, monkeypatch):
    app_data = tmp_path / "private-app-data"
    _bind_data_root(monkeypatch, app_data)
    _closed_attempt("profile-one")
    _closed_attempt("profile-two", "FAILED")

    first = history.export_backup_snapshot(target_profile_id="profile-one")
    second = history.export_backup_snapshot(target_profile_id="profile-two")
    serialized = json.dumps(first, sort_keys=True)
    expected_name = hashlib.sha256(b"profile-one").hexdigest() + ".sqlite3"
    files = list((app_data / "restore_attempt_history").glob("*.sqlite3"))

    assert first["through_seq"] == second["through_seq"] == 2
    assert first["profile_id"] == "profile-one"
    assert second["profile_id"] == "profile-two"
    assert len(files) == 2
    assert any(path.name == expected_name for path in files)
    assert "private-app-data" not in serialized
    assert "profile-one" not in expected_name
    assert all(set(event) == history._EVENT_FIELDS for event in first["events"])
    assert all("owner_id" not in event for event in first["events"])


def test_all_terminal_outcomes_are_recorded_with_fixed_reasons(tmp_path, monkeypatch):
    _bind_data_root(monkeypatch, tmp_path / "data")

    for index, outcome in enumerate(history.TERMINAL_OUTCOMES):
        profile_id = f"profile-{index}"
        started, terminal = _closed_attempt(profile_id, outcome)
        snapshot = history.export_backup_snapshot(target_profile_id=profile_id)
        cold = history.verify_backup_snapshot(snapshot, expected_profile_id=profile_id)

        assert started.outcome == "STARTED"
        assert terminal.outcome == outcome
        assert len(snapshot["events"]) == 2
        assert cold["status"] == "PASS"
        assert cold["attempt_count"] == cold["terminal_count"] == 1
        assert cold["outcome_counts"][outcome] == 1
        assert cold["restore_eligible"] is False


def test_started_attempt_makes_export_incomplete_until_terminal_is_appended(tmp_path, monkeypatch):
    _bind_data_root(monkeypatch, tmp_path / "data")
    started = history.begin_attempt(target_profile_id="open-attempt")
    snapshot = {
        "schema_id": history.SNAPSHOT_SCHEMA_ID,
        "owner_id": history.OWNER_ID,
        "profile_id": "open-attempt",
        "through_seq": started.seq,
        "through_digest": started.digest,
        "events": history.query_attempts(target_profile_id="open-attempt")["events"],
    }

    assert history.verify_backup_snapshot(snapshot, expected_profile_id="open-attempt")["status"] == "INCOMPLETE"
    with pytest.raises(history.ProfileRestoreAttemptHistoryError) as raised:
        history.export_backup_snapshot(target_profile_id="open-attempt")
    assert raised.value.code == "PROFILE_RESTORE_ATTEMPT_HISTORY_INCOMPLETE"

    history.append_outcome(
        target_profile_id="open-attempt",
        attempt_id=started.attempt_id,
        outcome="TIMED_OUT",
        reason_code="RESTORE_TIMEOUT",
    )
    assert history.export_backup_snapshot(target_profile_id="open-attempt")["through_seq"] == 2


def test_append_outcome_rejects_unknown_or_duplicate_terminal_without_mutation(tmp_path, monkeypatch):
    _bind_data_root(monkeypatch, tmp_path / "data")
    started = history.begin_attempt(target_profile_id="one-terminal")
    with pytest.raises(history.ProfileRestoreAttemptHistoryError) as unknown:
        history.append_outcome(
            target_profile_id="one-terminal", attempt_id=started.attempt_id,
            outcome="SUCCEEDED", reason_code="raw exception text",
        )
    assert unknown.value.code == "PROFILE_RESTORE_ATTEMPT_OUTCOME_INVALID"

    history.append_outcome(
        target_profile_id="one-terminal", attempt_id=started.attempt_id,
        outcome="SUCCEEDED", reason_code="RESTORE_COMPLETED",
    )
    with pytest.raises(history.ProfileRestoreAttemptHistoryError) as duplicate:
        history.append_outcome(
            target_profile_id="one-terminal", attempt_id=started.attempt_id,
            outcome="FAILED", reason_code="RESTORE_STAGE_FAILED",
        )
    assert duplicate.value.code == "PROFILE_RESTORE_ATTEMPT_ALREADY_TERMINAL"
    assert history.export_backup_snapshot(target_profile_id="one-terminal")["through_seq"] == 2


@pytest.mark.parametrize("outcome,reason_code", [
    ("REJECTED", "RESTORE_AUTHORITY_REJECTED"),
    ("FAILED", "RESTORE_AUTHORITY_POST_PUBLISH_FAILED"),
])
def test_authority_terminal_reasons_append_without_rewriting_prior_history(
    tmp_path, monkeypatch, outcome, reason_code,
):
    _bind_data_root(monkeypatch, tmp_path / "data")
    profile_id = f"authority-terminal-{outcome.lower()}"
    _closed_attempt(profile_id, "FAILED")
    before = history.export_backup_snapshot(target_profile_id=profile_id)

    started = history.begin_attempt(
        target_profile_id=profile_id,
        source_manifest_sha256="b" * 64,
    )
    terminal = history.append_outcome(
        target_profile_id=profile_id,
        attempt_id=started.attempt_id,
        outcome=outcome,
        reason_code=reason_code,
    )

    after = history.export_backup_snapshot(target_profile_id=profile_id)
    verified = history.verify_backup_snapshot(after, expected_profile_id=profile_id)
    assert terminal.outcome == outcome
    assert after["events"][:len(before["events"])] == before["events"]
    assert after["events"][-1]["reason_code"] == reason_code
    assert verified["status"] == "PASS"
    assert verified["attempt_count"] == verified["terminal_count"] == 2


def test_query_pages_are_bounded_read_only_and_stable_at_the_original_cut(tmp_path, monkeypatch):
    _bind_data_root(monkeypatch, tmp_path / "data")
    _closed_attempt("cursor-profile")
    _closed_attempt("cursor-profile", "REJECTED")

    first = history.query_attempts(target_profile_id="cursor-profile", limit=2)
    assert [event["seq"] for event in first["events"]] == [1, 2]
    assert first["through_seq"] == 4
    assert first["next_cursor"] is not None
    _closed_attempt("cursor-profile", "TIMED_OUT")

    second = history.query_attempts(
        target_profile_id="cursor-profile", cursor=first["next_cursor"], limit=2
    )
    assert second["through_seq"] == 4
    assert [event["seq"] for event in second["events"]] == [3, 4]
    assert second["next_cursor"] is None
    assert history.query_attempts(target_profile_id="cursor-profile")["through_seq"] == 6


def test_cursor_is_bound_to_the_logical_profile(tmp_path, monkeypatch):
    _bind_data_root(monkeypatch, tmp_path / "data")
    _closed_attempt("cursor-owner")
    first = history.query_attempts(target_profile_id="cursor-owner", limit=1)

    with pytest.raises(history.ProfileRestoreAttemptHistoryError) as raised:
        history.query_attempts(
            target_profile_id="different-owner", cursor=first["next_cursor"]
        )
    assert raised.value.code == "PROFILE_RESTORE_ATTEMPT_CURSOR_INVALID"


def test_cold_verifier_rejects_schema_owner_profile_hash_and_head_tampering(tmp_path, monkeypatch):
    _bind_data_root(monkeypatch, tmp_path / "data")
    _closed_attempt("cold-profile")
    original = history.export_backup_snapshot(target_profile_id="cold-profile")

    unknown_field = copy.deepcopy(original)
    unknown_field["unexpected"] = "ignored proof"
    assert history.verify_backup_snapshot(
        unknown_field, expected_profile_id="cold-profile"
    )["status"] == "UNVERIFIED"

    wrong_owner = copy.deepcopy(original)
    wrong_owner["owner_id"] = "OtherOwner/1"
    assert history.verify_backup_snapshot(
        wrong_owner, expected_profile_id="cold-profile"
    )["detail_code"] == "SNAPSHOT_OWNER_MISMATCH"

    wrong_profile = copy.deepcopy(original)
    wrong_profile["profile_id"] = "other-profile"
    assert history.verify_backup_snapshot(
        wrong_profile, expected_profile_id="cold-profile"
    )["detail_code"] == "SNAPSHOT_PROFILE_MISMATCH"

    wrong_head = copy.deepcopy(original)
    wrong_head["through_digest"] = "0" * 64
    assert history.verify_backup_snapshot(
        wrong_head, expected_profile_id="cold-profile"
    )["detail_code"] == "SNAPSHOT_HEAD_MISMATCH"

    bad_chain = copy.deepcopy(original)
    bad_chain["events"][1]["prev_digest"] = "0" * 64
    assert history.verify_backup_snapshot(
        bad_chain, expected_profile_id="cold-profile"
    )["status"] == "UNVERIFIED"


def test_cold_verifier_reports_missing_record_and_unknown_reason_without_truncation(tmp_path, monkeypatch):
    _bind_data_root(monkeypatch, tmp_path / "data")
    _closed_attempt("missing-record")
    original = history.export_backup_snapshot(target_profile_id="missing-record")

    missing = copy.deepcopy(original)
    missing["events"].pop(0)
    assert history.verify_backup_snapshot(
        missing, expected_profile_id="missing-record"
    )["status"] == "INCOMPLETE"

    unknown_reason = copy.deepcopy(original)
    unknown_reason["events"][1]["reason_code"] = "UNBOUNDED RAW FAILURE"
    _rechain(unknown_reason)
    result = history.verify_backup_snapshot(
        unknown_reason, expected_profile_id="missing-record"
    )
    assert result["status"] == "UNVERIFIED"
    assert result["detail_code"] == "EVENT_OUTCOME_INVALID"


def test_database_triggers_reject_event_update_and_delete(tmp_path, monkeypatch):
    app_data = tmp_path / "data"
    _bind_data_root(monkeypatch, app_data)
    _closed_attempt("immutable-profile")
    database = history._journal_path("immutable-profile", create=False)
    assert database is not None

    with sqlite3.connect(database) as connection:
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute("UPDATE events SET outcome='FAILED' WHERE seq=1")
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute("DELETE FROM events WHERE seq=1")


def test_invalid_profile_and_source_values_never_become_path_or_journal_text(tmp_path, monkeypatch):
    _bind_data_root(monkeypatch, tmp_path / "data")
    with pytest.raises(history.ProfileRestoreAttemptHistoryError) as bad_profile:
        history.begin_attempt(target_profile_id="..\\private\\secret")
    assert bad_profile.value.code == "PROFILE_RESTORE_ATTEMPT_PROFILE_ID_INVALID"
    with pytest.raises(history.ProfileRestoreAttemptHistoryError) as bad_digest:
        history.begin_attempt(target_profile_id="safe-profile", source_manifest_sha256="/private/path")
    assert bad_digest.value.code == "PROFILE_RESTORE_ATTEMPT_SOURCE_DIGEST_INVALID"

    assert not (tmp_path / "data").exists()
