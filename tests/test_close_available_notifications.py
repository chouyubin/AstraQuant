"""New close-batch notifications in the original center, without Paper accounts."""
from datetime import datetime, timezone
import json

import pytest

from aq_next import notifications
from aq_next.notifications import AccountNotificationCenter, NotificationCenterError
from aq_next.persistence.profile_lease import ProfileLease


NOW = datetime(2026, 10, 26, 1, tzinfo=timezone.utc)


def event(**changes):
    return {"account_id": "account-a", "session_id": "original-session", "sequence": 7,
            "command_key": "confirmed-batch", "status": "PARTIAL", "completion_state": "AWAITING_FILLS",
            "attention_digest": "a" * 64, **changes}


def ingest(center, *events, cursor=None, windows=True):
    return center.ingest_close_available_notifications(list(events), now=NOW,
                                                       windows_enabled=windows, source_cursor=cursor)["ingested"]


@pytest.fixture
def center(tmp_path):
    root = tmp_path / "profile"
    root.mkdir()
    with ProfileLease.acquire(root) as lease:
        yield AccountNotificationCenter(root, lease, "account-a")
        assert not list(root.rglob("*.sqlite3"))
        assert not (root / "paper-profile.json").exists()


def test_attention_state_dedup_survives_archive_and_true_lease_reopen(tmp_path, monkeypatch):
    root = tmp_path / "profile"
    root.mkdir()
    monkeypatch.setattr(notifications, "_MAX_ITEMS", 2)
    with ProfileLease.acquire(root) as lease:
        center = AccountNotificationCenter(root, lease, "account-a")
        assert ingest(center, event(), cursor="cut-cursor-1") == 1
        first = center.list_notifications(limit=10)["items"][0]
        assert ingest(center, event(), cursor="cut-cursor-2") == 0
        assert ingest(center, event(status="RECOVERY_REQUIRED", completion_state="RECOVERY_REQUIRED",
                                    attention_digest="b" * 64), cursor="cut-cursor-3") == 1
        assert ingest(center, event(sequence=8, command_key=None, status="UNKNOWN", completion_state=None,
                                    attention_digest="c" * 64), cursor="cut-cursor-4") == 1
        assert center._read_locked()["archive_item_count"] == 1
        assert center._read_archive_id_locked(first["notification_id"]) is not None
    with ProfileLease.acquire(root) as lease:
        cold = AccountNotificationCenter(root, lease, "account-a")
        assert cold.source_cursor("close_available") == "cut-cursor-4"
        assert ingest(cold, event(), cursor="cut-cursor-4") == 0
        assert len(cold.list_notifications(limit=10)["items"]) == 3
        assert ingest(cold, event(attention_digest="d" * 64), cursor=None) == 1
        assert cold.source_cursor("close_available") is None


def test_processing_silent_unknown_not_success_and_windows_original_dispatch(center):
    assert ingest(center, event(status="SUBMITTED"), cursor="old-cut") == 0
    assert ingest(center, event(status="NO_AVAILABLE", completion_state="NO_ORDERS_SUBMITTED"), cursor=None) == 0
    assert center.list_notifications(limit=20)["items"] == []
    assert ingest(center, event()) == 1
    assert ingest(center, event()) == 0
    claimed = center.claim_windows_dispatches()
    assert len(claimed) == 1
    assert claimed[0]["source_events"][0]["type"] == "CLOSE_AVAILABLE_PARTIAL"
    assert "已接受不等于成交" in claimed[0]["message"]
    assert claimed[0]["close_available_locator"]["command_key"] == "confirmed-batch"
    center.complete_windows_dispatch(claimed[0]["notification_id"], "SENT")
    assert ingest(center, event()) == 0 and center.claim_windows_dispatches() == []
    assert ingest(center, event(sequence=8, command_key=None, status="UNKNOWN", completion_state=None), windows=False) == 1
    unknown = center.list_notifications(limit=20)["items"][0]
    assert unknown["source_completeness"] == "INCOMPLETE"
    assert unknown["windows_delivery"] == "SUPPRESSED"
    assert unknown["close_available_locator"]["command_key"] is None
    assert "未知数量或费用不按零处理" in unknown["message"]
    before = center.path.read_bytes()
    assert ingest(center, cursor=None) == 0
    assert center.path.read_bytes() == before


def test_account_and_session_scopes_do_not_share_batch_dedup(center):
    other = AccountNotificationCenter(center._root, center._lease, "account-b")
    assert ingest(center, event()) == 1
    assert ingest(other, event(account_id="account-b")) == 1
    assert ingest(center, event(session_id="another-original-session")) == 1
    assert len(other.list_notifications(limit=20)["items"]) == 1
    with pytest.raises(NotificationCenterError):
        ingest(other, event(), cursor="must-not-advance")
    assert other.source_cursor("close_available") is None


@pytest.mark.parametrize("change", [
    {"account_id": "wrong"}, {"sequence": True}, {"command_key": ""},
    {"command_key": None}, {"status": "FILLED"}, {"completion_state": []},
    {"attention_digest": "not-sha"}, {"session_id": ""},
])
def test_invalid_batch_rejects_whole_poll_and_cursor(center, change):
    assert ingest(center, event(), cursor="retained-cut") == 1
    before = center.path.read_bytes()
    with pytest.raises(NotificationCenterError):
        ingest(center, event(sequence=9, command_key="new-batch"), event(**change), cursor="bad-advance")
    assert center.path.read_bytes() == before


@pytest.mark.parametrize("old_schema", [1, 2, 3])
def test_previous_center_schema_preserves_history_and_other_source_cursor(center, old_schema):
    # Existing source ingestion populates the real history before migration.
    center.ingest_source_notifications([{"generation": "previous-source", "event_id": 1,
                                         "type": "TEAM_RECOVERY_ATTEMPT_FAILED"}],
                                       now=NOW, windows_enabled=False)
    original = center.list_notifications(limit=20)["items"][0]
    raw = json.loads(center.path.read_bytes())
    raw["schema"] = f"AQN-ACCOUNT-NOTIFICATION-CENTER/{old_schema}"
    raw["source_cursors"] = {"strategy_optimization": "retained-strategy-cut"}
    if old_schema < 3:
        raw.pop("research_followups")
    if old_schema == 1:
        for name in ("source_cursors", "history_gap_count", "archive_item_count", "archive_first_sequence",
                     "archive_last_sequence", "archive_dispatch_page"):
            raw.pop(name)
    center.path.write_text(json.dumps(raw), encoding="utf-8")
    assert center.source_cursor("close_available") is None
    assert ingest(center, event(), cursor="x" * 4096) == 1
    new_raw = json.loads(center.path.read_bytes())
    assert new_raw["schema"] == "AQN-ACCOUNT-NOTIFICATION-CENTER/4"
    assert center.list_notifications(limit=20)["items"][1] == original
    assert center.source_cursor("strategy_optimization") == (None if old_schema == 1 else "retained-strategy-cut")
    with pytest.raises(NotificationCenterError):
        ingest(center, event(), cursor="x" * 4097)


def test_corrupt_cross_account_locator_is_rejected_on_read(center):
    assert ingest(center, event()) == 1
    raw = json.loads(center.path.read_bytes())
    raw["items"][0]["close_available_locator"]["account_id"] = "wrong-account"
    center.path.write_text(json.dumps(raw), encoding="utf-8")
    with pytest.raises(NotificationCenterError, match="NOTIFICATION_CENTER_STATE_INVALID"):
        center.list_notifications(limit=20)


def test_legacy_key_preserved_without_truncating_notice_meaning(center):
    legacy_key = "old\nkey\x00" + "x" * 5000
    assert ingest(center, event(command_key=legacy_key)) == 1
    notice = center.list_notifications(limit=20)["items"][0]
    assert notice["close_available_locator"]["command_key"] == legacy_key
    assert "\\n" in notice["message"] and "\\u0000" in notice["message"]
    assert "已接受不等于成交" in notice["message"]
    assert "\n" not in notice["message"] and "\x00" not in notice["message"]
    cold = AccountNotificationCenter(center._root, center._lease, "account-a")
    assert ingest(cold, event(command_key=legacy_key)) == 0


def test_final_normal_fill_is_silent_when_owner_attention_is_unchanged(center):
    assert ingest(center, event()) == 1
    assert ingest(center, event(completion_state="ORDERS_TERMINAL")) == 0
    assert len(center.list_notifications(limit=20)["items"]) == 1
    assert ingest(center, event(completion_state="ORDERS_TERMINAL", attention_digest="f" * 64)) == 1


def test_original_digest_bound_cold_owner_reads_new_hot_and_archived_locators(center, monkeypatch):
    from aq_next.persistence.profile_auxiliary_backup import (
        _owner_notification_center, _validate_notification_archive,
    )

    monkeypatch.setattr(notifications, "_MAX_ITEMS", 1)
    assert ingest(center, event()) == 1
    assert ingest(center, event(sequence=8, command_key="another-batch")) == 1
    owner = _owner_notification_center(center._root, center._lease, center._profile_digest,
                                       center._account_digest, storage_root=center._storage_root)
    assert owner._account_id == ""
    state = owner._read_locked()
    assert state["items"][0]["close_available_locator"]["account_id"] == "account-a"
    assert state["archive_item_count"] == 1
    assert _validate_notification_archive(owner, state)
