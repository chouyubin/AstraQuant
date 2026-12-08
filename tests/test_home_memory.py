from contextlib import closing
import sqlite3

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.strategy_workspace import StrategyWorkspaceStore, verify_profile_backup_connection


def test_local_memory_is_scoped_durable_and_never_moves_summary_back(tmp_path):
    root = tmp_path / "memory-profile"
    root.mkdir()
    account, other = "paper-a", "paper-b"
    parser_reply = {"reply": "No model call", "action_proposal": None, "blockers": []}
    with ProfileLease.acquire(root) as lease:
        store = StrategyWorkspaceStore(root, profile_lease=lease)
        a = store.create_home_thread(account_id=account, title="A")["thread_id"]
        b = store.create_home_thread(account_id=account, title="B")["thread_id"]
        foreign = store.create_home_thread(account_id=other, title="Other owner")["thread_id"]
        for key, target, owner in (("a1", a, account), ("b1", b, account), ("a2", a, account),
                                   ("other-first", foreign, other), ("a3", a, account)):
            store.record_home_turn(command_key=key, message=key, response=parser_reply,
                                   account_id=owner, thread_id=target)
        before = store.open_home_thread(account_id=account, thread_id=a)["items"]
        other_thread_message = store.open_home_thread(account_id=account, thread_id=b)["items"][0]
        foreign_message = store.open_home_thread(account_id=other, thread_id=foreign)["items"][0]
        empty = store.read_home_thread_memory(account_id=account, thread_id=a)
        assert empty == {"summary": None, "items": before, "has_more": False}
        assert store.read_home_thread_memory(account_id=account, thread_id=a, limit=1)["has_more"] is True

        def save(message_id, body, version=0, *, owner=account):
            return store.save_home_thread_summary(
                account_id=owner, thread_id=a, through_message_id=message_id,
                summary=body, expected_revision=version,
            )

        with pytest.raises(ValueError, match="HOME_THREAD_SUMMARY_RANGE_INVALID"):
            save(other_thread_message["message_id"], "wrong conversation")
        with pytest.raises(ValueError, match="HOME_THREAD_SUMMARY_RANGE_INVALID"):
            save(foreign_message["message_id"], "wrong owner")
        with pytest.raises(ValueError, match="HOME_THREAD_NOT_FOUND"):
            save(before[1]["message_id"], "foreign write", owner=other)
        with pytest.raises(ValueError, match="HOME_THREAD_SUMMARY_INVALID"):
            save(before[1]["message_id"], "api_key=TEST_ONLY_SENTINEL")
        with closing(sqlite3.connect(store.path)) as db:
            assert verify_profile_backup_connection(db)["facts"]["workspace_schema_result"] == "PASS"
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='home_thread_summaries'").fetchone()

        first = save(before[1]["message_id"], "first summary")
        assert first["revision"] == 1
        assert first["from_message_id"] == before[0]["message_id"]
        assert save(before[1]["message_id"], "first summary") == first
        current = save(before[3]["message_id"], "expanded summary", 1)
        assert current["revision"] == 2
        with pytest.raises(ValueError, match="HOME_THREAD_SUMMARY_REVISION_CONFLICT"):
            save(before[5]["message_id"], "stale writer tried the latest range", 1)
        with pytest.raises(ValueError, match="HOME_THREAD_SUMMARY_RANGE_STALE"):
            save(before[1]["message_id"], "stale range", 2)
        with pytest.raises(ValueError, match="HOME_THREAD_NOT_FOUND"):
            store.read_home_thread_memory(account_id=other, thread_id=a)
        assert store.read_home_thread_memory(account_id=account, thread_id=b)["summary"] is None
        assert store.open_home_thread(account_id=account, thread_id=a)["items"] == before

        assert store.list_account_preferences(account_id=account) == []
        store.save_account_preference(account_id=account, key="display_mode", value="compact")
        store.save_account_preference(account_id=account, key="answer_style", value="concise")
        store.save_account_preference(account_id=other, key="display_mode", value="comfortable")
        for key in ("risk_limit", "cash", "positions", "orders"):
            with pytest.raises(ValueError, match="HOME_ACCOUNT_PREFERENCE_KEY_UNSUPPORTED"):
                store.save_account_preference(account_id=account, key=key, value="compact")
        with pytest.raises(ValueError, match="HOME_ACCOUNT_PREFERENCE_VALUE_INVALID"):
            store.save_account_preference(account_id=account, key="focus_dimensions", value=["BUY"])
        store.save_account_preference(account_id=account, key="focus_dimensions", value=["market", "news"])
        with closing(sqlite3.connect(store.path)) as db:
            assert verify_profile_backup_connection(db)["facts"]["workspace_schema_result"] == "PASS"

    with ProfileLease.acquire(root) as lease:
        store = StrategyWorkspaceStore(root, profile_lease=lease)
        loaded = store.read_home_thread_memory(account_id=account, thread_id=a)
        assert loaded == {"summary": current, "items": before[4:], "has_more": False}
        assert {item["key"]: item["value"] for item in store.list_account_preferences(account_id=account)} == {
            "display_mode": "compact", "answer_style": "concise", "focus_dimensions": ["market", "news"],
        }
        assert store.delete_account_preference(account_id=account, key="display_mode") is True
        assert store.delete_account_preference(account_id=account, key="display_mode") is False

    with ProfileLease.acquire(root) as lease:
        store = StrategyWorkspaceStore(root, profile_lease=lease)
        assert {item["key"] for item in store.list_account_preferences(account_id=account)} == {"answer_style", "focus_dimensions"}
        assert store.list_account_preferences(account_id=other)[0]["value"] == "comfortable"

    separate = tmp_path / "separate"
    separate.mkdir()
    with ProfileLease.acquire(separate) as lease:
        store = StrategyWorkspaceStore(separate, profile_lease=lease)
        assert store.list_account_preferences(account_id=account) == []
        with pytest.raises(ValueError, match="HOME_THREAD_NOT_FOUND"):
            store.read_home_thread_memory(account_id=account, thread_id=a)
