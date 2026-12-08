from contextlib import closing
import sqlite3

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.strategy_workspace import StrategyWorkspaceError, StrategyWorkspaceStore, verify_profile_backup_connection


class CapturingModel:
    def __init__(self):
        self.prompts = []

    def complete(self, _request_id, messages):
        self.prompts.append(messages[-1]["content"])
        return type("Completion", (), {"content": "Only a research answer"})()


def test_owned_home_threads_persist_and_only_supply_same_thread_context(tmp_path):
    root = tmp_path / "home-profile"
    root.mkdir()
    first = "paper-A"
    other = "paper-B"
    route = "local-service:model-one"
    model = CapturingModel()
    clarify = {"reply": "Select the stock first", "action_proposal": None, "blockers": []}
    with ProfileLease.acquire(root) as lease:
        store = StrategyWorkspaceStore(root, profile_lease=lease)
        store.record_home_turn(command_key="legacy-owned", message="owned legacy", response=clarify, account_id=first)
        store.record_home_turn(command_key="legacy-foreign", message="foreign legacy", response=clarify, account_id=other)
        store.record_home_turn(command_key="legacy-unknown", message="unowned legacy", response=clarify)
        assert [r["thread_id"] for r in store.list_home_threads(account_id=first)] == ["default"]

        a = store.create_home_thread(account_id=first, title="A", instrument_id="002023.SZ")["thread_id"]
        b = store.create_home_thread(account_id=first, title="B", instrument_id="601899.SH")["thread_id"]
        foreign = store.create_home_thread(account_id=other, title="other")["thread_id"]

        def send(thread_id, key, question, *, account_id=first, model_route=route):
            return store.chat(
                command_key=key, channel="room", message=question, model_client=model, model_ready=True,
                model_name="model-one", model_reason=None, home_account_id=account_id,
                thread_id=thread_id, home_history_route=model_route,
                context={"same_account_home_conversation": [{"role": "user", "content": "injected unscoped history"}]},
            )

        assert send(a, "first", "A-only-identifier")["status"] == "COMPLETED"
        assert "injected unscoped history" not in model.prompts[-1]
        assert send(b, "second", "B-only-identifier")["status"] == "COMPLETED"
        assert "A-only-identifier" not in model.prompts[-1]
        store.record_home_turn(command_key="clarify", message="parser-only-identifier",
                               response=clarify, account_id=first, thread_id=a)
        assert send(a, "third", "follow-up")["status"] == "COMPLETED"
        assert "A-only-identifier" in model.prompts[-1]
        assert "B-only-identifier" not in model.prompts[-1]
        assert "parser-only-identifier" not in model.prompts[-1]
        assert send(a, "new-model", "separate model", model_route="other-service:model-two")["status"] == "COMPLETED"
        assert "A-only-identifier" not in model.prompts[-1]
        with pytest.raises(StrategyWorkspaceError, match="HOME_THREAD_NOT_FOUND"):
            store.open_home_thread(account_id=other, thread_id=a)
        with pytest.raises(StrategyWorkspaceError, match="HOME_THREAD_NOT_FOUND"):
            send(a, "foreign", "forbidden", account_id=other)
        with pytest.raises(StrategyWorkspaceError, match="STRATEGY_CHAT_COMMAND_CONFLICT"):
            send(b, "first", "A-only-identifier")
        assert len(model.prompts) == 4
        assert not any(row["session_id"] == a for row in store.messages_page({"session_id": "*"}, account_id=first)["items"])
        with closing(sqlite3.connect(store.path)) as db:
            assert verify_profile_backup_connection(db)["facts"]["workspace_schema_result"] == "PASS"

    with ProfileLease.acquire(root) as lease:
        store = StrategyWorkspaceStore(root, profile_lease=lease)
        assert {r["thread_id"] for r in store.list_home_threads(account_id=first)} == {a, b, "default"}
        assert {r["thread_id"] for r in store.list_home_threads(account_id=other)} == {foreign, "default"}
        page = store.open_home_thread(account_id=first, thread_id=a, limit=2)
        assert [r["content"] for r in page["items"]] == ["separate model", "Only a research answer"]
        with pytest.raises(StrategyWorkspaceError, match="STRATEGY_MESSAGES_CURSOR_SCOPE_CHANGED"):
            store.open_home_thread(account_id=first, thread_id=b, limit=2, cursor=page["next_cursor"])
        older = store.open_home_thread(account_id=first, thread_id=a, limit=2, cursor=page["next_cursor"])
        assert [r["content"] for r in older["items"]] == ["follow-up", "Only a research answer"]
        legacy = store.open_home_thread(account_id=first, thread_id="default")
        assert legacy["thread"]["read_only"] is True
        assert [r["content"] for r in legacy["items"]] == ["owned legacy", clarify["reply"]]

    separate_profile = tmp_path / "other-profile"
    separate_profile.mkdir()
    with ProfileLease.acquire(separate_profile) as lease:
        store = StrategyWorkspaceStore(separate_profile, profile_lease=lease)
        assert store.list_home_threads(account_id=first) == []
        with pytest.raises(StrategyWorkspaceError, match="HOME_THREAD_NOT_FOUND"):
            store.open_home_thread(account_id=first, thread_id=a)
