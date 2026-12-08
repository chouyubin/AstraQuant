"""Original saved comparison history, controlled records and no history model calls."""
import hashlib
import json
import sqlite3

import pytest

from aq_next.paper_profile import FILE_NAME, profile_binding
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.research.account_comparison_chat import run_account_comparison_chat, comparison_context
from aq_next.strategy_workspace import StrategyWorkspaceStore, StrategyWorkspaceError
from test_account_comparison_chat_owner import Model, rows
from test_paper_profile import _body


@pytest.fixture
def owner(tmp_path):
    with ProfileLease.acquire(tmp_path) as lease:
        body = _body()
        body.update(account_id="active-owner", profile_binding=profile_binding(tmp_path))
        (tmp_path / FILE_NAME).write_text(json.dumps(body), encoding="utf-8")
        store = StrategyWorkspaceStore(tmp_path, profile_lease=lease)
        model = Model(lease)
        def save(key, **changes):
            args = dict(store=store, command_key=key, message="比较这两个账户的原记录 " + key,
                account_ids=["b", "a"], comparison_loader=rows, owner_account_id="active-owner",
                configuration_digest="a" * 64, selection_binding_digest="c" * 64,
                model_client=model, model_ready=True, context_guard=lambda: None)
            args.update(changes)
            return run_account_comparison_chat(**args)
        yield store, lease, model, save


def command(key):
    return "COMPARE-" + hashlib.sha256(key.encode()).hexdigest()


def test_reopened_store_discovers_original_answer_readonly_and_fixed_cut(owner, monkeypatch):
    store, lease, model, save = owner
    save("first")
    save("second")
    before = store.path.read_bytes()
    with sqlite3.connect(store.path) as db:
        row_count = db.execute("SELECT count(*) FROM strategy_messages").fetchone()[0]
    reopened = StrategyWorkspaceStore(store.profile, profile_lease=lease)
    statements = []
    connect = reopened._connect
    def readonly(*, read_only=False):
        assert read_only
        db = connect(read_only=True)
        db.set_trace_callback(statements.append)
        return db
    monkeypatch.setattr(reopened, "_connect", readonly)
    first = reopened.comparison_chat_history({"limit": 1}, account_id="active-owner")
    assert first["read_only"] is True and first["execution_authority"] is False
    assert first["items"][0]["command_ref"] == command("second")
    assert first["items"][0]["status"] == "completed"
    assert first["items"][0]["answer"]["limitations"] == ["回撤值未知"]
    assert first["items"][0]["account_ids"] == ["b", "a"]
    assert store.path.read_bytes() == before and len(model.calls) == 2
    assert not any(sql.lstrip().upper().startswith(("INSERT", "UPDATE", "CREATE", "DELETE")) for sql in statements)
    save("new-after-cut")
    second = reopened.comparison_chat_history({"limit": 1, "cursor": first["next_cursor"]}, account_id="active-owner")
    assert [row["command_ref"] for row in second["items"]] == [command("first")]
    assert second["next_cursor"] is None and second["history_complete"] is False
    assert second["messages_through_sequence"] == row_count


def test_unknown_owner_and_lazy_missing_store_do_not_create_history(owner):
    store, _, model, _ = owner
    result = store.comparison_chat_history({}, account_id="different-owner")
    assert result["status"] == "UNAVAILABLE" and result["items"] == []
    assert result["reason"] == "ACCOUNT_COMPARISON_HISTORY_OWNER_MISMATCH"
    assert store.comparison_chat_history({}, account_id="active-owner")["reason"] == "ACCOUNT_COMPARISON_HISTORY_STORE_MISSING"
    assert not store.path.exists() and model.calls == []


@pytest.mark.parametrize("change", ["scope", "digest", "answer", "orphan"])
def test_corrupt_or_missing_original_identity_never_reconstructs_answer(owner, change):
    store, _, _, save = owner
    save("damaged")
    with sqlite3.connect(store.path) as db:
        if change == "scope":
            raw = json.loads(db.execute("SELECT evidence FROM strategy_messages WHERE request_id=?", (command("damaged"),)).fetchone()[0])
            raw["home_request_scope"]["owner_account_id"] = "different-owner"
            db.execute("UPDATE strategy_messages SET evidence=? WHERE request_id=?", (json.dumps(raw), command("damaged")))
        elif change == "digest":
            db.execute("UPDATE strategy_chat_turns SET request_digest=?", ("f" * 64,))
        elif change == "answer":
            db.execute("UPDATE strategy_messages SET content='not JSON' WHERE request_id=?", (command("damaged") + ":assistant",))
        else:
            db.execute("DELETE FROM strategy_messages WHERE request_id=?", (command("damaged"),))
    item = store.comparison_chat_history({}, account_id="active-owner")["items"][0]
    assert item["status"] == "unverified" and item["answer"] is None
    if change != "answer":
        assert item["question"] is None and item["account_ids"] is None


def test_saved_not_ready_and_pending_keep_original_state_without_model(owner):
    store, _, model, save = owner
    save("blocked", model_ready=False, model_reason="MODEL_CAPABILITY_NOT_READY")
    save("pending", model_ready=False)
    with sqlite3.connect(store.path) as db:
        db.execute("UPDATE strategy_chat_turns SET status='RUNNING',reason=NULL WHERE command_key=?", (command("pending"),))
    result = store.comparison_chat_history({}, account_id="active-owner")
    assert [item["status"] for item in result["items"]] == ["pending", "blocked"]
    assert all(item["answer"] is None for item in result["items"]) and model.calls == []


def test_empty_scan_page_has_cursor_and_does_not_mean_no_history(owner):
    store, _, _, save = owner
    save("older")
    with sqlite3.connect(store.path) as db:
        db.executemany("INSERT INTO strategy_chat_turns VALUES(?,?,?,NULL)",
                       [("other-" + str(i), "a" * 64, "RUNNING") for i in range(201)])
    first = store.comparison_chat_history({}, account_id="active-owner")
    assert first["items"] == [] and first["scanned_count"] == 200 and first["next_cursor"]
    second = store.comparison_chat_history({"cursor": first["next_cursor"]}, account_id="active-owner")
    assert second["items"][0]["command_ref"] == command("older")
    assert second["history_complete"] is False


def test_cursor_cannot_change_limit_tamper_or_cross_message_endpoint(owner):
    store, _, _, save = owner
    save("one", model_ready=False)
    save("two", model_ready=False)
    cursor = store.comparison_chat_history({"limit": 1}, account_id="active-owner")["next_cursor"]
    for payload in ({"limit": 2, "cursor": cursor}, {"limit": 1, "cursor": "!" + cursor}):
        with pytest.raises(StrategyWorkspaceError, match="ACCOUNT_COMPARISON_HISTORY_CURSOR_INVALID"):
            store.comparison_chat_history(payload, account_id="active-owner")
    with pytest.raises(StrategyWorkspaceError, match="STRATEGY_MESSAGES_CURSOR_INVALID"):
        store.messages_page({"limit": 1, "cursor": cursor}, account_id="active-owner")


def test_answer_saved_after_message_cut_is_not_backfilled_into_old_page(owner):
    store, _, model, save = owner
    save("old-pending", model_ready=False)
    save("newer", model_ready=False)
    first = store.comparison_chat_history({"limit": 1}, account_id="active-owner")
    original = command("old-pending")
    store._record_comparison_context(original, comparison_context(["b", "a"], rows()))
    with sqlite3.connect(store.path) as db:
        db.execute("UPDATE strategy_chat_turns SET status='RUNNING' WHERE command_key=?", (original,))
    store._complete_chat_turn(original, "room", "controlled", json.dumps({"reply": "后来保存的原回答", "limitations": []}), {"research_only": True})
    older = store.comparison_chat_history({"limit": 1, "cursor": first["next_cursor"]}, account_id="active-owner")["items"][0]
    assert older["recorded_status"] == "COMPLETED" and older["status"] == "unverified"
    assert older["answer"] is None and older["reason"] == "ACCOUNT_COMPARISON_HISTORY_ANSWER_MISSING_OR_OUTSIDE_CUT"
    refreshed = store.comparison_chat_history({}, account_id="active-owner")["items"]
    assert refreshed[-1]["answer"]["reply"] == "后来保存的原回答"
    assert model.calls == []


def test_unknown_workspace_schema_is_unavailable_without_initialization(owner):
    store, _, model, save = owner
    save("blocked", model_ready=False)
    with sqlite3.connect(store.path) as db:
        db.execute("DROP TABLE strategy_chat_turns")
    original = store.path.read_bytes()
    result = store.comparison_chat_history({}, account_id="active-owner")
    assert result["status"] == "UNAVAILABLE" and result["items"] == []
    assert result["reason"] == "ACCOUNT_COMPARISON_HISTORY_STORE_UNREADABLE"
    assert original == store.path.read_bytes() and model.calls == []
