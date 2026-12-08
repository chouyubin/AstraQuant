from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

import pytest

from aq_next.strategy_workspace import (
    StrategyWorkspaceError,
    StrategyWorkspaceStore,
    verify_profile_backup_connection,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.workbench import Workbench


class FakeCompletion:
    content = "基于只读上下文，先核对证据和失效条件；这不是下单指令。"
    model = "test-model"
    provider_id = "test-provider"
    evidence_origin = type("Origin", (), {"value": "TEST_SERVER"})()


class FakeModel:
    def __init__(self):
        self.calls = []

    def complete(self, request_id, messages):
        self.calls.append((request_id, messages))
        return FakeCompletion()


def test_strategy_versions_are_durable_and_optimistic_concurrent_edits_are_blocked():
    with TemporaryDirectory() as root:
        with ProfileLease.acquire(root) as lease:
            store = StrategyWorkspaceStore(Path(root), profile_lease=lease)
            first = store.save_strategy(command_key="save-1", title="趋势", content="只做趋势突破", base_version=0)
            assert first["version"] == 1
            assert store.save_strategy(
                command_key="save-1", title="趋势", content="只做趋势突破", base_version=0
            )["idempotent"] is True
            with pytest.raises(StrategyWorkspaceError, match="STRATEGY_VERSION_CONFLICT"):
                store.save_strategy(command_key="save-2", title="旧编辑", content="覆盖", base_version=0)
            assert store.snapshot(model_ready=False)["strategy"]["current"]["version"] == 1


def test_chat_is_role_routed_model_call_and_command_retry_is_idempotent():
    with TemporaryDirectory() as root:
        with ProfileLease.acquire(root) as lease:
            store = StrategyWorkspaceStore(Path(root), profile_lease=lease)
            model = FakeModel()
            result = store.chat(
                command_key="chat-1", channel="risk_controller", message="检查止损",
                model_client=model, model_ready=True, model_name="test-model",
                model_reason=None, context={"graph_record": {"action_bias": "HOLD"}},
            )
            assert result["status"] == "COMPLETED"
            assert len(model.calls) == 1
            assert "风险控制员" in model.calls[0][1][1]["content"]
            replay = store.chat(
                command_key="chat-1", channel="risk_controller", message="检查止损",
                model_client=model, model_ready=True, model_name="test-model",
                model_reason=None, context={},
            )
            assert replay["status"] == "REPLAYED"
            assert len(model.calls) == 1
            assert len(replay["messages"]) == 2


def test_not_ready_chat_records_question_without_fabricating_agent_answer():
    with TemporaryDirectory() as root:
        with ProfileLease.acquire(root) as lease:
            store = StrategyWorkspaceStore(Path(root), profile_lease=lease)
            result = store.chat(
                command_key="chat-2", channel="room", message="这轮为什么不买？",
                model_client=None, model_ready=False, model_name=None,
                model_reason="MODEL_CAPABILITY_NOT_READY", context={},
            )
            assert result["status"] == "NOT_READY"
            assert result["assistant_message"] is None
            assert len(result["messages"]) == 1
            assert result["messages"][0]["sender_type"] == "USER"


def test_workbench_status_and_commands_never_expose_execution_permission():
    with TemporaryDirectory() as root:
        with ProfileLease.acquire(root) as lease:
            workbench = Workbench(Path(root), profile_lease=lease)
            state = workbench.status()["strategy_workspace"]
            assert len(state["agents"]) == 8
            assert all(agent["can_execute"] is False for agent in state["agents"])
            assert state["chat_capability"]["can_submit_order"] is False
            assert workbench.execute(
                "strategy_chat", {"command_key": "chat-3", "channel": "room", "message": "请下单"}
            )["status"] == "NOT_READY"


def test_direct_workbench_paper_role_ask_does_not_use_ready_unbound_cloud_client(tmp_path):
    with ProfileLease.acquire(tmp_path) as lease:
        workbench = Workbench(tmp_path, profile_lease=lease)
        cloud = FakeModel()
        lookups = []

        def ready_cloud(*, user_advisory=False):
            lookups.append(user_advisory)
            return cloud, True, "unbound-cloud-model", None

        workbench._strategy_model_capability = ready_cloud
        before = workbench.strategy_store.messages()
        result = workbench.execute("paper_role_ask", {
            "command_key": "paper-role-cloud-refusal",
            "role_id": "market_analyst",
            "message": "怎样区分证据和假设？",
        })

        assert result["status"] == "NOT_READY"
        assert result["reason"] == "PAPER_ROLE_CHAT_PINNED_LOCAL_BINDING_REQUIRED"
        assert lookups == []
        assert cloud.calls == []
        assert result["assistant_message"] is None
        assert workbench.strategy_store.messages() == before


def test_profile_backup_verifies_exact_workspace_schema_but_keeps_archive_absence_unknown(tmp_path):
    with ProfileLease.acquire(tmp_path) as lease:
        store = StrategyWorkspaceStore(tmp_path, profile_lease=lease)
        store.save_strategy(command_key="schema-seed", content="", base_version=0)

        with closing(sqlite3.connect(f"{store.path.resolve().as_uri()}?mode=ro", uri=True)) as db:
            db.execute("PRAGMA query_only=ON")
            result = verify_profile_backup_connection(db, profile_root=tmp_path)

    assert result["validator_id"] == "StrategyWorkspaceStore+ResearchArchives.readonly/3"
    assert result["result"] == "UNVERIFIED"
    assert result["detail_code"] == "PROFILE_BACKUP_ARCHIVE_LAZY_STORE_UNPROVEN"
    assert result["facts"] == {
        "strategy_count": 2,
        "message_count": 0,
        "archive_count": 0,
        "workspace_schema_result": "PASS",
        "archive_schema_result": "UNVERIFIED",
        "row_chain_result": "PASS",
        "archive_row_integrity_result": "NOT_RUN",
        "archive_reference_result": "NOT_RUN",
        "archive_profile_binding_result": "UNVERIFIED",
        "archive_profile_binding_sha256": None,
        "archive_owner_reference_results": {},
        "archive_request_digest_result": "NOT_RUN",
    }


@pytest.mark.parametrize("mutation", ["workspace-index", "unclassified-view"])
def test_profile_backup_rejects_workspace_schema_changes_and_unclassified_objects(tmp_path, mutation):
    with ProfileLease.acquire(tmp_path) as lease:
        store = StrategyWorkspaceStore(tmp_path, profile_lease=lease)
        store.save_strategy(command_key="schema-seed", content="", base_version=0)
        with closing(sqlite3.connect(store.path)) as db:
            if mutation == "workspace-index":
                db.execute("DROP INDEX strategy_messages_channel_idx")
                db.execute(
                    "CREATE INDEX strategy_messages_channel_idx "
                    "ON strategy_messages(message_id)"
                )
            else:
                db.execute(
                    "CREATE VIEW unclassified_workspace_view AS "
                    "SELECT strategy_id FROM strategy_versions"
                )
            db.commit()

        with closing(sqlite3.connect(f"{store.path.resolve().as_uri()}?mode=ro", uri=True)) as db:
            db.execute("PRAGMA query_only=ON")
            with pytest.raises(ValueError, match="PROFILE_BACKUP_WORKSPACE_SCHEMA_INVALID"):
                verify_profile_backup_connection(db, profile_root=tmp_path)


def test_profile_backup_rejects_unclassified_objects_without_workspace_schema(tmp_path):
    path = tmp_path / "workspace.sqlite3"
    with closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TABLE foreign_object (id TEXT PRIMARY KEY)")
        db.commit()

    with closing(sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        with pytest.raises(ValueError, match="PROFILE_BACKUP_WORKSPACE_SCHEMA_INVALID"):
            verify_profile_backup_connection(db, profile_root=tmp_path)


def test_profile_backup_composes_research_archive_schema_owner(tmp_path):
    from aq_next.research.archives import ResearchArchives

    with ProfileLease.acquire(tmp_path) as lease:
        store = StrategyWorkspaceStore(tmp_path, profile_lease=lease)
        ResearchArchives(tmp_path, lease)._ensure()

        with closing(sqlite3.connect(f"{store.path.resolve().as_uri()}?mode=ro", uri=True)) as db:
            db.execute("PRAGMA query_only=ON")
            result = verify_profile_backup_connection(db, profile_root=tmp_path)

    assert result["result"] == "PASS"
    assert result["detail_code"] is None
    assert result["facts"]["workspace_schema_result"] == "PASS"
    assert result["facts"]["archive_schema_result"] == "PASS"
    assert result["facts"]["archive_row_integrity_result"] == "PASS"
