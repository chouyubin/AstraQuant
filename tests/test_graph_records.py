from __future__ import annotations

import json
from pathlib import Path
import sqlite3

import pytest

from aq_next.contracts import digest
from aq_next.paper_profile import load_paper_profile
from aq_next.research.graph_records import (
    GraphResearchRecord, GraphResearchRecordStore,
    verify_archive_references, verify_profile_backup_connection,
)
from test_workbench import issued_application  # noqa: F401


def _record(error=None):
    return GraphResearchRecord(
        record_id="GR-test", snapshot_id="S1", snapshot_hash="h1", revision_id="R1",
        instrument_id="600519.SH", created_at="2026-09-17T00:00:00+00:00",
        status="FAILED" if error else "COMPLETED", decision=None,
        graph_evidence={"execution": "TRADINGAGENTS_GRAPH"}, error=error,
    )


def test_graph_store_is_lazy_and_append_only(tmp_path: Path, isolated_profile_lease_factory):
    profile = tmp_path / "profile"
    lease = isolated_profile_lease_factory(profile)
    store = GraphResearchRecordStore(profile, profile_lease=lease)
    assert not store.path.exists()
    store.put(_record("GRAPH_EXECUTION_FAILED"))
    assert store.list()[0]["error"] == "GRAPH_EXECUTION_FAILED"
    with pytest.raises(ValueError, match="IMMUTABILITY"):
        store.put(GraphResearchRecord(**{**_record("OTHER").as_json(), "record_id": "GR-test"}))


def test_graph_owner_exact_schema_and_profile_scoped_archive_reference(issued_application):
    from dataclasses import replace

    lease = issued_application._profile_lease
    profile = issued_application.profile_dir
    store = GraphResearchRecordStore(profile, profile_lease=lease)
    execution_id = "graph-cold-scope"
    store.bind_execution(execution_id, digest({"command": execution_id}))
    record = replace(
        _record(), record_id="GR-cold-scope", snapshot_hash="a" * 64,
        graph_evidence={"execution_id": execution_id},
    )
    store.put(record)
    manifest = load_paper_profile(lease)
    uri = store.path.resolve().as_uri() + "?mode=ro&immutable=1"
    with sqlite3.connect(uri, uri=True) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        owner = verify_profile_backup_connection(db)
        assert owner["result"] == "PASS"
        assert owner["facts"]["schema_version"] == 2
        assert owner["facts"]["row_chain_result"] == "PASS"
        resolved = verify_archive_references(
            db, [{"owner": "GRAPH_RECORD", "id": record.record_id, "digest": digest(record.as_json())}],
            expected_account_id=manifest.account_id,
            expected_profile_id=manifest.profile_id,
            expected_profile_binding=manifest.profile_binding,
        )
        assert resolved == {"result": "PASS", "detail_code": None}


def test_graph_legacy_rows_remain_unscoped_and_unknown_schema_is_rejected(tmp_path):
    path = tmp_path / "legacy-graph.sqlite3"
    legacy = GraphResearchRecord(
        record_id="GR-legacy", snapshot_id="S-old", snapshot_hash="b" * 64,
        revision_id="R-old", instrument_id="600519.SH", created_at="2026-09-17T00:00:00+00:00",
        status="FAILED", decision=None, graph_evidence={"execution_id": "legacy-command"},
        error="CONTROLLED_LEGACY",
    )
    payload = legacy.as_json()
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE IF NOT EXISTS graph_records (record_id TEXT PRIMARY KEY, snapshot_hash TEXT NOT NULL, payload TEXT NOT NULL, payload_hash TEXT NOT NULL, created_at TEXT NOT NULL)")
        db.execute("CREATE TABLE IF NOT EXISTS graph_executions (execution_id TEXT PRIMARY KEY, request_hash TEXT NOT NULL)")
        db.execute("INSERT INTO graph_records VALUES(?,?,?,?,?)", (legacy.record_id, legacy.snapshot_hash, raw, digest(payload), legacy.created_at))
        db.execute("INSERT INTO graph_executions VALUES(?,?)", ("legacy-command", "legacy-request"))
    with sqlite3.connect(path) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        owner = verify_profile_backup_connection(db)
        assert owner["result"] == "PASS"
        assert owner["facts"]["schema_version"] == 1
        resolved = verify_archive_references(
            db, [{"owner": "GRAPH_RECORD", "id": legacy.record_id, "digest": digest(payload)}],
            expected_account_id="paper-account", expected_profile_id="profile-old",
            expected_profile_binding="c" * 64,
        )
        assert resolved["result"] == "UNVERIFIED"
        assert resolved["detail_code"] == "GRAPH_ARCHIVE_LEGACY_SCOPE_UNAVAILABLE"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE unknown_object(value TEXT)")
    with sqlite3.connect(path) as db:
        with pytest.raises(ValueError, match="PROFILE_BACKUP_GRAPH_SCHEMA_INVALID"):
            verify_profile_backup_connection(db)


def test_execution_binding_survives_reopen_and_serializes_two_store_instances(
    tmp_path, isolated_profile_lease_factory
):
    from concurrent.futures import ThreadPoolExecutor
    lease = isolated_profile_lease_factory(tmp_path)
    first = GraphResearchRecordStore(tmp_path, profile_lease=lease)
    second = GraphResearchRecordStore(tmp_path, profile_lease=lease)
    assert first.get("missing") is None
    assert not first.path.exists()
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(store.bind_execution, "same-command", "same-payload") for store in (first, second)]
        for future in futures:
            future.result()
    GraphResearchRecordStore(tmp_path, profile_lease=lease).bind_execution(
        "same-command", "same-payload"
    )
    with pytest.raises(ValueError, match="GRAPH_RESEARCH_COMMAND_CONFLICT"):
        second.bind_execution("same-command", "different-payload")
    first.put(_record())
    assert second.get("GR-test") == _record().as_json()


@pytest.mark.parametrize("fails", [False, True])
def test_workbench_graph_result_replays_and_distinct_commands_do_not_collide(issued_application, fails):
    """Real snapshot import, Workbench and record store; external graph result is controlled."""
    from dataclasses import replace
    from datetime import datetime
    from test_free_market_data import _provider
    from test_confidence_source import _adapter_decision
    from aq_next.data.snapshots import SnapshotStore, SourceOrigin
    from aq_next.research.controlled_graph import ControlledGraphError
    from aq_next.workbench import Workbench

    provider = _provider([{
        "股票名称": "受控测试", "股票代码": "600519", "日期": "2026-09-16",
        "开盘": 10, " 收盘": 10, "最高": 11, "最低": 9, "成交量": 1000,
    }])
    raw = provider.fetch_daily(("600519.SH",), begin="20260916", end="20260917", adjusted=False)
    adjusted = provider.fetch_daily(("600519.SH",), begin="20260916", end="20260917", adjusted=True)
    document = provider.snapshot_document(raw, adjusted, snapshot_id="controlled-graph", revision_id="r1",
        snapshot_at=datetime.fromisoformat("2026-09-16T18:00:00+08:00"),
        observed_at=datetime.fromisoformat("2026-09-16T17:00:00+08:00"))
    snapshot = SnapshotStore(
        issued_application.profile_dir / "imports",
        profile_lease=issued_application._profile_lease,
    ).import_json(document,
        knowledge_cutoff=datetime.fromisoformat("2026-09-16T18:00:00+08:00"), source_origin=SourceOrigin.OBSERVED_FREE)

    class ControlledGraphResult:
        calls = 0
        model_location = "REMOTE"
        def run(self, *, snapshot, symbol, execution_id):
            self.calls += 1
            if fails:
                raise ControlledGraphError("REMOTE_RATE_LIMITED")
            return replace(_adapter_decision(), instrument_id="CN.SH.600519"), {
                "execution": "CONTROLLED_TEST_RESULT", "model_location": "REMOTE",
            }

    runner = ControlledGraphResult()
    issued_application._graph_runner = runner
    bench = Workbench(issued_application.profile_dir, application=issued_application)
    bench.snapshots[snapshot.snapshot_id] = snapshot
    payload = {"command_key": "graph-command", "snapshot_id": snapshot.snapshot_id, "task_id": "controlled-task",
               "expires_at": "2026-09-16T18:01:00+08:00", "symbols": ["600519.SH"]}
    if fails:
        with pytest.raises(ValueError, match="^REMOTE_RATE_LIMITED$"):
            bench._research_with_graph(payload)
        first_record = bench.graph_record_store.list()[0]
    else:
        first_result = bench._research_with_graph(payload)
        first_record = first_result["graph_records"][0]
    assert runner.calls == 1
    with pytest.raises(ValueError, match="GRAPH_RESEARCH_COMMAND_CONFLICT"):
        bench._research_with_graph({**payload, "task_id": "changed-task"})
    assert runner.calls == 1
    reopened = Workbench(issued_application.profile_dir, application=issued_application)
    reopened.snapshots[snapshot.snapshot_id] = snapshot
    issued_application._graph_runner = None
    if fails:
        with pytest.raises(ValueError, match="^REMOTE_RATE_LIMITED$"):
            reopened._research_with_graph(payload)
    else:
        assert reopened._research_with_graph(payload) == first_result
    assert reopened.graph_record_store.list() == (first_record,)
    assert runner.calls == 1
    issued_application._graph_runner = runner
    if fails:
        with pytest.raises(ValueError, match="^REMOTE_RATE_LIMITED$"):
            reopened._research_with_graph({**payload, "command_key": "independent-command"})
    else:
        independent = reopened._research_with_graph({**payload, "command_key": "independent-command"})
        assert independent["graph_records"][0]["record_id"] != first_record["record_id"]
    assert runner.calls == 2
    assert len(reopened.graph_record_store.list()) == 2


def test_replaying_an_unfinished_graph_does_not_write_a_new_failure(issued_application):
    from types import SimpleNamespace
    from aq_next.research.controlled_graph import ControlledGraphError
    from aq_next.workbench import Workbench
    class UnfinishedGraph:
        def run(self, **_kwargs):
            raise ControlledGraphError("GRAPH_MODEL_REQUEST_ALREADY_RECORDED")
    issued_application._graph_runner = UnfinishedGraph()
    bench = Workbench(issued_application.profile_dir, application=issued_application)
    # This test isolates the receipt refusal branch; it is not model/snapshot qualification.
    bench.snapshots["controlled-shell"] = SimpleNamespace(snapshot_id="controlled-shell", content_hash="hash",
        revision_id="r1", research_eligible=True, instruments=())
    payload = {"command_key": "unfinished", "snapshot_id": "controlled-shell", "task_id": "task",
               "expires_at": "2026-09-16T18:01:00+08:00", "symbols": ["600000.SH"]}
    with pytest.raises(ValueError, match="^GRAPH_MODEL_REQUEST_ALREADY_RECORDED$"):
        bench._research_with_graph(payload)
    assert bench.graph_record_store.list() == ()
