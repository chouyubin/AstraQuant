"""CONTROLLED: original stores -> archive index -> original HTTP -> reload.

No natural account, paid model, live data or financial command is used here.
"""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import sqlite3
from threading import Event
from urllib.error import HTTPError

import pytest

from aq_next.contracts import digest
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.research.archives import ResearchArchives, dispatch, verify_profile_backup_connection
from aq_next.research.graph_records import GraphResearchRecordStore
from aq_next.research.team_records import TeamRecordStore
from aq_next.strategy_workspace import StrategyWorkspaceStore, StrategyWorkspaceError
from test_graph_records import _record
from test_research_team_records import _role_record, _run_record
from test_strategy_workspace import FakeModel
from test_workbench_http import bootstrap_serving
from test_paper_application import _create, _recover, _snapshot_bytes, model_url


@pytest.fixture
def archive_workspace(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "archive-profile")
    try:
        yield ResearchArchives(lease.profile_root, lease), lease
    finally:
        lease.close()


def message(store, key, text="已保存的用户讨论"):
    return store.chat(command_key=key, channel="room", message=text, model_client=None,
        model_ready=False, model_name=None, model_reason="MODEL_CAPABILITY_NOT_READY")


def save(service, kind, key="save-archive"):
    source = next(s for s in service.catalogue()["source_candidates"] if s["source_kind"] == kind)
    body = {k: source[k] for k in ("source_kind", "source_id", "source_digest")}
    return service.write("save_research_archive", {"command_key": key, **body}), body


def hashes(profile, names):
    return {name: hashlib.sha256((profile / name).read_bytes()).hexdigest() for name in names if (profile / name).is_file()}


def profile_hashes(profile):
    return {path.relative_to(profile).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(profile.rglob("*"))
        if path.is_file() and path.name != ".aq-next-profile.lock"}


def test_empty_catalogue_is_read_only_and_lease_is_required(archive_workspace):
    service, lease = archive_workspace
    before = set(lease.profile_root.iterdir())
    assert service.catalogue()["source_candidates"] == []
    assert set(lease.profile_root.iterdir()) == before
    with pytest.raises(StrategyWorkspaceError, match="LEASE_REQUIRED"):
        dispatch("research_archives", {}, profile=lease.profile_root, lease=None)


@pytest.mark.parametrize("kind", ["DISCUSSION", "TEAM", "GRAPH"])
def test_original_record_save_load_visibility_replay_and_reopen(archive_workspace, kind):
    service, lease = archive_workspace
    message(service.store, "question", "<script>不能执行或写账</script>")
    team = TeamRecordStore(lease.profile_root, profile_lease=lease)
    team.put_role(_role_record())
    team.put_run(_run_record())
    GraphResearchRecordStore(lease.profile_root, profile_lease=lease).put(_record("CONTROLLED_FAILED_GRAPH"))
    original = hashes(lease.profile_root, ("research-team-records.sqlite3", "research-graph-records.sqlite3"))
    receipt, body = save(service, kind)
    report = service.load(receipt["archive_id"])
    assert report["evidence_scope"] == "SOURCE_ONLY" and report["execution_authority"] is False
    assert len(report["records"]) == (2 if kind == "TEAM" else 1)
    assert "record" not in report["archive"]["manifest"]
    assert service.write("save_research_archive", {"command_key": "save-archive", **body})["idempotent"]
    # A fresh click on the same source still creates no second archive.
    assert save(service, kind, "second-click")[0]["archive_id"] == receipt["archive_id"]
    hidden = {"command_key": "hide", "archive_id": receipt["archive_id"], "expected_version": 1, "visible": False}
    assert service.write("research_archive_visibility", hidden)["version"] == 2
    hidden_match = service.catalogue(archive_query=receipt["archive_id"])
    assert hidden_match["archive_count"] == 1 and hidden_match["archive_total_count"] == 1
    assert hidden_match["archives"][0]["archive_id"] == receipt["archive_id"]
    assert hidden_match["archives"][0]["visible"] is False
    assert service.write("research_archive_visibility", hidden)["idempotent"]
    with pytest.raises(StrategyWorkspaceError, match="HIDDEN"):
        service.load(receipt["archive_id"])
    with pytest.raises(StrategyWorkspaceError, match="VERSION_CONFLICT"):
        service.write("research_archive_visibility", {**hidden, "command_key": "stale", "visible": True})
    service.write("research_archive_visibility", {**hidden, "command_key": "restore", "expected_version": 2, "visible": True})
    assert hashes(lease.profile_root, tuple(original)) == original
    profile = lease.profile_root
    lease.close()
    with ProfileLease.acquire(profile) as reopened_lease:
        reopened = ResearchArchives(profile, reopened_lease)
        assert reopened.load(receipt["archive_id"])["records"] == report["records"]
        assert reopened.catalogue()["archive_count"] == 1


def test_discussion_archive_survives_display_window_growth(archive_workspace):
    service, _lease = archive_workspace
    for index in range(162):
        message(service.store, f"q-{index}", str(index))
    assert [m["content"] for m in service.store.messages()] == [str(i) for i in range(2, 162)]
    receipt, _ = save(service, "DISCUSSION")
    for index in range(162, 325):
        message(service.store, f"q-{index}", str(index))
    assert service.store.messages()[-1]["content"] == "324"
    records = service.load(receipt["archive_id"])["records"]
    assert [r["record"]["content"] for r in records] == [str(i) for i in range(2, 162)]
    with sqlite3.connect(service.store.path) as db:
        assert db.execute("SELECT COUNT(*) FROM strategy_messages").fetchone()[0] == 325


def test_changed_source_and_command_key_conflict_do_not_archive_wrong_body(archive_workspace):
    service, _lease = archive_workspace
    message(service.store, "q1")
    receipt, body = save(service, "DISCUSSION")
    with pytest.raises(StrategyWorkspaceError, match="COMMAND_CONFLICT"):
        service.write("save_research_archive", {"command_key": "save-archive", **body, "source_id": "other"})
    message(service.store, "q2")
    with pytest.raises(StrategyWorkspaceError, match="SOURCE_CHANGED"):
        service.write("save_research_archive", {"command_key": "stale", **body})
    assert service.catalogue()["archive_count"] == 1
    assert len(service.load(receipt["archive_id"])["records"]) == 1


@pytest.mark.parametrize("bad", [True, -1, 0, "1"])
def test_visibility_rejects_invalid_version(archive_workspace, bad):
    service, _lease = archive_workspace
    with pytest.raises(StrategyWorkspaceError, match="REQUEST_INVALID"):
        service.write("research_archive_visibility", {"command_key": "invalid", "archive_id": "missing", "expected_version": bad, "visible": False})


def test_atomic_concurrent_visibility_has_one_winner(archive_workspace):
    service, lease = archive_workspace
    message(service.store, "q")
    receipt, _ = save(service, "DISCUSSION")
    def hide(key):
        try:
            return ResearchArchives(lease.profile_root, lease).write("research_archive_visibility",
                {"command_key": key, "archive_id": receipt["archive_id"], "expected_version": 1, "visible": False})["status"]
        except StrategyWorkspaceError as exc:
            return exc.code
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(hide, ("a", "b"))) == ["HIDDEN", "RESEARCH_ARCHIVE_VERSION_CONFLICT"]


def test_hash_corruption_and_visibility_tail_loss_fail_closed(archive_workspace):
    service, lease = archive_workspace
    message(service.store, "q")
    receipt, _ = save(service, "DISCUSSION")
    with sqlite3.connect(service.store.path) as db:
        db.execute("UPDATE strategy_messages SET content='篡改' WHERE request_id='q'")
    with pytest.raises(StrategyWorkspaceError, match="SOURCE_CHANGED"):
        service.load(receipt["archive_id"])
    service.write("research_archive_visibility", {"command_key": "hide", "archive_id": receipt["archive_id"], "expected_version": 1, "visible": False})
    with sqlite3.connect(service.store.path) as db:
        db.execute("DROP TRIGGER research_archive_visibility_no_delete")
        db.execute("DELETE FROM research_archive_visibility WHERE version=2")
    with pytest.raises(StrategyWorkspaceError, match="INTEGRITY_ERROR"):
        dispatch("research_archives", {}, profile=lease.profile_root, lease=lease)


def test_closed_or_other_profile_lease_rejects_before_write(archive_workspace, tmp_path):
    service, lease = archive_workspace
    with ProfileLease.acquire(tmp_path / "other") as other:
        with pytest.raises(ProfileLeaseError) as error:
            ResearchArchives(lease.profile_root, other)
        assert error.value.code == "PROFILE_STORE_PATH_INVALID"
    lease.close()
    with pytest.raises(Exception, match="PROFILE_LEASE"):
        dispatch("research_archives", {}, profile=lease.profile_root, lease=lease)
    assert not service.store.path.exists()


def test_original_bootstrap_http_before_runtime_save_load_hide_reopen(tmp_path):
    profile = tmp_path / "bootstrap-profile"
    with bootstrap_serving(profile) as (request, _url, _token):
        assert request("research_archives", {})[1]["archives"] == []
        request("strategy_chat", {"command_key": "http-q", "channel": "room", "message": "原 HTTP 用户问题"})
        source = request("research_archives", {})[1]["source_candidates"][0]
        body = {"command_key": "http-save", **{k: source[k] for k in ("source_kind", "source_id", "source_digest")}}
        receipt = request("save_research_archive", body)[1]
        loaded = request("load_research_archive", {"archive_id": receipt["archive_id"]})[1]
        assert loaded["records"][0]["record"]["content"] == "原 HTTP 用户问题"
        fixture = os.environ.get("AQN_ARCHIVE_FIXTURE")
        if fixture:
            Path(fixture).write_text(json.dumps({"catalogue": request("research_archives", {})[1], "report": loaded}, ensure_ascii=False, indent=2), encoding="utf-8")
        request("research_archive_visibility", {"command_key": "http-hide", "archive_id": receipt["archive_id"], "expected_version": 1, "visible": False})
        with pytest.raises(HTTPError) as error:
            request("save_research_archive", {**body, "source_digest": "a" * 64})
        assert error.value.code == 409
        assert json.load(error.value)["error"] == "RESEARCH_ARCHIVE_COMMAND_CONFLICT"
    with bootstrap_serving(profile) as (request, _url, _token):
        state = request("research_archives", {})[1]
        assert state["archive_count"] == 1 and state["archives"][0]["visible"] is False
        request("research_archive_visibility", {"command_key": "http-restore", "archive_id": receipt["archive_id"], "expected_version": 2, "visible": True})
        assert request("load_research_archive", {"archive_id": receipt["archive_id"]})[1]["records"] == loaded["records"]
    assert not (profile / "paper.sqlite3").exists()


def test_actual_session_research_archived_without_model_or_financial_mutation(model_url, tmp_path):
    _server, url = model_url
    app, profile, lease, snapshots, client, clock = _create(tmp_path, url)
    try:
        runtime = app._runtime
        runtime.resume("archive-controlled-resume")
        at = datetime.fromisoformat(clock.value)
        snapshot = runtime.import_snapshot(_snapshot_bytes(), cutoff=at - timedelta(minutes=1), synthetic=True)
        result = runtime.research_snapshot(snapshot, task_id="archive-controlled", expires_at=at + timedelta(days=1), symbols=("600519.SH",), mode="PAPER")
        app.close()
        before = hashes(profile, ("paper.sqlite3", "paper-session.sqlite3", "jobs.sqlite3", "model-budget.sqlite3", "paper-scheduler.sqlite3"))
        service = ResearchArchives(profile, lease)
        receipt, _ = save(service, "RUNTIME")
        loaded = service.load(receipt["archive_id"])
        assert loaded["records"][0]["record"]["result"]["result_id"] == result.result_id
        assert hashes(profile, tuple(before)) == before
        reopened = _recover(profile, lease, snapshots, client, clock)
        try:
            assert service.load(receipt["archive_id"])["records"] == loaded["records"]
            assert reopened._runtime._ledger.snapshot() == runtime._ledger.snapshot()
        finally:
            reopened.close()
    finally:
        app.close()
        lease.close()


def test_chat_conflict_failure_receipt_and_concurrent_claim_are_durable(tmp_path):
    with ProfileLease.acquire(tmp_path) as lease:
        store = StrategyWorkspaceStore(tmp_path, profile_lease=lease)
        model = FakeModel()
        started, release = Event(), Event()
        def complete(request_id, messages):
            model.calls.append((request_id, messages))
            started.set()
            assert release.wait(3)
            raise RuntimeError("test-secret-must-not-be-persisted")
        model.complete = complete
        def chat(text="并发讨论"):
            return store.chat(command_key="same-turn", channel="room", message=text, model_client=model,
                model_ready=True, model_name="CONTROLLED_TEST_MODEL", model_reason=None)
        store._ensure()
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(chat)
            assert started.wait(3)
            replay = chat()
            assert replay["outcome_status"] == "RUNNING" and replay["reason"] == "STRATEGY_CHAT_OUTCOME_UNKNOWN"
            with pytest.raises(StrategyWorkspaceError, match="COMMAND_CONFLICT"):
                chat("另一个问题")
            release.set()
            assert pending.result()["status"] == "FAILED"
        reopened = StrategyWorkspaceStore(tmp_path, profile_lease=lease)
        replay = reopened.chat(command_key="same-turn", channel="room", message="并发讨论", model_client=model,
            model_ready=True, model_name="CONTROLLED_TEST_MODEL", model_reason=None)
        assert replay["outcome_status"] == "FAILED" and replay["reason"] == "RuntimeError"
        assert len(model.calls) == 1 and len(replay["messages"]) == 1
        assert "test-secret" not in reopened.path.read_bytes().decode("utf-8", errors="ignore")
def test_unrelated_corrupt_graph_is_reported_without_blocking_team_or_discussion(archive_workspace):
    service, lease = archive_workspace
    message(service.store, "isolated-question")
    team = TeamRecordStore(lease.profile_root, profile_lease=lease)
    team.put_role(_role_record())
    team.put_run(_run_record())
    graph = GraphResearchRecordStore(lease.profile_root, profile_lease=lease)
    graph.put(_record("CONTROLLED_GRAPH"))
    team_receipt, team_body = save(service, "TEAM", "save-team-before-corruption")
    discussion_receipt, _ = save(service, "DISCUSSION", "save-discussion-before-corruption")
    with sqlite3.connect(graph.path) as db:
        triggers = db.execute("SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name='graph_records'").fetchall()
        for (name,) in triggers:
            db.execute('DROP TRIGGER "' + name.replace('"', '""') + '"')
        db.execute("UPDATE graph_records SET payload='{}'")
    catalogue = service.catalogue()
    assert catalogue["status"] == "PARTIAL" and catalogue["source_count"] is None
    assert catalogue["source_status"]["GRAPH"] == {
        "status": "UNAVAILABLE", "count": None, "error": "GRAPH_RECORD_IMMUTABILITY_VIOLATION"}
    assert catalogue["source_status"]["TEAM"]["status"] == "AVAILABLE"
    assert service.load(team_receipt["archive_id"])["records"][0]["owner"] == "TEAM_RUN"
    assert service.load(discussion_receipt["archive_id"])["records"][0]["owner"] == "STRATEGY_MESSAGE"
    assert service.write("save_research_archive", {"command_key": "save-team-after-corruption", **team_body})["status"] == "SAVED"


def test_old_sources_and_saved_archives_remain_discoverable_by_paging(archive_workspace):
    service, lease = archive_workspace
    team = TeamRecordStore(lease.profile_root, profile_lease=lease)
    for index in range(201):
        team.put_run(_run_record(run_id=f"TEAMRUN-{index:04d}", task_id=f"CONTROLLED-{index:04d}"))
    first = service.catalogue()
    assert first["source_has_more"] and len(first["source_candidates"]) == 66
    assert first["source_candidates"][0]["source_id"] == "TEAMRUN-0200"
    oldest = service.catalogue(source_offset=198)["source_candidates"]
    assert [s["source_id"] for s in oldest] == ["TEAMRUN-0002", "TEAMRUN-0001", "TEAMRUN-0000"]
    receipts = []
    for index, (source, _) in enumerate(service.sources("TEAM")):
        body = {k: source[k] for k in ("source_kind", "source_id", "source_digest")}
        receipts.append(service.write("save_research_archive", {"command_key": f"archive-{index}", **body}))
    catalogue = dispatch("research_archives", {}, profile=lease.profile_root, lease=lease)
    assert catalogue["archive_count"] == 201 and catalogue["archive_total_count"] == 201
    assert len(catalogue["archives"]) == 200 and catalogue["archive_has_more"]
    assert catalogue["archive_query"] == ""
    matched_after_old_page = dispatch("research_archives", {"archive_query": "  teamrun-0000  "},
        profile=lease.profile_root, lease=lease)
    assert matched_after_old_page["archive_query"] == "teamrun-0000"
    assert matched_after_old_page["archive_count"] == 1 and matched_after_old_page["archive_total_count"] == 201
    assert len(matched_after_old_page["archives"]) == 1 and not matched_after_old_page["archive_has_more"]
    assert matched_after_old_page["archives"][0]["archive_id"] == receipts[0]["archive_id"]
    older = dispatch("research_archives", {"source_offset": 198, "archive_offset": 200}, profile=lease.profile_root, lease=lease)
    assert older["archive_has_more"] is False and older["archives"][0]["archive_id"] == receipts[0]["archive_id"]
    assert service.load(older["archives"][0]["archive_id"])["records"][0]["record"]["run_id"] == "TEAMRUN-0000"


def test_archive_query_normalizes_unicode_and_searches_only_manifest_metadata(archive_workspace, monkeypatch):
    service, lease = archive_workspace
    TeamRecordStore(lease.profile_root, profile_lease=lease).put_run(_run_record(run_id="TEAMRUN-UNICODE",
        task_id="CAFÉ策略", limitations=("body-only-marker",)))
    source = next(item for item in service.catalogue()["source_candidates"] if item["source_kind"] == "TEAM")
    receipt = service.write("save_research_archive", {"command_key": "unicode-search-save",
        **{key: source[key] for key in ("source_kind", "source_id", "source_digest")}})
    monkeypatch.setattr(service, "_resolve", lambda *_args, **_kwargs: pytest.fail("search resolved source records"))

    matched = dispatch("research_archives", {"archive_query": "  cafe\u0301策略  "},
        profile=lease.profile_root, lease=lease)
    assert matched["archive_query"] == "café策略"
    assert matched["archive_count"] == 1 and matched["archive_total_count"] == 1
    assert matched["archives"][0]["archive_id"] == receipt["archive_id"]
    body_only = service.catalogue(archive_query="body-only-marker")
    assert body_only["archive_count"] == 0 and body_only["archives"] == []
    assert body_only["archive_total_count"] == 1 and not body_only["archive_has_more"]


def test_blank_and_no_match_archive_queries_are_read_only(archive_workspace):
    service, lease = archive_workspace
    message(service.store, "archive-query-read-only")
    save(service, "DISCUSSION")
    before = profile_hashes(lease.profile_root)
    unfiltered = service.catalogue()
    blank = dispatch("research_archives", {"archive_query": "   "}, profile=lease.profile_root, lease=lease)
    assert blank["archive_query"] == ""
    assert blank["archives"] == unfiltered["archives"]
    assert blank["archive_count"] == unfiltered["archive_count"] == 1
    assert blank["archive_total_count"] == unfiltered["archive_total_count"] == 1
    assert blank["archive_has_more"] is unfiltered["archive_has_more"]
    missing = dispatch("research_archives", {"archive_query": "no-such-archive"},
        profile=lease.profile_root, lease=lease)
    assert missing["archive_query"] == "no-such-archive"
    assert missing["archives"] == [] and missing["archive_count"] == 0
    assert missing["archive_total_count"] == 1 and not missing["archive_has_more"]
    assert profile_hashes(lease.profile_root) == before


@pytest.mark.parametrize("bad", [True, -1, "66", 2_147_483_648])
def test_pagination_rejects_invalid_offsets_without_creating_storage(archive_workspace, bad):
    service, lease = archive_workspace
    before = set(lease.profile_root.iterdir())
    with pytest.raises(StrategyWorkspaceError, match="REQUEST_INVALID"):
        dispatch("research_archives", {"source_offset": bad}, profile=lease.profile_root, lease=lease)
    assert set(lease.profile_root.iterdir()) == before


@pytest.mark.parametrize("bad", [None, True, 42, [], "x" * 129, "x\n", "x\u0085"])
def test_archive_query_rejects_invalid_input_without_writes(archive_workspace, bad):
    service, lease = archive_workspace
    message(service.store, "archive-query-invalid")
    save(service, "DISCUSSION")
    before = profile_hashes(lease.profile_root)
    with pytest.raises(StrategyWorkspaceError, match="REQUEST_INVALID"):
        dispatch("research_archives", {"archive_query": bad}, profile=lease.profile_root, lease=lease)
    assert profile_hashes(lease.profile_root) == before


def test_discussion_read_connection_rejects_writes_and_missing_file_recreation(archive_workspace):
    service, _ = archive_workspace
    with pytest.raises(ValueError, match="missing"):
        service.store._connect(read_only=True)
    assert not service.store.path.exists()
    message(service.store, "readonly-question")
    with closing(service.store._connect(read_only=True)) as db:
        assert db.execute("PRAGMA query_only").fetchone()[0] == 1
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            db.execute("DELETE FROM strategy_messages")


def test_chat_claim_and_question_rollback_together_before_any_model_call(tmp_path, monkeypatch):
    with ProfileLease.acquire(tmp_path) as lease:
        store = StrategyWorkspaceStore(tmp_path, profile_lease=lease)
        model = FakeModel()
        append = store._append_message
        def interrupted(db, **body):
            append(db, **body)
            raise RuntimeError("CONTROLLED_INTERRUPTION_BEFORE_COMMIT")
        monkeypatch.setattr(store, "_append_message", interrupted)
        body = dict(command_key="atomic-question", channel="room", message="原子保存问题", model_client=model,
            model_ready=True, model_name="CONTROLLED_TEST_MODEL", model_reason=None)
        with pytest.raises(RuntimeError, match="CONTROLLED_INTERRUPTION"):
            store.chat(**body)
        assert store.request_messages("atomic-question") == [] and model.calls == []
        with closing(store._connect(read_only=True)) as db:
            assert db.execute("SELECT COUNT(*) FROM strategy_chat_turns").fetchone()[0] == 0
        monkeypatch.setattr(store, "_append_message", append)
        assert store.chat(**body)["status"] == "COMPLETED"
        assert store.chat(**body)["outcome_status"] == "COMPLETED" and len(model.calls) == 1
def test_oversized_original_report_is_rejected_before_saving_partial_archive(archive_workspace):
    service, _ = archive_workspace
    for index in range(160):
        service.store.append_message(session_id="default", channel="room", sender_type="AGENT",
            sender_id="market_analyst", sender_name="受控角色", content="证" * 12_000, request_id=f"large-{index}")
    with pytest.raises(StrategyWorkspaceError, match="REPORT_TOO_LARGE"):
        save(service, "DISCUSSION")
    assert service.catalogue()["archive_count"] == 0 and len(service.store.messages()) == 160


def verify_archive_owner(service, *, expected_binding=True):
    expected = (
        ResearchArchives.profile_binding_for_path(service.store.profile)
        if expected_binding else None
    )
    uri = f"{service.store.path.resolve().as_uri()}?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        return verify_profile_backup_connection(
            db, expected_profile_binding_hash=expected
        )


def test_archive_cold_verifier_passes_exact_empty_owner_schema(archive_workspace):
    service, _lease = archive_workspace
    service._ensure()
    before = hashlib.sha256(service.store.path.read_bytes()).hexdigest()

    result = verify_archive_owner(service)
    after = hashlib.sha256(service.store.path.read_bytes()).hexdigest()

    assert result["validator_id"] == "ResearchArchives.backup_connection/1"
    assert result["schema_id"] == "AQN-SQLITE-OWNER-SCHEMA/RESEARCH-ARCHIVES/1"
    assert result["result"] == "PASS"
    assert result["detail_code"] is None
    assert result["facts"]["schema_result"] == "PASS"
    assert result["facts"]["row_integrity_result"] == "PASS"
    assert result["facts"]["archive_count"] == 0
    assert result["facts"]["profile_binding_result"] == "PASS"
    assert after == before


def test_archive_cold_verifier_rejects_extra_owner_schema_objects(archive_workspace):
    service, _lease = archive_workspace
    service._ensure()
    with closing(sqlite3.connect(service.store.path)) as db:
        db.execute("CREATE INDEX research_archive_unclassified_idx ON research_archives(archive_id)")
        db.commit()

    result = verify_archive_owner(service)

    assert result["result"] == "FAIL"
    assert result["detail_code"] == "PROFILE_BACKUP_ARCHIVE_SCHEMA_INVALID"
    assert result["facts"]["schema_result"] == "FAIL"


def test_archive_cold_verifier_requires_a_query_only_connection(archive_workspace):
    service, _lease = archive_workspace
    service._ensure()
    with closing(sqlite3.connect(service.store.path)) as db:
        result = verify_profile_backup_connection(
            db,
            expected_profile_binding_hash=ResearchArchives.profile_binding_for_path(service.store.profile),
        )

    assert result["result"] == "UNVERIFIED"
    assert result["detail_code"] == "PROFILE_BACKUP_ARCHIVE_QUERY_ONLY_REQUIRED"


def test_archive_cold_verifier_rejects_malformed_expected_binding(archive_workspace):
    service, _lease = archive_workspace
    service._ensure()
    uri = f"{service.store.path.resolve().as_uri()}?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        result = verify_profile_backup_connection(
            db, expected_profile_binding_hash="not-a-sha256"
        )

    assert result["result"] == "FAIL"
    assert result["detail_code"] == "PROFILE_BACKUP_ARCHIVE_EXPECTED_BINDING_INVALID"


def test_archive_cold_verifier_checks_local_discussion_references(archive_workspace):
    service, _lease = archive_workspace
    message(service.store, "cold-discussion-source", "受控的本地讨论证据")
    save(service, "DISCUSSION", "cold-discussion-save")

    result = verify_archive_owner(service)

    assert result["result"] == "PASS"
    assert result["detail_code"] is None
    assert result["facts"]["schema_result"] == "PASS"
    assert result["facts"]["row_integrity_result"] == "PASS"
    assert result["facts"]["local_reference_count"] == 1
    assert result["facts"]["external_reference_count"] == 0
    assert result["facts"]["request_digest_result"] == "PASS"


def test_archive_cold_verifier_rejects_another_profile_binding(archive_workspace):
    service, _lease = archive_workspace
    message(service.store, "cold-binding-source", "绑定源")
    save(service, "DISCUSSION", "cold-binding-save")
    uri = f"{service.store.path.resolve().as_uri()}?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        result = verify_profile_backup_connection(
            db, expected_profile_binding_hash="0" * 64
        )

    assert result["result"] == "FAIL"
    assert result["detail_code"] == "PROFILE_BACKUP_ARCHIVE_PROFILE_BINDING_MISMATCH"
    assert result["facts"]["profile_binding_result"] == "FAIL"


def test_archive_cold_verifier_binds_command_receipts_to_visibility_versions(archive_workspace):
    service, _lease = archive_workspace
    message(service.store, "cold-command-receipt", "命令回执绑定")
    save(service, "DISCUSSION", "cold-command-save")
    with closing(sqlite3.connect(service.store.path)) as db:
        db.execute("DROP TRIGGER research_archive_commands_no_update")
        raw_receipt, = db.execute(
            "SELECT receipt FROM research_archive_commands WHERE command_key=?",
            ("cold-command-save",),
        ).fetchone()
        receipt = json.loads(raw_receipt)
        receipt["version"] = 99
        encoded = json.dumps(receipt, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        db.execute(
            "UPDATE research_archive_commands SET receipt=?,receipt_digest=? WHERE command_key=?",
            (encoded, digest(receipt), "cold-command-save"),
        )
        db.execute(
            "CREATE TRIGGER research_archive_commands_no_update BEFORE UPDATE ON research_archive_commands "
            "BEGIN SELECT RAISE(ABORT,'RESEARCH_ARCHIVE_APPEND_ONLY'); END"
        )
        db.commit()

    result = verify_archive_owner(service)

    assert result["result"] == "FAIL"
    assert result["detail_code"] == "PROFILE_BACKUP_ARCHIVE_COMMAND_INVALID"


def test_archive_cold_verifier_fails_when_discussion_reference_changes(archive_workspace):
    service, _lease = archive_workspace
    message(service.store, "cold-discussion-change", "原始内容")
    save(service, "DISCUSSION", "cold-discussion-change-save")
    with closing(sqlite3.connect(service.store.path)) as db:
        db.execute(
            "UPDATE strategy_messages SET content=? WHERE request_id=?",
            ("被改写的内容", "cold-discussion-change"),
        )
        db.commit()

    result = verify_archive_owner(service)

    assert result["result"] == "FAIL"
    assert result["detail_code"] == "PROFILE_BACKUP_ARCHIVE_SOURCE_REFERENCE_MISMATCH"


def test_archive_cold_verifier_leaves_external_owner_references_unverified(archive_workspace):
    service, lease = archive_workspace
    team = TeamRecordStore(lease.profile_root, profile_lease=lease)
    team.put_role(_role_record())
    team.put_run(_run_record())
    save(service, "TEAM", "cold-team-save")

    result = verify_archive_owner(service)

    assert result["result"] == "UNVERIFIED"
    assert result["detail_code"] == "PROFILE_BACKUP_ARCHIVE_EXTERNAL_SOURCE_REFERENCE_UNVERIFIED"
    assert result["facts"]["external_reference_count"] == 2
    assert result["facts"]["reference_result"] == "UNVERIFIED"
    assert result["facts"]["request_digest_result"] == "PASS"


def test_archive_cold_verifier_recomputes_stored_request_digest(archive_workspace):
    service, _lease = archive_workspace
    message(service.store, "cold-request-digest", "命令摘要重算")
    save(service, "DISCUSSION", "cold-request-digest-save")
    with closing(sqlite3.connect(service.store.path)) as db:
        db.execute("DROP TRIGGER research_archive_commands_no_update")
        db.execute(
            "UPDATE research_archive_commands SET request_digest=? WHERE command_key=?",
            ("0" * 64, "cold-request-digest-save"),
        )
        db.execute(
            "CREATE TRIGGER research_archive_commands_no_update BEFORE UPDATE ON research_archive_commands "
            "BEGIN SELECT RAISE(ABORT,'RESEARCH_ARCHIVE_APPEND_ONLY'); END"
        )
        db.commit()

    result = verify_archive_owner(service)

    assert result["result"] == "FAIL"
    assert result["detail_code"] == "PROFILE_BACKUP_ARCHIVE_COMMAND_REQUEST_DIGEST_MISMATCH"
