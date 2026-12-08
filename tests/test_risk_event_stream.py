"""RiskEventStream 单元测试（T06 验收：append/白名单/脱敏截断/增量/各筛选/limit 封顶）。

运行：.venv/Scripts/python.exe -m pytest tests/test_risk_event_stream.py -o addopts="" -q
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import sys
import threading
from types import MappingProxyType
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from aq_next.execution.risk_event_stream import (  # noqa: E402
    EVENT_TYPES,
    MAX_TEXT_LENGTH,
    PAYLOAD_WHITELIST,
    RESULT_FILTERS,
    RiskEventStream,
    RiskEventStreamError,
)

import pytest  # noqa: E402

# 可信固定时钟（ISO8601 UTC 断言用）
_FIXED_NOW = datetime(2026, 9, 30, 1, 23, 45, tzinfo=timezone.utc)
_DAY = "2026-09-30"


def _stream(isolated_profile_lease_factory, tmp_path: Path) -> RiskEventStream:
    return RiskEventStream(tmp_path / "paper-risk.sqlite3", clock=lambda: _FIXED_NOW, profile_lease=isolated_profile_lease_factory((tmp_path / "paper-risk.sqlite3").parent))


def _append(stream: RiskEventStream, event_type: str, payload: dict, **kw) -> dict:
    kw.setdefault("trading_day", _DAY)
    kw.setdefault("account_id", "paper-uat-1")
    return stream.append_event("test-source", kw.pop("source_seq", None), event_type, payload=payload, **kw)


def test_v8_owner_row_recomputes_event_semantics_and_rejects_projection_tamper(
    isolated_profile_lease_factory, tmp_path: Path,
):
    """CONTROLLED component row check; it does not qualify an all-owner V8 cut."""
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    _append(stream, "RISK_EVALUATED", {
        "risk_policy_version": 1, "outcome": "PASS", "codes": [],
    }, source_seq=1, digest="a" * 64)
    stream.advance_projection(
        "test-source",
        {"seq": 0, "digest": None},
        {"seq": 1, "digest": "a" * 64},
    )
    lease = stream._profile_lease
    expected_account_id = "paper-uat-1"
    cold_root = tmp_path / "cold-copy"
    cold_root.mkdir()
    cold_path = cold_root / "paper-risk.sqlite3"
    with lease.snapshot_barrier() as cut:
        source_row = stream.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id=expected_account_id,
        )
        shutil.copy2(stream.path, cold_path)
        root_identity = stream._profile_backup_v8_root_identity(lease)

    cold_row = RiskEventStream.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=cold_path,
        expected_account_id=expected_account_id,
        source_root_identity=MappingProxyType(root_identity),
        profile_lease_generation=cut.generation,
    )
    assert cold_row == source_row
    sidecar = Path(str(cold_path) + "-wal")
    sidecar.write_bytes(b"untracked wal sidecar")
    with pytest.raises(RiskEventStreamError, match="PROFILE_BACKUP_RISK_EVENT_SIDECAR_UNVERIFIED"):
        RiskEventStream.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_path,
            expected_account_id=expected_account_id,
            source_root_identity=root_identity,
            profile_lease_generation=cut.generation,
        )
    sidecar.unlink()
    assert source_row["owner_id"] == "RiskEventStream"
    assert source_row["owned_paths"] == ["paper-risk.sqlite3"]

    tampered_root = cold_root / "tampered"
    tampered_root.mkdir()
    tampered = tampered_root / "paper-risk.sqlite3"
    shutil.copy2(cold_path, tampered)
    with sqlite3.connect(tampered) as db:
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        db.execute("PRAGMA journal_mode=DELETE")
        db.execute("UPDATE risk_events SET payload_json='{}'")
    assert not any(Path(str(tampered) + suffix).exists()
                   for suffix in ("-journal", "-wal", "-shm"))
    with pytest.raises(RiskEventStreamError):
        RiskEventStream.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=tampered,
            expected_account_id=expected_account_id,
            source_root_identity=root_identity,
            profile_lease_generation=cut.generation,
        )


def test_event_semantic_projection_matches_immutable_copy(
    isolated_profile_lease_factory, tmp_path: Path,
):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    _append(stream, "RISK_EVALUATED", {
        "risk_policy_version": 1, "outcome": "PASS", "codes": [],
    }, source_seq=1, digest="a" * 64)
    stream.advance_projection(
        "test-source",
        {"seq": 0, "digest": None},
        {"seq": 1, "digest": "a" * 64},
    )
    lease = stream._profile_lease
    cold_root = tmp_path.parent / f"{tmp_path.name}-event-semantic-projection"
    cold_root.mkdir()
    cold_path = cold_root / "paper-risk.sqlite3"

    with lease.snapshot_barrier() as cut:
        source = stream.capture_profile_backup_v8_owner_semantic_projection(
            expected_account_id="paper-uat-1",
            target_snapshot_cut=cut,
        )
        shutil.copy2(stream.path, cold_path)
        root_identity = stream._profile_backup_v8_root_identity(lease)

    cold = RiskEventStream.recompute_profile_backup_v8_owner_semantic_projection(
        cold_owned_path=cold_path,
        expected_account_id="paper-uat-1",
        source_root_identity=MappingProxyType(root_identity),
        profile_lease_generation=cut.generation,
    )
    assert source == cold
    payload = source["semantic_payload"]
    assert len(payload["risk_events"]) == 1
    assert len(payload["event_projection_cursors"]) == 1
    assert payload["risk_events"][0]["payload_json"]


def test_v8_owner_row_proves_file_absence_and_rejects_sidecars(
    isolated_profile_lease_factory, tmp_path: Path,
):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    lease = stream._profile_lease
    expected_account_id = "paper-uat-1"
    cold_root = tmp_path / "cold-absent-risk-events"
    cold_root.mkdir()
    cold_path = cold_root / "paper-risk.sqlite3"
    assert not stream.path.exists()
    with lease.snapshot_barrier() as cut:
        source_row = stream.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id=expected_account_id,
        )
        root_identity = stream._profile_backup_v8_root_identity(lease)

    cold_row = RiskEventStream.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=cold_path,
        expected_account_id=expected_account_id,
        source_root_identity=root_identity,
        profile_lease_generation=cut.generation,
    )
    record = {
        "schema_id": "RiskEventStream.semantic-events/1",
        "owner_id": "RiskEventStream",
        "disposition": "NOT_INITIALIZED",
        "absence_kind": "FILE_ABSENT",
        "owned_path": "paper-risk.sqlite3",
        "account_id": expected_account_id,
        "source_root_identity": root_identity,
        "profile_lease_generation": cut.generation,
    }
    expected_row = {
        "owner_id": "RiskEventStream",
        "schema_id": "RiskEventStream.semantic-events/1",
        "schema_version": 1,
        "owned_paths": [],
        "disposition": "NOT_INITIALIZED",
        "head_sha256": hashlib.sha256(json.dumps(
            record, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")).hexdigest(),
        "validation_result": "PASS",
    }
    assert source_row == cold_row == expected_row
    assert not stream.path.exists() and not cold_path.exists()
    for suffix in ("-journal", "-wal", "-shm"):
        source_sidecar = Path(str(stream.path) + suffix)
        source_sidecar.write_bytes(b"sidecar-only")
        try:
            with lease.snapshot_barrier() as sidecar_cut:
                with pytest.raises(RiskEventStreamError):
                    stream.capture_profile_backup_v8_cut_owner_row(
                        snapshot_cut=sidecar_cut, expected_account_id=expected_account_id,
                    )
        finally:
            source_sidecar.unlink(missing_ok=True)
        cold_sidecar = Path(str(cold_path) + suffix)
        cold_sidecar.write_bytes(b"sidecar-only")
        try:
            with pytest.raises(RiskEventStreamError):
                RiskEventStream.recompute_profile_backup_v8_cut_owner_row(
                    cold_owned_path=cold_path,
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=cut.generation,
                )
        finally:
            cold_sidecar.unlink(missing_ok=True)


def test_event_owner_proves_shared_namespace_absence_from_v8_schema2(
    isolated_profile_lease_factory, tmp_path: Path,
):
    from contextlib import closing
    from aq_next.execution.risk_policy_store import RiskPolicyStore

    stream = _stream(isolated_profile_lease_factory, tmp_path)
    lease = stream._profile_lease
    policy = RiskPolicyStore(stream.path, profile_lease=lease)
    policy._ensure_schema_initialized()
    cold_root = tmp_path / "cold-shared-event-absent"
    cold_root.mkdir()
    cold_path = cold_root / "paper-risk.sqlite3"

    with lease.snapshot_barrier() as cut:
        source_projection = stream.capture_profile_backup_v8_owner_semantic_projection(
            expected_account_id="paper-uat-1",
            target_snapshot_cut=cut,
        )
        source_row = stream.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id="paper-uat-1",
        )
        root_identity = stream._profile_backup_v8_root_identity(lease)
        with closing(sqlite3.connect(stream.path.as_uri() + "?mode=ro", uri=True)) as source:
            with closing(sqlite3.connect(cold_path)) as target:
                source.backup(target)

    cold_projection = RiskEventStream.recompute_profile_backup_v8_owner_semantic_projection(
        cold_owned_path=cold_path,
        expected_account_id="paper-uat-1",
        source_root_identity=root_identity,
        profile_lease_generation=cut.generation,
    )
    cold_row = RiskEventStream.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=cold_path,
        expected_account_id="paper-uat-1",
        source_root_identity=root_identity,
        profile_lease_generation=cut.generation,
    )
    assert source_projection == cold_projection
    assert source_row == cold_row == source_projection["owner_row"]
    assert source_projection["disposition"] == "NOT_INITIALIZED"
    assert source_projection["absence_kind"] == "SHARED_NAMESPACE_ABSENT"
    assert source_row["owned_paths"] == ["paper-risk.sqlite3"]
    witness = source_projection["semantic_payload"]["namespace_witness"]
    assert witness["validator_id"] == "SQLiteOwnerSchema/2"
    assert witness["owner_namespace_states"]["RiskPolicyStore"] == "PRESENT"
    assert witness["owner_namespace_states"]["RiskEventStream"] == "SHARED_NAMESPACE_ABSENT"
    assert len(witness["schema_validation_sha256"]) == 64


# ---------------------------------------------------------------------------
# 1. append 基线：DDL/主键单调/时间戳/错误校验
# ---------------------------------------------------------------------------


def test_append_basic_and_monotonic_event_id(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    first = _append(stream, "RISK_EVALUATED", {"risk_policy_version": 1, "outcome": "PASS", "codes": []})
    second = _append(stream, "RISK_EVALUATED", {"risk_policy_version": 1, "outcome": "REJECT", "codes": ["R1"]})
    assert first["event_id"] >= 1 and second["event_id"] == first["event_id"] + 1
    assert stream.appended_count == 2
    page = stream.query()
    assert page["events"][0]["ts"] == "2026-09-30T01:23:45Z"  # ISO8601 UTC（可信时钟）
    assert page["latest_event_id"] == second["event_id"]
    assert page["events"][0]["trading_day"] == _DAY
    # account_id 落库（任务列清单要求，PLAN DDL 未列——最小偏离已报告）
    with sqlite3.connect(stream.path) as db:
        row = db.execute("SELECT account_id FROM risk_events WHERE event_id = ?", (first["event_id"],)).fetchone()
    assert row[0] == "paper-uat-1"


def test_append_rejects_unknown_type_severity_day(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    with pytest.raises(RiskEventStreamError) as ei:
        _append(stream, "NOT_IN_VOCABULARY", {})
    assert ei.value.code == "EVENT_TYPE_INVALID"
    with pytest.raises(RiskEventStreamError) as ei:
        _append(stream, "RISK_EVALUATED", {}, severity="TRACE")
    assert ei.value.code == "EVENT_SEVERITY_INVALID"
    with pytest.raises(RiskEventStreamError) as ei:
        _append(stream, "RISK_EVALUATED", {}, trading_day="2026/09/30")
    assert ei.value.code == "EVENT_TRADING_DAY_INVALID"
    with pytest.raises(RiskEventStreamError) as ei:
        _append(stream, "RISK_EVALUATED", {}, account_id="")
    assert ei.value.code == "EVENT_ACCOUNT_INVALID"
    # 词表 26 型逐字对齐 PLAN
    assert len(EVENT_TYPES) == 26
    assert set(PAYLOAD_WHITELIST) == set(EVENT_TYPES)


# ---------------------------------------------------------------------------
# 2. (source, source_seq) 去重：重放不重复入库，返回首次结果
# ---------------------------------------------------------------------------


def test_dedup_same_source_seq_returns_first_result(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    first = _append(stream, "SCHEDULE_TASK_STARTED",
                    {"task_key": "round-20260930-1", "trading_day": _DAY, "strategy_version": "v7"},
                    source_seq=41, task_key="round-20260930-1")
    replay = _append(stream, "SCHEDULE_TASK_STARTED",
                     {"task_key": "round-20260930-1", "trading_day": _DAY, "strategy_version": "v7"},
                     source_seq=41, task_key="round-20260930-1")
    assert first["deduplicated"] is False
    assert replay["event_id"] == first["event_id"] and replay["deduplicated"] is True
    assert stream.deduplicated_count == 1 and stream.appended_count == 1
    page = stream.query(event_type="SCHEDULE_TASK_STARTED")
    assert len(page["events"]) == 1
    # source_seq=None 不参与唯一约束，各自成行
    a = _append(stream, "ERROR_RECOVERABLE", {"component": "gate", "recoverable_code": "X", "note": ""})
    b = _append(stream, "ERROR_RECOVERABLE", {"component": "gate", "recoverable_code": "X", "note": ""})
    assert a["event_id"] != b["event_id"]


def test_concurrent_append_same_source_seq_no_duplicate(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    barrier = threading.Barrier(8)
    results: list[dict] = []
    lock = threading.Lock()

    def worker():
        barrier.wait()
        out = _append(stream, "RISK_POLICY_UPDATED",
                      {"policy_version": 2, "base_version": 1, "actor": "USER", "changed_fields": "mode"},
                      source_seq=7)
        with lock:
            results.append(out)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(results) == 8
    assert len({r["event_id"] for r in results}) == 1  # 全部返回首次结果
    with sqlite3.connect(stream.path) as db:
        count = db.execute("SELECT COUNT(*) FROM risk_events").fetchone()[0]
    assert count == 1


# ---------------------------------------------------------------------------
# 3. payload 白名单：外键剥除并计数；凭据类键剥除
# ---------------------------------------------------------------------------


def test_whitelist_drops_unknown_keys_and_counts(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    out = _append(stream, "RISK_EVALUATED",
                  {"risk_policy_version": 3, "outcome": "REJECT", "codes": ["R3"],
                   "rogue_field": "drop-me", "another": 1})
    assert out["event_id"] >= 1
    assert out["dropped_keys"] == ["rogue_field", "another"]  # 白名单外键丢弃
    assert stream.dropped_key_count == 2
    view = stream.query(event_type="RISK_EVALUATED")["events"][0]
    assert set(view["payload"]) == {"risk_policy_version", "outcome", "codes"}


def test_whitelist_per_type_required_keys_survive(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    # QUOTA 族的 reservation_key=correlation_id 落点必须保留
    _append(stream, "QUOTA_RESERVATION_REJECTED",
            {"round_key": "round-1", "reservation_key": "intent-abc", "symbol": "600519",
             "side": "BUY", "qty": 100, "amount": "170000.00", "used_buy": 0, "used_sell": 0,
             "used_total": 0, "orders_used": 1, "caps": {"max_qty": 100}, "codes": ["R3"]})
    _append(stream, "ORDER_REPLACED",
            {"order_key": "ord-2", "reservation_key": "intent-abc", "instrument_id": "600519",
             "side": "BUY", "quantity": 100, "limit_price": "1700.00", "decision_key": "dec-1",
             "replaced_order_key": "ord-1"})
    _append(stream, "LEDGER_TRANSACTION_COMMITTED",
            {"ledger_transaction_id": 12, "command_key": "intent-abc"})
    events = {e["type"]: e["payload"] for e in stream.query(limit=50)["events"]}
    assert events["QUOTA_RESERVATION_REJECTED"]["reservation_key"] == "intent-abc"
    assert events["ORDER_REPLACED"]["replaced_order_key"] == "ord-1"
    assert events["LEDGER_TRANSACTION_COMMITTED"]["command_key"] == "intent-abc"


def test_lifecycle_projection_fields_and_origin_reference_survive_whitelists(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    fill_payload = {
        "fill_key": "fill-1", "order_key": "order-1", "reservation_key": "confirm-1",
        "quantity": 100, "price": "10.00", "fee": "1.00", "order_state": "PARTIALLY_FILLED",
        "filled_quantity": 100, "remaining_quantity": 100, "cumulative_gross": "1000.00",
        "cumulative_fees": "1.00", "fee_lines": {"commission": "1.00"},
        "cumulative_fee_lines": {"commission": "1.00"},
    }
    cancel_payload = {
        "order_key": "order-1", "reservation_key": "cancel-1", "instrument_id": "600000.SH",
        "side": "BUY", "quantity": 200, "limit_price": "10.00", "decision_key": "decision-1",
        "filled_quantity": 100, "remaining_quantity": 0, "cancelled_quantity": 100,
        "cumulative_fees": "1.00", "cumulative_fee_lines": {"commission": "1.00"},
        "terminal_order_state": "CANCELLED", "terminal_as_of_seq": 12,
        "terminal_as_of_digest": "a" * 64,
    }
    replace_payload = {
        "order_key": "order-2", "reservation_key": "replace-1", "instrument_id": "600000.SH",
        "side": "BUY", "quantity": 100, "limit_price": "10.00", "decision_key": "decision-1",
        "replaced_order_key": "order-1", "replaced_order_filled_quantity": 100,
        "replaced_order_remaining_quantity": 0, "replaced_order_cancelled_quantity": 100,
        "replaced_order_cumulative_fees": "1.00",
        "replaced_order_cumulative_fee_lines": {"commission": "1.00"},
        "terminal_order_state": "REPLACED", "terminal_as_of_seq": 12,
        "terminal_as_of_digest": "c" * 64,
    }
    commit_payload = {
        "ledger_transaction_id": "11", "command_key": "confirm-1", "durability_status": "VERIFIED",
        "receipt_state": "PARTIALLY_FILLED", "durability_observation_seq": 12,
    }
    origin_ref = {"account_id": "paper-uat-1", "correlation_id": "confirm-1",
                  "command_origin_digest": "b" * 64}
    _append(stream, "FILL_RECORDED", fill_payload, source_seq=101, references=origin_ref)
    _append(stream, "ORDER_CANCELED", cancel_payload, source_seq=102, references=origin_ref)
    _append(stream, "ORDER_REPLACED", replace_payload, source_seq=103, references=origin_ref)
    _append(stream, "LEDGER_TRANSACTION_COMMITTED", commit_payload, source_seq=104, references=origin_ref)

    events = {event["type"]: event for event in stream.query(limit=20)["events"]}
    assert events["FILL_RECORDED"]["payload"] == fill_payload
    assert events["ORDER_CANCELED"]["payload"] == cancel_payload
    assert events["ORDER_REPLACED"]["payload"] == replace_payload
    assert events["LEDGER_TRANSACTION_COMMITTED"]["payload"] == commit_payload
    assert events["FILL_RECORDED"]["references"]["command_origin_digest"] == "b" * 64


# ---------------------------------------------------------------------------
# 4. 脱敏：密钥键剥除 / 密钥值改写 / 模型输出 ≤512 截断 / 控制字符 / HTML 转义
# ---------------------------------------------------------------------------


def test_sanitize_secret_keys_and_values(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    _append(stream, "ERROR_RECOVERABLE",
            {"component": "provider", "recoverable_code": "AUTH", "note": "boom",
             "api_key": "sk-should-never-be-stored", "authorization": "Bearer abc"})
    payload = stream.query(event_type="ERROR_RECOVERABLE")["events"][0]["payload"]
    assert "api_key" not in payload and "authorization" not in payload
    assert payload["note"] == "boom"
    assert stream.dropped_key_count >= 2


def test_sanitize_model_output_truncated_to_512(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    long_text = "研" * (MAX_TEXT_LENGTH + 500)
    _append(stream, "RISK_PROMPT_INJECTION_BLOCKED",
            {"source_kind": "MODEL_OUTPUT", "directive_preview": long_text,
             "action_taken": "BLOCKED"})
    payload = stream.query(event_type="RISK_PROMPT_INJECTION_BLOCKED")["events"][0]["payload"]
    preview = payload["directive_preview"]
    assert len(preview) == MAX_TEXT_LENGTH
    assert preview.endswith("…") and stream.truncated_value_count == 1


def test_sanitize_secret_value_redacted_and_controls_stripped(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    _append(stream, "ERROR_RECOVERABLE",
            {"component": "c", "recoverable_code": "X",
             "note": "leak sk-abcdefghijklmnopqrstatus tail\x00\x07<script>"})
    note = stream.query(event_type="ERROR_RECOVERABLE")["events"][0]["payload"]["note"]
    assert "sk-abcdefghijklmnopqrstatus" not in note  # 疑似密钥值整段改写
    assert "[REDACTED]" in note
    assert "\x00" not in note and "\x07" not in note  # 控制字符剥除
    assert "<script>" not in note  # HTML 转义（textContent 注入面）


# ---------------------------------------------------------------------------
# 5. query 增量：since 游标 / next_since / has_more / latest_event_id
# ---------------------------------------------------------------------------


def _seed_events(stream: RiskEventStream, count: int) -> list[int]:
    ids = []
    for i in range(count):
        out = _append(stream, "RISK_EVALUATED",
                      {"risk_policy_version": 1, "outcome": "PASS" if i % 2 else "REJECT",
                       "codes": []},
                      source_seq=i)
        ids.append(out["event_id"])
    return ids


def test_query_incremental_since_cursor(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    ids = _seed_events(stream, 6)
    page1 = stream.query(limit=4)
    assert [e["event_id"] for e in page1["events"]] == ids[:4]
    assert page1["has_more"] is True
    assert page1["next_since"] == ids[3]
    assert page1["latest_event_id"] == ids[-1]
    page2 = stream.query(since_event_id=page1["next_since"], limit=4)
    assert [e["event_id"] for e in page2["events"]] == ids[4:]
    assert page2["has_more"] is False
    assert page2["next_since"] is None
    # 无新事件时补拉为空且游标语义稳定
    tail = stream.query(since_event_id=ids[-1])
    assert tail["events"] == [] and tail["has_more"] is False


def test_query_latest_event_id_reflects_writes_from_other_source(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    _seed_events(stream, 2)
    page = stream.query(limit=10)
    assert page["has_more"] is False
    newest = _append(stream, "RISK_EVALUATED",
                     {"risk_policy_version": 1, "outcome": "PASS", "codes": []},
                     source_seq=999)
    again = stream.query(since_event_id=page["latest_event_id"])
    assert [e["event_id"] for e in again["events"]] == [newest["event_id"]]
    assert again["latest_event_id"] == newest["event_id"]


# ---------------------------------------------------------------------------
# 6. 筛选：event_type / symbol / round_key / task_key / role / result / severity
# ---------------------------------------------------------------------------


def test_filter_by_type_symbol_round_task_severity(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    _append(stream, "ORDER_SUBMITTED",
            {"order_key": "o1", "reservation_key": "r1", "instrument_id": "600519",
             "side": "BUY", "quantity": 100, "limit_price": "1700.00", "decision_key": "d1"},
            symbol="600519", round_key="round-a", task_key="round-a", severity="INFO")
    _append(stream, "ORDER_REJECTED",
            {"order_key": "o2", "reservation_key": "r2", "instrument_id": "000001",
             "side": "SELL", "quantity": 200, "limit_price": "10.50", "decision_key": "d2",
             "codes": ["RISK_LOCK_ACTIVE"]},
            symbol="000001", round_key="round-b", task_key="round-b", severity="BLOCK")
    assert [e["event_id"] for e in stream.query(event_type="ORDER_SUBMITTED")["events"]][0] >= 1
    assert len(stream.query(event_type="ORDER_SUBMITTED")["events"]) == 1
    assert len(stream.query(symbol="600519")["events"]) == 1
    assert len(stream.query(instrument_id="000001")["events"]) == 1  # instrument_id 同 symbol 列
    assert len(stream.query(round_key="round-a")["events"]) == 1
    assert len(stream.query(task_key="round-b")["events"]) == 1
    assert len(stream.query(severity="BLOCK")["events"]) == 1
    # 组合筛选
    both = stream.query(event_type="ORDER_REJECTED", symbol="000001", severity="BLOCK")
    assert len(both["events"]) == 1
    assert both["events"][0]["payload"]["codes"] == ["RISK_LOCK_ACTIVE"]
    # 空结果
    assert stream.query(symbol="300750")["events"] == []
    # 非法筛选键 fail-closed
    from aq_next.execution.risk_event_stream import RiskEventStreamError
    with pytest.raises(RiskEventStreamError):
        stream.query(filters={"nonsense": "x"})


def test_filter_by_role_across_role_view_and_decision(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    _append(stream, "RESEARCH_ROLE_VIEW",
            {"snapshot_id": "s-1", "role": "BULL", "stance": "LONG", "summary": "放量突破"})
    _append(stream, "RESEARCH_ROLE_VIEW",
            {"snapshot_id": "s-1", "role": "BEAR", "stance": "SHORT", "summary": "高位背离"})
    _append(stream, "DECISION_PRODUCED",
            {"decision_id": "d-9", "snapshot_id": "s-1", "strategy_version": "v1",
             "decision": "HOLD", "roles": ["BULL", "BEAR"], "conclusion": "分歧大"})
    bulls = stream.query(role="BULL")["events"]
    assert len(bulls) == 2  # RESEARCH_ROLE_VIEW.role + DECISION_PRODUCED.roles 数组
    bears = stream.query(role="BEAR")["events"]
    assert len(bears) == 2
    empty = stream.query(role="OWLCITY")["events"]
    assert empty == []


def test_filter_by_result_mapping(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    _append(stream, "RISK_EVALUATED", {"risk_policy_version": 1, "outcome": "PASS", "codes": []})
    _append(stream, "RISK_EVALUATED", {"decision_id": "d1", "risk_policy_version": 2,
                                       "outcome": "REJECT", "codes": ["R7"]})
    _append(stream, "SCHEDULE_TASK_FINISHED",
            {"task_key": "t1", "status": "FINISHED", "hold": True, "hold_reason": "分歧"})
    _append(stream, "SCHEDULE_TASK_FINISHED",
            {"task_key": "t2", "status": "FINISHED", "hold": False})
    _append(stream, "SETTLEMENT_COMPLETED", {"round_key": "t1", "review_note": "ok"})
    _append(stream, "ERROR_RECOVERABLE", {"component": "fill", "recoverable_code": "NET", "note": ""})
    def ids_of(result):
        return [e["event_id"] for e in stream.query(result=result)["events"]]
    assert len(ids_of("PASS")) == 1
    assert len(ids_of("REJECT")) == 1
    assert len(ids_of("HOLD")) == 1   # hold=true 仅一TASK_FINISHED
    assert len(ids_of("SETTLED")) == 1
    assert len(ids_of("FAILED")) == 1
    assert RESULT_FILTERS == {"PASS", "REJECT", "HOLD", "SETTLED", "FAILED"}
    from aq_next.execution.risk_event_stream import RiskEventStreamError
    with pytest.raises(RiskEventStreamError):
        stream.query(result="MAYBE")


# ---------------------------------------------------------------------------
# 7. limit 封顶与非法参数
# ---------------------------------------------------------------------------


def test_limit_default_capped_and_invalid(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    _seed_events(stream, 5)
    assert len(stream.query()["events"]) == 5  # 默认 limit=200
    assert len(stream.query(limit=3)["events"]) == 3
    # 超上限封顶为 200
    with patch("aq_next.execution.risk_event_stream._MAX_LIMIT", 3):
        assert len(stream.query(limit=9999)["events"]) == 3
    from aq_next.execution.risk_event_stream import RiskEventStreamError
    with pytest.raises(RiskEventStreamError):
        stream.query(limit=0)
    with pytest.raises(RiskEventStreamError):
        stream.query(limit=-5)
    with pytest.raises(RiskEventStreamError):
        stream.query(since_event_id=-1)


def test_events_order_is_ascending_event_id(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    _seed_events(stream, 12)
    page = stream.query(limit=200)
    ids = [e["event_id"] for e in page["events"]]
    assert ids == sorted(ids)


# ---------------------------------------------------------------------------
# 8. 归档预留接口签名（首版不清理）
# ---------------------------------------------------------------------------


def test_archive_before_reserved_signature(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    with pytest.raises(NotImplementedError):
        stream.archive_before("2026-01-01")
    # 首版不清理：数据原样保留
    _seed_events(stream, 2)
    assert len(stream.query()["events"]) == 2


# ---------------------------------------------------------------------------
# 9. 线程安全：单实例多线程并发 append + query 不串行损坏
# ---------------------------------------------------------------------------


def test_concurrent_appends_and_queries(isolated_profile_lease_factory, tmp_path):
    stream = _stream(isolated_profile_lease_factory, tmp_path)
    barrier = threading.Barrier(12)
    errors: list[Exception] = []

    def writer(i: int):
        try:
            barrier.wait()
            for j in range(5):
                _append(stream, "RISK_EVALUATED",
                        {"risk_policy_version": 1, "outcome": "PASS", "codes": []},
                        source_seq=i * 100 + j)
        except Exception as exc:  # pragma: no cover - 仅失败时进入
            errors.append(exc)

    def reader():
        try:
            barrier.wait()
            for _ in range(5):
                page = stream.query(limit=50)
                ids = [e["event_id"] for e in page["events"]]
                assert ids == sorted(ids)
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=writer, args=(i,)) for i in range(6)]
    threads += [threading.Thread(target=reader) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    assert stream.appended_count == 30
    assert len(stream.query(limit=200)["events"]) == 30
    # payload_json 全部可解析且为白名单内键
    with sqlite3.connect(stream.path) as db:
        for (payload_json,) in db.execute("SELECT payload_json FROM risk_events"):
            assert set(json.loads(payload_json)) <= {"risk_policy_version", "outcome", "codes"}
