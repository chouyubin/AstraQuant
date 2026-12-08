"""Append-only MCP tool-call record store."""

from __future__ import annotations

from pathlib import Path

import pytest

from aq_next.research.tool_records import (
    IMMUTABILITY_VIOLATION,
    ToolCallRecord,
    ToolRecordStore,
)
from aq_next.persistence.profile_lease import ProfileLeaseError


def _record(**overrides) -> ToolCallRecord:
    base = dict(
        record_id="TOOLRUN-x-read_quote",
        run_id="TOOLRUN-x",
        task_id="t1",
        role_id="market_analyst",
        turn=1,
        server_id="local-quotes",
        tool_name="read_quote",
        arguments_digest="a" * 64,
        result_digest="b" * 64,
        result_bytes=42,
        truncated=False,
        status="OK",
        error=None,
        model_request_id="req-1",
        tool_request_id="tool-1",
        created_at="2026-09-18T10:00:00+08:00",
    )
    base.update(overrides)
    return ToolCallRecord(**base)


def test_put_is_idempotent(tmp_path: Path, isolated_profile_lease_factory) -> None:
    lease = isolated_profile_lease_factory(tmp_path)
    store = ToolRecordStore(tmp_path, profile_lease=lease)
    record = _record()
    assert store.put(record) == record
    assert store.put(record) == record
    assert len(store.list()) == 1


def test_put_rejects_immutable_conflict(tmp_path: Path, isolated_profile_lease_factory) -> None:
    lease = isolated_profile_lease_factory(tmp_path)
    store = ToolRecordStore(tmp_path, profile_lease=lease)
    store.put(_record())
    with pytest.raises(ValueError) as error:
        store.put(_record(status="ERROR"))
    assert IMMUTABILITY_VIOLATION in str(error.value)


def test_list_is_ordered_and_filterable(tmp_path: Path, isolated_profile_lease_factory) -> None:
    lease = isolated_profile_lease_factory(tmp_path)
    store = ToolRecordStore(tmp_path, profile_lease=lease)
    store.put(_record(record_id="TOOL-b", run_id="RUN-b", created_at="2026-09-18T10:05:00+08:00"))
    store.put(_record(record_id="TOOL-a", run_id="RUN-a", created_at="2026-09-18T10:02:00+08:00"))
    assert [row["record_id"] for row in store.list()] == ["TOOL-a", "TOOL-b"]
    assert [row["record_id"] for row in store.list("RUN-a")] == ["TOOL-a"]


def test_store_survives_reopen(tmp_path: Path, isolated_profile_lease_factory) -> None:
    lease = isolated_profile_lease_factory(tmp_path)
    ToolRecordStore(tmp_path, profile_lease=lease).put(_record())
    reopened = ToolRecordStore(tmp_path, profile_lease=lease)
    assert reopened.list()[0]["record_id"] == "TOOLRUN-x-read_quote"


def test_missing_store_lists_empty(tmp_path: Path, isolated_profile_lease_factory) -> None:
    profile = tmp_path / "never-written"
    lease = isolated_profile_lease_factory(profile)
    assert ToolRecordStore(profile, profile_lease=lease).list() == ()


def test_store_requires_exact_same_root_lease(tmp_path: Path, isolated_profile_lease_factory) -> None:
    lease = isolated_profile_lease_factory(tmp_path / "one")
    with pytest.raises(TypeError):
        ToolRecordStore(tmp_path / "one")  # type: ignore[call-arg]
    with pytest.raises(ProfileLeaseError) as error:
        ToolRecordStore(tmp_path / "two", profile_lease=lease)
    assert getattr(error.value, "code", None) == "PROFILE_STORE_PATH_INVALID"


def test_put_is_rejected_during_snapshot_barrier(tmp_path: Path, isolated_profile_lease_factory) -> None:
    lease = isolated_profile_lease_factory(tmp_path)
    store = ToolRecordStore(tmp_path, profile_lease=lease)
    with lease.snapshot_barrier():
        with pytest.raises(ProfileLeaseError) as error:
            store.put(_record())
    assert getattr(error.value, "code", None) == "PROFILE_SNAPSHOT_BUSY"
