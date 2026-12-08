"""SOURCE-only additional /8 recovery and deadline boundary cases.

These cases reuse the existing controlled phase fixture and original Ledger,
Runtime, Session, and ProfileLease. They do not edit persistent SQLite bytes or
claim production provider qualification.
"""
from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal
import hashlib
from pathlib import Path

import pytest

from aq_next.paper_application import _expiry_command_key
from aq_next.runtime import ApplicationRuntimeError
from test_paper_phase_typed_worker_v1 import (
    _close_worker_profile,
    _command_rows,
    _confirmation_rows,
    _worker_profile,
)


def _sqlite_persistent_hashes(path: Path) -> tuple[tuple[str, str], ...]:
    """Hash durable DB/journal files, excluding transient shared-memory state."""
    result = []
    for suffix in ("", "-wal", "-journal"):
        candidate = Path(str(path) + suffix)
        if candidate.exists():
            result.append((suffix or "database", hashlib.sha256(candidate.read_bytes()).hexdigest()))
    return tuple(result)


def _persistent_state(env, command_key):
    metadata, session_rows = env["session"].load()
    return {
        "ledger": env["store"].snapshot(),
        "commands": _command_rows(env["store"]),
        "session_metadata": metadata,
        "session_rows": session_rows,
        "provisional_anchor": env["session"].provisional_ledger_anchor(),
        "ledger_files": _sqlite_persistent_hashes(env["store"].path),
        "session_files": _sqlite_persistent_hashes(env["session"].path),
        "confirmation_rows": _confirmation_rows(env["session"], command_key),
    }


def test_changed_cached_resolution_stays_unknown_then_original_resolution_replays(
    tmp_path, monkeypatch,
):
    env = _worker_profile(tmp_path, monkeypatch, source_volume=1000)
    runtime = env["runtime"]
    original_confirm = runtime.confirm_phase
    original_read_ledger = runtime.read_ledger
    confirm_calls = []
    read_attempts = []
    retained = None
    original_request = None
    original_terms_digest = None

    def track_read_ledger():
        read_attempts.append("read")
        return original_read_ledger()

    monkeypatch.setattr(runtime, "read_ledger", track_read_ledger)

    def lose_first_outer_response(*, command_key, order_id, resolution):
        # Record the attempted call before delegating: on a changed-resolution
        # conflict the original Runtime is expected to raise before returning.
        call = [command_key, order_id, resolution, None]
        confirm_calls.append(call)
        receipt = original_confirm(
            command_key=command_key, order_id=order_id, resolution=resolution,
        )
        call[3] = receipt
        if len(confirm_calls) == 1:
            assert len(_confirmation_rows(env["session"], command_key)) == 1
            raise ApplicationRuntimeError(
                "CONFIRM_RESULT_UNKNOWN",
                "controlled outer response loss after durable original confirmation",
            )
        return receipt

    monkeypatch.setattr(runtime, "confirm_phase", lose_first_outer_response)
    initial = env["store"].snapshot()
    try:
        with pytest.raises(ApplicationRuntimeError) as first_error:
            env["app"]._process_pending_fills()
        assert first_error.value.code == "CONFIRM_RESULT_UNKNOWN"
        assert len(confirm_calls) == 1

        first_key, first_order_id, first_resolution, first_receipt = confirm_calls[0]
        assert first_order_id == env["order_id"]
        assert first_resolution is env["resolution"]
        committed_state = env["store"].snapshot()
        committed_order = committed_state["orders"][first_order_id]
        assert committed_order["state"] == "FILLED"
        assert committed_order["fill_progress"]["filled_quantity"] == env["terms"].quantity
        assert committed_state["version"] == initial["version"] + 1
        assert env["store"].command_receipt(first_key)["result"] == first_receipt
        assert len(_confirmation_rows(env["session"], first_key)) == 1

        retained = first_resolution
        original_request = retained.request
        original_terms_digest = retained.terms_digest
        shifted_reading = replace(
            original_request.requested_at,
            lower=original_request.requested_at.lower + timedelta(seconds=1),
            upper=original_request.requested_at.upper + timedelta(seconds=1),
        )
        changed_request = replace(original_request, requested_at=shifted_reading)
        changed_terms_digest = (
            "0" * 64 if original_terms_digest != "0" * 64 else "1" * 64
        )
        assert changed_request.as_dict() != original_request.as_dict()
        assert changed_terms_digest != original_terms_digest

        baseline_state = _persistent_state(env, first_key)
        baseline_read_count = len(read_attempts)
        baseline_clock_calls = env["clock"].calls
        baseline_rights_calls = env["rights"]["calls"]
        baseline_resolver_calls = tuple(env["resolver_calls"])
        baseline_source_clock_calls = tuple(env["source_clock_calls"])

        # In-process frozen-DTO conflict only. Durable Ledger/Session state is
        # untouched; the original values are restored in finally.
        object.__setattr__(retained, "request", changed_request)
        object.__setattr__(retained, "terms_digest", changed_terms_digest)
        env["rights"]["active"] = False
        env["resolver_gate"]["forbid"] = True
        env["clock"].value = "not-a-valid-clock"

        def reject_fresh_ledger_read():
            read_attempts.append("forbidden-read")
            raise AssertionError("typed retry must precede the initial Ledger read")

        monkeypatch.setattr(runtime, "read_ledger", reject_fresh_ledger_read)
        try:
            with pytest.raises(ApplicationRuntimeError) as conflict_error:
                env["app"]._process_pending_fills()
            assert conflict_error.value.code == "CONFIRM_RESULT_UNKNOWN"
            assert len(confirm_calls) == 2
            assert confirm_calls[1][0] == first_key
            assert confirm_calls[1][1] == first_order_id
            assert confirm_calls[1][2] is retained
            assert len(read_attempts) == baseline_read_count
            assert env["clock"].calls == baseline_clock_calls
            assert env["rights"]["calls"] == baseline_rights_calls
            assert tuple(env["resolver_calls"]) == baseline_resolver_calls
            assert tuple(env["source_clock_calls"]) == baseline_source_clock_calls
            assert _persistent_state(env, first_key) == baseline_state
        finally:
            object.__setattr__(retained, "request", original_request)
            object.__setattr__(retained, "terms_digest", original_terms_digest)

        # Conflict must not evict the exact retained DTO: after restoration the
        # original key/DTO/receipt replay without any fresh input reads.
        env["app"]._process_pending_fills()
        assert len(confirm_calls) == 3
        third_key, third_order_id, third_resolution, third_receipt = confirm_calls[2]
        assert third_key == first_key
        assert third_order_id == first_order_id
        assert third_resolution is retained
        assert third_resolution.request is original_request
        assert third_resolution.terms_digest == original_terms_digest
        assert third_receipt == first_receipt
        assert len(read_attempts) == baseline_read_count
        assert env["clock"].calls == baseline_clock_calls
        assert env["rights"]["calls"] == baseline_rights_calls
        assert tuple(env["resolver_calls"]) == baseline_resolver_calls
        assert tuple(env["source_clock_calls"]) == baseline_source_clock_calls
        assert _persistent_state(env, first_key) == baseline_state
    finally:
        if retained is not None and original_request is not None:
            object.__setattr__(retained, "request", original_request)
        if retained is not None and original_terms_digest is not None:
            object.__setattr__(retained, "terms_digest", original_terms_digest)
        _close_worker_profile(env)


def test_valid_phase_order_expires_at_exact_settle_by_without_phase_consumption(
    tmp_path, monkeypatch,
):
    env = _worker_profile(tmp_path, monkeypatch, source_volume=1000)
    runtime = env["runtime"]
    original_expire = runtime.expire_unfilled
    expiry_calls = []

    def track_expiry(command_key, order_id):
        receipt = original_expire(command_key, order_id)
        expiry_calls.append((command_key, order_id, receipt))
        return receipt

    monkeypatch.setattr(runtime, "expire_unfilled", track_expiry)
    try:
        resolution = env["resolution"]
        assert resolution.result.status == "PRESENT"
        assert resolution.order_id == env["order_id"]

        before = env["store"].snapshot()
        order_before = before["orders"][env["order_id"]]
        progress_before = order_before["fill_progress"]
        reserve_before = Decimal(order_before["reserved_cash"])
        available_before = Decimal(before["available_cash"])
        assert order_before["state"] == "ACCEPTED"
        assert reserve_before > 0
        assert progress_before["filled_quantity"] == 0
        assert progress_before["cumulative_fees"] == "0.00"
        assert progress_before["fills"] == []

        settle_by = order_before["terms"]["settle_by"]
        assert settle_by == env["terms"].settle_by
        env["clock"].value = datetime.fromisoformat(settle_by)
        expiry_key = _expiry_command_key(env["order_id"], settle_by)
        commands_before = _command_rows(env["store"])
        _metadata_before, session_rows_before = env["session"].load()

        env["app"]._process_pending_fills()

        assert len(expiry_calls) == 1
        assert expiry_calls[0][0] == expiry_key
        assert expiry_calls[0][1] == env["order_id"]
        receipt = expiry_calls[0][2]
        command = env["store"].command_receipt(expiry_key)
        assert command["status"] == "COMMITTED"
        assert command["result"] == receipt
        after = env["store"].snapshot()
        order_after = after["orders"][env["order_id"]]
        progress_after = order_after["fill_progress"]
        assert order_after["state"] == "EXPIRED_UNFILLED"
        assert order_after["result"] == receipt["result"]
        assert order_after["reserved_cash"] == "0.00"
        assert Decimal(after["available_cash"]) == available_before + reserve_before
        assert after["cash"] == before["cash"]
        assert after["lots"] == before["lots"]
        assert progress_after["filled_quantity"] == 0
        assert progress_after["remaining_quantity"] == 0
        assert progress_after["cancelled_quantity"] == env["terms"].quantity
        assert progress_after["cumulative_gross"] == "0.00"
        assert progress_after["cumulative_fees"] == "0.00"
        assert progress_after["cumulative_fee_lines"] == {}
        assert progress_after["fills"] == []
        assert progress_after["event_observations"] == []
        assert env["resolver_calls"] == []
        assert env["source_clock_calls"] == []
        assert env["rights"]["calls"] == 0

        added_rows = [row for row in _command_rows(env["store"]) if row not in commands_before]
        assert len(added_rows) == 1
        assert added_rows[0][0] == expiry_key
        _metadata_after, session_rows_after = env["session"].load()
        expiration_rows = [
            row for row in session_rows_after
            if row[0] == "expiration:" + expiry_key and row[1] == "EXPIRATION"
        ]
        assert len(expiration_rows) == 1
        assert expiration_rows[0][2]["receipt"] == receipt
        assert session_rows_before != session_rows_after

        # A later worker scan observes the terminal order; no second expiry,
        # Session row, fill, fee, or source/rights lookup is introduced.
        state_after_first = env["store"].snapshot()
        commands_after_first = _command_rows(env["store"])
        session_after_first = env["session"].load()[1]
        env["app"]._process_pending_fills()
        assert len(expiry_calls) == 1
        assert env["store"].snapshot() == state_after_first
        assert _command_rows(env["store"]) == commands_after_first
        assert env["session"].load()[1] == session_after_first
        assert env["resolver_calls"] == []
        assert env["source_clock_calls"] == []
        assert env["rights"]["calls"] == 0
    finally:
        _close_worker_profile(env)

