"""Bounded recovery for transient Windows reads of the Backtest registry."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

import aq_next.backtest_runner as backtest_runner_module
from aq_next.backtest_runner import (
    BACKTEST_REGISTRY_BUSY,
    BACKTEST_RUN_NOT_FOUND,
    BacktestRequestError,
    BacktestRunner,
)


RUN_ID = "bt-20261001T000000Z-1234abcd"


def _runner_with_registry(
    tmp_path: Path, *, isolated_profile_lease_factory
) -> tuple[BacktestRunner, Path, Path, dict]:
    data_root = tmp_path / "data"
    runner = BacktestRunner(
        data_root=data_root,
        profile_lease=isolated_profile_lease_factory(data_root),
    )
    profile = runner.profile_path(RUN_ID)
    profile.mkdir(parents=True)
    entry = {
        "backtest_id": RUN_ID,
        "status": "RUNNING",
        "days_total": 5,
        "days_done": 0,
        "research_calls": 0,
        "orders_filled": 0,
    }
    registry = profile / "backtest-runs.json"
    registry.write_text(
        json.dumps({
            "schema_version": 1,
            "request_key_formula": "v1",
            "runs": {RUN_ID: entry},
        }),
        encoding="utf-8",
    )
    return runner, profile, registry, entry


def test_transient_permission_error_returns_original_registry_payload(
    tmp_path, monkeypatch, *, isolated_profile_lease_factory
):
    runner, profile, registry, entry = _runner_with_registry(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory
    )
    original_read_text = Path.read_text
    attempts = []

    def transient_read(path, *args, **kwargs):
        if path == registry:
            attempts.append(path)
            if len(attempts) < 3:
                raise PermissionError(13, "temporary sharing violation", str(path))
        return original_read_text(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", transient_read)

    assert runner._read_entry(profile) == entry
    assert len(attempts) == 3


def test_persistent_permission_error_returns_stable_busy_after_four_reads(
    tmp_path, monkeypatch, *, isolated_profile_lease_factory
):
    runner, _, registry, _ = _runner_with_registry(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory
    )
    attempts = []
    delays = []

    def denied_read(path, *args, **kwargs):
        if path == registry:
            attempts.append(path)
            raise PermissionError(13, "private OS detail", str(path))
        raise AssertionError("unexpected file read")

    monkeypatch.setattr(Path, "read_text", denied_read)
    monkeypatch.setattr(backtest_runner_module.monotonic_time, "sleep", delays.append)

    with pytest.raises(BacktestRequestError) as caught:
        runner.status(RUN_ID)

    assert caught.value.code == BACKTEST_REGISTRY_BUSY
    assert str(caught.value) == BACKTEST_REGISTRY_BUSY
    assert caught.value.__suppress_context__ is True
    assert len(attempts) == 4
    assert delays == [0.01, 0.03, 0.05]


def test_permission_retry_deadline_stops_retry_schedule(
    tmp_path, monkeypatch, *, isolated_profile_lease_factory
):
    runner, _, registry, _ = _runner_with_registry(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory
    )
    now = [0.0]
    attempts = []
    delays = []

    def monotonic():
        return now[0]

    def sleeper(seconds):
        delays.append(seconds)
        now[0] += seconds

    def denied_read(path, *args, **kwargs):
        if path == registry:
            attempts.append(path)
            if len(attempts) == 2:
                now[0] += 0.2
            raise PermissionError(13, "temporary sharing violation", str(path))
        raise AssertionError("unexpected file read")

    monkeypatch.setattr(backtest_runner_module.monotonic_time, "monotonic", monotonic)
    monkeypatch.setattr(backtest_runner_module.monotonic_time, "sleep", sleeper)
    monkeypatch.setattr(Path, "read_text", denied_read)

    with pytest.raises(BacktestRequestError) as caught:
        runner.status(RUN_ID)

    assert caught.value.code == BACKTEST_REGISTRY_BUSY
    assert len(attempts) == 2
    assert delays == [0.01]
    assert now[0] >= 0.2


def test_malformed_json_keeps_existing_none_projection(
    tmp_path, *, isolated_profile_lease_factory
):
    runner, profile, registry, _ = _runner_with_registry(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory
    )
    registry.write_text("{", encoding="utf-8")

    assert runner._read_entry(profile) is None


def test_missing_run_keeps_existing_not_found_code(
    tmp_path, *, isolated_profile_lease_factory
):
    data_root = tmp_path / "data"
    runner = BacktestRunner(
        data_root=data_root,
        profile_lease=isolated_profile_lease_factory(data_root),
    )

    with pytest.raises(BacktestRequestError) as caught:
        runner.status(RUN_ID)

    assert caught.value.code == BACKTEST_RUN_NOT_FOUND
