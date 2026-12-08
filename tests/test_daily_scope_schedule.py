from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace

import pytest

from aq_next.daily_scope_binding import (
    DailyScopeBindingError,
    canonical_daily_scope_task_binding,
    parse_daily_scope_task_binding,
)
from aq_next.paper_application import PaperApplicationError, _ScheduledResearchRunner
from aq_next.paper_scheduler import (
    BoundedClock,
    PaperScheduler,
    PaperSchedulerError,
    ScheduleManifest,
)
from aq_next.persistence.profile_lease import ProfileLease


SHANGHAI = timezone(timedelta(hours=8), "Asia/Shanghai")


def test_manifest_size_limit_uses_exact_wire_body_for_legacy_and_bound(monkeypatch):
    import aq_next.paper_scheduler as scheduler_module

    for manifest in (
        _manifest(),
        _manifest(2, binding_json=canonical_daily_scope_task_binding(_binding_value())),
    ):
        wire_size = len(scheduler_module._canonical(manifest.body()).encode("utf-8"))
        monkeypatch.setattr(scheduler_module, "_MAX_MANIFEST_BYTES", wire_size)
        assert manifest.validated() is manifest
        monkeypatch.setattr(scheduler_module, "_MAX_MANIFEST_BYTES", wire_size - 1)
        with pytest.raises(PaperSchedulerError, match="^SCHEDULE_MANIFEST_TOO_LARGE$"):
            manifest.validated()
        monkeypatch.setattr(scheduler_module, "_MAX_MANIFEST_BYTES", 256 * 1024)


def _binding_value(calendar_id: str = "SSE-fixture-v1") -> dict:
    return {
        "schema_id": "AQN-PAPER-DAILY-SCOPE-TASK-BINDING/1",
        "account_id": "paper-account-065",
        "root_configuration_digest": "1" * 64,
        "scope_id": "future-scope-065",
        "parent_scope_id": "parent-scope-065",
        "parent_policy_id": "parent-policy-065",
        "parent_policy_digest": "2" * 64,
        "policy_id": "policy-065",
        "calendar_id": calendar_id,
        "universe_id": "universe-065",
        "source_state_digest": "3" * 64,
        "calendar_proposal_ref": "snapshot-content:sha256:" + "4" * 64,
        "universe_proposal_ref": None,
        "source_authority": False,
        "activation_authority": False,
    }


def _manifest(version: int = 1, *, binding_json: str | None = None,
              calendar_id: str = "SSE-fixture-v1") -> ScheduleManifest:
    return ScheduleManifest(
        schedule_id="paper-daily",
        version=version,
        calendar_id=calendar_id,
        trading_days=("2026-09-15", "2026-09-16"),
        run_times=("09:00:00", "09:10:00"),
        window_start="08:55:00",
        window_end="09:14:00",
        freeze_time="09:15:00",
        max_lateness_seconds=30,
        max_clock_uncertainty_seconds=2,
        daily_scope_binding_json=binding_json,
    )


def _clock(text: str) -> BoundedClock:
    lower = datetime.fromisoformat(text).replace(tzinfo=SHANGHAI)
    return BoundedClock(
        lower=lower,
        upper=lower.replace(microsecond=1000),
        origin="trusted-test-clock",
        trusted=True,
    )


def _new(tmp_path: Path, runner=None):
    profile = tmp_path / "profile"
    profile.mkdir(parents=True)
    lease = ProfileLease.acquire(profile)
    calls = []
    if runner is None:
        def runner(task):
            calls.append(task)
            return {"research": "HOLD", "task_key": task.task_key}
    scheduler = PaperScheduler.create(
        profile,
        profile_lease=lease,
        manifest=_manifest(),
        command_key="create-065",
        runner=runner,
    )
    return profile, lease, scheduler, calls


def test_bound_manifest_roundtrip_install_and_exact_task_reference(tmp_path):
    binding_json = canonical_daily_scope_task_binding(_binding_value())
    bound = _manifest(2, binding_json=binding_json)
    restored = PaperScheduler._manifest_from_body(bound.body())
    assert restored == bound
    assert restored.body()["daily_scope_binding"] == json.loads(binding_json)
    assert "daily_scope_binding_json" not in restored.body()

    profile, lease, scheduler, calls = _new(tmp_path)
    try:
        scheduler.install_manifest("install-bound-v2", bound)
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "SUCCEEDED"
        assert calls[0].daily_scope_binding_json == binding_json
        assert scheduler.status()["last_task_key"] == result["task_key"]
        with sqlite3.connect(profile / PaperScheduler.FILE_NAME) as db:
            raw = db.execute(
                "SELECT body FROM manifests WHERE schedule_id=? AND version=?",
                ("paper-daily", 2),
            ).fetchone()[0]
            task_raw = db.execute(
                "SELECT body FROM events WHERE kind='TASK_STARTED'"
            ).fetchone()[0]
        stored = json.loads(raw)
        persisted_task = json.loads(task_raw)["task"]
        assert persisted_task["daily_scope_binding_json"] == binding_json
        assert stored["daily_scope_binding"] == json.loads(binding_json)
        assert "daily_scope_binding_json" not in stored
        assert PaperScheduler._manifest_from_body(stored).body() == stored
    finally:
        scheduler.close()
        lease.close()

    with pytest.raises(PaperSchedulerError) as wrong_calendar:
        _manifest(
            3,
            binding_json=canonical_daily_scope_task_binding(
                _binding_value(calendar_id="different-calendar")
            ),
            calendar_id="SSE-fixture-v1",
        ).validated()
    assert wrong_calendar.value.code == "SCHEDULE_CALENDAR_INVALID"

    extra_body = bound.body()
    extra_body["daily_scope_binding"]["unexpected"] = True
    with pytest.raises(PaperSchedulerError) as extra:
        PaperScheduler._manifest_from_body(extra_body)
    assert extra.value.code == "SCHEDULE_MANIFEST_INVALID"

    malformed = _binding_value()
    malformed["calendar_proposal_ref"] = "not-a-snapshot-reference"
    malformed_text = json.dumps(
        malformed, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
    )
    with pytest.raises(PaperSchedulerError) as refusal:
        _manifest(4, binding_json=malformed_text).validated()
    assert refusal.value.code == "SCHEDULE_MANIFEST_INVALID"


def test_legacy_manifest_body_hash_and_old_rows_remain_unchanged(tmp_path):
    legacy = _manifest()
    body = legacy.body()
    assert set(body) == {
        "schedule_id", "version", "calendar_id", "trading_days", "run_times",
        "window_start", "window_end", "freeze_time", "max_lateness_seconds",
        "max_clock_uncertainty_seconds", "timezone", "schema",
    }
    canonical = json.dumps(
        body, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode("utf-8")
    assert hashlib.sha256(canonical).hexdigest() == (
        "ad5cd18879cc4d88bf762f07c85134ad9caad51f0884f706a5d8a8e9bf7973ee"
    )
    assert PaperScheduler._manifest_from_body(body) == legacy

    profile, lease, scheduler, calls = _new(tmp_path)
    try:
        before = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert before["status"] == "SUCCEEDED"
        assert calls[0].daily_scope_binding_json is None
        with sqlite3.connect(profile / PaperScheduler.FILE_NAME) as db:
            old_raw = db.execute(
                "SELECT body FROM manifests WHERE schedule_id=? AND version=?",
                ("paper-daily", 1),
            ).fetchone()[0]
            task_rows = [
                json.loads(row[0])["task"]
                for row in db.execute(
                    "SELECT body FROM events WHERE kind='TASK_STARTED'"
                )
            ]
            assert task_rows
            assert "daily_scope_binding_json" not in task_rows[0]
        scheduler.install_manifest(
            "install-after-legacy",
            _manifest(2, binding_json=canonical_daily_scope_task_binding(_binding_value())),
        )
        with sqlite3.connect(profile / PaperScheduler.FILE_NAME) as db:
            unchanged = db.execute(
                "SELECT body FROM manifests WHERE schedule_id=? AND version=?",
                ("paper-daily", 1),
            ).fetchone()[0]
        assert unchanged == old_raw
    finally:
        scheduler.close()
        lease.close()


def test_binding_rejections_and_app_runner_early_refusal():
    valid = _binding_value()
    invalid_values = []
    wrong_schema = dict(valid, schema_id="AQN-PAPER-DAILY-SCOPE-TASK-BINDING/2")
    invalid_values.append(wrong_schema)
    bad_digest = dict(valid, root_configuration_digest="A" * 64)
    invalid_values.append(bad_digest)
    true_authority = dict(valid, source_authority=True)
    invalid_values.append(true_authority)
    numeric_authority = dict(valid, activation_authority=0)
    invalid_values.append(numeric_authority)
    missing = dict(valid)
    missing.pop("scope_id")
    invalid_values.append(missing)
    unknown = dict(valid, extra="value")
    invalid_values.append(unknown)
    no_refs = dict(valid, calendar_proposal_ref=None, universe_proposal_ref=None)
    invalid_values.append(no_refs)
    whitespace_id = dict(valid, policy_id="policy 065")
    invalid_values.append(whitespace_id)
    nested = dict(valid, account_id=[[["deep"]]])
    invalid_values.append(nested)
    for value in invalid_values:
        with pytest.raises(DailyScopeBindingError):
            canonical_daily_scope_task_binding(value)

    noncanonical_json = json.dumps(
        valid, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False,
    )
    for bad_text in (valid, noncanonical_json, "x" * (16 * 1024 + 1)):
        with pytest.raises(PaperSchedulerError):
            _manifest(5, binding_json=bad_text).validated()

    valid_text = canonical_daily_scope_task_binding(valid)
    malformed_texts = [
        valid_text.replace(
            '{"account_id"', '{"account_id":"duplicate","account_id"', 1,
        ),
        valid_text.replace('"source_authority":false', '"source_authority":NaN', 1),
        valid_text + " ",
        "x" * (16 * 1024 + 1),
        "[" * 9 + "]" * 9,
    ]
    for text in malformed_texts:
        with pytest.raises(DailyScopeBindingError):
            parse_daily_scope_task_binding(text)

    runner = object.__new__(_ScheduledResearchRunner)
    task = SimpleNamespace(daily_scope_binding_json=valid_text)
    with pytest.raises(PaperApplicationError) as early:
        runner(task)
    assert early.value.code == "PAPER_DAILY_SCOPE_EXECUTION_OWNER_NOT_READY"
