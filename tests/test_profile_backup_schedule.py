from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import os
import threading
from pathlib import Path
from types import SimpleNamespace
import uuid

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.profile_backup_http import ProfileBackupHttpError, ProfileBackupHttpService
from aq_next.persistence.profile_backup_schedule import ProfileBackupSchedule


_NOW = datetime(2026, 10, 19, 9, 0, tzinfo=timezone(timedelta(hours=8)))


def _complete(bundle_ref: str | None = None) -> tuple[int, dict[str, object]]:
    return 200, {
        "status": "COMPLETE",
        "bundle_ref": f"profile-backup-{uuid.uuid4()}" if bundle_ref is None else bundle_ref,
        "manifest_sha256": "a" * 64,
        "cut_ref": "cut-controlled",
        "profile_id": "profile-controlled",
        "account_id": "account-controlled",
    }


class _FakeBackupService:
    def __init__(self, lease: ProfileLease, state_file: Path, outcomes=()):
        profile = Path(lease.profile_root)
        self.application = SimpleNamespace(profile_dir=profile, _profile_lease=lease)
        self.state_file = state_file
        self.outcomes = list(outcomes)
        self.calls: list[dict[str, str]] = []

    def schedule_state_location(self, *, create_parent: bool = False):
        profile = Path(self.application.profile_dir).resolve(strict=True)
        binding = hashlib.sha256(os.fsencode(os.path.normcase(str(profile)))).hexdigest()
        if create_parent:
            self.state_file.parent.mkdir(parents=True, exist_ok=True)
        return self.state_file, binding

    def capture_for_schedule(self, payload):
        self.calls.append(dict(payload))
        outcome = self.outcomes.pop(0) if self.outcomes else _complete()
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


@pytest.fixture
def backup_service(tmp_path):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    binding = hashlib.sha256(
        os.fsencode(os.path.normcase(str(Path(lease.profile_root).resolve(strict=True))))
    ).hexdigest()
    service = _FakeBackupService(
        lease,
        tmp_path / "backup-root" / ".schedule-state" / f"{binding}.json",
    )
    try:
        yield service
    finally:
        lease.close()


def test_daily_success_is_persisted_and_not_repeated_after_restart(backup_service):
    schedule = ProfileBackupSchedule(backup_service, clock=lambda: _NOW)
    assert schedule.status()["status"] == "queued"
    first = schedule.tick(now=_NOW)

    assert first["status"] == "succeeded"
    assert first["capture_succeeded"] is True
    assert first["bundle_ref"].startswith("profile-backup-")
    assert len(backup_service.calls) == 1
    schedule.close()

    restarted = ProfileBackupSchedule(backup_service, clock=lambda: _NOW + timedelta(hours=1))
    second = restarted.tick(now=_NOW + timedelta(hours=1))

    assert second["status"] == "succeeded"
    assert second["skipped"] == "DAILY_BACKUP_ALREADY_SUCCEEDED"
    assert len(backup_service.calls) == 1


def test_busy_uses_bounded_backoff_then_retries_original_service(backup_service):
    backup_service.outcomes = [
        ProfileBackupHttpError(409, "PROFILE_SNAPSHOT_BUSY"),
        _complete(),
    ]
    schedule = ProfileBackupSchedule(
        backup_service,
        clock=lambda: _NOW,
        retry_base_seconds=5,
        retry_max_seconds=10,
    )

    first = schedule.tick(now=_NOW)
    assert first["status"] == "busy"
    assert first["error_code"] == "PROFILE_SNAPSHOT_BUSY"
    assert len(backup_service.calls) == 1

    before_backoff = schedule.tick(now=_NOW + timedelta(seconds=4))
    assert before_backoff["status"] == "busy"
    assert len(backup_service.calls) == 1

    retried = schedule.tick(now=_NOW + timedelta(seconds=5))
    assert retried["status"] == "succeeded"
    assert len(backup_service.calls) == 2
    assert backup_service.application._profile_lease.assert_owner() is None


def test_upgrade_requires_complete_nonempty_original_cut(backup_service):
    incomplete_ref = f"profile-backup-{uuid.uuid4()}"
    backup_service.outcomes = [
        (422, {
            "status": "INCOMPLETE",
            "bundle_ref": incomplete_ref,
            "reasons": ["PROFILE_BACKUP_CAPTURE_INCOMPLETE"],
        }),
    ]
    schedule = ProfileBackupSchedule(backup_service, clock=lambda: _NOW)

    prepared = schedule.prepare_upgrade(now=_NOW)

    assert prepared["status"] == "failed"
    assert prepared["can_continue"] is False
    assert prepared["capture_succeeded"] is False
    assert prepared["bundle_ref"] == incomplete_ref
    assert prepared["last_success_bundle_ref"] is None


def test_upgrade_rejects_complete_dto_without_a_real_bundle_reference(backup_service):
    _, empty_bundle = _complete("")
    backup_service.outcomes = [(200, empty_bundle)]
    schedule = ProfileBackupSchedule(backup_service, clock=lambda: _NOW)

    prepared = schedule.prepare_upgrade(now=_NOW)

    assert prepared["status"] == "failed"
    assert prepared["can_continue"] is False
    assert prepared["bundle_ref"] is None


def test_state_from_another_profile_does_not_suppress_daily_capture(tmp_path):
    first_profile = tmp_path / "first-profile"
    second_profile = tmp_path / "second-profile"
    first_lease = ProfileLease.acquire(first_profile)
    second_lease = ProfileLease.acquire(second_profile)
    shared_backup_root = tmp_path / "backup-root"
    first_binding = hashlib.sha256(
        os.fsencode(os.path.normcase(str(Path(first_lease.profile_root).resolve(strict=True))))
    ).hexdigest()
    second_binding = hashlib.sha256(
        os.fsencode(os.path.normcase(str(Path(second_lease.profile_root).resolve(strict=True))))
    ).hexdigest()
    first = _FakeBackupService(
        first_lease,
        shared_backup_root / ".schedule-state" / f"{first_binding}.json",
    )
    second = _FakeBackupService(
        second_lease,
        shared_backup_root / ".schedule-state" / f"{second_binding}.json",
    )
    try:
        assert ProfileBackupSchedule(first, clock=lambda: _NOW).tick(now=_NOW)["status"] == "succeeded"
        second_result = ProfileBackupSchedule(second, clock=lambda: _NOW).tick(now=_NOW)
        assert second_result["status"] == "succeeded"
        assert len(first.calls) == len(second.calls) == 1
    finally:
        first_lease.close()
        second_lease.close()


def test_malformed_persisted_state_fails_closed_without_capture(backup_service):
    schedule = ProfileBackupSchedule(backup_service, clock=lambda: _NOW)
    schedule.tick(now=_NOW)
    state_file = backup_service.state_file
    state_file.write_text("{not-json", encoding="utf-8")

    restarted = ProfileBackupSchedule(backup_service, clock=lambda: _NOW + timedelta(days=1))
    status = restarted.status()

    assert status["status"] == "failed"
    assert status["error_code"] == "PROFILE_BACKUP_SCHEDULE_STATE_INVALID"
    assert restarted.tick(now=_NOW + timedelta(days=1))["status"] == "failed"
    assert len(backup_service.calls) == 1


def test_http_schedule_capture_delegates_to_original_authority_and_capture():
    service = object.__new__(ProfileBackupHttpService)
    calls = []
    service.initialize_authority = lambda payload: (
        calls.append(("initialize", payload)) or (200, {"status": "INITIALIZED"})
    )
    service.capture = lambda payload: (
        calls.append(("capture", payload)) or _complete()
    )

    status, result = service.capture_for_schedule({"command_key": "schedule-op-1"})

    assert status == 200
    assert result["status"] == "COMPLETE"
    assert calls == [
        ("initialize", {"command_key": "profile-backup-schedule-authority-v1"}),
        ("capture", {"command_key": "schedule-op-1"}),
    ]


def test_http_schedule_capture_does_not_capture_when_original_authority_is_unavailable():
    service = object.__new__(ProfileBackupHttpService)
    calls = []
    service.initialize_authority = lambda payload: (503, {"status": "UNAVAILABLE"})
    service.capture = lambda payload: calls.append(payload)

    status, result = service.capture_for_schedule({"command_key": "schedule-op-2"})

    assert status == 503
    assert result["status"] == "INCOMPLETE"
    assert result["bundle_ref"] is None
    assert calls == []

def test_close_stops_future_ticks_without_releasing_profile_lease(backup_service):
    schedule = ProfileBackupSchedule(backup_service, clock=lambda: _NOW)
    schedule.close()

    result = schedule.tick(now=_NOW)

    assert result["closed"] is True
    assert backup_service.calls == []
    assert backup_service.application._profile_lease.assert_owner() is None

def test_http_schedule_state_sidecar_is_bound_to_leased_profile_and_lazy(tmp_path):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    service = object.__new__(ProfileBackupHttpService)
    service.application = SimpleNamespace(profile_dir=profile, _profile_lease=lease)
    service.backup_root = tmp_path / "user-data" / "profile-backups"
    service.profile_root = tmp_path / "user-data" / "profiles"
    try:
        state_path, binding = service.schedule_state_location()
        assert not state_path.parent.exists()
        created_path, created_binding = service.schedule_state_location(create_parent=True)
        assert created_path == state_path
        assert created_binding == binding
        assert created_path.name == f"{binding}.json"
        assert created_path.parent.is_dir()
    finally:
        lease.close()

def test_prepare_upgrade_after_close_does_not_reuse_previous_success(backup_service):
    schedule = ProfileBackupSchedule(backup_service, clock=lambda: _NOW)
    first = schedule.prepare_upgrade(now=_NOW)
    assert first["can_continue"] is True
    assert len(backup_service.calls) == 1

    schedule.close()
    after_close = schedule.prepare_upgrade(now=_NOW + timedelta(minutes=1))

    assert after_close["can_continue"] is False
    assert after_close["closed"] is True
    assert after_close["bundle_ref"] == first["bundle_ref"]
    assert len(backup_service.calls) == 1


def test_close_racing_capture_completion_denies_upgrade_continue(backup_service, monkeypatch):
    entered = threading.Event()
    release = threading.Event()
    results = []
    persistence_errors = []
    original_persist = ProfileBackupSchedule._persist_locked

    def persist_with_diagnostics(schedule):
        try:
            return original_persist(schedule)
        except Exception as exc:
            cause = exc.__cause__
            persistence_errors.append((type(cause).__name__, str(cause)))
            raise

    monkeypatch.setattr(ProfileBackupSchedule, "_persist_locked", persist_with_diagnostics)

    def delayed_capture(payload):
        backup_service.calls.append(dict(payload))
        entered.set()
        if not release.wait(timeout=10):
            raise RuntimeError("TEST_CAPTURE_RELEASE_TIMEOUT")
        return _complete()

    backup_service.capture_for_schedule = delayed_capture
    schedule = ProfileBackupSchedule(backup_service, clock=lambda: _NOW)
    worker = threading.Thread(
        target=lambda: results.append(schedule.prepare_upgrade(now=_NOW)),
        daemon=True,
    )
    worker.start()
    assert entered.wait(timeout=10)

    schedule.close()
    release.set()
    worker.join(timeout=10)

    assert not worker.is_alive()
    assert len(results) == 1
    assert results[0]["status"] == "succeeded", (results[0], persistence_errors)
    assert results[0]["capture_succeeded"] is True
    assert results[0]["can_continue"] is False
    assert results[0]["closed"] is True
    assert len(backup_service.calls) == 1


@pytest.mark.parametrize("historical", [
    {"receipt_scope": "HISTORICAL_COMMAND_REPLAY"},
    {"current_eligibility": "NOT_ESTABLISHED"},
])
def test_upgrade_rejects_historical_capture_receipt(backup_service, historical):
    status, receipt = _complete()
    backup_service.outcomes = [(status, {**receipt, **historical})]
    schedule = ProfileBackupSchedule(backup_service, clock=lambda: _NOW)

    result = schedule.prepare_upgrade(now=_NOW)

    assert result["status"] == "failed"
    assert result["capture_succeeded"] is False
    assert result["can_continue"] is False
    assert result["last_success_bundle_ref"] is None
    assert len(backup_service.calls) == 1
