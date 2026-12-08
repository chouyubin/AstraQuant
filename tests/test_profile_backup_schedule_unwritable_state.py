"""Regression: an unwritable schedule directory must fail, not spin.

Root cause of the empty-profile desktop hang: ``_persist_locked`` used
``tempfile.mkstemp``, and CPython's ``tempfile._mkstemp_inner`` treats
``PermissionError`` as a name collision whenever the target directory exists,
so an unwritable state directory made the background-host backup worker loop
over its whole random-name space while still holding ``ProfileBackupSchedule._lock``.
The main thread then blocked in ``BackgroundHostPreferences.start()`` ->
``status()`` -> ``schedule.status()`` on that same lock, so the desktop host
never reached ``create_window``.

These tests never open a window, never start the scheduler, and never touch a
real account directory: they monkeypatch the file-creation primitive only.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import os
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from aq_next.persistence import profile_backup_schedule as schedule_module
from aq_next.persistence.profile_backup_schedule import (
    ProfileBackupSchedule,
    ProfileBackupScheduleError,
)
from aq_next.persistence.profile_lease import ProfileLease


_NOW = datetime(2026, 11, 22, 9, 0, tzinfo=timezone(timedelta(hours=8)))


class _FakeBackupService:
    """Minimal stand-in: no capture, only the state location contract."""

    def __init__(self, lease: ProfileLease, state_file: Path):
        self.application = SimpleNamespace(profile_dir=Path(lease.profile_root), _profile_lease=lease)
        self.state_file = state_file
        self.calls: list[dict[str, str]] = []

    def schedule_state_location(self, *, create_parent: bool = False):
        profile = Path(self.application.profile_dir).resolve(strict=True)
        binding = hashlib.sha256(os.fsencode(os.path.normcase(str(profile)))).hexdigest()
        if create_parent:
            self.state_file.parent.mkdir(parents=True, exist_ok=True)
        return self.state_file, binding

    def capture_for_schedule(self, payload):
        self.calls.append(dict(payload))
        raise AssertionError("capture must not run when the state cannot be written")


@pytest.fixture
def fake_service(tmp_path):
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


def _deny_creation_in(directory: Path, monkeypatch) -> list[Path]:
    """Make ``os.open`` refuse new files only inside ``directory``, like EACCES."""
    real_open = os.open
    attempts: list[Path] = []
    target = os.path.normcase(str(directory))

    def fake_open(path, flags, mode=0o777, *args, **kwargs):
        if flags & os.O_CREAT and os.path.normcase(str(path)).startswith(target):
            attempts.append(Path(path))
            raise PermissionError(13, "Permission denied", str(path))
        return real_open(path, flags, mode, *args, **kwargs)

    monkeypatch.setattr(schedule_module.os, "open", fake_open)
    return attempts


def test_temporary_creation_propagates_permission_denied_immediately(tmp_path, monkeypatch):
    directory = tmp_path / "state"
    directory.mkdir()
    attempts = _deny_creation_in(directory, monkeypatch)

    with pytest.raises(PermissionError):
        schedule_module._create_exclusive_temporary(
            directory, prefix=".profile-backup-schedule-", suffix=".tmp",
        )

    # A denial is not a name collision: it must cost exactly one attempt.
    # This is the exact behaviour ``tempfile.mkstemp`` gets wrong on Windows.
    assert len(attempts) == 1


def test_temporary_creation_retries_name_collisions_within_a_fixed_budget(tmp_path, monkeypatch):
    directory = tmp_path / "state"
    directory.mkdir()
    real_open = os.open

    def always_exists(path, flags, mode=0o777, *args, **kwargs):
        if flags & os.O_CREAT:
            raise FileExistsError(17, "File exists", str(path))
        return real_open(path, flags, mode, *args, **kwargs)

    monkeypatch.setattr(schedule_module.os, "open", always_exists)

    with pytest.raises(FileExistsError):
        schedule_module._create_exclusive_temporary(
            directory, prefix=".profile-backup-schedule-", suffix=".tmp",
        )
    assert schedule_module._TEMPORARY_NAME_ATTEMPTS < 100


def test_temporary_creation_still_writes_a_private_file(tmp_path):
    directory = tmp_path / "state"
    directory.mkdir()

    descriptor, name = schedule_module._create_exclusive_temporary(
        directory, prefix=".profile-backup-schedule-", suffix=".tmp",
    )
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(b"payload")
        assert Path(name).read_bytes() == b"payload"
        assert Path(name).parent == directory
    finally:
        Path(name).unlink(missing_ok=True)


def test_persist_locked_reports_state_unavailable_instead_of_retrying(fake_service, monkeypatch):
    schedule = ProfileBackupSchedule(fake_service, clock=lambda: _NOW)
    state_directory = fake_service.state_file.parent
    attempts = _deny_creation_in(state_directory.parent, monkeypatch)

    started = time.monotonic()
    with pytest.raises(ProfileBackupScheduleError) as failure:
        schedule._persist_locked()
    elapsed = time.monotonic() - started

    assert str(failure.value) == "PROFILE_BACKUP_SCHEDULE_STATE_UNAVAILABLE"
    assert isinstance(failure.value.__cause__, PermissionError)
    assert attempts
    assert elapsed < 5.0


def test_tick_returns_failed_and_keeps_status_reachable(fake_service, monkeypatch):
    schedule = ProfileBackupSchedule(fake_service, clock=lambda: _NOW)
    _deny_creation_in(fake_service.state_file.parent.parent, monkeypatch)

    started = time.monotonic()
    result = schedule.tick(now=_NOW)
    elapsed = time.monotonic() - started

    assert result["status"] == "failed"
    assert result["error_code"] == "PROFILE_BACKUP_SCHEDULE_STATE_UNAVAILABLE"
    assert result["capture_succeeded"] is False
    assert fake_service.calls == []
    # The lock must be released, otherwise the desktop host's
    # BackgroundHostPreferences.start() -> status() projection blocks forever.
    assert schedule.status()["status"] == "failed"
    assert elapsed < 5.0


class _ExecutionAdapter:
    def acquire(self, *args, **kwargs):
        return True

    def release(self, *args, **kwargs):
        return True


class _RegistryAdapter:
    def __init__(self):
        self.values: dict[str, str] = {}

    def read_run_value(self, name):
        return self.values.get(name)

    def write_run_value(self, name, command):
        self.values[name] = command

    def remove_run_value(self, name, expected_command):
        self.values.pop(name, None)


class _NotificationAdapter:
    def show(self, notification_id, title, message, timeout_seconds):
        return True


def test_background_host_start_returns_when_state_directory_is_unwritable(tmp_path, monkeypatch):
    """The exact desktop stall, without a window and without a real account.

    ``desktop._run_background_desktop`` calls ``BackgroundHostPreferences.start()``
    before ``create_window``.  Previously an unwritable backup-state directory made
    ``start()`` block forever inside the backup worker's ``mkstemp``/lock pair, so
    the host never created a window.  It must now return while reporting the
    schedule as failed.

    ``start()`` runs on a helper thread with a hard bound, so a regression fails
    this test instead of hanging the suite.
    """
    from aq_next.paper_background_host import BackgroundHostPreferences
    from aq_next.paper_bootstrap import create_bootstrap_application

    data_root = tmp_path / "data"
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(data_root))
    state_directory = data_root / "profile-backups" / ".schedule-state"
    state_directory.mkdir(parents=True)
    _deny_creation_in(state_directory, monkeypatch)

    profile = tmp_path / "profile"
    profile.mkdir()
    launch_command = [
        os.sys.executable, "-m", "aq_next.desktop", "--profile-root", str(profile.resolve()),
    ]

    lease = ProfileLease.acquire(profile)
    application = create_bootstrap_application(profile, lease)
    preferences = BackgroundHostPreferences(
        application,
        launch_command,
        execution_adapter=_ExecutionAdapter(),
        registry_adapter=_RegistryAdapter(),
        notification_adapter=_NotificationAdapter(),
        poll_interval_seconds=0.1,
    )
    outcome: dict[str, object] = {}

    def run_start() -> None:
        try:
            outcome["status"] = preferences.start()
        except BaseException as exc:  # noqa: BLE001 - surfaced by the assertions below
            outcome["error"] = exc

    starter = threading.Thread(target=run_start, name="regression-host-start", daemon=True)
    try:
        starter.start()
        starter.join(timeout=20.0)
        assert not starter.is_alive(), "BackgroundHostPreferences.start() never returned"
        assert "error" not in outcome, outcome.get("error")
        status = outcome["status"]
        assert status["schema"] == "AQN-HOST-PREFERENCES/1"
        assert status["backup_schedule"]["status"] == "failed"
        assert (
            status["backup_schedule"]["error_code"]
            == "PROFILE_BACKUP_SCHEDULE_STATE_UNAVAILABLE"
        )
        # status() stays callable: the projection must not sit on a held lock.
        assert preferences.status()["backup_schedule"]["status"] == "failed"
    finally:
        if not starter.is_alive():
            preferences.close()
        application.close()
        lease.close()
