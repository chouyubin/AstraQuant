from __future__ import annotations

import copy
import os
import re
import threading
import time
import uuid
from dataclasses import fields, replace

import pytest

import aq_next.persistence.profile_lease as profile_lease_module
from aq_next.persistence.profile_lease import (
    ProfileLease,
    ProfileLeaseError,
    ProfileLeaseLifecycleObservation,
)


def _assert_lifecycle_error(call, code: str) -> None:
    with pytest.raises(ProfileLeaseError) as exc_info:
        call()
    assert exc_info.value.code == code


def _wait_for_state(lease: ProfileLease, expected: str) -> None:
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        if lease.lifecycle_state == expected:
            return
        time.sleep(0.005)
    pytest.fail(f"Lease lifecycle did not reach {expected}")


def _close_id() -> str:
    return str(uuid.uuid4())


def test_lifecycle_observation_is_exact_atomic_and_readonly(tmp_path):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    foreign = ProfileLease.acquire(tmp_path / "foreign")
    try:
        observed = lease.observe_lifecycle()
        assert type(observed) is ProfileLeaseLifecycleObservation
        assert [item.name for item in fields(observed)] == [
            "schema",
            "lease_instance_nonce",
            "lifecycle_generation",
            "state",
            "profile_root",
            "_issuer",
            "_owner_seal",
        ]
        assert observed.schema == "AQN-PAPER-PROFILE-LEASE-LIFECYCLE/1"
        assert re.fullmatch(r"[0-9a-f]{64}", observed.lease_instance_nonce)
        assert observed.lifecycle_generation == lease.lifecycle_generation == 1
        assert observed.state == lease.lifecycle_state == "ACTIVE"
        assert observed.profile_root == str(profile.absolute())
        assert lease.observe_lifecycle() is observed
        assert lease.revalidate_lifecycle(observed) is None
        with pytest.raises(AttributeError):
            lease.lifecycle_generation = 2
        with pytest.raises(AttributeError):
            lease.lifecycle_state = "CLOSED"

        _assert_lifecycle_error(
            lambda: foreign.revalidate_lifecycle(observed),
            "PAPER_PROFILE_LEASE_OWNER_LOST",
        )
        _assert_lifecycle_error(
            lambda: lease.revalidate_lifecycle(copy.copy(observed)),
            "PAPER_PROFILE_LEASE_OWNER_LOST",
        )
        _assert_lifecycle_error(
            lambda: lease.revalidate_lifecycle(replace(observed)),
            "PAPER_PROFILE_LEASE_OWNER_LOST",
        )
    finally:
        foreign.close()
        lease.close()


def test_failed_second_acquire_has_no_active_observation_and_nonce_changes_on_reacquire(tmp_path):
    profile = tmp_path / "profile"
    first = ProfileLease.acquire(profile)
    first_observation = first.observe_lifecycle()
    with pytest.raises(ProfileLeaseError) as conflict:
        ProfileLease.acquire(profile)
    assert conflict.value.code == "PROFILE_IN_USE"
    assert first.lifecycle_state == "ACTIVE"
    assert first.lifecycle_generation == 1
    assert first.revalidate_lifecycle(first_observation) is None

    first.close()
    assert first.lifecycle_state == "CLOSED"
    assert first.lifecycle_generation == 3
    closed_observation = first.observe_lifecycle()
    _assert_lifecycle_error(
        lambda: first.revalidate_lifecycle(closed_observation),
        "PAPER_PROFILE_LEASE_NOT_ACTIVE",
    )
    first.close()
    assert first.lifecycle_generation == 3

    second = ProfileLease.acquire(profile)
    try:
        second_observation = second.observe_lifecycle()
        assert second_observation.lease_instance_nonce != first_observation.lease_instance_nonce
        assert second_observation.lifecycle_generation == 1
        assert second_observation.state == "ACTIVE"
    finally:
        second.close()


def test_revalidation_preserves_original_owner_error(tmp_path, monkeypatch):
    lease = ProfileLease.acquire(tmp_path / "profile")
    observed = lease.observe_lifecycle()

    def owner_lost():
        raise ProfileLeaseError("ORIGINAL_OWNER_CHECK", "original owner validation failed")

    monkeypatch.setattr(lease, "assert_owner", owner_lost)
    _assert_lifecycle_error(
        lambda: lease.revalidate_lifecycle(observed), "ORIGINAL_OWNER_CHECK"
    )
    lease.close()


def test_rejected_close_attempts_leave_healthy_lifecycle_active(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    observed = lease.observe_lifecycle()
    try:
        with lease.operation():
            attempt = lease.begin_close_bounded(close_id=_close_id(), timeout_seconds=0.1)
            assert attempt.state == "BUSY_SELF"
            assert lease.lifecycle_state == "ACTIVE"
            assert lease.lifecycle_generation == 1
            assert lease.revalidate_lifecycle(observed) is None

        with lease.commit_operation():
            with pytest.raises(ProfileLeaseError) as close_busy:
                lease.close()
            assert close_busy.value.code == "PROFILE_LEASE_BUSY"
            assert lease.lifecycle_state == "ACTIVE"
            assert lease.lifecycle_generation == 1
            assert lease.revalidate_lifecycle(observed) is None

        with lease.snapshot_barrier():
            attempt = lease.begin_close_bounded(close_id=_close_id(), timeout_seconds=0.1)
            assert attempt.state == "BUSY_SNAPSHOT"
            assert lease.lifecycle_state == "ACTIVE"
            assert lease.lifecycle_generation == 1
            assert lease.revalidate_lifecycle(observed) is None
    finally:
        lease.close()


def test_same_thread_reentrant_close_invalidates_next_fenced_operation(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    with lease.operation():
        lease.close()
        assert lease.lifecycle_state == "CLOSED"
        assert lease.lifecycle_generation == 3
        with pytest.raises(ProfileLeaseError) as stale_operation:
            with lease.operation():
                pass
        assert stale_operation.value.code == "PROFILE_LEASE_NOT_OWNER"
    assert lease.lifecycle_state == "CLOSED"
    assert lease.lifecycle_generation == 3


def test_direct_close_marks_closing_then_closed_after_cross_thread_drain(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    observed = lease.observe_lifecycle()
    closing_started = threading.Event()
    closed = threading.Event()
    errors: list[BaseException] = []

    def close_from_worker():
        closing_started.set()
        try:
            lease.close()
        except BaseException as exc:
            errors.append(exc)
        finally:
            closed.set()

    with lease.operation():
        worker = threading.Thread(target=close_from_worker)
        worker.start()
        assert closing_started.wait(3)
        _wait_for_state(lease, "CLOSING")
        assert lease.lifecycle_generation == 2
        assert not closed.is_set()

    worker.join(5)
    assert not worker.is_alive()
    assert not errors
    assert closed.is_set()
    assert lease.lifecycle_state == "CLOSED"
    assert lease.lifecycle_generation == 3
    _assert_lifecycle_error(
        lambda: lease.revalidate_lifecycle(observed),
        "PAPER_PROFILE_LEASE_GENERATION_STALE",
    )
    lease.close()
    assert lease.lifecycle_generation == 3


def test_bounded_close_lifecycle_is_stable_across_repeated_finish(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    attempt = lease.begin_close_bounded(close_id=_close_id(), timeout_seconds=1)
    assert attempt.state == "READY_TO_RELEASE"
    assert lease.lifecycle_state == "CLOSING"
    assert lease.lifecycle_generation == 2

    released = lease.finish_close(attempt.ticket)
    assert released.state == "RELEASED"
    assert lease.lifecycle_state == "CLOSED"
    assert lease.lifecycle_generation == 3
    repeated = lease.finish_close(attempt.ticket)
    assert repeated.state == "RELEASED"
    assert lease.lifecycle_state == "CLOSED"
    assert lease.lifecycle_generation == 3


def test_bounded_uncertain_release_is_terminal_even_after_retry_releases(tmp_path, monkeypatch):
    lease = ProfileLease.acquire(tmp_path / "profile")
    attempt = lease.begin_close_bounded(close_id=_close_id(), timeout_seconds=1)
    original_unlock = profile_lease_module._unlock
    calls = 0

    def fail_once(fd):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise OSError("controlled ambiguous unlock")
        return original_unlock(fd)

    monkeypatch.setattr(profile_lease_module, "_unlock", fail_once)
    uncertain = lease.finish_close(attempt.ticket)
    assert uncertain.state == "RELEASE_UNCERTAIN"
    assert lease.lifecycle_state == "RELEASE_UNCERTAIN"
    assert lease.lifecycle_generation == 3

    released = lease.finish_close(attempt.ticket)
    assert released.state == "RELEASED"
    assert lease.lifecycle_state == "RELEASE_UNCERTAIN"
    assert lease.lifecycle_generation == 3


def test_direct_unlock_failure_preserves_release_error_and_terminal_state(tmp_path, monkeypatch):
    lease = ProfileLease.acquire(tmp_path / "profile")
    monkeypatch.setattr(
        profile_lease_module,
        "_unlock",
        lambda _fd: (_ for _ in ()).throw(OSError("controlled unlock failure")),
    )
    with pytest.raises(ProfileLeaseError) as failed_close:
        lease.close()
    assert failed_close.value.code == "PROFILE_LEASE_RELEASE_FAILED"
    assert lease.lifecycle_state == "RELEASE_UNCERTAIN"
    assert lease.lifecycle_generation == 3
    lease.close()
    assert lease.lifecycle_state == "RELEASE_UNCERTAIN"
    assert lease.lifecycle_generation == 3


@pytest.mark.skipif(not hasattr(os, "fork"), reason="platform has no fork")
def test_fork_child_invalidates_lifecycle_without_reusing_parent_observation(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    observed = lease.observe_lifecycle()
    read_fd, write_fd = os.pipe()
    child = os.fork()
    if child == 0:
        try:
            current = lease.observe_lifecycle()
            try:
                lease.revalidate_lifecycle(observed)
            except ProfileLeaseError as exc:
                result = f"{current.state}:{current.lifecycle_generation}:{exc.code}"
            else:
                result = "unexpected-success"
            os.write(write_fd, result.encode("ascii"))
        finally:
            os.close(write_fd)
            os._exit(0)

    os.close(write_fd)
    try:
        result = os.read(read_fd, 256).decode("ascii")
        os.waitpid(child, 0)
        assert result == "FORK_INVALID:2:PAPER_PROFILE_LEASE_GENERATION_STALE"
        assert lease.lifecycle_state == "ACTIVE"
        assert lease.lifecycle_generation == 1
    finally:
        os.close(read_fd)
        lease.close()
