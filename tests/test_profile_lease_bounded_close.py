from __future__ import annotations

import copy
from dataclasses import fields
import math
import pickle
import threading
import uuid
import weakref

import pytest

import aq_next.persistence.profile_lease as profile_lease
from aq_next.persistence.profile_lease import (
    CloseAttempt,
    CloseTicket,
    ProfileLease,
    ProfileLeaseError,
)


def _close_id() -> str:
    return str(uuid.uuid4())


def _wait(event: threading.Event) -> None:
    assert event.wait(5), "controlled lease worker did not reach its synchronization point"


def _join(thread: threading.Thread) -> None:
    thread.join(5)
    assert not thread.is_alive(), "controlled lease worker did not finish"


def _assert_code(exc_info, code: str) -> None:
    assert exc_info.value.code == code


def test_close_attempt_has_exact_fields_and_invalid_inputs_do_not_fence(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    try:
        assert [field.name for field in fields(CloseAttempt)] == [
            "state",
            "close_id",
            "generation",
            "ticket",
            "active_operations",
            "active_commits",
            "reason_code",
        ]
        invalid_ids = ["", "NOT-A-UUID", str(uuid.uuid4()).upper()]
        for close_id in invalid_ids:
            with pytest.raises(ProfileLeaseError) as failure:
                lease.begin_close_bounded(close_id=close_id, timeout_seconds=0.1)
            _assert_code(failure, "PROFILE_LEASE_CLOSE_ARGUMENT_INVALID")

        for timeout in [True, False, 0, -1, 60.0001, math.inf, math.nan, "1"]:
            with pytest.raises(ProfileLeaseError) as failure:
                lease.begin_close_bounded(close_id=_close_id(), timeout_seconds=timeout)
            _assert_code(failure, "PROFILE_LEASE_CLOSE_ARGUMENT_INVALID")

        with lease.operation():
            attempt = lease.begin_close_bounded(close_id=_close_id(), timeout_seconds=0.1)
            assert attempt.state == "BUSY_SELF"
            assert attempt.generation is None and attempt.ticket is None
            assert attempt.reason_code == "LEASE_CALLER_OWNS_SCOPE"
        with lease.commit_operation():
            attempt = lease.begin_close_bounded(close_id=_close_id(), timeout_seconds=0.1)
            assert attempt.state == "BUSY_SELF"
            assert attempt.generation is None and attempt.ticket is None
        assert lease.begin_close_bounded(
            close_id=_close_id(), timeout_seconds=1
        ).state == "READY_TO_RELEASE"
    finally:
        if lease._close_ticket is not None:
            lease.finish_close(lease._close_ticket)
        else:
            lease.close()


def test_bounded_close_timeout_retry_fences_new_entries_and_releases_once(tmp_path):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    entered = threading.Event()
    release = threading.Event()
    worker_errors: list[BaseException] = []

    def active_operation():
        try:
            with lease.operation():
                entered.set()
                assert release.wait(5)
        except BaseException as exc:  # make worker failures visible to the test thread
            worker_errors.append(exc)

    worker = threading.Thread(target=active_operation)
    worker.start()
    try:
        _wait(entered)
        close_id = _close_id()
        first = lease.begin_close_bounded(close_id=close_id, timeout_seconds=0.02)
        assert first.state == "BUSY"
        assert first.reason_code == "PROFILE_LEASE_DRAIN_PENDING"
        assert first.active_operations == 1
        assert first.active_commits == 0
        assert first.ticket is not None

        same = lease.begin_close_bounded(close_id=close_id, timeout_seconds=0.02)
        assert same.ticket is first.ticket
        assert same.generation == first.generation
        with pytest.raises(ProfileLeaseError) as other_id:
            lease.begin_close_bounded(close_id=_close_id(), timeout_seconds=0.1)
        _assert_code(other_id, "PROFILE_LEASE_CLOSE_IN_PROGRESS")

        with pytest.raises(ProfileLeaseError) as operation_denied:
            with lease.operation():
                pass
        _assert_code(operation_denied, "PROFILE_LEASE_CLOSE_BUSY")
        with pytest.raises(ProfileLeaseError) as commit_denied:
            with lease.commit_operation():
                pass
        _assert_code(commit_denied, "PROFILE_LEASE_CLOSE_BUSY")
        with pytest.raises(ProfileLeaseError) as legacy_denied:
            lease.close()
        _assert_code(legacy_denied, "PROFILE_LEASE_CLOSE_BUSY")
        with pytest.raises(ProfileLeaseError) as second_owner:
            ProfileLease.acquire(profile)
        _assert_code(second_owner, "PROFILE_IN_USE")
        assert lease._fd >= 0
        still_draining = lease.finish_close(first.ticket)
        assert still_draining.state == "BUSY"
        assert still_draining.ticket is first.ticket

        release.set()
        _join(worker)
        assert not worker_errors
        status = lease.close_attempt_status(first.ticket)
        assert status.state == "READY_TO_RELEASE"
        assert status.ticket is first.ticket
        with pytest.raises(ProfileLeaseError) as ready_still_owned:
            ProfileLease.acquire(profile)
        _assert_code(ready_still_owned, "PROFILE_IN_USE")
        released = lease.finish_close(first.ticket)
        assert released.state == "RELEASED"
        assert released.ticket is None
        assert lease.finish_close(first.ticket).state == "RELEASED"
        assert lease.close_attempt_status(first.ticket).state == "RELEASED"
        assert lease.begin_close_bounded(
            close_id=close_id, timeout_seconds=1
        ).state == "RELEASED"
        already = lease.begin_close_bounded(close_id=_close_id(), timeout_seconds=1)
        assert already.state == "CLOSED_ALREADY"
        assert already.ticket is None
        assert already.generation == first.generation
        with ProfileLease.acquire(profile):
            pass
    finally:
        release.set()
        _join(worker)
        if lease._fd >= 0 or lease._namespace_handle >= 0:
            lease.close()


def test_bounded_close_waits_for_standalone_commit_and_allows_admitted_nested_work(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    entered = threading.Event()
    release = threading.Event()
    worker_errors: list[BaseException] = []

    def active_commit():
        try:
            with lease.commit_operation():
                entered.set()
                assert release.wait(5)
        except BaseException as exc:
            worker_errors.append(exc)

    worker = threading.Thread(target=active_commit)
    worker.start()
    try:
        _wait(entered)
        close_id = _close_id()
        attempt = lease.begin_close_bounded(close_id=close_id, timeout_seconds=0.02)
        assert attempt.state == "BUSY"
        assert attempt.active_operations == 0
        assert attempt.active_commits == 1
        assert attempt.ticket is not None
        still_committing = lease.finish_close(attempt.ticket)
        assert still_committing.state == "BUSY"
        assert still_committing.active_commits == 1
        assert still_committing.ticket is attempt.ticket
        with pytest.raises(ProfileLeaseError) as denied:
            with lease.commit_operation():
                pass
        _assert_code(denied, "PROFILE_LEASE_CLOSE_BUSY")
        release.set()
        _join(worker)
        assert not worker_errors
        assert lease.finish_close(attempt.ticket).state == "RELEASED"
    finally:
        release.set()
        _join(worker)
        if lease._fd >= 0 or lease._namespace_handle >= 0:
            lease.close()


def test_admitted_thread_can_finish_nested_operation_and_commit_after_fence(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    entered = threading.Event()
    continue_nested = threading.Event()
    nested_done = threading.Event()
    release = threading.Event()
    worker_errors: list[BaseException] = []

    def pre_admitted_work():
        try:
            with lease.operation():
                entered.set()
                assert continue_nested.wait(5)
                with lease.operation():
                    with lease.commit_operation():
                        nested_done.set()
                assert release.wait(5)
        except BaseException as exc:
            worker_errors.append(exc)

    worker = threading.Thread(target=pre_admitted_work)
    worker.start()
    try:
        _wait(entered)
        attempt = lease.begin_close_bounded(close_id=_close_id(), timeout_seconds=0.02)
        assert attempt.state == "BUSY"
        continue_nested.set()
        _wait(nested_done)
        with pytest.raises(ProfileLeaseError) as denied:
            with lease.operation():
                pass
        _assert_code(denied, "PROFILE_LEASE_CLOSE_BUSY")
        release.set()
        _join(worker)
        assert not worker_errors
        assert lease.finish_close(attempt.ticket).state == "RELEASED"
    finally:
        continue_nested.set()
        release.set()
        _join(worker)
        if lease._fd >= 0 or lease._namespace_handle >= 0:
            lease.close()


def test_legacy_close_wait_first_rechecks_generation_after_condition_wake(tmp_path):
    class ObservedCondition(threading.Condition):
        def __init__(self, lock):
            super().__init__(lock)
            self.wait_entered = threading.Event()

        def wait(self, timeout=None):
            self.wait_entered.set()
            return super().wait(timeout)

    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    observed = ObservedCondition(lease._close_lock)
    lease._operation_changed = observed
    operation_entered = threading.Event()
    release_operation = threading.Event()
    legacy_started = threading.Event()
    legacy_outcome: list[object] = []
    worker_errors: list[BaseException] = []

    def active_operation():
        try:
            with lease.operation():
                operation_entered.set()
                assert release_operation.wait(5)
        except BaseException as exc:
            worker_errors.append(exc)

    def legacy_close():
        legacy_started.set()
        try:
            legacy_outcome.append(lease.close())
        except BaseException as exc:
            legacy_outcome.append(exc)

    active = threading.Thread(target=active_operation)
    active.start()
    legacy = None
    try:
        _wait(operation_entered)
        legacy = threading.Thread(target=legacy_close)
        legacy.start()
        _wait(legacy_started)
        _wait(observed.wait_entered)

        attempt = lease.begin_close_bounded(close_id=_close_id(), timeout_seconds=0.02)
        assert attempt.state == "BUSY"
        assert attempt.ticket is not None

        release_operation.set()
        _join(active)
        _join(legacy)
        assert not worker_errors
        assert len(legacy_outcome) == 1
        assert isinstance(legacy_outcome[0], ProfileLeaseError)
        assert legacy_outcome[0].code == "PROFILE_LEASE_CLOSE_BUSY"
        assert lease._fd >= 0
        with pytest.raises(ProfileLeaseError) as still_owned:
            ProfileLease.acquire(profile)
        _assert_code(still_owned, "PROFILE_IN_USE")
        assert lease.finish_close(attempt.ticket).state == "RELEASED"
    finally:
        release_operation.set()
        _join(active)
        if legacy is not None:
            _join(legacy)
        if lease._fd >= 0 or lease._namespace_handle >= 0:
            lease.close()


def test_snapshot_barrier_refuses_generation_and_legacy_close_stays_compatible(tmp_path):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    with lease.snapshot_barrier(timeout_seconds=1) as cut:
        lease.assert_snapshot_cut(cut)
        attempt = lease.begin_close_bounded(close_id=_close_id(), timeout_seconds=0.1)
        assert attempt.state == "BUSY_SNAPSHOT"
        assert attempt.ticket is None and attempt.generation is None
        assert attempt.reason_code == "PROFILE_SNAPSHOT_BUSY"
        with pytest.raises(ProfileLeaseError) as legacy_during_cut:
            lease.close()
        _assert_code(legacy_during_cut, "PROFILE_SNAPSHOT_BUSY")
        lease.assert_snapshot_cut(cut)

    attempt = lease.begin_close_bounded(close_id=_close_id(), timeout_seconds=1)
    assert attempt.state == "READY_TO_RELEASE"
    with pytest.raises(ProfileLeaseError) as snapshot_denied:
        with lease.snapshot_barrier(timeout_seconds=0.1):
            pass
    _assert_code(snapshot_denied, "PROFILE_LEASE_CLOSE_BUSY")
    assert lease.finish_close(attempt.ticket).state == "RELEASED"

    own_scope_lease = ProfileLease.acquire(tmp_path / "own-scope")
    with own_scope_lease.operation():
        assert own_scope_lease.close() is None
    assert own_scope_lease._fd < 0

    foreign_scope_lease = ProfileLease.acquire(tmp_path / "foreign-scope")
    entered = threading.Event()
    release = threading.Event()
    outcome: list[object] = []

    def held_operation():
        with foreign_scope_lease.operation():
            entered.set()
            assert release.wait(5)

    def old_close():
        try:
            outcome.append(foreign_scope_lease.close())
        except BaseException as exc:
            outcome.append(exc)

    active = threading.Thread(target=held_operation)
    closer = threading.Thread(target=old_close)
    active.start()
    try:
        _wait(entered)
        closer.start()
        release.set()
        _join(active)
        _join(closer)
        assert outcome == [None]
    finally:
        release.set()
        _join(active)
        if closer.ident is not None:
            _join(closer)
        if foreign_scope_lease._fd >= 0:
            foreign_scope_lease.close()


def test_close_ticket_is_unforgeable_unserializable_and_release_uncertainty_retries(
    tmp_path, monkeypatch
):
    lease = ProfileLease.acquire(tmp_path / "profile")
    foreign = ProfileLease.acquire(tmp_path / "foreign")
    attempt = lease.begin_close_bounded(close_id=_close_id(), timeout_seconds=1)
    ticket = attempt.ticket
    assert type(ticket) is CloseTicket
    with pytest.raises(TypeError):
        copy.copy(ticket)
    with pytest.raises(TypeError):
        copy.deepcopy(ticket)
    with pytest.raises(TypeError):
        pickle.dumps(ticket)
    forged = object.__new__(CloseTicket)
    with pytest.raises(ProfileLeaseError) as invalid:
        lease.close_attempt_status(forged)
    _assert_code(invalid, "PROFILE_LEASE_CLOSE_TICKET_INVALID")
    with pytest.raises(ProfileLeaseError) as foreign_ticket:
        foreign.close_attempt_status(ticket)
    _assert_code(foreign_ticket, "PROFILE_LEASE_CLOSE_TICKET_INVALID")

    original_unlock = profile_lease._unlock
    calls = 0

    def fail_once(fd):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise OSError("controlled ambiguous unlock")
        return original_unlock(fd)

    monkeypatch.setattr(profile_lease, "_unlock", fail_once)
    uncertain = lease.finish_close(ticket)
    assert uncertain.state == "RELEASE_UNCERTAIN"
    assert uncertain.reason_code == "PROFILE_LEASE_RELEASE_UNCERTAIN"
    assert uncertain.ticket is ticket
    assert uncertain.generation == attempt.generation
    assert lease._fd >= 0
    assert lease.close_attempt_status(ticket).state == "RELEASE_UNCERTAIN"
    with pytest.raises(ProfileLeaseError) as fenced:
        with lease.operation():
            pass
    _assert_code(fenced, "PROFILE_LEASE_CLOSE_BUSY")

    monkeypatch.setattr(profile_lease, "_unlock", original_unlock)
    released = lease.finish_close(ticket)
    assert released.state == "RELEASED"
    assert lease.close_attempt_status(ticket).state == "RELEASED"
    assert foreign.close() is None


@pytest.mark.parametrize("method", ["close_attempt_status", "finish_close"])
def test_partially_initialized_ticket_has_stable_error_without_lease_mutation(
    tmp_path, method
):
    lease = ProfileLease.acquire(tmp_path / method)
    attempt = lease.begin_close_bounded(close_id=_close_id(), timeout_seconds=0.02)
    issued = attempt.ticket
    assert issued is not None
    before = (
        lease._fd,
        lease._namespace_handle,
        lease._close_state,
        lease._close_generation_sequence,
        lease._close_generation,
        lease._close_id,
        lease._close_ticket,
        lease._close_unlock_confirmed,
        dict(lease._active_operations),
        dict(lease._commit_operations),
    )

    forged = object.__new__(type(issued))
    object.__setattr__(forged, "_lease_ref", weakref.ref(lease))
    with pytest.raises(ProfileLeaseError) as failure:
        getattr(lease, method)(forged)
    _assert_code(failure, "PROFILE_LEASE_CLOSE_TICKET_INVALID")

    after = (
        lease._fd,
        lease._namespace_handle,
        lease._close_state,
        lease._close_generation_sequence,
        lease._close_generation,
        lease._close_id,
        lease._close_ticket,
        lease._close_unlock_confirmed,
        dict(lease._active_operations),
        dict(lease._commit_operations),
    )
    assert after == before
    status = lease.close_attempt_status(issued)
    assert status.state == "READY_TO_RELEASE"
    assert status.ticket is issued
    assert status.active_operations == status.active_commits == 0
    lease.assert_owner()
    assert lease.finish_close(issued).state == "RELEASED"
