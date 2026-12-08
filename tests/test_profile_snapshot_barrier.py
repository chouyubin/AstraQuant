import inspect
import math
import os
from pathlib import Path
import queue
import threading
import time

import pytest

import aq_next.persistence.profile_lease as profile_lease_module
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


def _wait_for_state(lease, expected, timeout=2.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with lease._operation_changed:
            if lease._snapshot_state == expected:
                return
        time.sleep(0.001)
    pytest.fail(f"snapshot state did not become {expected}")


def _assert_code(error, expected):
    assert isinstance(error, ProfileLeaseError)
    assert error.code == expected


def test_snapshot_barrier_drains_admitted_operation_and_allows_its_nested_work(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    entered = threading.Event()
    continue_operation = threading.Event()
    nested_operation_done = threading.Event()
    nested_commit_done = threading.Event()
    operation_done = threading.Event()
    cut_entered = threading.Event()
    leave_cut = threading.Event()
    errors = queue.Queue()
    cut_box = queue.Queue()

    def existing_operation():
        try:
            with lease.operation():
                entered.set()
                assert continue_operation.wait(3)
                with lease.operation():
                    nested_operation_done.set()
                with lease.commit_operation():
                    nested_commit_done.set()
        except BaseException as exc:
            errors.put(exc)
        finally:
            operation_done.set()

    def take_cut():
        try:
            with lease.snapshot_barrier(timeout_seconds=4.0) as cut:
                lease.assert_snapshot_cut(cut)
                cut_box.put(cut)
                cut_entered.set()
                assert leave_cut.wait(3)
                lease.assert_snapshot_cut(cut)
        except BaseException as exc:
            errors.put(exc)

    operation_thread = threading.Thread(target=existing_operation)
    operation_thread.start()
    assert entered.wait(2)

    barrier_thread = threading.Thread(target=take_cut)
    barrier_thread.start()
    _wait_for_state(lease, "DRAINING")

    with pytest.raises(ProfileLeaseError) as blocked_operation:
        with lease.operation():
            pytest.fail("a new operation entered while the lease was draining")
    _assert_code(blocked_operation.value, "PROFILE_SNAPSHOT_BUSY")
    with pytest.raises(ProfileLeaseError) as blocked_commit:
        with lease.commit_operation():
            pytest.fail("a new commit entered while the lease was draining")
    _assert_code(blocked_commit.value, "PROFILE_SNAPSHOT_BUSY")

    continue_operation.set()
    assert nested_operation_done.wait(2)
    assert nested_commit_done.wait(2)
    assert operation_done.wait(2)
    assert cut_entered.wait(2)
    cut = cut_box.get_nowait()
    with pytest.raises(ProfileLeaseError) as concurrent_barrier:
        with lease.snapshot_barrier(timeout_seconds=1.0):
            pytest.fail("a concurrent barrier entered an active cut")
    _assert_code(concurrent_barrier.value, "PROFILE_SNAPSHOT_BUSY")

    with pytest.raises(ProfileLeaseError) as frozen_operation:
        with lease.operation():
            pytest.fail("a new operation entered while the lease was frozen")
    _assert_code(frozen_operation.value, "PROFILE_SNAPSHOT_BUSY")
    with pytest.raises(ProfileLeaseError) as frozen_commit:
        with lease.commit_operation():
            pytest.fail("a new commit entered while the lease was frozen")
    _assert_code(frozen_commit.value, "PROFILE_SNAPSHOT_BUSY")
    with pytest.raises(ProfileLeaseError) as close_during_cut:
        lease.close()
    _assert_code(close_during_cut.value, "PROFILE_SNAPSHOT_BUSY")

    leave_cut.set()
    operation_thread.join(2)
    barrier_thread.join(2)
    assert not operation_thread.is_alive()
    assert not barrier_thread.is_alive()
    assert errors.empty(), list(errors.queue)
    with pytest.raises(ProfileLeaseError) as expired:
        lease.assert_snapshot_cut(cut)
    _assert_code(expired.value, "PROFILE_SNAPSHOT_CUT_INVALID")

    with lease.operation():
        pass
    lease.close()


def test_snapshot_barrier_waits_for_commit_only_and_allows_nested_operation(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    entered = threading.Event()
    continue_commit = threading.Event()
    nested_operation_done = threading.Event()
    nested_commit_done = threading.Event()
    commit_done = threading.Event()
    cut_entered = threading.Event()
    leave_cut = threading.Event()
    errors = queue.Queue()

    def existing_commit_only():
        try:
            with lease.commit_operation():
                entered.set()
                assert continue_commit.wait(3)
                with lease.operation():
                    nested_operation_done.set()
                with lease.commit_operation():
                    nested_commit_done.set()
        except BaseException as exc:
            errors.put(exc)
        finally:
            commit_done.set()

    def take_cut():
        try:
            with lease.snapshot_barrier(timeout_seconds=4.0) as cut:
                lease.assert_snapshot_cut(cut)
                cut_entered.set()
                assert leave_cut.wait(3)
        except BaseException as exc:
            errors.put(exc)

    commit_thread = threading.Thread(target=existing_commit_only)
    commit_thread.start()
    assert entered.wait(2)
    barrier_thread = threading.Thread(target=take_cut)
    barrier_thread.start()
    _wait_for_state(lease, "DRAINING")

    with pytest.raises(ProfileLeaseError) as blocked_operation:
        with lease.operation():
            pytest.fail("independent operation entered during drain")
    _assert_code(blocked_operation.value, "PROFILE_SNAPSHOT_BUSY")
    with pytest.raises(ProfileLeaseError) as blocked_commit:
        with lease.commit_operation():
            pytest.fail("independent commit entered during drain")
    _assert_code(blocked_commit.value, "PROFILE_SNAPSHOT_BUSY")

    continue_commit.set()
    assert nested_operation_done.wait(2)
    assert nested_commit_done.wait(2)
    assert commit_done.wait(2)
    assert cut_entered.wait(2)
    leave_cut.set()
    commit_thread.join(2)
    barrier_thread.join(2)
    assert not commit_thread.is_alive()
    assert not barrier_thread.is_alive()
    assert errors.empty(), list(errors.queue)
    lease.close()


@pytest.mark.parametrize(
    "timeout_seconds",
    [0, -0.1, 60.0001, math.nan, math.inf, -math.inf, True, "1", None],
)
def test_snapshot_barrier_rejects_invalid_timeout_without_changing_lease(tmp_path, timeout_seconds):
    lease = ProfileLease.acquire(tmp_path / "profile")
    with pytest.raises(ProfileLeaseError) as invalid:
        with lease.snapshot_barrier(timeout_seconds=timeout_seconds):
            pytest.fail("invalid timeout created a snapshot cut")
    _assert_code(invalid.value, "PROFILE_SNAPSHOT_TIMEOUT_INVALID")
    assert lease._snapshot_state == "OPEN"
    with lease.operation():
        pass
    lease.assert_owner()
    lease.close()


def test_snapshot_timeout_reopens_admission_and_preserves_os_lease(tmp_path):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    entered = threading.Event()
    release = threading.Event()
    errors = queue.Queue()

    def active_operation():
        try:
            with lease.operation():
                entered.set()
                assert release.wait(3)
        except BaseException as exc:
            errors.put(exc)

    worker = threading.Thread(target=active_operation)
    worker.start()
    assert entered.wait(2)
    with pytest.raises(ProfileLeaseError) as timeout:
        with lease.snapshot_barrier(timeout_seconds=0.05):
            pytest.fail("barrier should time out while an operation is active")
    _assert_code(timeout.value, "PROFILE_SNAPSHOT_TIMEOUT")
    assert lease._snapshot_state == "OPEN"
    with lease.operation():
        pass
    with pytest.raises(ProfileLeaseError) as still_owned:
        ProfileLease.acquire(profile)
    _assert_code(still_owned.value, "PROFILE_IN_USE")

    release.set()
    worker.join(2)
    assert not worker.is_alive()
    assert errors.empty(), list(errors.queue)
    lease.assert_owner()
    lease.close()


def test_snapshot_barrier_rejects_reentry_and_invalidates_cut_after_exception(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    with lease.operation():
        with pytest.raises(ProfileLeaseError) as from_operation:
            with lease.snapshot_barrier():
                pytest.fail("barrier entered from an operation")
        _assert_code(from_operation.value, "PROFILE_SNAPSHOT_BUSY")
    with lease.commit_operation():
        with pytest.raises(ProfileLeaseError) as from_commit:
            with lease.snapshot_barrier():
                pytest.fail("barrier entered from a commit")
        _assert_code(from_commit.value, "PROFILE_SNAPSHOT_BUSY")

    first = None
    with pytest.raises(RuntimeError, match="capture aborted"):
        with lease.snapshot_barrier(timeout_seconds=1.0) as cut:
            first = cut
            lease.assert_snapshot_cut(cut)
            with pytest.raises(ProfileLeaseError) as nested_barrier:
                with lease.snapshot_barrier():
                    pytest.fail("nested barrier entered")
            _assert_code(nested_barrier.value, "PROFILE_SNAPSHOT_BUSY")
            raise RuntimeError("capture aborted")

    assert lease._snapshot_state == "OPEN"
    with pytest.raises(ProfileLeaseError) as expired:
        lease.assert_snapshot_cut(first)
    _assert_code(expired.value, "PROFILE_SNAPSHOT_CUT_INVALID")
    with lease.operation():
        pass
    lease.close()


def test_snapshot_barrier_accepts_sixty_second_limit_and_uses_new_generations(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    with lease.snapshot_barrier(timeout_seconds=60.0) as first:
        lease.assert_snapshot_cut(first)
    with lease.snapshot_barrier(timeout_seconds=0.001) as second:
        lease.assert_snapshot_cut(second)
        assert second.generation > first.generation
    lease.close()


def test_snapshot_cut_is_lease_and_thread_bound_and_checks_path_identity(tmp_path, monkeypatch):
    lease = ProfileLease.acquire(tmp_path / "profile")
    other_lease = ProfileLease.acquire(tmp_path / "other-profile")
    cut = None

    with lease.snapshot_barrier(timeout_seconds=1.0) as active_cut:
        cut = active_cut
        lease.assert_snapshot_cut(active_cut)
        with pytest.raises(ProfileLeaseError) as wrong_lease:
            other_lease.assert_snapshot_cut(active_cut)
        _assert_code(wrong_lease.value, "PROFILE_SNAPSHOT_CUT_INVALID")
        with pytest.raises(ProfileLeaseError) as fabricated:
            lease.assert_snapshot_cut(object())
        _assert_code(fabricated.value, "PROFILE_SNAPSHOT_CUT_INVALID")

        thread_result = queue.Queue()

        def assert_from_other_thread():
            try:
                lease.assert_snapshot_cut(active_cut)
            except ProfileLeaseError as exc:
                thread_result.put(exc.code)

        thread = threading.Thread(target=assert_from_other_thread)
        thread.start()
        thread.join(2)
        assert not thread.is_alive()
        assert thread_result.get_nowait() == "PROFILE_SNAPSHOT_CUT_INVALID"

        original_pid = lease._pid
        lease._pid = original_pid + 1
        try:
            with pytest.raises(ProfileLeaseError) as lost_owner:
                lease.assert_snapshot_cut(active_cut)
            _assert_code(lost_owner.value, "PROFILE_LEASE_NOT_OWNER")
        finally:
            lease._pid = original_pid

        original_namespace = lease._namespace_handle
        lease._namespace_handle = other_lease._namespace_handle
        try:
            with pytest.raises(ProfileLeaseError) as changed_namespace:
                lease.assert_snapshot_cut(active_cut)
            _assert_code(changed_namespace.value, "PROFILE_SNAPSHOT_CUT_INVALID")
        finally:
            lease._namespace_handle = original_namespace

        if os.name == "nt":
            original_metadata = profile_lease_module._windows_file_metadata
            namespace_handle = lease._namespace_handle
            assert type(namespace_handle) is int and namespace_handle >= 0
            observed_native_identity = []

            def report_mismatched_namespace_identity(handle):
                metadata = original_metadata(handle)
                if handle != namespace_handle:
                    return metadata
                real_identity = metadata[0]
                injected_identity = (real_identity[0] ^ 1, real_identity[1])
                observed_native_identity.append((real_identity, injected_identity))
                return (injected_identity, *metadata[1:])

            # Read real metadata from the pinned handle, then alter only that
            # response. This reaches the original Lease namespace guard; it does
            # not replace the filesystem object or the guard itself.
            with monkeypatch.context() as native_identity_patch:
                native_identity_patch.setattr(
                    profile_lease_module, "_windows_file_metadata",
                    report_mismatched_namespace_identity,
                )
                with pytest.raises(ProfileLeaseError) as changed_path:
                    lease.assert_snapshot_cut(active_cut)
                _assert_code(changed_path.value, "PROFILE_PATH_UNTRUSTED")
            assert len(observed_native_identity) == 1
            real_identity, injected_identity = observed_native_identity[0]
            assert real_identity != injected_identity
            assert profile_lease_module._windows_file_metadata is original_metadata
        else:
            # Keep the POSIX cached-stat identity seam separate from the Windows
            # native pinned-handle metadata test.
            replacement = tmp_path / "replacement"
            replacement.mkdir()
            replacement_stat = replacement.stat()
            with monkeypatch.context() as patch:
                patch.setattr(
                    profile_lease_module,
                    "assert_owned_directory",
                    lambda _path: replacement_stat,
                )
                with pytest.raises(ProfileLeaseError) as changed_path:
                    lease.assert_snapshot_cut(active_cut)
                _assert_code(changed_path.value, "PROFILE_PATH_UNTRUSTED")

        # The original lease remains usable after the injected identity response
        # has been restored.
        lease.assert_snapshot_cut(active_cut)

    with pytest.raises(ProfileLeaseError) as stale:
        lease.assert_snapshot_cut(cut)
    _assert_code(stale.value, "PROFILE_SNAPSHOT_CUT_INVALID")
    other_lease.close()
    lease.close()


def test_close_waiter_rechecks_barrier_before_unlocking(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    close_waiting = threading.Event()
    operation_entered = threading.Event()
    release_operation = threading.Event()
    cut_entered = threading.Event()
    release_cut = threading.Event()
    close_started = threading.Event()
    close_result = queue.Queue()
    errors = queue.Queue()

    class ObservedCondition(threading.Condition):
        def wait(self, timeout=None):
            close_waiting.set()
            return super().wait(timeout)

    lease._operation_changed = ObservedCondition(lease._close_lock)

    def active_operation():
        try:
            with lease.operation():
                operation_entered.set()
                assert release_operation.wait(3)
        except BaseException as exc:
            errors.put(exc)

    def waiting_close():
        close_started.set()
        try:
            lease.close()
        except ProfileLeaseError as exc:
            close_result.put(exc.code)
        except BaseException as exc:
            errors.put(exc)
        else:
            close_result.put("CLOSED")

    def take_cut():
        try:
            with lease.snapshot_barrier(timeout_seconds=4.0) as cut:
                lease.assert_snapshot_cut(cut)
                cut_entered.set()
                assert release_cut.wait(3)
        except BaseException as exc:
            errors.put(exc)

    operation_thread = threading.Thread(target=active_operation)
    operation_thread.start()
    assert operation_entered.wait(2)
    close_thread = threading.Thread(target=waiting_close)
    close_thread.start()
    assert close_started.wait(2)
    assert close_waiting.wait(2)

    barrier_thread = threading.Thread(target=take_cut)
    barrier_thread.start()
    _wait_for_state(lease, "DRAINING")
    release_operation.set()
    operation_thread.join(2)
    assert not operation_thread.is_alive()
    assert cut_entered.wait(2)
    close_thread.join(2)
    assert not close_thread.is_alive()
    assert close_result.get_nowait() == "PROFILE_SNAPSHOT_BUSY"
    with pytest.raises(ProfileLeaseError) as close_during_cut:
        lease.close()
    _assert_code(close_during_cut.value, "PROFILE_SNAPSHOT_BUSY")

    release_cut.set()
    barrier_thread.join(2)
    assert not barrier_thread.is_alive()
    assert errors.empty(), list(errors.queue)
    with lease.operation():
        pass
    lease.close()


def test_closed_lease_cannot_start_snapshot_barrier(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    lease.close()
    with pytest.raises(ProfileLeaseError) as closed:
        with lease.snapshot_barrier(timeout_seconds=1.0):
            pytest.fail("closed lease created a cut")
    _assert_code(closed.value, "PROFILE_LEASE_NOT_OWNER")


def test_test_process_imports_profile_lease_from_this_checkout():
    expected = Path(__file__).resolve().parents[1] / "src" / "aq_next" / "persistence" / "profile_lease.py"
    assert Path(inspect.getsourcefile(ProfileLease)).resolve() == expected.resolve()
    assert Path(profile_lease_module.__file__).resolve() == expected.resolve()
