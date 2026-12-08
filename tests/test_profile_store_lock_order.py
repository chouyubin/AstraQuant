from __future__ import annotations

import os
import threading

import pytest

from aq_next.persistence.profile_lease import ProfileLease


class _ObservedRLock:
    """Observe contention while preserving the wrapped RLock's behavior."""

    def __init__(self, lock, *, thread_ids, attempted, acquired, first_scope_released):
        self._lock = lock
        self._thread_ids = thread_ids
        self._attempted = attempted
        self._acquired = acquired
        self._first_scope_released = first_scope_released
        self._depths = {}
        self._depths_lock = threading.Lock()
        self.acquired_after_first_scope_release = []

    def acquire(self, *args, **kwargs):
        thread_id = threading.get_ident()
        if thread_id == self._thread_ids.get("second"):
            self._attempted.set()
        acquired = self._lock.acquire(*args, **kwargs)
        if acquired:
            with self._depths_lock:
                depth = self._depths.get(thread_id, 0)
                self._depths[thread_id] = depth + 1
            if thread_id == self._thread_ids.get("second") and depth == 0:
                self.acquired_after_first_scope_release.append(
                    self._first_scope_released.is_set()
                )
                self._acquired.set()
        return acquired

    def release(self):
        thread_id = threading.get_ident()
        with self._depths_lock:
            depth = self._depths.get(thread_id, 0)
            if depth <= 0:
                raise RuntimeError("release without a matching acquire")
            if thread_id == self._thread_ids.get("first") and depth == 1:
                # The outermost path scope releases its per-path lock before
                # releasing this shared gate.
                self._first_scope_released.set()
            if depth == 1:
                self._depths.pop(thread_id)
            else:
                self._depths[thread_id] = depth - 1
        self._lock.release()

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.release()


def test_path_and_sqlite_scopes_share_one_lock_order(tmp_path, isolated_profile_lease_factory):
    if os.name != "nt":
        pytest.skip("the per-path namespace serialization is Windows-specific")

    profile = tmp_path / "profile"
    profile.mkdir()
    stores = profile / "stores"
    stores.mkdir()
    path_a = stores / "first.sqlite3"
    path_b = stores / "second.sqlite3"
    path_a.touch()
    path_b.touch()
    lease: ProfileLease = isolated_profile_lease_factory(profile)

    first_path_held = threading.Event()
    second_gate_attempted = threading.Event()
    second_gate_acquired = threading.Event()
    first_path_released = threading.Event()
    first_nested_scopes_done = threading.Event()
    second_nested_scopes_done = threading.Event()
    first_done = threading.Event()
    second_done = threading.Event()
    thread_ids = {}
    errors = []
    observed_gate = _ObservedRLock(
        lease._store_scope_order_lock,
        thread_ids=thread_ids,
        attempted=second_gate_attempted,
        acquired=second_gate_acquired,
        first_scope_released=first_path_released,
    )
    lease._store_scope_order_lock = observed_gate

    def first_worker():
        thread_ids["first"] = threading.get_ident()
        try:
            with lease.operation():
                with lease.store_path_scope(path_a):
                    first_path_held.set()
                    if not second_gate_attempted.wait(5):
                        raise AssertionError("second thread did not attempt the shared gate")
                    with lease.sqlite_connection_scope(target=path_a):
                        with lease.store_path_scope(path_b):
                            first_nested_scopes_done.set()
            first_done.set()
        except BaseException as exc:
            errors.append(exc)

    def second_worker():
        thread_ids["second"] = threading.get_ident()
        try:
            with lease.operation():
                with lease.sqlite_connection_scope(target=path_b):
                    with lease.store_path_scope(path_a):
                        second_nested_scopes_done.set()
            second_done.set()
        except BaseException as exc:
            errors.append(exc)

    first = threading.Thread(target=first_worker, name="path-then-sqlite", daemon=True)
    second = threading.Thread(target=second_worker, name="sqlite-then-path", daemon=True)
    first.start()
    assert first_path_held.wait(5), "first thread did not acquire its path scope"
    second.start()

    first.join(10)
    second.join(10)
    assert not first.is_alive(), "first thread remained blocked in a store scope"
    assert not second.is_alive(), "second thread remained blocked in a store scope"
    assert not errors, f"store scope worker failed: {errors!r}"
    assert second_gate_attempted.is_set()
    assert second_gate_acquired.is_set()
    assert observed_gate.acquired_after_first_scope_release == [True]
    assert first_path_released.is_set()
    assert first_nested_scopes_done.is_set()
    assert second_nested_scopes_done.is_set()
    assert first_done.is_set()
    assert second_done.is_set()
