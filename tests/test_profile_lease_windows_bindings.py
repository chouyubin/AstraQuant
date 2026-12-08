"""Focused Windows ABI reuse checks; only temporary files and original Leases."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import ctypes
import gc
import json
import os
from pathlib import Path
import threading

import pytest

from aq_next.persistence import profile_lease as lease_module
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


pytestmark = pytest.mark.skipif(os.name != "nt", reason="Windows native binding regression")


def test_windows_binding_instance_is_shared_during_concurrent_access():
    barrier = threading.Barrier(4)

    def read_binding():
        barrier.wait(timeout=5)
        binding = lease_module._windows_bindings()
        ctypes_module, kernel32 = lease_module._windows_api()
        return binding, ctypes_module, kernel32, kernel32.GetFileInformationByHandleEx

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(read_binding) for _ in range(4)]
        rows = [future.result(timeout=5) for future in futures]
    for row in rows[1:]:
        assert all(current is first for current, first in zip(row, rows[0]))
    assert rows[0][1] is ctypes


def test_windows_existing_directory_chain_checks_ancestors_once_with_relative_opens(
    tmp_path, monkeypatch
):
    def unexpected_resolve(_path):
        pytest.fail("Windows ancestry identity is checked through a pinned handle")

    checked = []
    relative_opens = []
    original_assert_owned_directory = lease_module.assert_owned_directory
    original_open_relative = lease_module._windows_open_relative

    def count_ancestry_check(path, **kwargs):
        checked.append(path)
        return original_assert_owned_directory(path, **kwargs)

    def count_relative_open(parent_handle, name, **kwargs):
        relative_opens.append((parent_handle, name, kwargs))
        return original_open_relative(parent_handle, name, **kwargs)

    def unexpected_full_path_identity(_path):
        pytest.fail("ancestry nodes must be opened relative to their pinned parent")

    monkeypatch.setattr(lease_module, "_resolved_key", unexpected_resolve)
    monkeypatch.setattr(lease_module, "assert_owned_directory", count_ancestry_check)
    monkeypatch.setattr(lease_module, "_windows_directory_identity", unexpected_full_path_identity)
    monkeypatch.setattr(lease_module, "_windows_open_relative", count_relative_open)
    chain = lease_module._existing_directory_chain(tmp_path, include_self=True)
    target = tmp_path.absolute()
    expected = []
    current = target
    while True:
        expected.append(current)
        if current.parent == current:
            break
        current = current.parent

    assert chain == tuple(expected)
    assert checked == [target]
    assert len(relative_opens) == len(target.relative_to(Path(target.anchor)).parts)
    assert all(
        kwargs == {
            "directory": True,
            "create": False,
            "metadata_only": True,
        }
        for _parent, _name, kwargs in relative_opens
    )


def test_windows_existing_directory_chain_closes_handles_after_identity_error(
    tmp_path, monkeypatch
):
    opened = []
    closed = []
    metadata_calls = 0
    original_open = lease_module._windows_open
    original_open_relative = lease_module._windows_open_relative
    original_metadata = lease_module._windows_file_metadata
    original_close = lease_module._close_namespace

    def track_open(*args, **kwargs):
        handle = original_open(*args, **kwargs)
        opened.append(handle)
        return handle

    def track_relative_open(*args, **kwargs):
        handle = original_open_relative(*args, **kwargs)
        opened.append(handle)
        return handle

    def fail_second_metadata(handle):
        nonlocal metadata_calls
        metadata_calls += 1
        if metadata_calls == 2:
            raise OSError("injected metadata read failure")
        return original_metadata(handle)

    def track_close(handle):
        closed.append(handle)
        return original_close(handle)

    monkeypatch.setattr(lease_module, "_windows_open", track_open)
    monkeypatch.setattr(lease_module, "_windows_open_relative", track_relative_open)
    monkeypatch.setattr(lease_module, "_windows_file_metadata", fail_second_metadata)
    monkeypatch.setattr(lease_module, "_close_namespace", track_close)

    with pytest.raises(ProfileLeaseError) as failure:
        lease_module._existing_directory_chain(tmp_path, include_self=True)

    assert failure.value.code == "PROFILE_PATH_UNTRUSTED"
    assert len(opened) >= 2
    assert closed == list(reversed(opened))


@pytest.mark.parametrize("error_type", [OSError, KeyboardInterrupt])
def test_windows_existing_directory_chain_preserves_close_errors_and_cancellation(
    tmp_path, monkeypatch, error_type
):
    opened = []
    closed = []
    error_raised = False
    original_open = lease_module._windows_open
    original_open_relative = lease_module._windows_open_relative
    original_close = lease_module._close_namespace

    def track_open(*args, **kwargs):
        handle = original_open(*args, **kwargs)
        opened.append(handle)
        return handle

    def track_relative_open(*args, **kwargs):
        handle = original_open_relative(*args, **kwargs)
        opened.append(handle)
        return handle

    def fail_first_close(handle):
        nonlocal error_raised
        closed.append(handle)
        original_close(handle)
        if not error_raised:
            error_raised = True
            raise error_type("injected ancestry handle close failure")

    monkeypatch.setattr(lease_module, "_windows_open", track_open)
    monkeypatch.setattr(lease_module, "_windows_open_relative", track_relative_open)
    monkeypatch.setattr(lease_module, "_close_namespace", fail_first_close)

    if error_type is KeyboardInterrupt:
        with pytest.raises(KeyboardInterrupt, match="injected ancestry handle close failure"):
            lease_module._existing_directory_chain(tmp_path, include_self=True)
    else:
        with pytest.raises(ProfileLeaseError) as failure:
            lease_module._existing_directory_chain(tmp_path, include_self=True)
        assert failure.value.code == "PROFILE_PATH_UNTRUSTED"
        assert "handles could not be closed" in str(failure.value)

    assert error_raised
    assert len(opened) >= 2
    assert closed == list(reversed(opened))


def test_repeated_and_concurrent_relative_reads_do_not_retain_new_pointer_types(tmp_path):
    leaf = tmp_path / "original.bin"
    leaf.write_bytes(b"original temporary file")
    parent = lease_module._windows_open(tmp_path, directory=True, create=False)

    def read_one():
        handle = lease_module._windows_open_relative(
            parent, leaf.name, directory=False, create=False, metadata_only=True
        )
        try:
            return lease_module._windows_file_metadata(handle)
        finally:
            lease_module._close_namespace(handle)

    try:
        expected = read_one()
        assert expected[1:] == (False, False, 1)
        assert len(expected[0][1]) == 16
        gc.collect()
        warmed_pointer_types = set(ctypes._pointer_type_cache)
        for _ in range(12):
            assert read_one() == expected

        barrier = threading.Barrier(4)

        def concurrent_reads():
            barrier.wait(timeout=5)
            return [read_one() for _ in range(12)]

        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = [pool.submit(concurrent_reads) for _ in range(4)]
            for future in futures:
                assert future.result(timeout=10) == [expected] * 12
        gc.collect()
        assert set(ctypes._pointer_type_cache) == warmed_pointer_types
    finally:
        lease_module._close_namespace(parent)


def test_cached_bindings_still_read_live_identity_link_count_and_handle_rename(tmp_path):
    original = tmp_path / "original.txt"
    other = tmp_path / "other.txt"
    alias = tmp_path / "alias.txt"
    renamed = tmp_path / "renamed.txt"
    original.write_text("original", encoding="utf-8")
    other.write_text("other", encoding="utf-8")
    parent = lease_module._windows_open(
        tmp_path, directory=True, create=False, extra_access=0x2 | 0x40
    )
    handle = lease_module._windows_open_relative(
        parent, original.name, directory=False, create=False, delete_access=True
    )
    try:
        identity, is_directory, is_reparse, links = lease_module._windows_file_metadata(handle)
        assert not is_directory and not is_reparse and links == 1
        assert lease_module._windows_file_metadata(parent)[1:3] == (True, False)
        other_handle = lease_module._windows_open_relative(
            parent, other.name, directory=False, create=False, metadata_only=True
        )
        try:
            assert lease_module._windows_file_metadata(other_handle)[0] != identity
        finally:
            lease_module._close_namespace(other_handle)

        lease_module._windows_create_hardlink_from_handle(handle, parent, alias.name)
        assert lease_module._windows_file_metadata(handle) == (identity, False, False, 2)
        alias_handle = lease_module._windows_open_relative(
            parent, alias.name, directory=False, create=False, metadata_only=True
        )
        try:
            assert lease_module._windows_file_metadata(alias_handle) == (identity, False, False, 2)
        finally:
            lease_module._close_namespace(alias_handle)

        lease_module._windows_rename_handle_relative(
            handle, parent, renamed.name, replace_existing=False
        )
        assert not original.exists() and renamed.exists()
        assert lease_module._windows_file_metadata(handle) == (identity, False, False, 2)
        lease_module._close_namespace(handle)
        closed_handle, handle = handle, -1
        with pytest.raises(OSError):
            lease_module._windows_file_metadata(closed_handle)
        # Python's file open does not share DELETE with the pinned rename
        # handle; inspect bytes only after that original handle is closed.
        assert renamed.read_text(encoding="utf-8") == "original"

        alias.unlink()
        handle = lease_module._windows_open_relative(
            parent, renamed.name, directory=False, create=False, metadata_only=True
        )
        assert lease_module._windows_file_metadata(handle) == (identity, False, False, 1)
    finally:
        if handle >= 0:
            lease_module._close_namespace(handle)
        lease_module._close_namespace(parent)


def test_child_commit_keeps_live_parent_and_thread_admission_checks(tmp_path):
    parent = ProfileLease.acquire(tmp_path / "parent")
    child_root = parent.profile_root / "backtest" / "bounded-child"
    try:
        with parent.operation():
            def foreign_thread_admission():
                with pytest.raises(ProfileLeaseError) as denied:
                    with parent.child_profile_operation(child_root):
                        pytest.fail("another thread cannot borrow the parent's operation")
                return denied.value.code

            with ThreadPoolExecutor(max_workers=1) as pool:
                assert pool.submit(foreign_thread_admission).result(timeout=10) == "PROFILE_CHILD_MAIN_OPERATION_REQUIRED"

            with parent.child_profile_operation(child_root) as child:
                child_identity = lease_module._windows_fd_file_identity(child._fd)
                with child.commit_operation():
                    child.assert_owner()
                    assert lease_module._windows_fd_file_identity(child._fd) == child_identity
                    with pytest.raises(ProfileLeaseError) as busy:
                        child.close()
                    assert busy.value.code == "PROFILE_LEASE_BUSY"
                child.assert_owner()
                parent.assert_owner()
            with pytest.raises(ProfileLeaseError) as closed:
                child.assert_owner()
            assert closed.value.code == "PROFILE_LEASE_NOT_OWNER"
        parent.assert_owner()
    finally:
        parent.close()


def test_cached_write_flush_and_replace_preserve_journal_and_displaced_file(tmp_path):
    journal = tmp_path / "test-journal.json"
    payload = {"schema": "CONTROLLED-TEST", "state": "original", "unknown": None}
    expected = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    parent = lease_module._windows_open(
        tmp_path, directory=True, create=False, extra_access=0x2 | 0x40
    )
    try:
        lease_module._windows_write_replacement_journal(parent, journal.name, payload)
        assert journal.read_bytes() == expected
        with pytest.raises(OSError):
            lease_module._windows_write_replacement_journal(
                parent, journal.name, {"state": "must-not-overwrite"}
            )
        assert journal.read_bytes() == expected

        target = tmp_path / "target.bin"
        replacement = tmp_path / "replacement.bin"
        backup = tmp_path / "displaced.bin"
        target.write_bytes(b"old temporary content")
        replacement.write_bytes(b"new temporary content")
        lease_module._windows_replace_file(target, replacement, backup)
        assert target.read_bytes() == b"new temporary content"
        assert backup.read_bytes() == b"old temporary content"
        assert not replacement.exists()
        assert journal.read_bytes() == expected
    finally:
        lease_module._close_namespace(parent)
