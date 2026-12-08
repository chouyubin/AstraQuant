from __future__ import annotations

import ctypes
import json
import os
from pathlib import Path
import subprocess
from uuid import UUID

import pytest

from aq_next.persistence import profile_lease
from aq_next.persistence.profile_lease import (
    ProfileLease,
    ProfileLeaseError,
    bind_profile_store_target,
)
from aq_next.providers.settings import LLMSettingsStore


pytestmark = pytest.mark.skipif(os.name != "nt", reason="Windows handle identity contract")


def _directory_link(source: Path, target: Path) -> None:
    try:
        os.symlink(source, target, target_is_directory=True)
        return
    except OSError:
        result = subprocess.run(
            ["cmd.exe", "/d", "/c", "mklink", "/J", str(target), str(source)],
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode != 0:
            raise OSError(
                result.returncode,
                result.stderr or result.stdout or "junction creation failed",
            )


def _windows_posix_replace(source: Path, target: Path) -> None:
    """Replace a leaf with FileRenameInfoEx POSIX semantics (flags 1|2)."""
    class RenameInfoEx(ctypes.Structure):
        _fields_ = (
            ("Flags", ctypes.c_uint32),
            ("RootDirectory", ctypes.c_void_p),
            ("FileNameLength", ctypes.c_uint32),
            ("FileName", ctypes.c_wchar * 1),
        )

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.CreateFileW.argtypes = (
        ctypes.c_wchar_p,
        ctypes.c_uint32,
        ctypes.c_uint32,
        ctypes.c_void_p,
        ctypes.c_uint32,
        ctypes.c_uint32,
        ctypes.c_void_p,
    )
    kernel32.CreateFileW.restype = ctypes.c_void_p
    kernel32.SetFileInformationByHandle.argtypes = (
        ctypes.c_void_p,
        ctypes.c_int,
        ctypes.c_void_p,
        ctypes.c_uint32,
    )
    kernel32.SetFileInformationByHandle.restype = ctypes.c_int
    kernel32.CloseHandle.argtypes = (ctypes.c_void_p,)
    handle = kernel32.CreateFileW(
        str(source), 0x80000000 | 0x00010000, 7, None, 3, 0, None
    )
    if handle in (None, ctypes.c_void_p(-1).value):
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        encoded_name = str(target).encode("utf-16-le")
        buffer_size = ctypes.sizeof(RenameInfoEx) + len(encoded_name)
        buffer = ctypes.create_string_buffer(buffer_size)
        info = ctypes.cast(buffer, ctypes.POINTER(RenameInfoEx)).contents
        info.Flags = 0x1 | 0x2  # REPLACE_IF_EXISTS | POSIX_SEMANTICS
        info.RootDirectory = None
        info.FileNameLength = len(encoded_name)
        ctypes.memmove(
            ctypes.addressof(buffer) + RenameInfoEx.FileName.offset,
            encoded_name,
            len(encoded_name),
        )
        if not kernel32.SetFileInformationByHandle(
            handle, 22, buffer, buffer_size
        ):
            raise ctypes.WinError(ctypes.get_last_error())
    finally:
        kernel32.CloseHandle(handle)


def test_windows_file_id_info_distinguishes_same_volume_entries(tmp_path):
    first = tmp_path / "first"
    second = tmp_path / "second"
    first.mkdir()
    second.mkdir()
    first_handle = profile_lease._windows_open(first, directory=True, create=False)
    second_handle = profile_lease._windows_open(second, directory=True, create=False)
    first_alias_handle = profile_lease._windows_open(first, directory=True, create=False)
    try:
        first_identity, first_is_directory, first_is_reparse, _ = (
            profile_lease._windows_file_metadata(first_handle)
        )
        second_identity, _, _, _ = profile_lease._windows_file_metadata(second_handle)
        alias_identity, _, _, _ = profile_lease._windows_file_metadata(first_alias_handle)
        assert len(first_identity[1]) == 16
        assert first_is_directory
        assert not first_is_reparse
        assert first_identity == alias_identity
        assert first_identity != second_identity
        assert first_identity[0] == second_identity[0]
    finally:
        profile_lease._close_namespace(first_alias_handle)
        profile_lease._close_namespace(second_handle)
        profile_lease._close_namespace(first_handle)


def test_windows_extended_alias_and_same_identity_root_bind_standard_settings(
    tmp_path, monkeypatch
):
    actual_profile = tmp_path / "profile"
    actual_profile.mkdir()
    alias_profile = Path("\\\\?\\" + str(actual_profile))
    lease = None
    original_handle = alias_handle = -1
    try:
        original_handle = profile_lease._windows_open(
            actual_profile, directory=True, create=False
        )
        alias_handle = profile_lease._windows_open(
            alias_profile, directory=True, create=False
        )
        original_identity = profile_lease._windows_file_metadata(original_handle)[0]
        alias_identity = profile_lease._windows_file_metadata(alias_handle)[0]
        assert original_identity == alias_identity
        assert str(alias_profile).casefold() != str(actual_profile).casefold()

        # Model a valid merged namespace whose resolve spelling remains the
        # caller's alias. Acceptance must come from the OS handle identity.
        monkeypatch.setattr(
            profile_lease,
            "_resolved_key",
            lambda path: os.path.normcase(os.path.normpath(str(path))),
        )
        lease = ProfileLease.acquire(alias_profile)
        assert lease._namespace_identity == original_identity
        assert lease._namespace_identity == profile_lease._windows_file_metadata(
            lease._namespace_handle
        )[0]
        handle_final_path = profile_lease._windows_final_key(lease._namespace_handle)
        assert handle_final_path == lease._resolved_root
        assert str(alias_profile).casefold() != handle_final_path.casefold()

        requested = alias_profile / "settings.json"
        bound = bind_profile_store_target(
            lease, str(requested), profile_root=actual_profile
        )
        assert bound == lease.assert_store_path(str(bound))
        standard_settings = LLMSettingsStore(actual_profile, profile_lease=lease)
        assert standard_settings.root == actual_profile
        assert standard_settings.settings_path == bound
        assert standard_settings.secret_store.path == lease.assert_store_path(
            actual_profile / "secrets.dpapi"
        )

        standard_settings.save(
            {"base_url": "https://first.invalid/v1", "api_key": "first-isolated-key"}
        )
        standard_settings.save(
            {"base_url": "https://second.invalid/v1", "api_key": "second-isolated-key"}
        )
        reopened_settings = LLMSettingsStore(actual_profile, profile_lease=lease)
        reopened_config, reopened_key = reopened_settings.connection_settings()
        assert reopened_key == "second-isolated-key"
        assert reopened_config.base_url == "https://second.invalid/v1"

        other_profile = tmp_path / "other-profile"
        other_profile.mkdir()
        with pytest.raises(ProfileLeaseError) as unbound_root:
            bind_profile_store_target(
                lease,
                other_profile / "caller-chosen.json",
                profile_root=other_profile,
            )
        assert unbound_root.value.code == "PROFILE_STORE_PATH_INVALID"
        with pytest.raises(ProfileLeaseError) as unbound_store:
            lease.assert_store_path(other_profile / "caller-chosen.json")
        assert unbound_store.value.code == "PROFILE_STORE_PATH_INVALID"

        replacement = bound.with_name("external-replacement.tmp")
        replacement.write_text("external", encoding="utf-8")
        with pytest.raises(ProfileLeaseError) as rejected_swap:
            with lease.commit_operation():
                with lease.store_path_scope(bound, allow_leaf_replacement=True):
                    os.replace(replacement, bound)
        assert rejected_swap.value.code == "PROFILE_STORE_PATH_INVALID"
        with pytest.raises(ProfileLeaseError) as still_rejected:
            lease.assert_store_path(bound)
        assert still_rejected.value.code == "PROFILE_STORE_RECOVERY_REQUIRED"
    finally:
        if lease is not None:
            lease.close()
        if alias_handle >= 0:
            profile_lease._close_namespace(alias_handle)
        if original_handle >= 0:
            profile_lease._close_namespace(original_handle)


def test_windows_store_path_rejects_parent_reparse_point_and_hardlink(tmp_path):
    profile = tmp_path / "profile"
    outside = tmp_path / "outside"
    profile.mkdir()
    outside.mkdir()
    linked_parent = profile / "linked"
    try:
        _directory_link(outside, linked_parent)
    except OSError as exc:
        pytest.fail(f"directory reparse fixture could not be created: {exc}")

    original = profile / "original.bin"
    original.write_bytes(b"isolated")
    hardlink = profile / "hardlink.bin"
    os.link(original, hardlink)
    lease = ProfileLease.acquire(profile)
    try:
        with pytest.raises(ProfileLeaseError) as parent_link:
            lease.assert_store_path(linked_parent / "escape.bin")
        assert parent_link.value.code == "PROFILE_STORE_PATH_INVALID"
        with pytest.raises(ProfileLeaseError) as linked_file:
            lease.assert_store_path(hardlink)
        assert linked_file.value.code == "PROFILE_STORE_PATH_INVALID"
    finally:
        lease.close()
        os.rmdir(linked_parent)


def test_windows_store_path_rejects_file_exchange_before_next_operation(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    target = profile / "settings.json"
    target.write_text("before", encoding="utf-8")
    lease = ProfileLease.acquire(profile)
    try:
        bound = lease.assert_store_path(target)
        replacement = profile / "replacement.tmp"
        replacement.write_text("after", encoding="utf-8")
        os.replace(replacement, bound)
        with pytest.raises(ProfileLeaseError) as exchanged:
            lease.assert_store_path(str(bound))
        assert exchanged.value.code == "PROFILE_STORE_PATH_INVALID"
    finally:
        lease.close()


def test_windows_store_path_rejects_parent_exchange_before_next_operation(tmp_path):
    profile = tmp_path / "profile"
    nested = profile / "stores"
    profile.mkdir()
    nested.mkdir()
    target = nested / "settings.json"
    target.write_text("before", encoding="utf-8")
    lease = ProfileLease.acquire(profile)
    try:
        lease.assert_store_path(target)
        moved = profile / "stores-moved"
        nested.rename(moved)
        nested.mkdir()
        target.write_text("replacement parent", encoding="utf-8")
        with pytest.raises(ProfileLeaseError) as exchanged:
            lease.assert_store_path(target)
        assert exchanged.value.code == "PROFILE_STORE_PATH_INVALID"
    finally:
        lease.close()


def test_windows_replace_store_leaf_requires_commit_and_exact_scope(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    target = profile / "settings.json"
    target.write_text("before", encoding="utf-8")
    staged = profile / ".staged-settings"
    staged.write_text("after", encoding="utf-8")
    lease = ProfileLease.acquire(profile)
    try:
        bound = lease.assert_store_path(target)
        with lease.store_path_scope(bound, allow_leaf_replacement=True):
            with pytest.raises(ProfileLeaseError) as no_commit:
                lease.replace_store_leaf(bound, staged)
        assert no_commit.value.code == "PROFILE_COMMIT_SCOPE_REQUIRED"

        with lease.commit_operation():
            with pytest.raises(ProfileLeaseError) as no_scope:
                lease.replace_store_leaf(bound, staged)
        assert no_scope.value.code == "PROFILE_STORE_SCOPE_REQUIRED"

        wrong_target = profile / "other.json"
        with lease.commit_operation():
            with lease.store_path_scope(wrong_target, allow_leaf_replacement=True):
                with pytest.raises(ProfileLeaseError) as wrong_scope:
                    lease.replace_store_leaf(bound, staged)
        assert wrong_scope.value.code == "PROFILE_STORE_SCOPE_REQUIRED"
    finally:
        lease.close()
    with pytest.raises(ProfileLeaseError) as closed:
        lease.replace_store_leaf(bound, staged)
    assert closed.value.code == "PROFILE_LEASE_NOT_OWNER"


def test_windows_replace_store_leaf_rejects_cross_parent_and_hardlink_stage(tmp_path):
    profile = tmp_path / "profile"
    other = tmp_path / "other"
    profile.mkdir()
    other.mkdir()
    target = profile / "settings.json"
    target.write_text("before", encoding="utf-8")
    stage_in_other = other / ".stage"
    stage_in_other.write_text("outside", encoding="utf-8")
    stage = profile / ".stage"
    stage.write_text("after", encoding="utf-8")
    hardlink = profile / ".stage-link"
    os.link(stage, hardlink)
    lease = ProfileLease.acquire(profile)
    try:
        bound = lease.assert_store_path(target)
        with lease.commit_operation():
            with lease.store_path_scope(bound, allow_leaf_replacement=True):
                with pytest.raises(ProfileLeaseError) as cross_parent:
                    lease.replace_store_leaf(bound, stage_in_other)
        assert cross_parent.value.code == "PROFILE_STORE_PATH_INVALID"

        with lease.commit_operation():
            with lease.store_path_scope(bound, allow_leaf_replacement=True):
                with pytest.raises(ProfileLeaseError) as hardlinked:
                    lease.replace_store_leaf(bound, stage)
        assert hardlinked.value.code == "PROFILE_STORE_PATH_INVALID"
        assert target.read_text(encoding="utf-8") == "before"
    finally:
        lease.close()


def test_windows_replace_store_leaf_rejects_reparse_stage(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    target = profile / "settings.json"
    target.write_text("before", encoding="utf-8")
    source = profile / "stage-source"
    source.write_text("after", encoding="utf-8")
    staged = profile / ".stage-link"
    try:
        os.symlink(source, staged)
    except OSError as exc:
        pytest.skip(f"file symlink fixture is unavailable: {exc}")
    lease = ProfileLease.acquire(profile)
    try:
        bound = lease.assert_store_path(target)
        with lease.commit_operation():
            with lease.store_path_scope(bound, allow_leaf_replacement=True):
                with pytest.raises(ProfileLeaseError) as reparse:
                    lease.replace_store_leaf(bound, staged)
        assert reparse.value.code == "PROFILE_STORE_PATH_INVALID"
        assert target.read_text(encoding="utf-8") == "before"
    finally:
        lease.close()


def test_windows_replace_store_leaf_preserves_external_exchange_and_blocks_recovery(
    tmp_path, monkeypatch
):
    profile = tmp_path / "profile"
    profile.mkdir()
    target = profile / "settings.json"
    target.write_bytes(b"bound-before")
    staged = profile / ".staged-settings"
    staged.write_bytes(b"staged-new")
    external = profile / ".external-settings"
    external.write_bytes(b"external-exchange")
    lease = ProfileLease.acquire(profile)
    second_lease = None
    lease_closed = False
    try:
        bound = lease.assert_store_path(target)
        original_replace = profile_lease._windows_replace_file
        replace_calls = []

        def exchange_then_replace(replaced_path, replacement_path, backup_path):
            replace_calls.append((replaced_path, replacement_path, backup_path))
            # All identities are pinned and the target data handle has been
            # closed. The exact POSIX flags now exchange the leaf before the
            # atomic backup receipt is created.
            _windows_posix_replace(external, target)
            return original_replace(replaced_path, replacement_path, backup_path)

        monkeypatch.setattr(
            profile_lease, "_windows_replace_file", exchange_then_replace
        )
        with lease.commit_operation():
            with pytest.raises(ProfileLeaseError) as conflict:
                with lease.store_path_scope(bound, allow_leaf_replacement=True):
                    lease.replace_store_leaf(bound, staged)
        assert conflict.value.code == "PROFILE_STORE_PATH_INVALID"
        assert len(replace_calls) == 1, repr(conflict.value.__cause__)
        assert not external.exists()

        journals = list(profile.glob(".aqn-store-recovery-*.json"))
        assert len(journals) == 1
        journal = json.loads(journals[0].read_text(encoding="utf-8"))
        expected_pin = profile / journal["expected_pin"]
        staged_pin = profile / journal["staged_pin"]
        displaced = profile / journal["displaced_backup"]
        assert expected_pin.read_bytes() == b"bound-before"
        assert staged_pin.read_bytes() == b"staged-new"
        retained = {
            path.read_bytes()
            for path in (target, staged, expected_pin, staged_pin, displaced)
            if path.exists()
        }
        assert b"bound-before" in retained
        assert b"external-exchange" in retained
        assert b"staged-new" in retained
        with pytest.raises(ProfileLeaseError) as blocked_current:
            lease.assert_store_path(target)
        assert blocked_current.value.code == "PROFILE_STORE_RECOVERY_REQUIRED"

        lease.close()
        lease_closed = True
        second_lease = ProfileLease.acquire(profile)
        with pytest.raises(ProfileLeaseError) as blocked_reopened:
            second_lease.assert_store_path(target)
        assert blocked_reopened.value.code == "PROFILE_STORE_RECOVERY_REQUIRED"
    finally:
        if second_lease is not None:
            second_lease.close()
        if not lease_closed:
            lease.close()


def test_windows_replace_store_leaf_records_posix_exchange_before_first_pin(
    tmp_path, monkeypatch
):
    profile = tmp_path / "profile"
    profile.mkdir()
    target = profile / "settings.json"
    target.write_bytes(b"bound-before")
    staged = profile / ".staged-settings"
    staged.write_bytes(b"staged-new")
    external = profile / ".external-settings"
    external.write_bytes(b"external-exchange")
    lease = ProfileLease.acquire(profile)
    reopened_lease = None
    try:
        bound = lease.assert_store_path(target)
        settings = LLMSettingsStore(profile, profile_lease=lease)
        credential_before = settings._credential_binding_identity()
        assert isinstance(credential_before[0], str)
        assert isinstance(credential_before[1], int)
        original_validate = ProfileLease._validate_windows_store_path
        original_replace = profile_lease._windows_replace_file
        validation_calls = []
        replace_calls = []

        def exchange_before_first_pin(self, path):
            validation_calls.append(path)
            if self is lease and len(validation_calls) == 2:
                # The store scope has pinned the parent and released the leaf
                # handle, but replace_store_leaf has not made a durable pin.
                _windows_posix_replace(external, target)
            return original_validate(self, path)

        def count_replace(replaced_path, replacement_path, backup_path):
            replace_calls.append((replaced_path, replacement_path, backup_path))
            return original_replace(replaced_path, replacement_path, backup_path)

        monkeypatch.setattr(
            ProfileLease, "_validate_windows_store_path", exchange_before_first_pin
        )
        monkeypatch.setattr(profile_lease, "_windows_replace_file", count_replace)
        with lease.commit_operation():
            with pytest.raises(ProfileLeaseError) as conflict:
                with lease.store_path_scope(bound, allow_leaf_replacement=True):
                    lease.replace_store_leaf(bound, staged)
        assert conflict.value.code == "PROFILE_STORE_PATH_INVALID"
        assert len(validation_calls) == 2
        assert not replace_calls
        assert target.read_bytes() == b"external-exchange"
        assert not external.exists()
        assert staged.read_bytes() == b"staged-new"

        journals = list(profile.glob(".aqn-store-recovery-*.json"))
        assert len(journals) == 1
        journal = json.loads(journals[0].read_text(encoding="utf-8"))
        assert journal["phase"] == "scope-identity-conflict"
        assert journal["expected_identity"] is not None
        assert journal["observed_identity"] is not None
        assert journal["expected_identity"] != journal["observed_identity"]

        with pytest.raises(ProfileLeaseError) as blocked_current:
            lease.assert_store_path(target)
        assert blocked_current.value.code == "PROFILE_STORE_RECOVERY_REQUIRED"
        with pytest.raises(ProfileLeaseError):
            settings._credential_binding_identity()

        lease.close()
        reopened_lease = ProfileLease.acquire(profile)
        with pytest.raises(ProfileLeaseError) as blocked_reopened:
            reopened_lease.assert_store_path(target)
        assert blocked_reopened.value.code == "PROFILE_STORE_RECOVERY_REQUIRED"
    finally:
        if reopened_lease is not None:
            reopened_lease.close()
        lease.close()


def test_windows_replace_store_leaf_data_handle_blocks_posix_exchange_at_first_pin(
    tmp_path, monkeypatch
):
    profile = tmp_path / "profile"
    profile.mkdir()
    target = profile / "settings.json"
    target.write_bytes(b"bound-before")
    staged = profile / ".staged-settings"
    staged.write_bytes(b"staged-new")
    external = profile / ".external-settings"
    external.write_bytes(b"external-exchange")
    lease = ProfileLease.acquire(profile)
    reopened_lease = None
    try:
        bound = lease.assert_store_path(target)
        original_link = profile_lease._windows_create_hardlink_from_handle
        native_errors = []
        replace_calls = []

        def exchange_before_expected_pin(file_handle, parent_handle, leaf_name):
            try:
                # At this point the target data handle is open with no
                # FILE_SHARE_DELETE. Same-flags POSIX rename must fail closed.
                _windows_posix_replace(external, target)
            except OSError as exc:
                native_errors.append(exc.winerror or exc.errno)
                raise
            native_errors.append(0)
            return original_link(file_handle, parent_handle, leaf_name)

        monkeypatch.setattr(
            profile_lease,
            "_windows_create_hardlink_from_handle",
            exchange_before_expected_pin,
        )
        monkeypatch.setattr(
            profile_lease,
            "_windows_replace_file",
            lambda *args: replace_calls.append(args),
        )
        with lease.commit_operation():
            with pytest.raises(ProfileLeaseError) as conflict:
                with lease.store_path_scope(bound, allow_leaf_replacement=True):
                    lease.replace_store_leaf(bound, staged)
        assert conflict.value.code == "PROFILE_STORE_PATH_INVALID"
        assert native_errors == [32]
        assert not replace_calls
        assert target.read_bytes() == b"bound-before"
        assert staged.read_bytes() == b"staged-new"
        assert external.read_bytes() == b"external-exchange"
        assert len(list(profile.glob(".aqn-store-recovery-*.json"))) == 1

        with pytest.raises(ProfileLeaseError) as blocked_current:
            lease.assert_store_path(target)
        assert blocked_current.value.code == "PROFILE_STORE_RECOVERY_REQUIRED"
        lease.close()
        reopened_lease = ProfileLease.acquire(profile)
        with pytest.raises(ProfileLeaseError) as blocked_reopened:
            reopened_lease.assert_store_path(target)
        assert blocked_reopened.value.code == "PROFILE_STORE_RECOVERY_REQUIRED"
    finally:
        if reopened_lease is not None:
            reopened_lease.close()
        lease.close()


def test_windows_replace_store_leaf_backup_name_collision_is_never_overwritten(
    tmp_path, monkeypatch
):
    profile = tmp_path / "profile"
    profile.mkdir()
    target = profile / "settings.json"
    target.write_bytes(b"bound-before")
    staged = profile / ".staged-settings"
    staged.write_bytes(b"staged-new")
    transaction_uuid = UUID("00000000-0000-0000-0000-000000000123")
    monkeypatch.setattr(profile_lease.uuid, "uuid4", lambda: transaction_uuid)
    prefix = profile_lease._store_recovery_journal_prefix(("settings.json",))
    displaced = profile / f"{prefix}{transaction_uuid.hex}-displaced"
    displaced.write_bytes(b"protected-existing-backup")
    lease = ProfileLease.acquire(profile)
    try:
        bound = lease.assert_store_path(target)
        with lease.commit_operation():
            with pytest.raises(ProfileLeaseError):
                with lease.store_path_scope(bound, allow_leaf_replacement=True):
                    lease.replace_store_leaf(bound, staged)
        assert target.read_bytes() == b"bound-before"
        assert staged.read_bytes() == b"staged-new"
        assert displaced.read_bytes() == b"protected-existing-backup"
        journal_path = next(profile.glob(".aqn-store-recovery-*.json"))
        journal = json.loads(journal_path.read_text(encoding="utf-8"))
        assert (profile / journal["expected_pin"]).read_bytes() == b"bound-before"
        assert (profile / journal["staged_pin"]).read_bytes() == b"staged-new"
        with pytest.raises(ProfileLeaseError) as blocked:
            lease.assert_store_path(target)
        assert blocked.value.code == "PROFILE_STORE_RECOVERY_REQUIRED"
    finally:
        lease.close()


def test_windows_forged_file_ids_do_not_authorize_an_unbound_root(
    tmp_path,
):
    profile = tmp_path / "profile"
    other = tmp_path / "other-profile"
    profile.mkdir()
    other.mkdir()
    lease = ProfileLease.acquire(profile)
    original_namespace_identity = lease._namespace_identity
    forged_identity = (1, b"\xA5" * 16)

    try:
        lease._namespace_identity = forged_identity
        with pytest.raises(ProfileLeaseError) as unbound:
            lease.assert_store_path(other / "settings.json")
        assert unbound.value.code == "PROFILE_PATH_UNTRUSTED"
    finally:
        lease._namespace_identity = original_namespace_identity
        lease.close()
