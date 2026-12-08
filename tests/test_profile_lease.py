from __future__ import annotations

import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import threading
import time
from types import SimpleNamespace

import pytest

from aq_next.persistence.profile_lease import LOCK_FILE_NAME, ProfileLease, ProfileLeaseError


def test_sqlite_connection_scope_requires_lease_scope_and_serializes_lifetimes(tmp_path):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    first_entered = threading.Event()
    release_first = threading.Event()
    second_entered = threading.Event()
    errors = []

    with pytest.raises(ProfileLeaseError) as missing_outer_scope:
        with lease.sqlite_connection_scope():
            pass
    assert missing_outer_scope.value.code == "PROFILE_SQLITE_SCOPE_REQUIRED"

    with lease.operation():
        with lease.sqlite_connection_scope():
            with pytest.raises(ProfileLeaseError) as close_while_open:
                lease.close()
            assert close_while_open.value.code == "PROFILE_LEASE_BUSY"

    def first_connection():
        try:
            with lease.operation():
                with lease.sqlite_connection_scope():
                    with lease.sqlite_connection_scope():
                        db = sqlite3.connect(profile / "scope.sqlite3")
                        try:
                            db.execute("CREATE TABLE IF NOT EXISTS sample (value INTEGER)")
                            first_entered.set()
                            assert release_first.wait(5)
                        finally:
                            db.close()
        except BaseException as exc:  # propagate thread failures to the test
            errors.append(exc)

    def second_connection():
        try:
            with lease.operation():
                with lease.sqlite_connection_scope():
                    second_entered.set()
                    db = sqlite3.connect(profile / "scope.sqlite3")
                    try:
                        db.execute("SELECT value FROM sample").fetchall()
                    finally:
                        db.close()
        except BaseException as exc:
            errors.append(exc)

    first = threading.Thread(target=first_connection)
    second = threading.Thread(target=second_connection)
    first.start()
    assert first_entered.wait(5)
    second.start()
    try:
        assert not second_entered.wait(0.1)
    finally:
        release_first.set()
    first.join(5)
    second.join(5)
    assert not first.is_alive()
    assert not second.is_alive()
    assert not errors
    assert second_entered.is_set()
    lease.close()


def test_direct_close_drains_cross_thread_commit_before_releasing_lease(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    commit_entered = threading.Event()
    release_commit = threading.Event()
    close_waiting = threading.Event()
    close_finished = threading.Event()
    errors = []
    original_wait = lease._operation_changed.wait

    def observed_wait(timeout=None):
        close_waiting.set()
        return original_wait(timeout)

    lease._operation_changed.wait = observed_wait

    def commit_worker():
        try:
            with lease.commit_operation():
                commit_entered.set()
                assert release_commit.wait(5)
        except BaseException as exc:
            errors.append(exc)

    def close_worker():
        try:
            lease.close()
        except BaseException as exc:
            errors.append(exc)
        finally:
            close_finished.set()

    worker = threading.Thread(target=commit_worker)
    closer = threading.Thread(target=close_worker)
    worker.start()
    try:
        assert commit_entered.wait(5)
        closer.start()
        assert close_waiting.wait(5)
        assert not close_finished.is_set()
        assert lease._fd >= 0
        assert lease.lifecycle_state == "CLOSING"
    finally:
        release_commit.set()
        worker.join(5)
        if closer.ident is not None:
            closer.join(5)
        lease._operation_changed.wait = original_wait
    assert not worker.is_alive()
    assert not closer.is_alive()
    assert not errors
    assert close_finished.is_set()
    assert lease.lifecycle_state == "CLOSED"


def test_direct_close_drains_sqlite_scope_after_outer_operation_exits(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    sqlite_entered = threading.Event()
    release_sqlite = threading.Event()
    close_waiting = threading.Event()
    close_finished = threading.Event()
    errors = []
    original_wait = lease._operation_changed.wait

    def observed_wait(timeout=None):
        close_waiting.set()
        return original_wait(timeout)

    lease._operation_changed.wait = observed_wait

    def sqlite_worker():
        scope = lease.sqlite_connection_scope()
        try:
            with lease.operation():
                scope.__enter__()
            sqlite_entered.set()
            assert release_sqlite.wait(5)
            scope.__exit__(None, None, None)
        except BaseException as exc:
            errors.append(exc)

    def close_worker():
        try:
            lease.close()
        except BaseException as exc:
            errors.append(exc)
        finally:
            close_finished.set()

    worker = threading.Thread(target=sqlite_worker)
    closer = threading.Thread(target=close_worker)
    worker.start()
    try:
        assert sqlite_entered.wait(5)
        assert not lease._active_operations
        assert not lease._commit_operations
        assert lease._sqlite_connection_scopes
        closer.start()
        assert close_waiting.wait(5)
        assert not close_finished.is_set()
        assert lease._fd >= 0
        assert lease.lifecycle_state == "CLOSING"
    finally:
        release_sqlite.set()
        worker.join(5)
        if closer.ident is not None:
            closer.join(5)
        lease._operation_changed.wait = original_wait
    assert not worker.is_alive()
    assert not closer.is_alive()
    assert not errors
    assert close_finished.is_set()
    assert lease.lifecycle_state == "CLOSED"


def test_reentrant_operation_close_waits_for_other_thread_without_waiting_on_self(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    commit_entered = threading.Event()
    release_commit = threading.Event()
    close_waiting = threading.Event()
    errors = []
    original_wait = lease._operation_changed.wait

    def observed_wait(timeout=None):
        close_waiting.set()
        return original_wait(timeout)

    lease._operation_changed.wait = observed_wait

    def commit_worker():
        try:
            with lease.commit_operation():
                commit_entered.set()
                assert release_commit.wait(5)
        except BaseException as exc:
            errors.append(exc)

    def release_after_close_starts():
        assert close_waiting.wait(5)
        release_commit.set()

    worker = threading.Thread(target=commit_worker)
    releaser = threading.Thread(target=release_after_close_starts)
    worker.start()
    try:
        assert commit_entered.wait(5)
        releaser.start()
        with lease.operation():
            lease.close()
            assert lease.lifecycle_state == "CLOSED"
    finally:
        release_commit.set()
        worker.join(5)
        if releaser.ident is not None:
            releaser.join(5)
        lease._operation_changed.wait = original_wait
    assert not worker.is_alive()
    assert not releaser.is_alive()
    assert not errors
    assert lease.lifecycle_state == "CLOSED"


def _symlink(source: Path, target: Path, *, directory: bool = False) -> None:
    try:
        os.symlink(source, target, target_is_directory=directory)
    except OSError as exc:
        pytest.skip(f"platform cannot create test symlink: {exc}")


def _child_environment() -> dict[str, str]:
    environment = os.environ.copy()
    source = str(Path(__file__).parents[1] / "src")
    environment["PYTHONPATH"] = source + os.pathsep + environment.get("PYTHONPATH", "")
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    return environment


def test_same_profile_is_exclusive_and_persistent_file_is_reusable(tmp_path):
    profile = tmp_path / "profile"
    first = ProfileLease.acquire(profile)
    first.assert_owner()
    assert not os.get_inheritable(first._fd)
    lock_path = profile / LOCK_FILE_NAME
    with pytest.raises(ProfileLeaseError) as conflict:
        ProfileLease.acquire(profile)
    assert conflict.value.code == "PROFILE_IN_USE"

    first.close()
    first.close()
    content = lock_path.read_bytes()
    assert lock_path.exists() and lock_path.read_bytes() == content
    with ProfileLease.acquire(profile) as second:
        second.assert_owner()
    assert lock_path.exists() and lock_path.read_bytes() == content
    moved = tmp_path / "profile-after-close"
    profile.rename(moved)
    moved.rename(profile)


def test_different_profiles_are_independent(tmp_path):
    first = ProfileLease.acquire(tmp_path / "first")
    second = ProfileLease.acquire(tmp_path / "second")
    try:
        first.assert_owner()
        second.assert_owner()
        assert first.lock_path != second.lock_path
    finally:
        second.close()
        first.close()


def test_relative_profile_root_is_frozen_before_working_directory_changes(tmp_path, monkeypatch):
    start = tmp_path / "start"
    other = tmp_path / "other"
    start.mkdir()
    other.mkdir()
    monkeypatch.chdir(start)
    lease = ProfileLease.acquire("profile")
    try:
        assert lease.profile_root == start / "profile"
        monkeypatch.chdir(other)
        with pytest.raises(ProfileLeaseError) as conflict:
            ProfileLease.acquire(start / "profile")
        assert conflict.value.code == "PROFILE_IN_USE"
        assert not (other / "profile").exists()
    finally:
        lease.close()


def test_empty_crash_file_is_initialized_but_unknown_content_is_not_changed(tmp_path):
    empty_profile = tmp_path / "empty-profile"
    empty_profile.mkdir()
    empty_lock = empty_profile / LOCK_FILE_NAME
    empty_lock.write_bytes(b"")
    with ProfileLease.acquire(empty_profile):
        pass
    assert empty_lock.read_bytes()

    invalid_profile = tmp_path / "invalid-profile"
    invalid_profile.mkdir()
    invalid_lock = invalid_profile / LOCK_FILE_NAME
    invalid_lock.write_bytes(b"UNKNOWN-NONEMPTY-LOCK")
    before = invalid_lock.read_bytes()
    with pytest.raises(ProfileLeaseError) as invalid:
        ProfileLease.acquire(invalid_profile)
    assert invalid.value.code == "PROFILE_LEASE_INVALID"
    assert invalid_lock.read_bytes() == before
    moved = tmp_path / "invalid-profile-after-failure"
    invalid_profile.rename(moved)
    moved.rename(invalid_profile)


@pytest.mark.parametrize("kind", ["hardlink", "symlink"])
def test_linked_lock_file_is_rejected_without_touching_external_file(tmp_path, kind):
    profile = tmp_path / "profile"
    profile.mkdir()
    external = tmp_path / "external-lock"
    external.write_bytes(b"EXTERNAL-LOCK-SENTINEL")
    before = external.read_bytes()
    target = profile / LOCK_FILE_NAME
    if kind == "hardlink":
        os.link(external, target)
    else:
        _symlink(external, target)

    with pytest.raises(ProfileLeaseError) as failure:
        ProfileLease.acquire(profile)
    assert failure.value.code == "PROFILE_PATH_UNTRUSTED"
    assert external.read_bytes() == before


def test_linked_profile_directory_is_rejected_without_external_write(tmp_path):
    external = tmp_path / "external-profile"
    external.mkdir()
    marker = external / "marker"
    marker.write_bytes(b"EXTERNAL-PROFILE-SENTINEL")
    linked = tmp_path / "linked-profile"
    _symlink(external, linked, directory=True)

    with pytest.raises(ProfileLeaseError) as failure:
        ProfileLease.acquire(linked)
    assert failure.value.code == "PROFILE_PATH_UNTRUSTED"
    assert marker.read_bytes() == b"EXTERNAL-PROFILE-SENTINEL"
    assert not (external / LOCK_FILE_NAME).exists()


def test_linked_profile_ancestor_is_rejected_without_external_write(tmp_path):
    external = tmp_path / "external-parent"
    external.mkdir()
    linked_parent = tmp_path / "linked-parent"
    try:
        os.symlink(external, linked_parent, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"platform cannot create test symlink: {exc}")

    with pytest.raises(ProfileLeaseError) as failure:
        ProfileLease.acquire(linked_parent / "profile")
    assert failure.value.code == "PROFILE_PATH_UNTRUSTED"
    assert not (external / "profile").exists()


def test_profile_retirement_marker_is_checked_before_lease_creation(tmp_path):
    import aq_next.persistence.profile_lease as profile_lease

    profile = tmp_path / "retired-profile"
    profile.mkdir()
    root_stat = profile_lease.assert_owned_directory(profile)
    body = {
        "schema": profile_lease._PROFILE_RETIREMENT_SCHEMA,
        "retirement_id": "a" * 32,
        "root_identity": list(profile_lease._identity(root_stat)),
        "root_path_sha256": profile_lease._profile_path_digest(profile),
        "source_receipt_sha256": "b" * 64,
    }
    (profile / profile_lease.PROFILE_RETIREMENT_FILE_NAME).write_bytes(
        profile_lease._canonical_json(body)
    )

    with pytest.raises(ProfileLeaseError) as failure:
        profile_lease._check_profile_control_ancestry(profile)

    assert failure.value.code == "PROFILE_ROOT_RETIRED"
    assert not (profile / LOCK_FILE_NAME).exists()


def test_family_marker_added_between_control_scans_is_seen(tmp_path, monkeypatch):
    import aq_next.persistence.profile_lease as profile_lease

    parent = tmp_path / "family-parent"
    profile = parent / "child"
    profile.mkdir(parents=True)
    original_chain = profile_lease._existing_directory_chain
    scans = []

    def add_marker_after_retirement_scan(path, *, include_self):
        chain = original_chain(path, include_self=include_self)
        scans.append(include_self)
        if len(scans) == 1:
            root_stat = profile_lease.assert_owned_directory(parent)
            body = {
                "schema": profile_lease._CHILD_FAMILY_SCHEMA,
                "family_id": "c" * 32,
                "root_identity": list(profile_lease._identity(root_stat)),
                "root_path_sha256": profile_lease._profile_path_digest(parent),
            }
            (parent / profile_lease.CHILD_FAMILY_FILE_NAME).write_bytes(
                profile_lease._canonical_json(body)
            )
        return chain

    monkeypatch.setattr(
        profile_lease, "_existing_directory_chain", add_marker_after_retirement_scan
    )
    with pytest.raises(ProfileLeaseError) as failure:
        profile_lease._check_profile_control_ancestry(profile)

    assert failure.value.code == "PROFILE_CHILD_OWNER_REQUIRED"
    assert scans == [True, False]
    assert not (profile / LOCK_FILE_NAME).exists()


def test_ancestor_link_replacement_between_control_scans_is_rejected(
    tmp_path, monkeypatch
):
    import aq_next.persistence.profile_lease as profile_lease

    safe_parent = tmp_path / "safe-parent"
    original_parent = tmp_path / "safe-parent-before-swap"
    external_parent = tmp_path / "external-parent"
    profile = safe_parent / "profile"
    safe_parent.mkdir()
    profile.mkdir()
    external_parent.mkdir()
    (external_parent / "profile").mkdir()
    original_chain = profile_lease._existing_directory_chain
    scans = []

    def replace_before_family_scan(path, *, include_self):
        scans.append(include_self)
        if len(scans) == 2:
            safe_parent.rename(original_parent)
            try:
                os.symlink(external_parent, safe_parent, target_is_directory=True)
            except OSError as exc:
                original_parent.rename(safe_parent)
                pytest.skip(f"platform cannot create test symlink: {exc}")
        return original_chain(path, include_self=include_self)

    monkeypatch.setattr(
        profile_lease, "_existing_directory_chain", replace_before_family_scan
    )
    with pytest.raises(ProfileLeaseError) as failure:
        profile_lease._check_profile_control_ancestry(profile)

    assert failure.value.code == "PROFILE_PATH_UNTRUSTED"
    assert scans == [True, False]
    assert not (external_parent / "profile" / LOCK_FILE_NAME).exists()


def test_missing_profile_creation_cannot_escape_replaced_parent(tmp_path, monkeypatch):
    import aq_next.persistence.profile_lease as profile_lease

    safe_parent = tmp_path / "safe-parent"
    external_parent = tmp_path / "external-parent"
    safe_parent.mkdir()
    external_parent.mkdir()
    original_parent = tmp_path / "safe-parent-before-swap"
    original_create = profile_lease._create_child_directory
    attempted = False
    swapped = False

    def replace_parent_at_create(parent, name, namespace_handle):
        nonlocal attempted, swapped
        attempted = True
        try:
            safe_parent.rename(original_parent)
        except OSError:
            # Windows pins the parent without FILE_SHARE_DELETE before this
            # callback, so creation remains beneath the verified namespace.
            pass
        else:
            try:
                os.symlink(external_parent, safe_parent, target_is_directory=True)
            except OSError as exc:
                original_parent.rename(safe_parent)
                pytest.skip(f"platform cannot create test symlink: {exc}")
            swapped = True
        return original_create(parent, name, namespace_handle)

    monkeypatch.setattr(profile_lease, "_create_child_directory", replace_parent_at_create)
    try:
        lease = ProfileLease.acquire(safe_parent / "profile")
    except ProfileLeaseError as failure:
        assert swapped is True
        assert failure.code == "PROFILE_PATH_UNTRUSTED"
    else:
        lease.close()
        assert swapped is False
    assert attempted is True
    assert not (external_parent / "profile").exists()
    assert not (external_parent / "profile" / LOCK_FILE_NAME).exists()


def test_ancestor_replacement_at_lock_open_cannot_create_external_lock(
    tmp_path, monkeypatch
):
    import aq_next.persistence.profile_lease as profile_lease

    safe_parent = tmp_path / "safe-parent"
    external_parent = tmp_path / "external-parent"
    external_profile = external_parent / "profile"
    safe_parent.mkdir()
    external_profile.mkdir(parents=True)
    original_parent = tmp_path / "safe-parent-before-swap"
    original_open = profile_lease._open_lock_file
    attempted = False
    swapped = False

    def replace_ancestor_at_open(
        path, namespace_handle, *, create: bool = True, read_only: bool = False
    ):
        nonlocal attempted, swapped
        attempted = True
        try:
            safe_parent.rename(original_parent)
        except OSError:
            # Windows holds the profile directory without FILE_SHARE_DELETE,
            # so the namespace cannot be replaced at this point.
            pass
        else:
            try:
                os.symlink(external_parent, safe_parent, target_is_directory=True)
            except OSError as exc:
                pytest.fail(f"ancestor-replacement test cannot create its required link: {exc}")
            swapped = True
        return original_open(
            path, namespace_handle, create=create, read_only=read_only
        )

    monkeypatch.setattr(profile_lease, "_open_lock_file", replace_ancestor_at_open)
    try:
        lease = ProfileLease.acquire(safe_parent / "profile")
    except ProfileLeaseError as failure:
        assert swapped is True
        assert failure.code == "PROFILE_PATH_UNTRUSTED"
    else:
        lease.close()
        assert swapped is False
    assert attempted is True
    assert not (external_profile / LOCK_FILE_NAME).exists()


def test_profile_root_replacement_at_lock_open_cannot_create_external_lock(
    tmp_path, monkeypatch
):
    import aq_next.persistence.profile_lease as profile_lease

    profile = tmp_path / "profile"
    external_profile = tmp_path / "external-profile"
    original_profile = tmp_path / "profile-before-swap"
    profile.mkdir()
    external_profile.mkdir()
    original_open = profile_lease._open_lock_file
    attempted = False
    swapped = False

    def replace_root_at_open(
        path, namespace_handle, *, create: bool = True, read_only: bool = False
    ):
        nonlocal attempted, swapped
        attempted = True
        try:
            profile.rename(original_profile)
        except OSError:
            pass
        else:
            try:
                os.symlink(external_profile, profile, target_is_directory=True)
            except OSError as exc:
                original_profile.rename(profile)
                pytest.skip(f"platform cannot create test symlink: {exc}")
            swapped = True
        return original_open(
            path, namespace_handle, create=create, read_only=read_only
        )

    monkeypatch.setattr(profile_lease, "_open_lock_file", replace_root_at_open)
    try:
        lease = ProfileLease.acquire(profile)
    except ProfileLeaseError as failure:
        assert swapped is True
        assert failure.code == "PROFILE_PATH_UNTRUSTED"
    else:
        lease.close()
        assert swapped is False
    assert attempted is True
    assert not (external_profile / LOCK_FILE_NAME).exists()


def test_operating_system_releases_lease_when_process_is_killed(tmp_path):
    profile = tmp_path / "profile"
    code = (
        "import sys,time\n"
        "from aq_next.persistence.profile_lease import ProfileLease\n"
        "lease=ProfileLease.acquire(sys.argv[1])\n"
        "print('READY', flush=True)\n"
        "time.sleep(60)\n"
    )
    child = subprocess.Popen(
        [sys.executable, "-c", code, str(profile)],
        env=_child_environment(),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        encoding="utf-8",
        errors="replace",
    )
    try:
        assert child.stdout.readline().strip() == "READY"
        with pytest.raises(ProfileLeaseError) as conflict:
            ProfileLease.acquire(profile)
        assert conflict.value.code == "PROFILE_IN_USE"
        child.kill()
        child.wait(timeout=5)
        deadline = time.monotonic() + 2
        while True:
            try:
                recovered = ProfileLease.acquire(profile)
            except ProfileLeaseError as exc:
                assert exc.code == "PROFILE_IN_USE"
                if time.monotonic() >= deadline:
                    raise AssertionError("OS did not release killed process profile lease within 2 seconds") from exc
                time.sleep(0.01)
            else:
                recovered.close()
                break
        assert (profile / LOCK_FILE_NAME).exists()
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5)


def test_cli_holds_explicit_profile_lease_while_service_runs(tmp_path, monkeypatch):
    from aq_next import cli

    profile = tmp_path / "cli-profile"
    checked = []

    class FakeService:
        def __init__(self, configured_profile, *, profile_lease):
            assert Path(configured_profile) == profile
            assert type(profile_lease) is ProfileLease

        def run(self, _symbol, _mode):
            with pytest.raises(ProfileLeaseError) as conflict:
                ProfileLease.acquire(profile)
            assert conflict.value.code == "PROFILE_IN_USE"
            checked.append(True)
            return {
                "research_decision": SimpleNamespace(
                    research_run_id="research", action_bias="HOLD", confidence="0",
                ),
                "trade_proposal": SimpleNamespace(
                    proposal_id="proposal", side="HOLD", requested_quantity=0,
                ),
                "risk": SimpleNamespace(status="BLOCKED"),
                "pretrade": SimpleNamespace(status="BLOCKED"),
                "fill": None,
                "shadow_outcome": None,
            }

    monkeypatch.setattr(cli, "AstraQuantNextService", FakeService)
    monkeypatch.setattr(cli, "encode", lambda _value: {})
    cli.main(["--profile", str(profile)])
    assert checked == [True]
    with ProfileLease.acquire(profile):
        pass


def test_web_main_holds_default_profile_lease_through_server_close(tmp_path, monkeypatch):
    from aq_next import desktop, web

    data_root = tmp_path / "data-root"
    profile = data_root / "profile"
    checked = []

    class FakeServer:
        daemon_threads = True
        block_on_close = False

        def __init__(self, address, handler):
            assert address == ("127.0.0.1", 8765)
            assert handler.legacy_enabled is False
            self.server_port = address[1]

        def serve_forever(self):
            raise KeyboardInterrupt

        def server_close(self):
            with pytest.raises(ProfileLeaseError) as conflict:
                ProfileLease.acquire(profile)
            assert conflict.value.code == "PROFILE_IN_USE"
            checked.append(True)

    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(data_root))
    monkeypatch.setattr(desktop, "DrainingHTTPServer", FakeServer)
    web.main([])
    assert checked == [True]
    assert not any(
        (profile / name).exists()
        for name in (
            "model-budget.sqlite3", "paper.sqlite3", "jobs.sqlite3",
            "paper-session.sqlite3", "paper-scheduler.sqlite3", "paper-scheduler.anchor",
        )
    )
    with ProfileLease.acquire(profile):
        pass


def test_web_main_drain_failure_retains_profile_lease_until_process_exit(tmp_path, monkeypatch):
    from aq_next import desktop, web

    data_root = tmp_path / "data-root"
    profile = data_root / "profile"
    acquired = []
    original_acquire = ProfileLease.acquire

    def capture(root):
        lease = original_acquire(root)
        acquired.append(lease)
        return lease

    class FailingServer:
        def __init__(self, _address, _handler):
            self.server_port = _address[1]

        def serve_forever(self):
            raise KeyboardInterrupt

        def server_close(self):
            raise RuntimeError("request drain failed")

    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(data_root))
    monkeypatch.setattr(ProfileLease, "acquire", staticmethod(capture))
    monkeypatch.setattr(desktop, "DrainingHTTPServer", FailingServer)
    with pytest.raises(RuntimeError, match="request drain failed"):
        web.main([])
    lease = acquired[0]
    try:
        lease.assert_owner()
        with pytest.raises(ProfileLeaseError, match="PROFILE_IN_USE"):
            original_acquire(profile)
    finally:
        lease.close()


@pytest.mark.skipif(not hasattr(os, "fork"), reason="platform has no fork")
def test_fork_child_discards_inherited_handle_and_cannot_use_parent_lease(tmp_path):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    read_fd, write_fd = os.pipe()
    child = os.fork()
    if child == 0:
        os.close(read_fd)
        try:
            try:
                lease.assert_owner()
            except ProfileLeaseError as exc:
                result = exc.code
            else:
                result = "INHERITED_AUTHORITY"
            lease.close()
            result = f"{result}:{lease._namespace_handle}"
            os.write(write_fd, result.encode("ascii"))
        finally:
            os.close(write_fd)
            os._exit(0)
    os.close(write_fd)
    try:
        assert os.read(read_fd, 128).decode("ascii") == "PROFILE_LEASE_NOT_OWNER:-1"
        os.waitpid(child, 0)
        with pytest.raises(ProfileLeaseError) as conflict:
            ProfileLease.acquire(profile)
        assert conflict.value.code == "PROFILE_IN_USE"
    finally:
        os.close(read_fd)
        lease.close()
