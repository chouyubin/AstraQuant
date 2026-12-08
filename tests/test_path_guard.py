from __future__ import annotations

import os

import pytest

from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_regular_owned_file,
    assert_sqlite_owned_paths,
)


def test_regular_file_missing_and_directory_contract(tmp_path):
    missing = tmp_path / "missing"
    assert assert_regular_owned_file(missing, allow_missing=True) is None
    with pytest.raises(PathGuardError):
        assert_regular_owned_file(missing)

    regular = tmp_path / "regular"
    regular.write_bytes(b"owned")
    assert assert_regular_owned_file(regular).st_nlink == 1
    assert assert_owned_directory(tmp_path).st_nlink >= 1
    with pytest.raises(PathGuardError):
        assert_owned_directory(regular)


def test_hard_link_is_rejected_without_changing_external_file(tmp_path):
    external = tmp_path / "external"
    linked = tmp_path / "linked"
    external.write_bytes(b"external")
    before = external.read_bytes()
    os.link(external, linked)

    with pytest.raises(PathGuardError):
        assert_regular_owned_file(linked)
    assert external.read_bytes() == before
    assert external.stat().st_nlink == 2


def test_symlink_and_directory_link_are_rejected_when_platform_allows_them(tmp_path):
    external_file = tmp_path / "external-file"
    external_directory = tmp_path / "external-directory"
    file_link = tmp_path / "file-link"
    directory_link = tmp_path / "directory-link"
    external_file.write_bytes(b"external")
    external_directory.mkdir()
    try:
        os.symlink(external_file, file_link)
        os.symlink(external_directory, directory_link, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"platform cannot create test symlinks: {exc}")

    with pytest.raises(PathGuardError):
        assert_regular_owned_file(file_link)
    with pytest.raises(PathGuardError):
        assert_owned_directory(directory_link)


@pytest.mark.parametrize("suffix", ["-journal", "-wal", "-shm"])
def test_sqlite_sidecar_links_are_rejected(tmp_path, suffix):
    database = tmp_path / "store.sqlite3"
    database.write_bytes(b"database")
    external = tmp_path / ("external" + suffix)
    external.write_bytes(b"external")
    os.link(external, tmp_path / (database.name + suffix))
    with pytest.raises(PathGuardError):
        assert_sqlite_owned_paths(database)
