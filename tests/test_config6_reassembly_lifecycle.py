from __future__ import annotations

import os

import pytest

from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


@pytest.mark.skipif(os.name != "nt", reason="ProfileLease leaf replacement uses Windows handles")
def test_profile_lease_replacement_retains_exact_displaced_database_at_archive_path(
    tmp_path,
):
    profile = tmp_path / "profile"
    profile.mkdir()
    target = profile / "paper-session.sqlite3"
    staged = profile / ".paper-session.sqlite3.reassembly.stage"
    archived = profile / "paper-session.sqlite3.reassembly-previous"
    target.write_bytes(b"previous owner database")
    staged.write_bytes(b"new owner database")
    lease = ProfileLease.acquire(profile)
    try:
        assert lease.assert_store_path(target) == target
        with lease.commit_operation():
            with lease.store_path_scope(target, allow_leaf_replacement=True):
                lease.replace_store_leaf(target, staged, archive_path=archived)

        assert target.read_bytes() == b"new owner database"
        assert archived.read_bytes() == b"previous owner database"
        assert not staged.exists()
        assert lease.assert_store_path(target) == target
    finally:
        lease.close()


@pytest.mark.skipif(os.name != "nt", reason="ProfileLease leaf replacement uses Windows handles")
def test_profile_lease_replacement_refuses_an_existing_archive_without_replacing_store(
    tmp_path,
):
    profile = tmp_path / "profile"
    profile.mkdir()
    target = profile / "paper-session.sqlite3"
    staged = profile / ".paper-session.sqlite3.reassembly.stage"
    archived = profile / "paper-session.sqlite3.reassembly-previous"
    target.write_bytes(b"previous owner database")
    staged.write_bytes(b"new owner database")
    archived.write_bytes(b"prior archive")
    lease = ProfileLease.acquire(profile)
    try:
        lease.assert_store_path(target)
        with lease.commit_operation():
            with lease.store_path_scope(target, allow_leaf_replacement=True):
                with pytest.raises(ProfileLeaseError) as failure:
                    lease.replace_store_leaf(target, staged, archive_path=archived)

        assert failure.value.code == "PROFILE_STORE_ARCHIVE_CONFLICT"
        assert target.read_bytes() == b"previous owner database"
        assert staged.read_bytes() == b"new owner database"
        assert archived.read_bytes() == b"prior archive"
        assert lease.assert_store_path(target) == target
    finally:
        lease.close()
