"""Actual OS links must not redirect financial stores outside their profiles.

Migrated to the ProfileLease contract: every financial store is constructed
with the exact Lease that owns the root it writes under, so the path-shape
refusal is reached through the Lease gate that now front-loads the check.

The refusal *type* depends on which layer notices the unsafe shape first, and
all three are the same product decision (refuse, and write nothing):
  * ``ProfileLeaseError("PROFILE_STORE_PATH_INVALID")`` -- the Lease's
    ``assert_store_path`` rejected the shape (``profile_lease.py``),
  * ``LedgerError("PROFILE_STORE_PATH_INVALID")`` -- the Coordinator's Lease
    gate re-raised that refusal as a ledger error (``coordinator.py``),
  * ``PathGuardError`` -- the store's own SQLite sidecar check ran first.
"""
from contextlib import closing
import os
from pathlib import Path
import sqlite3

import pytest

from aq_next.execution.coordinator import PaperCoordinator
from aq_next.persistence.ledger import LedgerError
from aq_next.persistence.path_guard import PathGuardError
from aq_next.persistence.profile_lease import ProfileLeaseError
from aq_next.providers.budgeted import BudgetStore
from test_transaction_ledger import make

REFUSALS = (PathGuardError, ProfileLeaseError, LedgerError)


def construct(kind, path, *, ledger, profile_lease):
    # The Coordinator binds the exact Lease of its own ledger, so the sentinel
    # capability is a real (isolated, synthetic) ledger rather than None; no
    # financial operation runs because these path tests stop at construction
    # or at the first durable open.
    if kind == "jobs":
        return PaperCoordinator(ledger, path, profile_lease=profile_lease)
    return BudgetStore(path, profile_lease=profile_lease)


def first_durable_open(store, kind):
    """The jobs store binds at construction and opens on first authorized use."""
    if kind == "jobs":
        store._db(write=True)


def link(source, target, kind):
    if kind == "hardlink":
        os.link(source, target)
    else:
        try:
            os.symlink(source, target)
        except OSError as exc:
            pytest.skip(f"OS cannot create a symbolic link: {exc}")


@pytest.mark.parametrize("store_kind", ["jobs", "budget"])
@pytest.mark.parametrize("link_kind", ["symlink", "hardlink"])
@pytest.mark.parametrize("suffix", ["", "-journal", "-wal", "-shm"])
def test_preexisting_database_and_sidecar_links_do_not_write_external_files(
    tmp_path, store_kind, link_kind, suffix, isolated_profile_lease_factory
):
    lease = isolated_profile_lease_factory(tmp_path)
    ledger, _ = make(tmp_path, profile_lease=lease)
    profile = tmp_path / "profile"
    profile.mkdir()
    path = profile / "store.sqlite3"
    external = tmp_path / "external.sqlite3"
    with closing(sqlite3.connect(external)) as db:
        db.execute("CREATE TABLE sentinel(value)")
        db.execute("INSERT INTO sentinel VALUES('keep')")
        db.commit()
    link(external, Path(str(path) + suffix), link_kind)
    before = external.read_bytes()
    with pytest.raises(REFUSALS):
        first_durable_open(construct(store_kind, path, ledger=ledger, profile_lease=lease), store_kind)
    assert external.read_bytes() == before
    if suffix:
        assert not path.exists()


@pytest.mark.parametrize("store_kind", ["jobs", "budget"])
def test_linked_profile_directory_cannot_redirect_initialization(
    tmp_path, store_kind, isolated_profile_lease_factory
):
    external = tmp_path / "external"
    external.mkdir()
    profile = tmp_path / "profile"
    try:
        os.symlink(external, profile, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"OS cannot create a directory symbolic link: {exc}")
    lease = isolated_profile_lease_factory(tmp_path)
    ledger, _ = make(tmp_path, profile_lease=lease)
    with pytest.raises(REFUSALS):
        construct(store_kind, profile / "store.sqlite3", ledger=ledger, profile_lease=lease)
    assert list(external.iterdir()) == []


@pytest.mark.parametrize("store_kind", ["jobs", "budget"])
@pytest.mark.parametrize("suffix", ["", "-journal", "-wal", "-shm"])
def test_each_new_connection_checks_links_after_initialization(
    tmp_path, store_kind, suffix, isolated_profile_lease_factory
):
    lease = isolated_profile_lease_factory(tmp_path)
    ledger, _ = make(tmp_path, profile_lease=lease)
    profile = tmp_path / "profile"
    path = profile / "store.sqlite3"
    store = construct(store_kind, path, ledger=ledger, profile_lease=lease)
    if store_kind == "jobs":
        # Construction is binding-only; the first authorized write owns the
        # schema, so the sidecar link must be planted after that real open.
        store.initialize_storage()
    external = tmp_path / "external"
    external.write_bytes(b"external sentinel must survive")
    target = Path(str(path) + suffix)
    if not suffix:
        target.unlink()  # This isolated test's own closed database only.
    link(external, target, "hardlink")
    with pytest.raises(REFUSALS) as refusal:
        with closing(store._db() if store_kind == "jobs" else store._connect()):
            pytest.fail("unsafe connection unexpectedly returned")
    # The lease gate fronts the check now, so the refusal surfaces as its own
    # type; the chained cause must still be the link-shape refusal itself,
    # which is what proves every new connection re-inspects the sidecars.
    causes = []
    cause = refusal.value
    while cause is not None:
        causes.append(cause)
        cause = cause.__cause__
    assert any(
        isinstance(item, PathGuardError) and "hard link" in str(item)
        for item in causes
    ), [f"{type(item).__name__}: {item}" for item in causes]
    assert external.read_bytes() == b"external sentinel must survive"
