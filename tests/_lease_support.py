"""Shared live-Lease plumbing for the migrated paper test modules.

Every migrated module used to keep its own module-level ``_LEASE`` global.  That
breaks as soon as a helper defined in module A is called from a test collected in
module B: the helper reads module A's global, while only module B's autouse
fixture ran, so module A sees ``None``.

The live Lease therefore has to be resolved dynamically, through one process-wide
holder rather than per-module globals.  Tests keep their own autouse fixture (so
the root is always the running test's ``tmp_path``), but it now *publishes* into
this module instead of a private global.

Two caches, one identity
------------------------
``open_for`` registers the running test's ``tmp_path`` root in the same table
``at``/``for_path`` consult, so a store that happens to be rooted exactly at
``tmp_path`` receives the fixture's own object rather than a second acquisition
(a second ``ProfileLease.acquire`` for a live root raises ``PROFILE_IN_USE``).

Choosing the root
-----------------
``for_path`` returns the Lease owning a store's **containing directory**.  That is
the narrowest root that still satisfies both kinds of consumer:

* descendant-only stores (``PaperLedgerStore``, ``BudgetStore``, ``SnapshotStore``,
  ``ProviderRegistry``, ...) merely need the artifact below the root, and
* root-equality consumers need the root to be the profile directory itself --
  ``aq_next/runtime.py`` takes its Lease from the ledger and rejects the runtime
  with ``PROFILE_LEASE_ROOT_MISMATCH`` unless ``profile_lease.profile_root``
  equals ``profile_dir``, and requires the coordinator/snapshot/session stores to
  hold that *identical* object (``PROFILE_LEASE_OWNER_MISMATCH``).

Rooting every store of one profile at ``profile`` therefore satisfies everything,
and rooting a lone ``tmp_path`` store at ``tmp_path`` keeps the fixture object.
"""

from __future__ import annotations

import os
from contextvars import ContextVar

from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError

_CURRENT: ContextVar = ContextVar("aq_next_test_profile_lease", default=None)
_ROOT_LEASES: dict = {}


def _key(root) -> str:
    selected = os.path.abspath(os.path.expanduser(str(root)))
    return os.path.normcase(os.path.normpath(selected))


def _absolute(root) -> str:
    return os.path.abspath(os.path.expanduser(str(root)))


def _live(key: str) -> ProfileLease | None:
    lease = _ROOT_LEASES.get(key)
    if lease is None:
        return None
    try:
        lease.assert_owner()
    except ProfileLeaseError:
        _ROOT_LEASES.pop(key, None)
        return None
    return lease


def current() -> ProfileLease:
    """The live Lease owning the running test's ``tmp_path`` root."""
    lease = _CURRENT.get()
    if type(lease) is not ProfileLease:
        raise AssertionError(
            "this test needs the shared isolated tmp_path ProfileLease, but the "
            "autouse fixture that publishes it did not run"
        )
    return lease


def at(root) -> ProfileLease:
    """The live Lease whose root is exactly ``root``.

    Root-equality stores (``TeamRecordStore``, ``PaperSessionStore``,
    ``AstraQuantNextService``, ``PaperScheduler``, ``JsonRepository`` and
    friends) reject an ancestor lease, and the PAPER runtime checks that the
    lease it is handed is rooted at the runtime's own ``profile_dir``.
    """
    key = _key(root)
    lease = _live(key)
    if lease is None:
        lease = ProfileLease.acquire(_absolute(root))
        _ROOT_LEASES[key] = lease
    return lease


def for_path(path) -> ProfileLease:
    """The Lease owning the directory that contains ``path``.

    A store file lives *inside* the profile directory, so its containing
    directory is the profile itself -- the root the runtime demands.  For a file
    sitting directly in ``tmp_path`` this resolves to the fixture's own Lease.
    """
    return at(os.path.dirname(_absolute(path)))


def for_import_dir(import_dir) -> ProfileLease:
    """The Lease owning the profile that contains an import directory.

    ``SnapshotStore`` opens ``<import_dir>/.snapshot-store.sqlite3`` and the PAPER
    runtime insists the snapshot store hold the *same* Lease object as the ledger
    (``PROFILE_LEASE_OWNER_MISMATCH``), so the root has to be the profile itself,
    not the ``imports`` sub-directory it is constructed with.  The resulting
    artifact stays a strict descendant of that root, which is all the store needs.
    """
    return at(os.path.dirname(_absolute(import_dir)))


def open_for(tmp_path) -> ProfileLease:
    """Acquire the running test's own ``tmp_path`` Lease and publish it."""
    key = _key(tmp_path)
    lease = _live(key)
    if lease is None:
        lease = ProfileLease.acquire(_absolute(tmp_path))
        _ROOT_LEASES[key] = lease
    _CURRENT.set(lease)
    return lease


def publish(lease: ProfileLease) -> ProfileLease:
    """Adopt an already-acquired Lease (for tests that own their own root)."""
    _CURRENT.set(lease)
    _ROOT_LEASES.setdefault(_key(lease.profile_root), lease)
    return lease


def clear(lease: ProfileLease | None = None) -> None:
    """Drop this test's cached leases, then optionally close its own root."""
    for key in list(_ROOT_LEASES):
        cached = _ROOT_LEASES.pop(key)
        try:
            cached.close()
        except Exception:  # already closed by the test itself
            pass
    _CURRENT.set(None)
    if lease is not None:
        try:
            lease.close()
        except Exception:  # already closed by the test itself
            pass
