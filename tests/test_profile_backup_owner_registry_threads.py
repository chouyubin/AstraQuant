from __future__ import annotations

import importlib
from threading import Event, Thread
from types import SimpleNamespace

import pytest

from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


_OWNER_REGISTRIES = (
    ("paper_session", "_paper_session_successor_registry"),
    ("execution.risk_lock_store", "_risk_lock_owner_successor_registry"),
    ("research.team_records", "_team_owner_successor_registry"),
    ("research.graph_records", "_graph_owner_successor_registry"),
    ("persistence.knowledge", "_knowledge_owner_successor_registry"),
    ("strategy_workspace", "_strategy_owner_successor_registry"),
    ("persistence.import_views", "_import_view_owner_successor_registry"),
)


@pytest.mark.parametrize(("module_path", "registry_name"), _OWNER_REGISTRIES)
def test_owner_successor_registry_keeps_foreign_thread_cut_and_prunes_expired(
    tmp_path, module_path, registry_name
):
    module = importlib.import_module(f"aq_next.{module_path}")
    registry_for_thread = getattr(module, registry_name)
    profile_a = tmp_path / "profile-a"
    profile_b = tmp_path / "profile-b"
    profile_a.mkdir()
    profile_b.mkdir()

    a_ready = Event()
    b_finished = Event()
    results: dict[str, bool] = {}
    failures: list[BaseException] = []

    def issue_a() -> None:
        lease = ProfileLease.acquire(profile_a)
        try:
            with lease.snapshot_barrier() as cut:
                row = SimpleNamespace(
                    _target_profile_lease=lease,
                    _target_snapshot_cut=cut,
                )
                entry = (row, {"profile": "a"})
                key = id(row)
                registry_for_thread()[key] = entry
                a_ready.set()
                if not b_finished.wait(10):
                    raise AssertionError("profile B did not finish its registry pass")
                results["a_retained"] = registry_for_thread().get(key) is entry
            try:
                lease.assert_snapshot_cut(cut)
            except ProfileLeaseError:
                results["a_expired_rejected"] = True
            else:
                results["a_expired_rejected"] = False
            results["a_pruned"] = key not in registry_for_thread()
        finally:
            lease.close()

    def issue_b() -> None:
        if not a_ready.wait(10):
            raise AssertionError("profile A did not issue its active cut")
        lease = ProfileLease.acquire(profile_b)
        try:
            with lease.snapshot_barrier() as cut:
                row = SimpleNamespace(
                    _target_profile_lease=lease,
                    _target_snapshot_cut=cut,
                )
                entry = (row, {"profile": "b"})
                key = id(row)
                registry_for_thread()[key] = entry
                results["b_own_row_retained"] = registry_for_thread().get(key) is entry
            try:
                lease.assert_snapshot_cut(cut)
            except ProfileLeaseError:
                results["b_expired_rejected"] = True
            else:
                results["b_expired_rejected"] = False
            results["b_pruned"] = key not in registry_for_thread()
        finally:
            lease.close()
            b_finished.set()

    thread_a = Thread(target=lambda: _capture_failure(issue_a, failures), daemon=True)
    thread_b = Thread(target=lambda: _capture_failure(issue_b, failures), daemon=True)
    thread_a.start()
    thread_b.start()
    thread_a.join(15)
    thread_b.join(15)

    assert not thread_a.is_alive()
    assert not thread_b.is_alive()
    assert failures == []
    assert results == {
        "a_retained": True,
        "a_expired_rejected": True,
        "a_pruned": True,
        "b_own_row_retained": True,
        "b_expired_rejected": True,
        "b_pruned": True,
    }


def _capture_failure(action, failures: list[BaseException]) -> None:
    try:
        action()
    except BaseException as exc:
        failures.append(exc)
