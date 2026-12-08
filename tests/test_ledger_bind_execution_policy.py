from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.persistence.ledger import ClockReading, PaperLedgerStore, canonical
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError

import os


import _lease_support


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    """Publish one real Lease for this test's own tmp_path root.

    The live Lease is held process-wide by ``_lease_support`` rather than in a
    module global: a helper defined in *another* test module must still resolve
    the running test's lease when it is called across module boundaries.
    """
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


class _Clock:
    value = "2026-09-15T18:01:00+08:00"

    def __call__(self):
        point = datetime.fromisoformat(self.value)
        return ClockReading(point, point, "TEST_BOUNDED_CLOCK")


def _initialized_profile(tmp_path: Path) -> Path:
    profile = tmp_path / "profile"
    profile.mkdir()
    store = PaperLedgerStore(profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={}, calendars={})
    store.initialize("paper-account-bind", "50000.00", origin="PAPER_DEFAULT")
    return profile


def test_bind_execution_policy_sets_bindings_without_touching_cash(tmp_path):
    profile = _initialized_profile(tmp_path)
    policy = paper_default_policy_from_config(
        policy_id="PAPER_DEFAULT_POLICY",
        known_at="2026-09-15T15:00:00+08:00",
        instruments=("600000.SH",),
    )
    calendar_days = ("2026-09-15", "2026-09-16")
    store = PaperLedgerStore(
        profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'),
        policies={policy.policy_id: policy},
        calendars={"SSE-2026": calendar_days},
        clock=_Clock(),
    )
    before = store.snapshot()
    assert before["origin"] == "PAPER_DEFAULT"
    assert before["policy_bindings"] == {}
    assert before["calendar_bindings"] == {}

    receipt = store.bind_execution_policy(
        "bind-1",
        before["version"],
        policy=policy,
        calendar_id="SSE-2026",
        calendar_days=calendar_days,
    )
    assert receipt["status"] == "BOUND"
    assert receipt["policy_id"] == "PAPER_DEFAULT_POLICY"
    after = store.snapshot()
    assert after["version"] == before["version"] + 1
    assert after["cash"] == before["cash"]
    assert after["initial_cash"] == before["initial_cash"]
    assert after["origin"] == "PAPER_DEFAULT"
    assert after["policy_bindings"] == {policy.policy_id: canonical(policy.manifest())}
    assert after["calendar_bindings"] == {"SSE-2026": list(calendar_days)}
    assert not after["orders"]
    assert not after["lots"]

    again = store.bind_execution_policy(
        "bind-1",
        before["version"],
        policy=policy,
        calendar_id="SSE-2026",
        calendar_days=calendar_days,
    )
    assert again == receipt
    assert store.snapshot()["version"] == after["version"]


def test_bind_rejects_synthetic_and_conflicting_policy(tmp_path):
    profile = tmp_path / "synthetic"
    profile.mkdir()
    lease = _lease_support.at(profile)
    try:
        store = PaperLedgerStore(profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={}, calendars={})
        store.initialize(
            "synth-account",
            "1000.00",
            origin="SYNTHETIC",
        )
    finally:
        lease.close()
    policy = paper_default_policy_from_config(
        policy_id="PAPER_DEFAULT_POLICY",
        known_at="2026-09-15T15:00:00+08:00",
        instruments=("600000.SH",),
    )
    store = PaperLedgerStore(
        profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'),
        policies={policy.policy_id: policy},
        calendars={"SSE-2026": ("2026-09-15",)},
        clock=_Clock(),
    )
    with pytest.raises(Exception) as failure:
        store.bind_execution_policy(
            "bind-synth",
            store.snapshot()["version"],
            policy=policy,
            calendar_id="SSE-2026",
            calendar_days=("2026-09-15",),
        )
    assert "PAPER_DEFAULT_BIND_SCOPE" in str(failure.value)
