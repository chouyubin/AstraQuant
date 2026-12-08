from datetime import datetime

import pytest

from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.persistence.ledger import ClockReading, PaperLedgerStore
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


@pytest.fixture
def profile_lease(tmp_path):
    with _lease_support.current() as lease:
        yield lease


class FixedClock:
    value = "2026-09-15T10:00:00+08:00"

    def __call__(self):
        current = datetime.fromisoformat(self.value)
        return ClockReading(current, current, "TEST_BOUNDED_CLOCK")


def test_manual_paper_order_is_durable_and_idempotent(tmp_path, profile_lease):
    clock = FixedClock()
    policy = paper_default_policy_from_config(
        policy_id="paper@1",
        known_at="2026-09-15T00:00:00+08:00",
        instruments=("CN.SH.600519",),
    )
    ledger = PaperLedgerStore(
        tmp_path / "paper.sqlite3",
        policies={policy.policy_id: policy},
        calendars={"calendar@1": ("2026-09-15",)},
        profile_lease=_lease_support.for_path(tmp_path / 'paper.sqlite3'),
        clock=clock,
    )
    ledger.initialize("paper-account", "10000.00", origin="PAPER_DEFAULT")
    bind_receipt = ledger.bind_execution_policy(
        "bind", 0, policy=policy, calendar_id="calendar@1", calendar_days=("2026-09-15",)
    )
    ledger.control("resume", bind_receipt["version"], "resume")
    coordinator = PaperCoordinator(ledger, tmp_path / "jobs.sqlite3", profile_lease=ledger.profile_lease)

    receipt = coordinator.submit_manual_order(
        command_key="manual-buy-1",
        instrument_id="CN.SH.600519",
        side="BUY",
        quantity=100,
        limit_price="10.00",
        target_date="2026-09-15",
        policy_id="paper@1",
        calendar_id="calendar@1",
    )

    assert receipt["state"] == "ACCEPTED"
    assert receipt["version"] == 2
    assert coordinator.submit_manual_order(
        command_key="manual-buy-1",
        instrument_id="CN.SH.600519",
        side="BUY",
        quantity=100,
        limit_price="10.00",
        target_date="2026-09-15",
        policy_id="paper@1",
        calendar_id="calendar@1",
    ) == receipt
    assert ledger.snapshot()["orders"][receipt["order_id"]]["state"] == "ACCEPTED"
