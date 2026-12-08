"""CONTROLLED: migration state at original automatic Ledger acceptance.

The Authority projection is injected; its signature/journal validation belongs
to the original transfer tests. Ledger, Coordinator and Lease barriers are real.
No active account, external model, data provider or migration package is used.
"""
from concurrent.futures import ThreadPoolExecutor
from threading import Event, get_ident

import pytest

from aq_next.persistence.ledger import LedgerError
import aq_next.persistence.profile_transfer as transfer
from test_paper_partial_coordinator_v6 import (
    CALENDAR_ID, DAY_1, POLICY_ID, _coordinator, _fill, _intent,
    _isolated_test_lease, _open,
)


@pytest.fixture
def context(tmp_path, monkeypatch):
    policy, ledger, _unused, clock, _calendar, _ledger_path, jobs_path = _open(tmp_path)
    coordinator = _coordinator(ledger, jobs_path, clock)
    state = {"execution_allowed": True, "reason_code": None}
    observations = []

    def read(*, profile_lease):
        assert profile_lease is ledger.profile_lease
        # Check that the migration read and the following durable accept are
        # protected by this exact Lease, not just a separate authority lock.
        assert profile_lease._active_operations.get(get_ident(), 0) > 0
        observations.append(dict(state))
        return dict(state)

    monkeypatch.setattr(transfer, "read_profile_transfer_state", read)
    return policy, ledger, coordinator, clock, state, observations


def request(ledger, *, version, task="transfer-admission"):
    intent = _intent(task=task, version=version, bps=10_000 if version == 2 else None)
    kwargs = dict(
        target_date=DAY_1, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        expected_version=ledger.snapshot()["version"],
        decision_at=f"{DAY_1}T09:59:00+08:00",
        knowledge_cutoff=f"{DAY_1}T09:58:00+08:00",
    )
    return intent, kwargs


@pytest.mark.parametrize("version", [1, 2])
@pytest.mark.parametrize("reason", ["PROFILE_TRANSFER_PENDING", "PROFILE_TRANSFER_SOURCE_RETIRED"])
def test_pending_or_retired_source_cannot_accept_a_new_automatic_order(context, version, reason):
    _policy, ledger, coordinator, _clock, state, observations = context
    intent, kwargs = request(ledger, version=version)
    before = ledger.snapshot()
    state.update(execution_allowed=False, reason_code=reason)

    with pytest.raises(LedgerError) as error:
        coordinator.submit_intent(intent, **kwargs)

    assert error.value.code == reason
    assert ledger.snapshot() == before
    assert len(observations) == 1


def test_unavailable_transfer_authority_fails_closed_without_private_error(context, monkeypatch):
    _policy, ledger, coordinator, _clock, _state, _observations = context
    intent, kwargs = request(ledger, version=2)
    before = ledger.snapshot()

    def broken(**_kwargs):
        raise RuntimeError("private authority storage details")

    monkeypatch.setattr(transfer, "read_profile_transfer_state", broken)
    with pytest.raises(LedgerError) as error:
        coordinator.submit_intent(intent, **kwargs)
    assert error.value.code == "PROFILE_TRANSFER_STATE_INVALID"
    assert "private" not in str(error.value)
    assert ledger.snapshot() == before


@pytest.mark.parametrize("version", [1, 2])
def test_transfer_fence_preserves_receipt_replay_partial_fill_and_protective_stop(context, version):
    policy, ledger, coordinator, clock, state, observations = context
    intent, kwargs = request(ledger, version=version)
    accepted = coordinator.submit_intent(intent, **kwargs)
    assert accepted["state"] == "ACCEPTED"
    assert len(observations) == 1
    state.update(execution_allowed=False, reason_code="PROFILE_TRANSFER_SOURCE_RETIRED")
    before = ledger.snapshot()

    assert coordinator.submit_intent(intent, **kwargs) == accepted
    assert ledger.snapshot() == before
    partial = _fill(coordinator, ledger, clock, policy, accepted["order_id"],
                    volume=2000, price="10.00", index=1)
    assert partial["state"] == "PARTIALLY_FILLED"
    coordinator.stop("stop-during-transfer")
    after = ledger.snapshot()
    assert after["orders"][accepted["order_id"]]["state"] == "CANCELLED"
    assert sum(lot["quantity"] for lot in after["lots"]) == 200
    assert after["new_enabled"] is False
    assert len(observations) == 1


def test_transfer_snapshot_barrier_cannot_publish_between_check_and_durable_accept(context, monkeypatch):
    _policy, ledger, coordinator, _clock, state, _observations = context
    lease = ledger.profile_lease
    intent, kwargs = request(ledger, version=2)
    check_seen = Event()
    published = Event()
    ordering = []
    original_read = transfer.read_profile_transfer_state
    original_fault = ledger.fault

    def prepare_fence():
        assert check_seen.wait(5)
        with lease.snapshot_barrier(timeout_seconds=5):
            ordering.append("prepared")
            state.update(execution_allowed=False, reason_code="PROFILE_TRANSFER_PENDING")
            published.set()

    def checked_read(**kwargs):
        result = original_read(**kwargs)
        check_seen.set()
        with lease._operation_changed:
            assert lease._operation_changed.wait_for(
                lambda: lease._snapshot_state == lease._SNAPSHOT_DRAINING, timeout=5,
            )
        assert not published.is_set()
        return result

    def observed_commit(stage):
        original_fault(stage)
        if stage == "after_commit":
            assert not published.is_set()
            ordering.append("committed")

    monkeypatch.setattr(transfer, "read_profile_transfer_state", checked_read)
    monkeypatch.setattr(ledger, "fault", observed_commit)
    with ThreadPoolExecutor(max_workers=1) as executor:
        prepared = executor.submit(prepare_fence)
        accepted = coordinator.submit_intent(intent, **kwargs)
        prepared.result(timeout=5)

    assert accepted["state"] == "ACCEPTED"
    assert ordering == ["committed", "prepared"]
    assert published.is_set()
    assert len(ledger.snapshot()["orders"]) == 1
