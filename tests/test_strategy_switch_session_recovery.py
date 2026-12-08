"""CONTROLLED: real Session rebind and cold recovery of prior command history.

This isolates the storage boundary used by an approved strategy switch. It does
not simulate approval, call a model, or exercise a market-data provider.
"""
from decimal import Decimal

import pytest

from aq_next.data.snapshots import SnapshotStore
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.paper_session import PaperSessionStore, create_paper_runtime, recover_paper_runtime
from aq_next.persistence.ledger import OrderTerms, PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import BudgetGrant, BudgetKind, BudgetStore
from aq_next.runtime import ApplicationRuntimeError
from test_paper_partial_coordinator_v6 import (
    CALENDAR_ID, DAY_1, POLICY_ID, SYMBOL, _isolated_test_lease, _open,
)
from test_paper_partial_runtime_v6 import MODEL_ACCOUNT_ID, MODEL_GRANT_ID, _test_model_client


@pytest.mark.parametrize("history_kind", ["MANUAL", "CANCEL", "EXPIRATION"])
def test_rebound_session_cold_recovers_committed_prior_commands(tmp_path, history_kind):
    _exercise_rebound_session(tmp_path, history_kind)


def test_rebound_session_rejects_cancel_after_unexplained_post_anchor_predecessor(tmp_path):
    _exercise_rebound_session(tmp_path, "UNEXPLAINED_CANCEL")


def _exercise_rebound_session(tmp_path, history_kind):
    policy, ledger, coordinator, clock, calendar, ledger_path, jobs_path = _open(tmp_path)
    lease = ledger.profile_lease
    budget_path = tmp_path / "model-budget.sqlite3"
    budget = BudgetStore(budget_path, profile_lease=lease)
    budget.register_grant(BudgetGrant(
        MODEL_GRANT_ID, 1, MODEL_ACCOUNT_ID, BudgetKind.MODEL, "USD",
        Decimal("20"), Decimal("1"), 20, 128,
    ))
    snapshots = SnapshotStore(tmp_path / "imports", profile_lease=lease)
    client = _test_model_client(budget)
    order_request = dict(instrument_id=SYMBOL, side="BUY", quantity=201,
                         limit_price="10.00", policy_id=POLICY_ID, calendar_id=CALENDAR_ID)

    if history_kind != "MANUAL":
        # Seed a genuine pre-session Ledger commitment without a manual jobs
        # plan, so this case reaches lifecycle recovery independently.
        plan = coordinator._manual_plan(**order_request, target_date=DAY_1)
        accepted = ledger.accept("seed-before-session", plan["expected_version"],
                                 OrderTerms(**plan["terms"]))

    runtime = create_paper_runtime(
        profile_dir=tmp_path, profile_lease=lease, snapshot_store=snapshots,
        budget_client=client, ledger=ledger, coordinator=coordinator,
        strategy_version="controlled-old-strategy@1", configuration_digest="a" * 64,
        research_clock=lambda: clock.value,
    )
    if history_kind == "MANUAL":
        accepted = runtime.submit_manual_order(command_key="manual-before-switch", **order_request)
        assert accepted["state"] == "ACCEPTED"
    elif history_kind == "CANCEL":
        cancelled = runtime.cancel_order(command_key="cancel-before-switch", order_id=accepted["order_id"])
        assert cancelled["state"] == "CANCELLED"
    elif history_kind == "EXPIRATION":
        clock.set(ledger.snapshot()["orders"][accepted["order_id"]]["terms"]["settle_by"])
        expired = runtime.expire_unfilled("expiry-before-switch", accepted["order_id"])
        assert expired["state"] == "EXPIRED_UNFILLED"

    before = runtime.read_ledger()
    old_metadata = runtime._session_store.verify_context(
        ledger_state=before, strategy_version="controlled-old-strategy@1", jobs_path=jobs_path,
    )
    archive = tmp_path / "prior-strategy-session.sqlite3"
    rebound = PaperSessionStore.create(
        tmp_path, profile_lease=lease, ledger_state=before,
        strategy_version="controlled-next-strategy@2", configuration_digest="b" * 64,
        jobs_path=jobs_path, rebind=True, archive_path=archive,
    )
    rebound.bind_runtime_state(before, jobs_path)
    new_metadata = rebound.verify_context(
        ledger_state=before, strategy_version="controlled-next-strategy@2", jobs_path=jobs_path,
    )
    assert new_metadata["initial_ledger_version"] == before["version"]
    assert new_metadata["session_id"] != old_metadata["session_id"]
    assert archive.exists()
    if history_kind == "UNEXPLAINED_CANCEL":
        # Real Ledger and Coordinator writes after the new Session's base
        # intentionally lack Session handles, as in an interrupted writer.
        # The later cancel cannot explain this additional raw predecessor.
        ledger.control("raw-control-after-rebind", before["version"], "pause")
        cancelled = coordinator.cancel_order("cancel-after-raw-control", accepted["order_id"])
        assert cancelled["version"] == new_metadata["initial_ledger_version"] + 2
        before = ledger.snapshot()
    lease.close()

    # A fresh Lease and freshly opened stores prevent reuse of in-memory
    # confirmed-command caches or of the original runtime's Session handles.
    with ProfileLease.acquire(tmp_path) as successor:
        recovered_ledger = PaperLedgerStore(
            ledger_path, profile_lease=successor, policies={policy.policy_id: policy},
            calendars={CALENDAR_ID: calendar}, clock=clock,
        )
        recovered_coordinator = PaperCoordinator(recovered_ledger, jobs_path, profile_lease=successor)
        recovery = dict(
            profile_dir=tmp_path, profile_lease=successor,
            snapshot_store=SnapshotStore(tmp_path / "imports", profile_lease=successor),
            budget_client=_test_model_client(BudgetStore(budget_path, profile_lease=successor)),
            ledger=recovered_ledger, coordinator=recovered_coordinator,
            strategy_version="controlled-next-strategy@2", configuration_digest="b" * 64,
            research_clock=lambda: clock.value,
        )
        if history_kind == "UNEXPLAINED_CANCEL":
            with pytest.raises(ApplicationRuntimeError, match="unanchored lifecycle command lacks an exact current anchor"):
                recover_paper_runtime(**recovery)
            assert recovered_ledger.snapshot() == before
            _, handles = PaperSessionStore.open(
                tmp_path, profile_lease=successor, configuration_digest="b" * 64,
            ).load()
            assert handles == []
            return
        recovered = recover_paper_runtime(**recovery)
        assert recovered.read_ledger() == before
        assert recovered.status()["strategy_version"] == "controlled-next-strategy@2"
        assert recovered._session_store.load()[1] == []
        if history_kind == "EXPIRATION":
            assert recovered.expire_unfilled("expiry-before-switch", accepted["order_id"]) == expired
            assert recovered.read_ledger() == before
