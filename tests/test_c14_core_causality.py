from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime

import pytest

from aq_next.execution.coordinator import PaperCoordinator  # noqa: E402
from aq_next.persistence.ledger import (  # noqa: E402
    DECLARED_CAPACITY_EVENT_ALLOCATION,
    LedgerError,
    PaperLedgerStore,
)
from aq_next.runtime import (  # noqa: E402
    ApplicationRuntimeError,
    _fingerprint,
    _research_result_fingerprint,
    _research_result_unsigned,
)
from test_intraday_order_timing import (  # noqa: E402
    intraday_intent,
    intraday_setup,
    qualified_event,
)
from test_runtime_chain import (  # noqa: E402
    SequenceResearchClock,
    _build_paper,
    _research,
    _snapshot_bytes,
    model_server,
    VirtualClock,
)
from test_paper_session import _persistent, _recover, _research_one  # noqa: E402

import os
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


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


@pytest.mark.parametrize("suffix", [" ", "\t", "\n", "\x00"])
def test_noncanonical_event_reference_is_rejected_without_mutation(tmp_path, suffix):
    ledger, clock, coordinator = intraday_setup(tmp_path)
    accepted = coordinator.submit_intent(
        intraday_intent("bad-reference-" + repr(suffix)),
        target_date="2026-09-15",
        policy_id="intraday@1",
        calendar_id="calendar@1",
    )
    clock.value = "2026-09-15T10:02:00+08:00"
    evidence = qualified_event(ledger, accepted["order_id"])
    evidence["event_reference"] += suffix

    with pytest.raises(LedgerError, match="EVENT_REFERENCE"):
        coordinator.confirm("bad-reference-" + repr(suffix), accepted["order_id"], evidence)

    assert ledger.snapshot()["orders"][accepted["order_id"]]["state"] == "ACCEPTED"


def test_declared_event_capacity_is_allocated_atomically_and_survives_restart(tmp_path):
    ledger, clock, coordinator = intraday_setup(
        tmp_path,
        cash="7000.00",
        policy_ids=("intraday@2",),
        event_allocation_policy_id=DECLARED_CAPACITY_EVENT_ALLOCATION,
    )
    orders = [
        coordinator.submit_intent(
            intraday_intent(f"capacity-{index}"),
            target_date="2026-09-15",
            policy_id="intraday@2",
            calendar_id="calendar@1",
        )
        for index in range(3)
    ]
    assert ledger.policies["intraday@2"].manifest()["event_allocation"] == {
        "policy_id": DECLARED_CAPACITY_EVENT_ALLOCATION,
    }
    assert all(
        ledger.snapshot()["orders"][receipt["order_id"]]["terms"][
            "event_allocation_policy_id"
        ] == DECLARED_CAPACITY_EVENT_ALLOCATION
        for receipt in orders
    )
    clock.value = "2026-09-15T10:02:00+08:00"
    for index in range(2):
        evidence = qualified_event(ledger, orders[index]["order_id"])
        evidence["executable_quantity"] = 200
        assert coordinator.confirm(
            f"capacity-fill-{index}", orders[index]["order_id"], evidence
        )["state"] == "FILLED"

    reopened_ledger = PaperLedgerStore(
        ledger.path, profile_lease=_lease_support.for_path(ledger.path), policies=ledger.policies, calendars=ledger.calendars, clock=clock
    )
    reopened = PaperCoordinator(reopened_ledger, coordinator.jobs_path, profile_lease=reopened_ledger.profile_lease)
    exhausted = qualified_event(reopened_ledger, orders[2]["order_id"])
    exhausted["executable_quantity"] = 200
    with pytest.raises(LedgerError, match="EVENT_REFERENCE_ALREADY_CONSUMED"):
        reopened.confirm("capacity-exhausted", orders[2]["order_id"], exhausted)
    assert sum(lot["quantity"] for lot in reopened_ledger.snapshot()["lots"]) == 200


def test_declared_event_capacity_is_shared_across_concurrent_confirmations(tmp_path):
    ledger, clock, coordinator = intraday_setup(
        tmp_path,
        cash="5000.00",
        policy_ids=("intraday@2",),
        event_allocation_policy_id=DECLARED_CAPACITY_EVENT_ALLOCATION,
    )
    orders = [
        coordinator.submit_intent(
            intraday_intent(f"concurrent-capacity-{index}"),
            target_date="2026-09-15",
            policy_id="intraday@2",
            calendar_id="calendar@1",
        )
        for index in range(2)
    ]
    clock.value = "2026-09-15T10:02:00+08:00"

    def confirm(index):
        evidence = qualified_event(ledger, orders[index]["order_id"])
        evidence["executable_quantity"] = 200
        return coordinator.confirm(
            f"concurrent-capacity-{index}", orders[index]["order_id"], evidence
        )["state"]

    with ThreadPoolExecutor(max_workers=2) as executor:
        assert list(executor.map(confirm, range(2))) == ["FILLED", "FILLED"]
    assert sum(lot["quantity"] for lot in ledger.snapshot()["lots"]) == 200


def test_legacy_event_allocation_does_not_share_declared_capacity(tmp_path):
    ledger, clock, coordinator = intraday_setup(tmp_path, cash="5000.00")
    orders = [
        coordinator.submit_intent(
            intraday_intent(f"legacy-capacity-{index}"),
            target_date="2026-09-15",
            policy_id="intraday@1",
            calendar_id="calendar@1",
        )
        for index in range(2)
    ]
    assert "event_allocation" not in ledger.policies["intraday@1"].manifest()
    assert all(
        "event_allocation_policy_id"
        not in ledger.snapshot()["orders"][receipt["order_id"]]["terms"]
        for receipt in orders
    )
    clock.value = "2026-09-15T10:02:00+08:00"
    first = qualified_event(ledger, orders[0]["order_id"])
    first["executable_quantity"] = 200
    assert coordinator.confirm("legacy-first", orders[0]["order_id"], first)["state"] == "FILLED"
    second = qualified_event(ledger, orders[1]["order_id"])
    second["executable_quantity"] = 200
    with pytest.raises(LedgerError, match="EVENT_REFERENCE_ALREADY_CONSUMED"):
        coordinator.confirm("legacy-second", orders[1]["order_id"], second)


def test_distinct_canonical_event_references_remain_independent(tmp_path):
    ledger, clock, coordinator = intraday_setup(tmp_path, cash="5000.00")
    first = coordinator.submit_intent(
        intraday_intent("distinct-first"), target_date="2026-09-15",
        policy_id="intraday@1", calendar_id="calendar@1",
    )
    second = coordinator.submit_intent(
        intraday_intent("distinct-second"), target_date="2026-09-15",
        policy_id="intraday@1", calendar_id="calendar@1",
    )
    clock.value = "2026-09-15T10:02:00+08:00"
    assert coordinator.confirm(
        "distinct-first", first["order_id"], qualified_event(ledger, first["order_id"])
    )["state"] == "FILLED"
    second_evidence = qualified_event(ledger, second["order_id"])
    second_evidence["event_reference"] = "synthetic-trade-2"
    assert coordinator.confirm("distinct-second", second["order_id"], second_evidence)["state"] == "FILLED"


def test_causal_order_terms_and_retry_plan_survive_restart(model_server, tmp_path):
    _server, url = model_server
    ledger_clock = VirtualClock("2026-09-14T18:01:02+08:00")
    research_clock = SequenceResearchClock(
        "2026-09-14T18:01:00+08:00", "2026-09-14T18:01:01+08:00"
    )
    runtime, profile, snapshots, _client, _budget, policy = _build_paper(
        tmp_path, url, ledger_clock, research_clock=research_clock
    )
    _server.actions["causal-order"] = "BUY"
    snapshot = runtime.import_snapshot(
        _snapshot_bytes(),
        cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
        synthetic=True,
    )
    result = _research(runtime, snapshot, "causal-order", "2026-09-15")
    receipt = runtime.accept_intent(
        result,
        instrument_id="CN.SH.600519",
        target_date="2026-09-15",
        policy_id="runtime-policy@1",
        calendar_id="runtime-calendar@1",
    )
    terms = runtime.read_ledger()["orders"][receipt["order_id"]]["terms"]
    assert terms["knowledge_cutoff"] == "2026-09-14T18:00:00+08:00"
    assert terms["decision_at"] == "2026-09-14T18:01:01+08:00"

    reopened_ledger = PaperLedgerStore(
        profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'),
        policies={policy.policy_id: policy},
        calendars={"runtime-calendar@1": ("2026-09-15", "2026-09-16", "2026-09-17", "2026-09-18", "2026-09-19")},
        clock=ledger_clock,
    )
    reopened = PaperCoordinator(reopened_ledger, profile / "jobs.sqlite3", profile_lease=reopened_ledger.profile_lease)
    assert reopened.submit_intent(
        result.intents[0],
        target_date="2026-09-15",
        policy_id="runtime-policy@1",
        calendar_id="runtime-calendar@1",
        expected_version=result.ledger_version,
        decision_at=result.research_completed_at,
        knowledge_cutoff="2026-09-14T18:00:00+08:00",
    ) == receipt
    with pytest.raises(LedgerError, match="INTENT_IDEMPOTENCY_CONFLICT"):
        reopened.submit_intent(
            result.intents[0],
            target_date="2026-09-15",
            policy_id="runtime-policy@1",
            calendar_id="runtime-calendar@1",
            expected_version=result.ledger_version,
            decision_at=result.research_completed_at,
            knowledge_cutoff="2026-09-14T18:00:01+08:00",
        )


def test_research_completed_at_expiry_is_rejected_before_acceptance(model_server, tmp_path):
    server, url = model_server
    server.actions["expires-during-model"] = "BUY"
    ledger_clock = VirtualClock("2026-09-14T18:01:00+08:00")
    research_clock = SequenceResearchClock(
        "2026-09-14T18:01:00+08:00", "2026-09-15T09:15:00+08:00"
    )
    runtime, _profile, _snapshots, _client, _budget, _policy = _build_paper(
        tmp_path, url, ledger_clock, research_clock=research_clock
    )
    snapshot = runtime.import_snapshot(
        _snapshot_bytes(),
        cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
        synthetic=True,
    )

    with pytest.raises(ApplicationRuntimeError, match="STALE_RESULT") as error:
        _research(runtime, snapshot, "expires-during-model", "2026-09-15")
    assert error.value.code == "RESEARCH_FAILED"
    assert research_clock.calls == 2
    assert runtime.read_ledger()["orders"] == {}


def test_recovery_preserves_legacy_research_without_backfilling_completion(
    model_server, tmp_path, monkeypatch
):
    server, url = model_server
    server.actions["legacy-shaped-time"] = "HOLD"
    clock = VirtualClock("2026-09-14T18:01:00+08:00")
    runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    try:
        original_record = runtime._session_store.record_research

        def record_as_legacy(result, **kwargs):
            legacy = replace(result, research_completed_at=None)
            legacy = replace(legacy, result_id=_fingerprint(_research_result_unsigned(legacy)))
            kwargs["result_fingerprint"] = _research_result_fingerprint(legacy)
            return original_record(legacy, **kwargs)

        monkeypatch.setattr(runtime._session_store, "record_research", record_as_legacy)
        _snapshot, result = _research_one(runtime, "legacy-shaped-time")
        ledger_before = runtime.read_ledger()
        session_bytes_before = (profile / "paper-session.sqlite3").read_bytes()

        reopened = _recover(profile, snapshots, client, policy, clock, lease)
        recovered = reopened.recovered_results()[0]

        assert recovered.task.created_at == result.task.created_at
        assert recovered.research_completed_at is None
        assert reopened.read_ledger() == ledger_before
        assert reopened.read_ledger()["orders"] == {}
        assert (profile / "paper-session.sqlite3").read_bytes() == session_bytes_before
        with pytest.raises(ApplicationRuntimeError) as error:
            reopened.accept_intent(
                recovered,
                instrument_id="CN.SH.600519",
                target_date="2026-09-15",
                policy_id="runtime-policy@1",
                calendar_id="runtime-calendar@1",
            )
        assert error.value.code == "RESEARCH_COMPLETION_TIME_UNVERIFIED"
        assert reopened.read_ledger()["orders"] == {}
    finally:
        lease.close()
