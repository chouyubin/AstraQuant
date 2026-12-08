from dataclasses import replace
from datetime import datetime
import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from aq_next.core import Fixed
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.finite_policy import SimulationRule
from aq_next.execution.intraday_policy import SyntheticIntradayPolicy
from aq_next.persistence.ledger import (
    INTRADAY_MARKET_EVENT_TIMING,
    SINGLE_ORDER_EVENT_ALLOCATION,
    LedgerError,
    OrderTerms,
    PaperLedgerStore,
)
from aq_next.research.decision_pipeline import ResearchIntent
from test_finite_policy_integration import event as legacy_event
from test_finite_policy_integration import profile, setup as legacy_setup
from test_transaction_ledger import SyntheticFixedFee, VirtualClock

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


def intraday_setup(
    tmp_path, *, cash="2000.00", policy_ids=("intraday@1",), include_legacy=False,
    event_allocation_policy_id=None,
):
    zero_fee = Fixed("0.00")
    policies = {
        policy_id: SyntheticIntradayPolicy(
            policy_id,
            profile("BUY", zero_fee),
            profile("SELL", zero_fee),
            (SimulationRule("SYN-A", "10.00", "10.20", buy_step=100, max_quantity=100),),
            "2026-09-15T09:00:00+08:00",
            "1.00",
            100000,
            (("09:30:00", "11:30:00"), ("13:00:00", "15:00:00")),
            event_allocation_policy_id or SINGLE_ORDER_EVENT_ALLOCATION,
        )
        for policy_id in policy_ids
    }
    if include_legacy:
        policies["fixed@1"] = SyntheticFixedFee()
    clock = VirtualClock()
    clock.value = "2026-09-15T10:00:00+08:00"
    ledger = PaperLedgerStore(
        tmp_path / "paper.sqlite3", profile_lease=_lease_support.for_path(tmp_path / 'paper.sqlite3'),
        policies=policies,
        calendars={"calendar@1": ("2026-09-15", "2026-09-16")},
        clock=clock,
    )
    ledger.initialize("intraday-paper", cash, origin="SYNTHETIC")
    ledger.control("start", 0, "resume")
    return ledger, clock, PaperCoordinator(ledger, tmp_path / "jobs.sqlite3", profile_lease=ledger.profile_lease)


def intraday_intent(task="intraday-buy"):
    return ResearchIntent(
        task,
        "snapshot@1",
        "B@1",
        "SYN-A",
        "BUY",
        "合格盘中事件测试",
        ("financial@1",),
        ("合成反证",),
        ("证据失效",),
        "2026-09-15T11:30:00+08:00",
        "responsehash",
        "TEST_SERVER",
        "SYNTHETIC",
    )


def qualified_event(ledger, order_id, **changes):
    order = ledger.snapshot()["orders"][order_id]
    value = {
        "origin": "SYNTHETIC",
        "instrument_id": "SYN-A",
        "target_date": "2026-09-15",
        "price_basis": "RAW",
        "policy_id": order["terms"]["policy_id"],
        "available_at": "2026-09-15T10:01:10+08:00",
        "occurred_at": "2026-09-15T10:01:00+08:00",
        "kind": "EVENT",
        "price": "10.00",
        "definition": "QUALIFIED_INTRADAY_EXECUTABLE_EVENT",
        "fee_resolution": "DETERMINED",
        "event_reference": "synthetic-trade-1",
        "executable_quantity": 100,
        "liquidity_basis": "TRADE",
        "timing_policy_id": INTRADAY_MARKET_EVENT_TIMING,
        "execution_policy_digest": order["execution_policy_digest"],
    }
    value.update(changes)
    return value


def closed_coverage(ledger, order_id, **changes):
    order = ledger.snapshot()["orders"][order_id]
    value = {
        "origin": "SYNTHETIC",
        "instrument_id": "SYN-A",
        "target_date": "2026-09-15",
        "price_basis": "RAW",
        "policy_id": order["terms"]["policy_id"],
        "available_at": "2026-09-15T11:31:00+08:00",
        "kind": "NO_EVENT",
        "closed_coverage": True,
        "coverage_reference": "synthetic-coverage-1",
        "order_id": order_id,
        "coverage_start": order["accepted_at"],
        "coverage_end": order["freeze_at"],
        "timing_policy_id": INTRADAY_MARKET_EVENT_TIMING,
        "execution_policy_digest": order["execution_policy_digest"],
    }
    value.update(changes)
    return value


def test_intraday_policy_accepts_after_0915_and_fills_on_later_qualified_event(tmp_path):
    ledger, clock, coordinator = intraday_setup(tmp_path)

    accepted = coordinator.submit_intent(
        intraday_intent(),
        target_date="2026-09-15",
        policy_id="intraday@1",
        calendar_id="calendar@1",
    )
    order = ledger.snapshot()["orders"][accepted["order_id"]]
    assert order["terms"]["timing_policy_id"] == INTRADAY_MARKET_EVENT_TIMING
    assert order["accepted_at"] == "2026-09-15T10:00:00+08:00"
    assert order["freeze_at"] == "2026-09-15T11:30:00+08:00"

    clock.value = "2026-09-15T10:02:00+08:00"
    filled = coordinator.confirm(
        "intraday-fill", accepted["order_id"], qualified_event(ledger, accepted["order_id"])
    )
    assert filled["state"] == "FILLED"
    assert ledger.snapshot()["lots"][0]["quantity"] == 100


@pytest.mark.parametrize(
    "occurred_at,available_at",
    [
        ("2026-09-15T10:00:00+08:00", "2026-09-15T10:03:00+08:00"),
        ("2026-09-15T09:59:59+08:00", "2026-09-15T10:03:00+08:00"),
    ],
)
def test_late_retrieval_cannot_qualify_event_not_strictly_after_acceptance(
    tmp_path, occurred_at, available_at
):
    ledger, clock, coordinator = intraday_setup(tmp_path)
    accepted = coordinator.submit_intent(
        intraday_intent(),
        target_date="2026-09-15",
        policy_id="intraday@1",
        calendar_id="calendar@1",
    )
    before = ledger.snapshot()
    clock.value = "2026-09-15T10:04:00+08:00"

    with pytest.raises(LedgerError, match="EVENT_NOT_AFTER_ACCEPTANCE"):
        coordinator.confirm(
            "late-past-event",
            accepted["order_id"],
            qualified_event(
                ledger, accepted["order_id"], occurred_at=occurred_at, available_at=available_at
            ),
        )
    assert ledger.snapshot() == before


def test_event_after_clock_lower_but_not_after_acceptance_upper_is_rejected(tmp_path):
    from aq_next.persistence.ledger import ClockReading

    ledger, clock, coordinator = intraday_setup(tmp_path)
    ledger.clock = lambda: ClockReading(
        datetime.fromisoformat("2026-09-15T10:00:00+08:00"),
        datetime.fromisoformat("2026-09-15T10:00:02+08:00"),
        "SYNTHETIC",
    )
    accepted = coordinator.submit_intent(
        intraday_intent(),
        target_date="2026-09-15",
        policy_id="intraday@1",
        calendar_id="calendar@1",
    )
    assert ledger.snapshot()["orders"][accepted["order_id"]]["accepted_at"].endswith("10:00:02+08:00")
    clock.value = "2026-09-15T10:03:00+08:00"
    ledger.clock = clock

    with pytest.raises(LedgerError, match="EVENT_NOT_AFTER_ACCEPTANCE"):
        coordinator.confirm(
            "inside-acceptance-interval",
            accepted["order_id"],
            qualified_event(
                ledger,
                accepted["order_id"],
                occurred_at="2026-09-15T10:00:01+08:00",
                available_at="2026-09-15T10:02:30+08:00",
            ),
        )


@pytest.mark.parametrize("missing", ["event_reference", "executable_quantity", "liquidity_basis"])
def test_last_price_without_explicit_full_quantity_evidence_cannot_fill(tmp_path, missing):
    ledger, clock, coordinator = intraday_setup(tmp_path)
    accepted = coordinator.submit_intent(
        intraday_intent(),
        target_date="2026-09-15",
        policy_id="intraday@1",
        calendar_id="calendar@1",
    )
    evidence = qualified_event(ledger, accepted["order_id"])
    evidence.pop(missing)
    clock.value = "2026-09-15T10:02:00+08:00"

    with pytest.raises(
        LedgerError,
        match="EVENT_REFERENCE_REQUIRED|EVENT_QUALIFICATION_REQUIRED|SYNTHETIC_LIQUIDITY_EVIDENCE_REQUIRED",
    ):
        coordinator.confirm("unqualified-price", accepted["order_id"], evidence)
    order = ledger.snapshot()["orders"][accepted["order_id"]]
    assert order["state"] == "ACCEPTED"
    assert order["reserved_cash"] != "0.00"


def test_legacy_order_schema_and_recovery_keep_0915_semantics(tmp_path):
    ledger, clock, terms = legacy_setup(
        tmp_path, profile_lease=_lease_support.at(tmp_path)
    )
    accepted = ledger.accept("legacy-buy", 1, terms)
    stored = ledger.snapshot()["orders"][accepted["order_id"]]
    assert "timing_policy_id" not in stored["terms"]
    assert "execution_policy_digest" not in stored

    reopened = PaperLedgerStore(
        ledger.path, profile_lease=_lease_support.for_path(ledger.path),
        policies=ledger.policies,
        calendars=ledger.calendars,
        clock=clock,
    )
    clock.value = "2026-09-15T16:01:00+08:00"
    result = reopened.confirm(
        "legacy-fill",
        2,
        accepted["order_id"],
        legacy_event(terms, "10.00", fee_parameters={"fee": "6.00"}),
    )
    assert result["state"] == "FILLED"


def test_intraday_acceptance_requires_trusted_clock_interval_inside_one_session(tmp_path):
    from aq_next.persistence.ledger import ClockReading

    ledger, _, coordinator = intraday_setup(tmp_path)
    ledger.clock = lambda: ClockReading(
        datetime.fromisoformat("2026-09-15T11:29:59+08:00"),
        datetime.fromisoformat("2026-09-15T11:30:01+08:00"),
        "SYNTHETIC",
    )
    with pytest.raises(LedgerError, match="INTRADAY_SESSION_CLOSED"):
        coordinator.submit_intent(
            replace(intraday_intent(), expires_at="2026-09-15T15:00:00+08:00"),
            target_date="2026-09-15",
            policy_id="intraday@1",
            calendar_id="calendar@1",
        )
    assert ledger.snapshot()["orders"] == {}


def test_missing_evidence_can_be_recorded_during_window_without_releasing_reservation(tmp_path):
    ledger, clock, coordinator = intraday_setup(tmp_path)
    accepted = coordinator.submit_intent(
        intraday_intent(),
        target_date="2026-09-15",
        policy_id="intraday@1",
        calendar_id="calendar@1",
    )
    clock.value = "2026-09-15T10:02:00+08:00"
    missing = qualified_event(ledger, accepted["order_id"])
    missing.update(kind="MISSING", available_at="2026-09-15T10:01:00+08:00")

    result = coordinator.confirm("missing-during-window", accepted["order_id"], missing)
    assert result["state"] == "AWAITING_EVIDENCE"
    order = ledger.snapshot()["orders"][accepted["order_id"]]
    assert order["state"] == "AWAITING_EVIDENCE"
    assert order["reserved_cash"] != "0.00"


@pytest.mark.parametrize("changed_price", [None, "10.01"])
def test_filled_event_reference_cannot_be_consumed_by_second_order_after_restart(
    tmp_path, changed_price
):
    ledger, clock, coordinator = intraday_setup(tmp_path, cash="5000.00")
    first = coordinator.submit_intent(
        intraday_intent("first-buy"),
        target_date="2026-09-15",
        policy_id="intraday@1",
        calendar_id="calendar@1",
    )
    second = coordinator.submit_intent(
        intraday_intent("second-buy"),
        target_date="2026-09-15",
        policy_id="intraday@1",
        calendar_id="calendar@1",
    )
    clock.value = "2026-09-15T10:02:00+08:00"
    first_evidence = qualified_event(ledger, first["order_id"])
    assert coordinator.confirm("first-fill", first["order_id"], first_evidence)["state"] == "FILLED"

    reopened_ledger = PaperLedgerStore(
        ledger.path, profile_lease=_lease_support.for_path(ledger.path),
        policies=ledger.policies,
        calendars=ledger.calendars,
        clock=clock,
    )
    reopened = PaperCoordinator(reopened_ledger, coordinator.jobs_path, profile_lease=reopened_ledger.profile_lease)
    second_evidence = qualified_event(reopened_ledger, second["order_id"])
    if changed_price is not None:
        second_evidence["price"] = changed_price
    expected = (
        "EVENT_REFERENCE_ALREADY_CONSUMED"
        if changed_price is None
        else "EVENT_REFERENCE_EVIDENCE_CONFLICT"
    )
    with pytest.raises(LedgerError, match=expected):
        reopened.confirm("second-fill", second["order_id"], second_evidence)
    assert reopened_ledger.snapshot()["orders"][second["order_id"]]["state"] == "ACCEPTED"


def test_clock_upper_regression_blocks_pending_intraday_acceptance_recovery(tmp_path):
    from aq_next.persistence.ledger import ClockReading

    ledger, _, coordinator = intraday_setup(tmp_path)
    ledger.clock = lambda: ClockReading(
        datetime.fromisoformat("2026-09-15T10:00:00+08:00"),
        datetime.fromisoformat("2026-09-15T10:00:10+08:00"),
        "SYNTHETIC",
    )
    ledger.fault = lambda stage: (_ for _ in ()).throw(RuntimeError("crash")) if stage == "after_commit" else None
    with pytest.raises(RuntimeError, match="crash"):
        coordinator.submit_intent(
            intraday_intent("pending-upper"),
            target_date="2026-09-15",
            policy_id="intraday@1",
            calendar_id="calendar@1",
        )

    reopened = PaperLedgerStore(
        ledger.path, profile_lease=_lease_support.for_path(ledger.path),
        policies=ledger.policies,
        calendars=ledger.calendars,
        clock=lambda: ClockReading(
            datetime.fromisoformat("2026-09-15T10:00:00+08:00"),
            datetime.fromisoformat("2026-09-15T10:00:01+08:00"),
            "SYNTHETIC",
        ),
    )
    with pytest.raises(LedgerError, match="CLOCK_REGRESSION"):
        reopened.recover_pending_durability()
    assert reopened.snapshot()["timing_pending"]


def test_old_clock_schema_without_upper_cannot_open_new_intraday_order(tmp_path):
    ledger, clock, coordinator = intraday_setup(tmp_path, cash="5000.00", include_legacy=True)
    with sqlite3.connect(ledger.path) as db:
        state = json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])
        state["last_clock_lower"] = "2026-09-15T09:59:00+08:00"
        state_body = json.dumps(state, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        seq, audit_body, previous = db.execute(
            "SELECT seq,body,previous FROM audit ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        audit = json.loads(audit_body)
        audit["state_hash"] = hashlib.sha256(state_body.encode()).hexdigest()
        audit_body = json.dumps(audit, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256((previous + audit_body).encode()).hexdigest()
        db.execute("UPDATE state SET body=? WHERE id=1", (state_body,))
        db.execute("UPDATE audit SET body=?,digest=? WHERE seq=?", (audit_body, digest, seq))

    with pytest.raises(LedgerError, match="CLOCK_UPPER_HISTORY_UNKNOWN"):
        coordinator.submit_intent(
            intraday_intent("unknown-upper"),
            target_date="2026-09-15",
            policy_id="intraday@1",
            calendar_id="calendar@1",
        )
    assert ledger.snapshot()["orders"] == {}

    legacy_terms = OrderTerms(
        "SYN-A",
        "BUY",
        100,
        "2026-09-16",
        "2026-09-15T09:50:00+08:00",
        "2026-09-15T09:50:00+08:00",
        "fixed@1",
        "calendar@1",
        "legacy@1",
        "10.20",
    )
    assert ledger.accept("legacy-wash-attempt", 1, legacy_terms)["state"] == "ACCEPTED"
    assert ledger.snapshot()["clock_upper_history_unknown"] is True
    clock.value = "2026-09-15T10:01:00+08:00"
    with pytest.raises(LedgerError, match="CLOCK_UPPER_HISTORY_UNKNOWN"):
        coordinator.submit_intent(
            intraday_intent("after-legacy-wash"),
            target_date="2026-09-15",
            policy_id="intraday@1",
            calendar_id="calendar@1",
        )


def test_no_event_requires_order_bound_full_window_coverage_after_restart(tmp_path):
    ledger, clock, coordinator = intraday_setup(tmp_path)
    accepted = coordinator.submit_intent(
        intraday_intent("no-event"),
        target_date="2026-09-15",
        policy_id="intraday@1",
        calendar_id="calendar@1",
    )
    clock.value = "2026-09-15T11:31:00+08:00"
    reopened_ledger = PaperLedgerStore(
        ledger.path, profile_lease=_lease_support.for_path(ledger.path),
        policies=ledger.policies,
        calendars=ledger.calendars,
        clock=clock,
    )
    reopened = PaperCoordinator(reopened_ledger, coordinator.jobs_path, profile_lease=reopened_ledger.profile_lease)

    old_boolean_only = {
        "origin": "SYNTHETIC",
        "instrument_id": "SYN-A",
        "target_date": "2026-09-15",
        "price_basis": "RAW",
        "policy_id": "intraday@1",
        "available_at": "2026-09-15T09:00:00+08:00",
        "kind": "NO_EVENT",
        "closed_coverage": True,
    }
    with pytest.raises(LedgerError, match="NO_EVENT_NOT_PROVEN"):
        reopened.confirm("old-absence", accepted["order_id"], old_boolean_only)
    with pytest.raises(LedgerError, match="NO_EVENT_COVERAGE_INVALID"):
        reopened.confirm(
            "wrong-start",
            accepted["order_id"],
            closed_coverage(
                reopened_ledger,
                accepted["order_id"],
                coverage_start="2026-09-15T09:30:00+08:00",
            ),
        )
    with pytest.raises(LedgerError, match="NO_EVENT_COVERAGE_INVALID"):
        reopened.confirm(
            "early-coverage",
            accepted["order_id"],
            closed_coverage(
                reopened_ledger,
                accepted["order_id"],
                available_at="2026-09-15T09:00:00+08:00",
            ),
        )

    result = reopened.confirm(
        "closed-window", accepted["order_id"], closed_coverage(reopened_ledger, accepted["order_id"])
    )
    assert result["state"] == "NO_EVENT"
    assert reopened_ledger.snapshot()["available_cash"] == "2000.00"


def test_event_reference_namespace_cannot_be_split_by_policy_after_restart(tmp_path):
    ledger, clock, coordinator = intraday_setup(
        tmp_path, cash="5000.00", policy_ids=("intraday@1", "intraday@2")
    )
    first = coordinator.submit_intent(
        intraday_intent("policy-one"), target_date="2026-09-15",
        policy_id="intraday@1", calendar_id="calendar@1",
    )
    second = coordinator.submit_intent(
        intraday_intent("policy-two"), target_date="2026-09-15",
        policy_id="intraday@2", calendar_id="calendar@1",
    )
    clock.value = "2026-09-15T10:02:00+08:00"
    assert coordinator.confirm(
        "policy-one-fill", first["order_id"], qualified_event(ledger, first["order_id"])
    )["state"] == "FILLED"
    reopened_ledger = PaperLedgerStore(
        ledger.path, profile_lease=_lease_support.for_path(ledger.path), policies=ledger.policies, calendars=ledger.calendars, clock=clock
    )
    reopened = PaperCoordinator(reopened_ledger, coordinator.jobs_path, profile_lease=reopened_ledger.profile_lease)

    with pytest.raises(LedgerError, match="EVENT_REFERENCE_EVIDENCE_CONFLICT"):
        reopened.confirm(
            "policy-two-fill", second["order_id"],
            qualified_event(reopened_ledger, second["order_id"]),
        )
    assert reopened_ledger.snapshot()["orders"][second["order_id"]]["state"] == "ACCEPTED"


def test_cross_policy_concurrency_allows_only_one_event_reference_fill(tmp_path):
    ledger, clock, coordinator = intraday_setup(
        tmp_path, cash="5000.00", policy_ids=("intraday@1", "intraday@2")
    )
    orders = [
        coordinator.submit_intent(
            intraday_intent("concurrent-" + policy_id), target_date="2026-09-15",
            policy_id=policy_id, calendar_id="calendar@1",
        )
        for policy_id in ("intraday@1", "intraday@2")
    ]
    clock.value = "2026-09-15T10:02:00+08:00"
    barrier = Barrier(2)

    def confirm(index):
        local = PaperLedgerStore(
            ledger.path, profile_lease=_lease_support.for_path(ledger.path), policies=ledger.policies, calendars=ledger.calendars, clock=clock
        )
        evidence = qualified_event(local, orders[index]["order_id"])
        version = local.snapshot()["version"]
        barrier.wait()
        try:
            return local.confirm(
                f"concurrent-fill-{index}", version, orders[index]["order_id"], evidence
            )["state"]
        except LedgerError as exc:
            if str(exc) != "VERSION_CONFLICT":
                return str(exc)
            try:
                return local.confirm(
                    f"concurrent-fill-{index}", local.snapshot()["version"],
                    orders[index]["order_id"], evidence,
                )["state"]
            except LedgerError as retry_exc:
                return str(retry_exc)

    with ThreadPoolExecutor(max_workers=2) as executor:
        outcomes = list(executor.map(confirm, range(2)))
    assert outcomes.count("FILLED") == 1
    assert outcomes.count("EVENT_REFERENCE_EVIDENCE_CONFLICT") == 1
    assert len(ledger.snapshot()["lots"]) == 1


def test_terminal_no_fill_event_reference_rejects_changed_market_facts(tmp_path):
    ledger, clock, coordinator = intraday_setup(tmp_path, cash="5000.00")
    plan = coordinator._plan(
        intraday_intent("planned-terms"), "2026-09-15", "intraday@1", "calendar@1"
    )
    base_terms = OrderTerms(**plan["terms"])
    first_terms = replace(base_terms, limit_price="10.00")
    first = ledger.accept("no-fill-first", 1, first_terms)
    second = ledger.accept("changed-event-second", 2, base_terms)
    clock.value = "2026-09-15T10:02:00+08:00"
    first_evidence = qualified_event(ledger, first["order_id"], price="10.10")
    assert ledger.confirm("first-no-fill", 3, first["order_id"], first_evidence)["state"] == "NO_FILL"

    with pytest.raises(LedgerError, match="EVENT_REFERENCE_EVIDENCE_CONFLICT"):
        ledger.confirm(
            "changed-event-fill", 4, second["order_id"],
            qualified_event(ledger, second["order_id"], price="10.00"),
        )
    assert ledger.snapshot()["orders"][second["order_id"]]["state"] == "ACCEPTED"


def test_malformed_intraday_capability_is_rejected_before_order_creation(tmp_path):
    ledger, _, coordinator = intraday_setup(tmp_path)
    policy = ledger.policies["intraday@1"]
    original_manifest = policy.manifest

    def malformed_manifest():
        manifest = original_manifest()
        manifest["execution_timing"]["untrusted_extra"] = True
        return manifest

    object.__setattr__(policy, "manifest", malformed_manifest)
    with pytest.raises(LedgerError, match="TIMING_CAPABILITY_INVALID"):
        coordinator.submit_intent(
            intraday_intent(),
            target_date="2026-09-15",
            policy_id="intraday@1",
            calendar_id="calendar@1",
        )
    assert ledger.snapshot()["orders"] == {}
