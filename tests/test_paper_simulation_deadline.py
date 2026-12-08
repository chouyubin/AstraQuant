from __future__ import annotations

from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import hashlib
from pathlib import Path
import sqlite3
from threading import RLock
from types import SimpleNamespace

import pytest

from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.paper_account_config import derive_account_request
from aq_next.paper_account_config import (
    inspect_account_configuration,
    save_account_configuration,
)
from aq_next.paper_account import initialize_account
from aq_next.data.snapshots import SnapshotStore
from aq_next.paper_application import PaperApplication, spec_from_account_configuration
from aq_next.paper_session import create_paper_runtime, recover_paper_runtime
from aq_next.persistence.ledger import (
    ClockReading,
    LedgerError,
    LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE,
    PAPER_SIMULATED_BAR_VOLUME_BUDGET,
    PAPER_SIMULATED_COMMIT_DEADLINE,
    PaperLedgerStore,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.runtime import ApplicationRuntimeError
from aq_next.runtime_activity import RuntimeActivity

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


class ControlledClock:
    def __init__(self, lower: str, upper: str | None = None):
        self.set(lower, upper)

    def set(self, lower: str, upper: str | None = None) -> None:
        self.lower = datetime.fromisoformat(lower)
        self.upper = datetime.fromisoformat(upper or lower)

    def __call__(self):
        return ClockReading(self.lower, self.upper, "CONTROLLED_DEADLINE_CLOCK")


def _make(tmp_path, *, at="2026-09-22T10:00:00+08:00"):
    clock = ControlledClock(at)
    policy = paper_default_policy_from_config(
        policy_id="paper-deadline@1",
        known_at="2026-09-22T00:00:00+08:00",
        instruments=("CN.SH.600519",),
        max_position_lots=2,
        simulation_closeout_policy_id=PAPER_SIMULATED_COMMIT_DEADLINE,
    )
    ledger = PaperLedgerStore(
        tmp_path / "paper.sqlite3", profile_lease=_lease_support.for_path(tmp_path / 'paper.sqlite3'),
        policies={policy.policy_id: policy},
        calendars={
            "calendar@1": ("2026-09-22", "2026-09-23", "2026-09-24")
        },
        clock=clock,
    )
    ledger.initialize("paper-account", "100000.00", origin="PAPER_DEFAULT")
    ledger.control("resume", 0, "resume")
    coordinator = PaperCoordinator(ledger, tmp_path / "jobs.sqlite3", profile_lease=ledger.profile_lease)
    return policy, ledger, coordinator, clock


def _manual(
    coordinator, *, key="manual", side="BUY", day="2026-09-22",
    limit_price="10.00", policy_id="paper-deadline@1",
):
    return coordinator.submit_manual_order(
        command_key=key,
        instrument_id="CN.SH.600519",
        side=side,
        quantity=100,
        limit_price=limit_price,
        target_date=day,
        policy_id=policy_id,
        calendar_id="calendar@1",
    )


def _event(order: dict, *, at="2026-09-22T10:01:00+08:00") -> dict:
    terms = order["terms"]
    evidence = {
        "kind": "EVENT",
        "origin": "OBSERVED_FREE",
        "instrument_id": terms["instrument_id"],
        "target_date": terms["target_date"],
        "price_basis": "RAW",
        "policy_id": terms["policy_id"],
        "price": "10.00",
        "available_at": at,
        "occurred_at": at,
        "event_reference": "controlled-minute@" + at,
        "timing_policy_id": terms["timing_policy_id"],
        "execution_policy_digest": order["execution_policy_digest"],
        "execution_mode": "PAPER_SIMULATION",
        "definition": "PAPER_SIMULATED_INTRADAY_QUOTE",
        "liquidity_basis": "PAPER_SIMULATED_QUOTE",
        "simulation_quantity": 1000,
        "source_volume": 1000,
        "source_provider": "CONTROLLED_PROVIDER",
        "source_quote_hash": hashlib.sha256(at.encode()).hexdigest(),
        "source_quote_time": at,
        "fee_resolution": "DETERMINED",
        "reference_interval_seconds": 60,
        "timestamp_alignment": "MINUTE",
    }
    closeout_id = terms.get("simulation_closeout_policy_id")
    if closeout_id:
        evidence["simulation_closeout_policy_id"] = closeout_id
    if closeout_id == PAPER_SIMULATED_COMMIT_DEADLINE:
        evidence["simulation_capacity_policy_id"] = PAPER_SIMULATED_BAR_VOLUME_BUDGET
    return evidence


def test_same_simulated_quote_can_be_reused_after_no_fill_with_later_observation(tmp_path):
    _policy, ledger, coordinator, clock = _make(tmp_path)
    first = _manual(coordinator, key="first", limit_price="9.99")
    second = _manual(coordinator, key="second", limit_price="10.01")
    clock.set("2026-09-22T10:02:00+08:00")

    first_evidence = _event(ledger.snapshot()["orders"][first["order_id"]])
    first_evidence["available_at"] = "2026-09-22T10:01:10+08:00"
    assert coordinator.confirm("first-no-fill", first["order_id"], first_evidence)["state"] == "NO_FILL"

    second_evidence = _event(ledger.snapshot()["orders"][second["order_id"]])
    second_evidence["available_at"] = "2026-09-22T10:01:30+08:00"
    assert coordinator.confirm("second-fill", second["order_id"], second_evidence)["state"] == "FILLED"


def test_revised_same_minute_quote_conflicts_instead_of_creating_new_capacity(tmp_path):
    _policy, ledger, coordinator, clock = _make(tmp_path)
    first = _manual(coordinator, key="first")
    second = _manual(coordinator, key="second")
    clock.set("2026-09-22T10:02:00+08:00")

    first_evidence = _event(ledger.snapshot()["orders"][first["order_id"]])
    assert coordinator.confirm("first-fill", first["order_id"], first_evidence)["state"] == "FILLED"

    revised_evidence = _event(ledger.snapshot()["orders"][second["order_id"]])
    revised_evidence["source_quote_hash"] = hashlib.sha256(b"revised-source-quote").hexdigest()
    with pytest.raises(LedgerError, match="EVENT_REFERENCE_EVIDENCE_CONFLICT"):
        coordinator.confirm("revised-fill", second["order_id"], revised_evidence)


@pytest.mark.parametrize("field,value", [("simulation_quantity", 999), ("source_volume", -1), ("source_volume", True)])
def test_v2_volume_budget_rejects_inconsistent_capacity_evidence(tmp_path, field, value):
    _policy, ledger, coordinator, clock = _make(tmp_path)
    receipt = _manual(coordinator)
    order = ledger.snapshot()["orders"][receipt["order_id"]]
    clock.set("2026-09-22T10:02:00+08:00")
    evidence = _event(order)
    evidence[field] = value
    with pytest.raises(LedgerError, match="PAPER_DEFAULT_SIMULATION_CAPACITY_EVIDENCE_REQUIRED"):
        coordinator.confirm("invalid-capacity", receipt["order_id"], evidence)


def test_v2_policy_fails_closed_on_a_legacy_fill_for_the_same_minute_slot(tmp_path):
    clock = ControlledClock("2026-09-22T10:00:00+08:00")
    legacy_policy = paper_default_policy_from_config(
        policy_id="paper-deadline-v1@1",
        known_at="2026-09-22T00:00:00+08:00",
        instruments=("CN.SH.600519",),
        max_position_lots=2,
        simulation_closeout_policy_id=LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE,
    )
    current_policy = paper_default_policy_from_config(
        policy_id="paper-deadline-v2@1",
        known_at="2026-09-22T00:00:00+08:00",
        instruments=("CN.SH.600519",),
        max_position_lots=2,
        simulation_closeout_policy_id=PAPER_SIMULATED_COMMIT_DEADLINE,
    )
    ledger = PaperLedgerStore(
        tmp_path / "paper-upgrade.sqlite3", profile_lease=_lease_support.for_path(tmp_path / 'paper-upgrade.sqlite3'),
        policies={legacy_policy.policy_id: legacy_policy, current_policy.policy_id: current_policy},
        calendars={"calendar@1": ("2026-09-22", "2026-09-23", "2026-09-24")},
        clock=clock,
    )
    ledger.initialize("paper-account", "100000.00", origin="PAPER_DEFAULT")
    ledger.control("resume", 0, "resume")
    coordinator = PaperCoordinator(ledger, tmp_path / "jobs-upgrade.sqlite3", profile_lease=ledger.profile_lease)
    old = _manual(coordinator, key="legacy", policy_id=legacy_policy.policy_id)
    new = _manual(coordinator, key="current", policy_id=current_policy.policy_id)
    clock.set("2026-09-22T10:02:00+08:00")

    old_order = ledger.snapshot()["orders"][old["order_id"]]
    legacy_evidence = _event(old_order)
    legacy_evidence["simulation_quantity"] = old_order["terms"]["quantity"]
    legacy_evidence["event_reference"] = "paper-quote-" + hashlib.sha256(
        (
            legacy_evidence["source_provider"] + "|"
            + legacy_evidence["source_quote_hash"] + "|"
            + old_order["terms"]["instrument_id"] + "|"
            + old_order["terms"]["target_date"]
        ).encode("utf-8")
    ).hexdigest()[:32]
    assert coordinator.confirm("legacy-fill", old["order_id"], legacy_evidence)["state"] == "FILLED"

    new_order = ledger.snapshot()["orders"][new["order_id"]]
    current_evidence = _event(new_order)
    with pytest.raises(LedgerError, match="EVENT_REFERENCE_EVIDENCE_CONFLICT"):
        coordinator.confirm("post-upgrade-refill", new["order_id"], current_evidence)


def test_legal_no_event_survives_ledger_restart_and_does_not_block_later_event(tmp_path):
    policy, ledger, coordinator, clock = _make(tmp_path)
    first = _manual(coordinator, key="no-event")
    first_order = ledger.snapshot()["orders"][first["order_id"]]
    no_event = {
        "kind": "NO_EVENT",
        "origin": "OBSERVED_FREE",
        "instrument_id": first_order["terms"]["instrument_id"],
        "target_date": first_order["terms"]["target_date"],
        "price_basis": "RAW",
        "policy_id": first_order["terms"]["policy_id"],
        "available_at": first_order["freeze_at"],
        "coverage_start": first_order["accepted_at"],
        "coverage_end": first_order["freeze_at"],
        "order_id": first["order_id"],
        "timing_policy_id": first_order["terms"]["timing_policy_id"],
        "execution_policy_digest": first_order["execution_policy_digest"],
        "execution_mode": "PAPER_SIMULATION",
        "simulation_closeout_policy_id": PAPER_SIMULATED_COMMIT_DEADLINE,
        "simulation_capacity_policy_id": PAPER_SIMULATED_BAR_VOLUME_BUDGET,
        "reference_interval_seconds": 60,
        "timestamp_alignment": "MINUTE",
    }
    clock.set(first_order["freeze_at"])
    assert coordinator.confirm("confirm-no-event", first["order_id"], no_event)["state"] == "NO_EVENT"

    # Reopen the same append-only ledger as the application does after a restart.
    reopened = PaperLedgerStore(
        ledger.path, profile_lease=_lease_support.for_path(ledger.path),
        policies={policy.policy_id: policy},
        calendars=ledger.calendars,
        clock=clock,
    )
    recovered_coordinator = PaperCoordinator(reopened, tmp_path / "jobs.sqlite3", profile_lease=reopened.profile_lease)
    second = _manual(recovered_coordinator, key="after-no-event")
    second_order = reopened.snapshot()["orders"][second["order_id"]]
    clock.set("2026-09-22T10:07:00+08:00")

    assert recovered_coordinator.confirm(
        "confirm-after-no-event", second["order_id"], _event(second_order, at="2026-09-22T10:06:00+08:00")
    )["state"] == "FILLED"


@pytest.mark.parametrize(
    ("corruption", "error_code"),
    [
        ("missing_source_quote_time", "SIMULATION_EVENT_IDENTITY_REQUIRED"),
        ("missing_kind", "TERMINAL_EVENT_EVIDENCE_INVALID"),
        ("no_event_kind", "TERMINAL_EVENT_EVIDENCE_INVALID"),
        ("missing_evidence", "TERMINAL_EVENT_EVIDENCE_INVALID"),
    ],
)
def test_malformed_historical_simulated_fill_still_fails_closed(
    tmp_path, corruption, error_code
):
    _policy, ledger, coordinator, clock = _make(tmp_path)
    first = _manual(coordinator, key="historical-fill")
    second = _manual(coordinator, key="next-fill")
    clock.set("2026-09-22T10:02:00+08:00")
    first_order = ledger.snapshot()["orders"][first["order_id"]]
    coordinator.confirm("confirm-historical-fill", first["order_id"], _event(first_order))

    original_load = ledger._load

    def load_with_malformed_filled_evidence(db):
        state = original_load(db)
        historical = state["orders"][first["order_id"]]["result"]
        if corruption == "missing_source_quote_time":
            historical["evidence"].pop("source_quote_time")
        elif corruption == "missing_kind":
            historical["evidence"].pop("kind")
        elif corruption == "no_event_kind":
            historical["evidence"]["kind"] = "NO_EVENT"
        else:
            historical["evidence"] = None
        return state

    ledger._load = load_with_malformed_filled_evidence
    second_order = ledger.snapshot()["orders"][second["order_id"]]
    with pytest.raises(LedgerError, match=error_code):
        coordinator.confirm("reject-corrupt-history", second["order_id"], _event(second_order))


def test_legacy_manifest_and_configuration_remain_opt_in() -> None:
    old = paper_default_policy_from_config(
        policy_id="paper@1", known_at="2026-09-22T00:00:00+08:00",
        instruments=("CN.SH.600519",),
    ).manifest()
    new = paper_default_policy_from_config(
        policy_id="paper@1", known_at="2026-09-22T00:00:00+08:00",
        instruments=("CN.SH.600519",),
        simulation_closeout_policy_id=PAPER_SIMULATED_COMMIT_DEADLINE,
    ).manifest()
    legacy_closeout = paper_default_policy_from_config(
        policy_id="paper@1", known_at="2026-09-22T00:00:00+08:00",
        instruments=("CN.SH.600519",),
        simulation_closeout_policy_id=LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE,
    ).manifest()
    assert old["implementation"] == "paper-default-policy/2"
    assert "simulation_closeout" not in old
    assert legacy_closeout["implementation"] == "paper-default-policy/3"
    assert legacy_closeout["simulation_closeout"]["policy_id"] == (
        LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE
    )
    assert new["implementation"] == "paper-default-policy/4"
    assert new["simulation_closeout"]["settle_after_seconds"] == 120
    assert new["simulation_closeout"]["capacity_policy_id"] == (
        PAPER_SIMULATED_BAR_VOLUME_BUDGET
    )

    minimal = {
        "symbols": ["600519.SH"],
        "strategy_version": "strategy@1",
        "model_name": "controlled-model",
        "model_provider_id": "controlled-provider",
        "trading_days": [f"2026-10-{day:02d}" for day in range(1, 21)],
    }
    legacy = derive_account_request(
        minimal, account_id="paper", initial_cash="100000.00"
    )
    enabled = derive_account_request(
        {**minimal, "simulation_closeout_policy_id": PAPER_SIMULATED_COMMIT_DEADLINE},
        account_id="paper", initial_cash="100000.00",
    )
    assert "simulation_closeout_policy_id" not in legacy
    assert enabled["simulation_closeout_policy_id"] == PAPER_SIMULATED_COMMIT_DEADLINE
    assert enabled["policy_digest"] != legacy["policy_digest"]
    spec = spec_from_account_configuration(
        {**enabled, "account_id": "paper", "initial_cash": "100000.00"},
        model_grant_id=enabled["model_grant_id"],
        model_grant_version=enabled["model_grant_version"],
        model_account_id=enabled["model_account_id"],
        model_name=enabled["model_name"],
        model_provider_id=enabled["model_provider_id"],
    )
    assert spec.policy.manifest()["implementation"] == "paper-default-policy/4"


def test_explicit_closeout_configuration_round_trips_without_migrating_omissions(tmp_path):
    profile = tmp_path / "configured-profile"
    profile.mkdir()
    with _lease_support.at(profile) as lease:
        initialize_account(
            profile,
            lease,
            command_key="initialize",
            initial_cash="100000.00",
            precommit_guard=lease.assert_owner,
        )
        minimal = {
            "symbols": ["600519.SH"],
            "strategy_version": "strategy@1",
            "model_name": "controlled-model",
            "model_provider_id": "controlled-provider",
            "trading_days": [f"2026-10-{day:02d}" for day in range(1, 21)],
            "simulation_closeout_policy_id": PAPER_SIMULATED_COMMIT_DEADLINE,
        }
        request = derive_account_request(
            minimal, account_id="ignored", initial_cash="100000.00"
        )
        saved = save_account_configuration(
            profile,
            profile_lease=lease,
            command_key="configure",
            configuration=request,
        )
        loaded = inspect_account_configuration(profile)
    assert saved == loaded["configuration"]
    assert loaded["configuration"]["simulation_closeout_policy_id"] == (
        PAPER_SIMULATED_COMMIT_DEADLINE
    )


def test_terms_bind_whole_minute_reference_and_expire_buy_without_cash_change(tmp_path):
    _policy, ledger, coordinator, clock = _make(tmp_path)
    receipt = _manual(coordinator)
    order = ledger.snapshot()["orders"][receipt["order_id"]]
    assert order["terms"]["reference_interval_seconds"] == 60
    assert order["terms"]["settle_by"] == "2026-09-22T10:07:00+08:00"
    assert order["freeze_at"] == "2026-09-22T10:05:00+08:00"
    assert Decimal(ledger.snapshot()["available_cash"]) < Decimal(ledger.snapshot()["cash"])

    clock.set("2026-09-22T10:06:59+08:00")
    with pytest.raises(LedgerError, match="SIMULATION_SETTLE_WINDOW_OPEN"):
        coordinator.expire_unfilled("expire", receipt["order_id"])
    clock.set("2026-09-22T10:07:00+08:00")
    expired = coordinator.expire_unfilled("expire", receipt["order_id"])
    assert expired["state"] == "EXPIRED_UNFILLED"
    assert coordinator.expire_unfilled("expire", receipt["order_id"]) == expired
    state = ledger.snapshot()
    assert state["cash"] == "100000.00"
    assert state["available_cash"] == "100000.00"
    assert state["lots"] == []


def test_fill_must_be_durably_observed_strictly_before_settle_by(tmp_path):
    _policy, ledger, coordinator, clock = _make(tmp_path)
    accepted = _manual(coordinator)
    order = ledger.snapshot()["orders"][accepted["order_id"]]
    clock.set("2026-09-22T10:06:59+08:00")

    def cross_after_commit(stage):
        if stage == "after_commit":
            clock.set("2026-09-22T10:07:00+08:00")

    ledger.fault = cross_after_commit
    with pytest.raises(LedgerError, match="COMMIT_TIME_UNCERTAIN"):
        coordinator.confirm("late-fill", accepted["order_id"], _event(order))
    ledger.fault = lambda _stage: None
    state = ledger.snapshot()
    assert state["hard_lock"] is True
    assert state["orders"][accepted["order_id"]]["state"] == "TIMING_UNVERIFIED"
    with pytest.raises(LedgerError, match="COMMIT_TIME_UNCERTAIN"):
        ledger.recover_pending_durability()
    with pytest.raises(LedgerError, match="LEDGER_LOCKED"):
        coordinator.expire_unfilled("cannot-cover", accepted["order_id"])


def test_event_reference_alignment_and_observation_time_fail_closed(tmp_path):
    _policy, ledger, coordinator, clock = _make(tmp_path)
    accepted = _manual(coordinator)
    order = ledger.snapshot()["orders"][accepted["order_id"]]
    clock.set("2026-09-22T10:01:00+08:00")
    misaligned = _event(order)
    misaligned["source_quote_time"] = "2026-09-22T10:01:30+08:00"
    with pytest.raises(LedgerError, match="SIMULATION_REFERENCE_ALIGNMENT_INVALID"):
        coordinator.confirm("misaligned", accepted["order_id"], misaligned)
    future = _event(order)
    future["available_at"] = "2026-09-22T10:01:01+08:00"
    with pytest.raises(LedgerError, match="EVENT_NOT_YET_KNOWN"):
        coordinator.confirm("future-known", accepted["order_id"], future)


def test_fill_and_expiry_compete_for_one_terminal_state(tmp_path):
    _policy, ledger, coordinator, clock = _make(tmp_path)
    accepted = _manual(coordinator)
    order = ledger.snapshot()["orders"][accepted["order_id"]]
    clock.set("2026-09-22T10:07:00+08:00")

    def fill():
        try:
            return coordinator.confirm("race-fill", accepted["order_id"], _event(order))["state"]
        except LedgerError as exc:
            return str(exc)

    def expire():
        try:
            return coordinator.expire_unfilled("race-expire", accepted["order_id"])["state"]
        except LedgerError as exc:
            return str(exc)

    with ThreadPoolExecutor(2) as pool:
        outcomes = list(pool.map(lambda fn: fn(), (fill, expire)))
    assert "EXPIRED_UNFILLED" in outcomes
    assert ledger.snapshot()["orders"][accepted["order_id"]]["state"] == "EXPIRED_UNFILLED"
    assert any(
        outcome in {"SIMULATION_SETTLE_DEADLINE_REACHED", "ORDER_NOT_PENDING", "VERSION_CONFLICT"}
        for outcome in outcomes if outcome != "EXPIRED_UNFILLED"
    )


def test_expiry_obeys_tail_revocation_and_policy_digest(tmp_path):
    policy, ledger, coordinator, clock = _make(tmp_path)
    accepted = _manual(coordinator)
    clock.set("2026-09-22T10:07:00+08:00")
    ledger.control("revoke-tail", ledger.snapshot()["version"], "revoke_tail")
    with pytest.raises(LedgerError, match="TAIL_REVOKED"):
        coordinator.expire_unfilled("blocked", accepted["order_id"])
    ledger.control("restore-tail", ledger.snapshot()["version"], "restore_tail")

    # A changed manifest under the same policy id cannot authorize historical
    # expiry, even if all other methods delegate to the old policy object.
    class TamperedPolicy:
        policy_id = policy.policy_id
        resources = policy.resources
        fee = policy.fee
        fee_breakdown = policy.fee_breakdown
        validate_event = policy.validate_event

        def manifest(self):
            changed = policy.manifest()
            changed["simulation_closeout"]["settle_after_seconds"] = 121
            return changed

    reopened = PaperLedgerStore(
        ledger.path, profile_lease=_lease_support.for_path(ledger.path),
        policies={policy.policy_id: TamperedPolicy()},
        calendars=ledger.calendars,
        clock=clock,
    )
    with pytest.raises(LedgerError, match="HISTORICAL_BINDING_MISMATCH"):
        reopened.expire_unfilled("tampered", reopened.snapshot()["version"], accepted["order_id"])


@pytest.mark.parametrize(
    "at",
    ["2026-09-22T11:29:00+08:00", "2026-09-22T14:59:00+08:00"],
)
def test_acceptance_refuses_when_no_strict_future_reference_minute(tmp_path, at):
    _policy, _ledger, coordinator, _clock = _make(tmp_path, at=at)
    with pytest.raises(LedgerError, match="NO_REFERENCE_OPPORTUNITY"):
        _manual(coordinator)


def test_expired_sell_releases_shares_without_changing_position_or_cash(tmp_path):
    _policy, ledger, coordinator, clock = _make(tmp_path)
    buy = _manual(coordinator, key="buy")
    buy_order = ledger.snapshot()["orders"][buy["order_id"]]
    clock.set("2026-09-22T10:01:30+08:00")
    coordinator.confirm("buy-fill", buy["order_id"], _event(buy_order))

    clock.set("2026-09-23T10:00:00+08:00")
    sell = _manual(coordinator, key="sell", side="SELL", day="2026-09-23")
    before = ledger.snapshot()
    clock.set("2026-09-23T10:07:00+08:00")
    coordinator.expire_unfilled("sell-expire", sell["order_id"])
    after = ledger.snapshot()
    assert after["cash"] == before["cash"]
    assert after["lots"] == before["lots"]
    assert after["realized_pnl"] == before["realized_pnl"]
    assert after["orders"][sell["order_id"]]["reserved_cash"] == "0.00"


def _persistent_runtime(profile: Path, ledger, coordinator, clock, lease, *, recover=False):
    factory = recover_paper_runtime if recover else create_paper_runtime
    return factory(
        profile_dir=profile,
        profile_lease=lease,
        snapshot_store=SnapshotStore(profile / "imports", profile_lease=_lease_support.for_import_dir(profile / 'imports')),
        budget_client=object(),
        ledger=ledger,
        coordinator=coordinator,
        strategy_version="deadline-runtime@1",
        configuration_digest="d" * 64,
        research_clock=lambda: clock.lower,
    )


def test_expiry_repairs_lost_session_handle_and_replays_after_restart(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    policy, ledger, coordinator, clock = _make(profile)
    with _lease_support.at(profile) as lease:
        runtime = _persistent_runtime(profile, ledger, coordinator, clock, lease)
        accepted = runtime.submit_manual_order(
            command_key="runtime-buy",
            instrument_id="CN.SH.600519",
            side="BUY",
            quantity=100,
            limit_price="10.00",
            policy_id=policy.policy_id,
            calendar_id="calendar@1",
        )
        clock.set("2026-09-22T10:07:00+08:00")

        def lose_handle(**_kwargs):
            raise RuntimeError("CONTROLLED_SESSION_HANDLE_LOSS")

        runtime._session_store.record_expiration = lose_handle
        with pytest.raises(ApplicationRuntimeError, match="EXPIRATION_RESULT_UNKNOWN"):
            runtime.expire_unfilled("runtime-expire", accepted["order_id"])
        assert ledger.snapshot()["orders"][accepted["order_id"]]["state"] == "EXPIRED_UNFILLED"

        reopened_ledger = PaperLedgerStore(
            ledger.path, profile_lease=_lease_support.for_path(ledger.path),
            policies={policy.policy_id: policy},
            calendars=ledger.calendars,
            clock=clock,
        )
        recovered = _persistent_runtime(
            profile,
            reopened_ledger,
            PaperCoordinator(reopened_ledger, profile / "jobs.sqlite3", profile_lease=reopened_ledger.profile_lease),
            clock,
            lease,
            recover=True,
        )
        replay = recovered.expire_unfilled("runtime-expire", accepted["order_id"])
        assert replay["state"] == "EXPIRED_UNFILLED"
        assert recovered.status()["ledger"]["available_cash"] == "100000.00"


def test_expiry_replan_replays_exact_winning_receipt_and_rejects_changed_order(tmp_path):
    _policy, ledger, coordinator, clock = _make(tmp_path)
    accepted = _manual(coordinator)
    clock.set("2026-09-22T10:06:00+08:00")
    with pytest.raises(LedgerError, match="SIMULATION_SETTLE_WINDOW_OPEN"):
        coordinator.expire_unfilled("replanned-expiry", accepted["order_id"])

    # Advance through a legitimate ledger command after the base expiry plan
    # was saved, forcing the expiry to persist and execute a newer plan.
    ledger.control("pause-before-expiry", ledger.snapshot()["version"], "pause")
    clock.set("2026-09-22T10:07:00+08:00")
    expired = coordinator.expire_unfilled(
        "replanned-expiry", accepted["order_id"]
    )
    committed_version = ledger.snapshot()["version"]

    assert coordinator.expire_unfilled(
        "replanned-expiry", accepted["order_id"]
    ) == expired
    assert ledger.snapshot()["version"] == committed_version
    with pytest.raises(LedgerError, match="INTENT_IDEMPOTENCY_CONFLICT"):
        coordinator.expire_unfilled("replanned-expiry", "O-changed-order")


def test_expiry_replan_lost_handle_recovers_from_executed_lineage_version(tmp_path):
    profile = tmp_path / "replan-profile"
    profile.mkdir()
    policy, ledger, coordinator, clock = _make(profile)
    with _lease_support.at(profile) as lease:
        runtime = _persistent_runtime(profile, ledger, coordinator, clock, lease)
        accepted = runtime.submit_manual_order(
            command_key="replan-buy",
            instrument_id="CN.SH.600519",
            side="BUY",
            quantity=100,
            limit_price="10.00",
            policy_id=policy.policy_id,
            calendar_id="calendar@1",
        )
        clock.set("2026-09-22T10:06:00+08:00")
        with pytest.raises(LedgerError, match="SIMULATION_SETTLE_WINDOW_OPEN"):
            runtime.expire_unfilled("replan-expiry", accepted["order_id"])
        runtime.pause("anchored-pause-before-expiry")
        clock.set("2026-09-22T10:07:00+08:00")

        def lose_handle(**_kwargs):
            raise RuntimeError("CONTROLLED_REPLAN_HANDLE_LOSS")

        runtime._session_store.record_expiration = lose_handle
        with pytest.raises(ApplicationRuntimeError, match="EXPIRATION_RESULT_UNKNOWN"):
            runtime.expire_unfilled("replan-expiry", accepted["order_id"])

        reopened_ledger = PaperLedgerStore(
            ledger.path, profile_lease=_lease_support.for_path(ledger.path),
            policies={policy.policy_id: policy},
            calendars=ledger.calendars,
            clock=clock,
        )
        recovered = _persistent_runtime(
            profile,
            reopened_ledger,
            PaperCoordinator(reopened_ledger, profile / "jobs.sqlite3", profile_lease=reopened_ledger.profile_lease),
            clock,
            lease,
            recover=True,
        )
        assert recovered.status()["ledger"]["orders"][accepted["order_id"]][
            "state"
        ] == "EXPIRED_UNFILLED"
        assert recovered.expire_unfilled(
            "replan-expiry", accepted["order_id"]
        )["state"] == "EXPIRED_UNFILLED"


def test_expiry_recovery_rejects_tampered_jobs_lineage(tmp_path):
    _policy, _ledger, coordinator, clock = _make(tmp_path)
    accepted = _manual(coordinator)
    clock.set("2026-09-22T10:06:00+08:00")
    with pytest.raises(LedgerError, match="SIMULATION_SETTLE_WINDOW_OPEN"):
        coordinator.expire_unfilled("tamper-lineage", accepted["order_id"])

    with sqlite3.connect(coordinator.jobs_path) as db:
        db.execute(
            "UPDATE jobs SET plan=? WHERE key=?",
            ('{"version":999}', "expire:tamper-lineage"),
        )
    with pytest.raises(LedgerError, match="JOB_INTEGRITY_FAILURE"):
        coordinator.expiration_plans()


def test_unsubmitted_early_expiry_plan_reconciles_as_not_found(tmp_path):
    _policy, ledger, coordinator, clock = _make(tmp_path)
    accepted = _manual(coordinator)
    clock.set("2026-09-22T10:06:00+08:00")
    with pytest.raises(LedgerError, match="SIMULATION_SETTLE_WINDOW_OPEN"):
        coordinator.expire_unfilled("early-only", accepted["order_id"])
    ledger.control("anchored-pause", ledger.snapshot()["version"], "pause")
    before = ledger.snapshot()

    with pytest.raises(LedgerError, match="EXPIRATION_RECEIPT_NOT_FOUND"):
        coordinator.reconcile_expiration("early-only", accepted["order_id"])
    assert ledger.snapshot() == before


def test_expiry_reconciliation_keeps_changed_durable_command_as_hard_conflict(tmp_path):
    _policy, ledger, coordinator, clock = _make(tmp_path)
    accepted = _manual(coordinator)
    clock.set("2026-09-22T10:06:00+08:00")
    with pytest.raises(LedgerError, match="SIMULATION_SETTLE_WINDOW_OPEN"):
        coordinator.expire_unfilled("changed-command", accepted["order_id"])

    # Occupy the same durable ledger key with different canonical command
    # bytes.  Recovery must distinguish this from an absent expiry receipt.
    ledger.control("changed-command", ledger.snapshot()["version"], "pause")
    with pytest.raises(LedgerError, match="EXPIRATION_LINEAGE_UNRESOLVED"):
        coordinator.reconcile_expiration("changed-command", accepted["order_id"])


def test_expiry_recovery_rejects_unexplained_replan_predecessor(tmp_path):
    profile = tmp_path / "unexplained-profile"
    profile.mkdir()
    policy, ledger, coordinator, clock = _make(profile)
    with _lease_support.at(profile) as lease:
        runtime = _persistent_runtime(profile, ledger, coordinator, clock, lease)
        accepted = runtime.submit_manual_order(
            command_key="unexplained-buy",
            instrument_id="CN.SH.600519",
            side="BUY",
            quantity=100,
            limit_price="10.00",
            policy_id=policy.policy_id,
            calendar_id="calendar@1",
        )
        clock.set("2026-09-22T10:06:00+08:00")
        with pytest.raises(LedgerError, match="SIMULATION_SETTLE_WINDOW_OPEN"):
            coordinator.expire_unfilled("unexplained-expiry", accepted["order_id"])

        # This mutation is durable in the ledger but deliberately bypasses
        # runtime/session anchoring.  A matching expiry receipt must not make
        # that unexplained predecessor authoritative during recovery.
        ledger.control("unanchored-pause", ledger.snapshot()["version"], "pause")
        clock.set("2026-09-22T10:07:00+08:00")
        coordinator.expire_unfilled("unexplained-expiry", accepted["order_id"])
        reopened_ledger = PaperLedgerStore(
            ledger.path, profile_lease=_lease_support.for_path(ledger.path),
            policies={policy.policy_id: policy},
            calendars=ledger.calendars,
            clock=clock,
        )
        with pytest.raises(
            ApplicationRuntimeError, match="PAPER_SESSION_RECOVERY_FAILED"
        ):
            _persistent_runtime(
                profile,
                reopened_ledger,
                PaperCoordinator(reopened_ledger, profile / "jobs.sqlite3", profile_lease=reopened_ledger.profile_lease),
                clock,
                lease,
                recover=True,
            )


def test_application_worker_expires_without_resolver_or_fill_readiness(tmp_path):
    profile = tmp_path / "worker-profile"
    profile.mkdir()
    policy, ledger, coordinator, clock = _make(profile)
    with _lease_support.at(profile) as lease:
        runtime = _persistent_runtime(profile, ledger, coordinator, clock, lease)
        accepted = runtime.submit_manual_order(
            command_key="worker-buy",
            instrument_id="CN.SH.600519",
            side="BUY",
            quantity=100,
            limit_price="10.00",
            policy_id=policy.policy_id,
            calendar_id="calendar@1",
        )
        clock.set("2026-09-22T10:07:00+08:00")
        app = object.__new__(PaperApplication)
        # Bare __new__ fixture: it must still carry the exact issued Lease and
        # profile root of the Runtime's own Session, because write admission
        # resolves through session.operation_guard() and rejects any other pair.
        app._profile_dir = runtime._profile_dir
        app._profile_lease = runtime._session_store._profile_lease
        app._event_resolver = None
        app._spec = SimpleNamespace(paper_fill_ready=False)
        app._runtime = runtime
        app._activity = RuntimeActivity()
        app._lock = RLock()
        app._scheduler_error = None

        app._process_pending_fills()

        order = runtime.status()["ledger"]["orders"][accepted["order_id"]]
        assert order["state"] == "EXPIRED_UNFILLED"
