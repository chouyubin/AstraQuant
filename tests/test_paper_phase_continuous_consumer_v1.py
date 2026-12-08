"""Bounded SOURCE tests for the first typed /8 continuous Ledger consumer.

Positive event tests below replace exactly one authority boundary: the empty
production phase-source registry/revalidation.  The payload is still parsed by
the real phase producer and every order, fee, capacity and Ledger transition
uses the original Paper path.  These cases are CONTROLLED_ONLY, never source
qualification or Paper UAT.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta
import hashlib
from types import MappingProxyType

import pytest

import aq_next.data.paper_phase_evidence as phase
from aq_next.data.paper_market_data import (
    ObservedPaperMarketData,
    PhaseOrderResolution,
    PAPER_PHASE_ORDER_RESOLUTION_SCHEMA_ID,
)
from aq_next.data.paper_phase_evidence import (
    PhaseEvidenceProviderRegistry,
    PhaseEvidenceRequest,
    PhaseEvidenceResult,
    QualifiedPhaseEvidenceCapability,
    RegisteredPhaseSourceCapability,
    validate_phase_manifest_block,
)
from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT
from aq_next.execution.paper_default_policy import (
    paper_default_policy_from_config,
    paper_default_policy_with_phase_execution,
)
from aq_next.persistence.ledger import (
    ClockReading,
    DECLARED_CAPACITY_EVENT_ALLOCATION,
    INTRADAY_MARKET_EVENT_TIMING,
    LedgerError,
    ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    PAPER_MINUTE_PARTICIPATION,
    PAPER_PARTIAL_FILL,
    PAPER_PHASE_EVIDENCE_CONTRACT_ID,
    PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
    PAPER_SIMULATION_REFERENCE_SECONDS,
    PAPER_SIMULATION_SETTLE_SECONDS,
    OrderTerms,
    PaperLedgerStore,
    canonical,
)
from aq_next.data.snapshots import SnapshotStore
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.paper_session import PaperSessionStore
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.runtime import ApplicationRuntime, ApplicationRuntimeError
from test_paper_phase_evidence_v1 import (
    TARGET,
    _at,
    _receipt,
    make_evidence,
    make_manifest,
    validate,
)


class ControlledClock:
    def __init__(self, value: str, origin: str = "CONTROLLED_PAPER_DEFAULT_CLOCK"):
        self.value = value
        self.origin = origin
        self.calls = 0

    def __call__(self) -> ClockReading:
        self.calls += 1
        instant = datetime.fromisoformat(self.value)
        return ClockReading(instant, instant, self.origin)

    def set(self, hhmmss: str) -> None:
        self.value = f"{TARGET}T{hhmmss}+08:00"


def _policy_and_phase_block():
    policy7 = paper_default_policy_from_config(
        policy_id="phase-continuous-controlled@8",
        known_at=f"{TARGET}T00:00:00+08:00",
        instruments=("600000.SH",),
        lower="0.01",
        upper="100000.00",
        max_position_lots=8,
        max_cash_fraction="1.00",
        simulation_closeout_policy_id=PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
        max_order_quantity=1000,
        partial_fill_policy_id=PAPER_PARTIAL_FILL,
        capacity_policy_id=PAPER_MINUTE_PARTICIPATION,
        participation_rate="0.10",
        fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        minute_bar_source_provider_contract_ids=("minute.v7.contract",),
    )
    block = validate_phase_manifest_block(
        make_manifest(),
        expected_minute_source_ids=("minute.v7.contract",),
        expected_minute_participation_rate="0.10",
    )
    return paper_default_policy_with_phase_execution(policy7, block), block


def _store(tmp_path, *, profile_lease, clock=None):
    policy, block = _policy_and_phase_block()
    clock = clock or ControlledClock(f"{TARGET}T09:30:00+08:00")
    store = PaperLedgerStore(
        tmp_path / "phase-continuous.sqlite3",
        policies={policy.policy_id: policy},
        calendars={"calendar@1": (TARGET, "2026-09-15")},
        profile_lease=profile_lease,
        clock=clock,
    )
    # Exercise the supported original transition: initialized accounts start
    # disabled and resume creates v1 before the normal ACCEPT at expected v1.
    store.initialize("phase-controlled-account", "100000.00", origin="PAPER_DEFAULT")
    resumed = store.control("phase-resume", 0, "resume")
    assert resumed["version"] == 1
    return store, clock, policy, block


def _terms(policy, block, *, freeze="10:05:00"):
    freeze_at = datetime.fromisoformat(f"{TARGET}T{freeze}+08:00")
    settle_by = (freeze_at + timedelta(seconds=PAPER_SIMULATION_SETTLE_SECONDS)).isoformat()
    return OrderTerms(
        instrument_id="600000.SH",
        side="BUY",
        quantity=100,
        target_date=TARGET,
        decision_at=f"{TARGET}T09:29:00+08:00",
        knowledge_cutoff=f"{TARGET}T09:28:00+08:00",
        policy_id=policy.policy_id,
        calendar_id="calendar@1",
        strategy_id="phase-controlled@1",
        limit_price="10.00",
        expires_at=freeze_at.isoformat(),
        timing_policy_id=INTRADAY_MARKET_EVENT_TIMING,
        market_session_start=f"{TARGET}T09:30:00+08:00",
        market_session_end=f"{TARGET}T11:30:00+08:00",
        event_allocation_policy_id=DECLARED_CAPACITY_EVENT_ALLOCATION,
        simulation_closeout_policy_id=PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        reference_interval_seconds=PAPER_SIMULATION_REFERENCE_SECONDS,
        settle_by=settle_by,
        fill_policy_id=PAPER_PARTIAL_FILL,
        phase_evidence_contract_id=PAPER_PHASE_EVIDENCE_CONTRACT_ID,
        phase_manifest_digest=block.manifest_digest,
    )


def _accepted_order(tmp_path, *, profile_lease, clock=None, monkeypatch=None):
    if monkeypatch is not None:
        # The existing /7 provider registry is empty in this checkout too.
        # This controlled test-only substitution lets the original ACCEPT path
        # bind the frozen manifest; it does not issue phase-event authority.
        monkeypatch.setattr(
            "aq_next.persistence.ledger._current_minute_bar_provider_contract_ids",
            lambda: {"minute.v7.contract"},
        )
    store, clock, policy, block = _store(tmp_path, profile_lease=profile_lease, clock=clock)
    terms = _terms(policy, block)
    receipt = store.accept("phase-accept", 1, terms)
    assert receipt["state"] == "ACCEPTED"
    snapshot = store.snapshot()
    order_id = receipt["order_id"]
    assert snapshot["version"] == 2
    assert snapshot["orders"][order_id]["accepted_at"] == f"{TARGET}T09:30:00+08:00"
    return store, clock, policy, block, terms, order_id


def _runtime_with_session(profile, store, clock, *, profile_lease):
    # The lease for this root is already held by the caller/probe that built
    # the store; ProfileLease.acquire is not re-entrant for the same root and
    # PaperCoordinator demands the identical object the ledger holds.
    lease = profile_lease
    coordinator = PaperCoordinator(store, profile / "jobs.sqlite3", profile_lease=lease)
    # The original assembly/seam initializes the jobs schema at its explicit
    # owner mutation boundary before the Session appends its binding sentinel
    # (see paper_session.py open_paper_runtime, which calls this first).
    coordinator.initialize_storage()
    session = PaperSessionStore.create(
        profile,
        profile_lease=lease,
        ledger_state=store.snapshot(),
        strategy_version="phase-runtime@1",
        configuration_digest="c" * 64,
        jobs_path=coordinator.jobs_path,
    )
    runtime = ApplicationRuntime(
        profile_dir=profile,
        snapshot_store=SnapshotStore(profile / "imports", profile_lease=lease),
        # Confirm/replay does not issue a model request. This SOURCE test
        # isolates the real Ledger, Session, lease, and Runtime path.
        budget_client=object(),
        ledger=store,
        coordinator=coordinator,
        strategy_version="phase-runtime@1",
        research_clock=lambda: clock.value,
        session_store=session,
    )
    return runtime, session, lease


def _resolve_empty_registry(store, clock, order_id):
    source_clock_calls = []
    registry = PhaseEvidenceProviderRegistry()
    market = ObservedPaperMarketData(
        ("600000.SH",),
        clock,
        phase_evidence_registry=registry,
        phase_source_clock=lambda: source_clock_calls.append("read"),
    )
    resolved = market.resolve_phase_order(store.snapshot(), order_id)
    assert resolved.result.status == "NOT_READY"
    assert resolved.result.code == "PHASE_PROVIDER_NOT_READY"
    assert source_clock_calls == []
    return resolved


def _controlled_present(monkeypatch, resolved, *, quantity=500):
    """Replace only the empty registry authority boundary in this test."""
    registry = resolved.registry
    assert type(registry) is PhaseEvidenceProviderRegistry
    raw, request, provider, _pre, _post = make_evidence(
        resolved.request,
        provider_id="minute.v7",
        event_start=f"{TARGET}T09:31:00+08:00",
        event_end=f"{TARGET}T09:32:00+08:00",
        quantity=quantity,
    )
    # The controlled artifact is acquired after its historical publisher time;
    # only the pure parser is exercised here, not an actual source fetch.
    refs = raw["source_evidence_refs"]
    raw["acquired_at"] = f"{TARGET}T09:33:02+08:00"
    pre = _receipt(refs["acquisition_pre_ref"], request,
                   f"{TARGET}T09:32:58+08:00", f"{TARGET}T09:33:00+08:00",
                   provider.provider_contract_id)
    post = _receipt(refs["acquisition_post_ref"], request,
                    f"{TARGET}T09:33:01+08:00", f"{TARGET}T09:33:02+08:00",
                    provider.provider_contract_id)
    evidence = validate(raw, request, provider, pre, post)

    # Construct an exact in-process capability only for this controlled test.
    # Production registry identity/catalog issuance remains empty and is never
    # monkeypatched to accept this object.
    capability = object.__new__(QualifiedPhaseEvidenceCapability)
    object.__setattr__(capability, "provider_contract_id", provider.provider_contract_id)
    object.__setattr__(capability, "request_digest", request.request_digest)
    object.__setattr__(capability, "evidence_digest", evidence.evidence_digest)
    object.__setattr__(capability, "registry_identity", registry._identity)
    source_capability = object.__new__(RegisteredPhaseSourceCapability)
    object.__setattr__(source_capability, "provider_id", provider.provider_id)
    object.__setattr__(source_capability, "provider_contract_id", provider.provider_contract_id)
    object.__setattr__(source_capability, "registry_identity", registry._identity)
    object.__setattr__(source_capability, "_catalog_entry", object())
    object.__setattr__(capability, "_source_capability", source_capability)

    rights = {
        "active": True,
        "calls": 0,
        "evidence_digest": evidence.evidence_digest,
    }

    def controlled_revalidate(self, candidate, candidate_request):
        rights["calls"] += 1
        if (
            self is not registry or candidate is not capability
            or candidate_request.request_digest != request.request_digest
            or candidate.registry_identity is not registry._identity
            or not rights["active"]
            or candidate.evidence_digest != rights["evidence_digest"]
        ):
            raise phase.PhaseEvidenceError("PHASE_CAPABILITY_REVOKED", "controlled")
        return candidate

    monkeypatch.setattr(PhaseEvidenceProviderRegistry, "revalidate_capability", controlled_revalidate)
    result = PhaseEvidenceResult(
        "PRESENT", request.request_digest, evidence, None, capability,
        "CONTROLLED_ONLY_AUTHORITY",
    )
    present = PhaseOrderResolution(
        schema_id=PAPER_PHASE_ORDER_RESOLUTION_SCHEMA_ID,
        order_id=resolved.order_id,
        ledger_version=resolved.ledger_version,
        terms_digest=resolved.terms_digest,
        execution_policy_digest=resolved.execution_policy_digest,
        phase_manifest_digest=resolved.phase_manifest_digest,
        request=request,
        result=result,
        registry=registry,
    )
    return present, rights, raw


def test_empty_production_phase_registry_returns_not_ready_without_acquisition(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, clock, _policy, _block, _terms_value, order_id = _accepted_order(
        tmp_path, profile_lease=lease, monkeypatch=monkeypatch,
    )
    clock.set("09:34:00")
    resolved = _resolve_empty_registry(store, clock, order_id)
    assert resolved.diagnostic()["action"] == "NO_LEDGER_COMMAND"
    assert store.snapshot()["version"] == 2
    assert store.snapshot()["orders"][order_id]["state"] == "ACCEPTED"


def test_typed_confirm_uses_original_policy_capacity_and_exact_replay_after_rights_revoke(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, clock, _policy, _block, terms, order_id = _accepted_order(
        tmp_path, profile_lease=lease, monkeypatch=monkeypatch,
    )
    clock.set("09:34:00")
    resolved = _resolve_empty_registry(store, clock, order_id)
    resolution, rights, _raw = _controlled_present(monkeypatch, resolved, quantity=500)

    before = store.snapshot()
    receipt = store.confirm_phase("phase-confirm", before["version"], order_id, resolution)
    assert receipt["state"] == "PARTIALLY_FILLED"
    assert receipt["result"]["fill_quantity"] == 50  # source shares * frozen 0.10 policy rate
    assert receipt["result"]["evidence"]["participation_rate"] == "0.10"
    assert receipt["result"]["evidence"]["source_volume"] == 500
    after = store.snapshot()
    assert after["version"] == before["version"] + 1
    assert after["orders"][order_id]["fill_progress"]["filled_quantity"] == 50
    assert after["orders"][order_id]["fill_progress"]["remaining_quantity"] == terms.quantity - 50
    calls_at_commit = rights["calls"]

    # Replaying a committed command is receipt-only: source rights are no
    # longer available, and no fee/capacity/lot movement may happen again.
    rights["active"] = False
    replay = store.confirm_phase("phase-confirm", before["version"], order_id, resolution)
    assert replay == receipt
    assert rights["calls"] == calls_at_commit
    assert store.snapshot()["version"] == after["version"]
    assert store.snapshot()["orders"][order_id]["fill_progress"] == after["orders"][order_id]["fill_progress"]
    # Re-opening an already-leased path reuses that exact Lease object.
    reopened = PaperLedgerStore(
        store.path,
        policies={_policy.policy_id: _policy},
        calendars={"calendar@1": (TARGET, "2026-09-15")},
        profile_lease=store.profile_lease,
        clock=clock,
    )
    assert reopened.snapshot()["orders"][order_id]["fill_progress"] == after["orders"][order_id]["fill_progress"]


def test_runtime_session_confirms_and_replays_after_source_rights_and_clock_stop(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    profile = tmp_path / "runtime-profile"
    profile.mkdir()
    # One Lease owns this root: the ledger, coordinator, session and snapshot
    # store all receive this exact object (acquire is not re-entrant).
    lease = isolated_profile_lease_factory(profile)
    store, clock, _policy, _block, terms, order_id = _accepted_order(
        profile, profile_lease=lease, monkeypatch=monkeypatch,
    )
    clock.set("09:34:00")
    resolved = _resolve_empty_registry(store, clock, order_id)
    resolution, rights, _raw = _controlled_present(monkeypatch, resolved, quantity=500)
    runtime, session, lease = _runtime_with_session(
        profile, store, clock, profile_lease=lease,
    )
    try:
        receipt = runtime.confirm_phase(
            command_key="runtime-phase-confirm",
            order_id=order_id,
            resolution=resolution,
        )
        assert receipt["state"] == "PARTIALLY_FILLED"
        assert receipt["result"]["fill_quantity"] == 50
        assert store.snapshot()["orders"][order_id]["fill_progress"]["remaining_quantity"] == terms.quantity - 50
        meta, rows = session.load()
        confirmation = next(row for row in rows if row[0] == "confirmation:runtime-phase-confirm")
        assert confirmation[1] == "CONFIRMATION"
        assert confirmation[2]["receipt"] == receipt
        assert confirmation[2]["event_evidence"] == store.phase_expected_payload(
            order_id, resolution,
        )["evidence"]

        # A same-body committed replay verifies the original Session handle,
        # without reacquiring source authority or reading a new trusted clock.
        rights["active"] = False
        rights_calls = rights["calls"]
        clock_calls = clock.calls
        ledger_after = store.snapshot()
        replay = runtime.confirm_phase(
            command_key="runtime-phase-confirm",
            order_id=order_id,
            resolution=resolution,
        )
        assert replay == receipt
        assert rights["calls"] == rights_calls
        assert clock.calls == clock_calls
        assert store.snapshot() == ledger_after
        assert len(store.snapshot()["orders"][order_id]["fill_progress"]["fills"]) == 1
    finally:
        lease.close()


def test_runtime_repairs_missing_handle_only_at_provisional_committed_anchor(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    profile = tmp_path / "runtime-repair-profile"
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    store, clock, _policy, _block, _terms_value, order_id = _accepted_order(
        profile, profile_lease=lease, monkeypatch=monkeypatch,
    )
    clock.set("09:34:00")
    resolution, rights, _raw = _controlled_present(
        monkeypatch,
        _resolve_empty_registry(store, clock, order_id),
        quantity=500,
    )
    runtime, session, lease = _runtime_with_session(
        profile, store, clock, profile_lease=lease,
    )
    try:
        # Simulate the existing coordinator/Session boundary after the Ledger
        # commit but before its Session confirmation handle was appended.
        receipt = store.confirm_phase(
            "runtime-missing-handle", resolution.ledger_version, order_id, resolution,
        )
        committed = store.snapshot()
        session.note_provisional_ledger_state(committed)
        rights["active"] = False
        calls = rights["calls"]
        clock_calls = clock.calls
        repaired = runtime.confirm_phase(
            command_key="runtime-missing-handle",
            order_id=order_id,
            resolution=resolution,
        )
        assert repaired == receipt
        assert rights["calls"] == calls
        assert clock.calls == clock_calls
        meta, rows = session.load()
        assert any(row[0] == "confirmation:runtime-missing-handle" for row in rows)
    finally:
        lease.close()


def test_runtime_missing_handle_after_ledger_advance_is_unknown_not_replayed_as_new(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    profile = tmp_path / "runtime-unknown-handle-profile"
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    store, clock, _policy, _block, _terms_value, order_id = _accepted_order(
        profile, profile_lease=lease, monkeypatch=monkeypatch,
    )
    clock.set("09:34:00")
    resolution, rights, _raw = _controlled_present(
        monkeypatch,
        _resolve_empty_registry(store, clock, order_id),
        quantity=500,
    )
    runtime, _session, lease = _runtime_with_session(
        profile, store, clock, profile_lease=lease,
    )
    try:
        store.confirm_phase(
            "runtime-unanchored-confirm", resolution.ledger_version, order_id, resolution,
        )
        store.control("runtime-unrelated-advance", resolution.ledger_version + 1, "pause")
        rights["active"] = False
        rights_calls = rights["calls"]
        clock_calls = clock.calls
        with pytest.raises(ApplicationRuntimeError) as error:
            runtime.confirm_phase(
                command_key="runtime-unanchored-confirm",
                order_id=order_id,
                resolution=resolution,
            )
        assert error.value.code == "CONFIRM_RESULT_UNKNOWN"
        assert rights["calls"] == rights_calls
        assert clock.calls == clock_calls
        assert store.snapshot()["orders"][order_id]["fill_progress"]["filled_quantity"] == 50
    finally:
        lease.close()


def test_pending_receipt_is_unknown_but_known_binding_conflict_stays_conflict(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, _clock, _policy, _block, _terms_value, order_id = _accepted_order(
        tmp_path, profile_lease=lease, monkeypatch=monkeypatch,
    )
    _clock.set("09:34:00")
    resolution, _rights, _raw = _controlled_present(
        monkeypatch,
        _resolve_empty_registry(store, _clock, order_id),
        quantity=500,
    )
    original_fault = store.fault

    def leave_timing_pending(stage):
        if stage == "after_commit":
            raise RuntimeError("controlled durability observation interruption")
        original_fault(stage)

    store.fault = leave_timing_pending
    with pytest.raises(RuntimeError, match="controlled durability"):
        store.confirm_phase("phase-confirm-pending", 2, order_id, resolution)
    store.fault = original_fault
    pending = store.command_receipt("phase-confirm-pending")
    assert pending["status"] == "PENDING"
    with pytest.raises(LedgerError, match="CONFIRM_RESULT_UNKNOWN"):
        store.confirm_phase("phase-confirm-pending", 2, order_id, resolution)
    with pytest.raises(LedgerError, match="IDEMPOTENCY_CONFLICT"):
        store.confirm_phase(
            "phase-confirm-pending", 2, order_id,
            replace(resolution, terms_digest="f" * 64),
        )
    state = store.snapshot()
    assert state["version"] == 3
    assert state["timing_pending"] == ["phase-confirm-pending"]
    assert state["orders"][order_id]["recorded_state"] == "ACCEPTED"
    assert state["pending_changes"]["orders"][order_id]["state"] == "PARTIALLY_FILLED"


def test_capability_revocation_and_clock_rollback_at_before_commit_roll_back_fill(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, clock, _policy, _block, _terms_value, order_id = _accepted_order(
        tmp_path, profile_lease=lease, monkeypatch=monkeypatch,
    )
    clock.set("09:34:00")
    resolution, rights, _raw = _controlled_present(
        monkeypatch,
        _resolve_empty_registry(store, clock, order_id),
        quantity=500,
    )
    original_fault = store.fault

    def revoke_at_commit(stage):
        if stage == "before_commit":
            rights["active"] = False
        original_fault(stage)

    store.fault = revoke_at_commit
    with pytest.raises(LedgerError, match="PHASE_CAPABILITY_REVOKED"):
        store.confirm_phase("phase-confirm-revoke", 2, order_id, resolution)
    store.fault = original_fault
    after_revoke = store.snapshot()
    assert after_revoke["version"] == 2
    assert after_revoke["orders"][order_id]["fill_progress"]["filled_quantity"] == 0
    assert store.command_receipt("phase-confirm-revoke")["status"] == "ABSENT"

    # A distinct original order lets the second final-guard case prove that a
    # trusted-clock rollback after projection but before commit cannot publish
    # the candidate fill either.
    clock_profile = tmp_path / "clock-rollback"
    clock_profile.mkdir()
    # The second order lives under a distinct (nested) root, so it carries
    # its own Lease object for that root.
    store2, clock2, _policy2, _block2, _terms2, order_id2 = _accepted_order(
        clock_profile, profile_lease=isolated_profile_lease_factory(clock_profile), monkeypatch=monkeypatch,
    )
    clock2.set("09:34:00")
    resolution2, _rights2, _raw2 = _controlled_present(
        monkeypatch,
        _resolve_empty_registry(store2, clock2, order_id2),
        quantity=500,
    )
    original_fault2 = store2.fault

    def rollback_clock_at_commit(stage):
        if stage == "before_commit":
            clock2.set("09:33:59")
        original_fault2(stage)

    store2.fault = rollback_clock_at_commit
    with pytest.raises(LedgerError, match="CLOCK_REGRESSION"):
        store2.confirm_phase("phase-confirm-clock-rollback", 2, order_id2, resolution2)
    store2.fault = original_fault2
    after_clock = store2.snapshot()
    assert after_clock["version"] == 2
    assert after_clock["orders"][order_id2]["fill_progress"]["filled_quantity"] == 0
    assert store2.command_receipt("phase-confirm-clock-rollback")["status"] == "ABSENT"


def test_source_revision_change_at_before_commit_rolls_back_candidate(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, clock, _policy, _block, _terms_value, order_id = _accepted_order(
        tmp_path, profile_lease=lease, monkeypatch=monkeypatch,
    )
    clock.set("09:34:00")
    resolution, rights, _raw = _controlled_present(
        monkeypatch,
        _resolve_empty_registry(store, clock, order_id),
        quantity=500,
    )
    original_fault = store.fault

    def revise_before_commit(stage):
        if stage == "before_commit":
            rights["evidence_digest"] = "e" * 64
        original_fault(stage)

    store.fault = revise_before_commit
    with pytest.raises(LedgerError, match="PHASE_CAPABILITY_REVOKED"):
        store.confirm_phase("phase-confirm-revision-change", 2, order_id, resolution)
    store.fault = original_fault
    state = store.snapshot()
    assert state["version"] == 2
    assert state["orders"][order_id]["fill_progress"]["filled_quantity"] == 0
    assert store.command_receipt("phase-confirm-revision-change")["status"] == "ABSENT"


def test_confirm_expected_version_vN_comes_from_its_command_and_replays_after_advance(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, clock, policy, _block, terms, order_id = _accepted_order(
        tmp_path, profile_lease=lease, monkeypatch=monkeypatch,
    )
    accepted = store.command_receipt("phase-accept")
    assert accepted["request"]["expected_version"] == 1
    assert accepted["result"]["version"] == 2

    # An unrelated control command advances the same real Ledger to v3. The
    # later CONFIRM must bind its own expected v3, not ACCEPT's expected v1.
    paused = store.control("phase-unrelated-pause", 2, "pause")
    assert paused["version"] == 3
    clock.set("09:34:00")
    resolved = _resolve_empty_registry(store, clock, order_id)
    assert resolved.ledger_version == 3
    resolution, rights, _raw = _controlled_present(monkeypatch, resolved, quantity=500)
    receipt = store.confirm_phase("phase-confirm-vN", 3, order_id, resolution)
    assert receipt["version"] == 4
    command = store.command_receipt("phase-confirm-vN")
    assert command["request"]["expected_version"] == 3
    assert command["result"]["version"] == 4

    resumed = store.control("phase-unrelated-resume", 4, "resume")
    assert resumed["version"] == 5
    rights["active"] = False
    replay = store.confirm_phase("phase-confirm-vN", 3, order_id, resolution)
    assert replay == receipt
    final = store.snapshot()
    assert final["version"] == 5
    assert final["orders"][order_id]["fill_progress"]["filled_quantity"] == 50
    assert final["orders"][order_id]["fill_progress"]["remaining_quantity"] == terms.quantity - 50
    reopened = PaperLedgerStore(
        store.path,
        policies={policy.policy_id: policy},
        calendars={"calendar@1": (TARGET, "2026-09-15")},
        profile_lease=store.profile_lease,
        clock=clock,
    )
    assert reopened.snapshot()["version"] == 5
    assert reopened.snapshot()["orders"][order_id]["fill_progress"]["filled_quantity"] == 50


def test_same_key_changed_original_terms_binding_conflicts_without_rights_read(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, clock, _policy, _block, _terms_value, order_id = _accepted_order(
        tmp_path, profile_lease=lease, monkeypatch=monkeypatch,
    )
    clock.set("09:34:00")
    resolved = _resolve_empty_registry(store, clock, order_id)
    resolution, rights, _raw = _controlled_present(monkeypatch, resolved, quantity=500)
    receipt = store.confirm_phase("phase-confirm-conflict", 2, order_id, resolution)
    calls = rights["calls"]

    changed = replace(resolution, terms_digest="a" * 64)
    with pytest.raises(LedgerError, match="IDEMPOTENCY_CONFLICT"):
        store.confirm_phase("phase-confirm-conflict", 2, order_id, changed)
    assert rights["calls"] == calls
    assert store.snapshot()["orders"][order_id]["fill_progress"]["filled_quantity"] == 50
    assert store.command_receipt("phase-confirm-conflict")["result"] == receipt


def test_command_appearing_between_receipt_reads_is_reconciled_without_second_fill(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, clock, _policy, _block, terms, order_id = _accepted_order(
        tmp_path, profile_lease=lease, monkeypatch=monkeypatch,
    )
    clock.set("09:34:00")
    resolved = _resolve_empty_registry(store, clock, order_id)
    resolution, rights, _raw = _controlled_present(monkeypatch, resolved, quantity=500)
    actual_receipt_lookup = store.command_receipt
    lookups = {"key_only_or_payload": 0, "winner": None}
    command_key = "phase-confirm-race"

    def inject_competing_commit(key, **kwargs):
        if key == command_key:
            lookups["key_only_or_payload"] += 1
            if lookups["key_only_or_payload"] == 2:
                # Another original caller commits after the outer key-only
                # ABSENT read but before its exact full-body receipt lookup.
                monkeypatch.setattr(store, "command_receipt", actual_receipt_lookup)
                lookups["winner"] = store.confirm_phase(
                    command_key, resolution.ledger_version, order_id, resolution,
                )
                monkeypatch.setattr(store, "command_receipt", inject_competing_commit)
        return actual_receipt_lookup(key, **kwargs)

    monkeypatch.setattr(store, "command_receipt", inject_competing_commit)
    result = store.confirm_phase(command_key, 2, order_id, resolution)
    assert lookups["winner"] == result
    assert result["result"]["fill_quantity"] == 50
    assert rights["calls"] == 2  # only the committing request; replay is receipt-only
    final = store.snapshot()
    assert final["orders"][order_id]["fill_progress"]["filled_quantity"] == 50
    assert final["orders"][order_id]["fill_progress"]["remaining_quantity"] == terms.quantity - 50
    assert len(final["orders"][order_id]["fill_progress"]["fills"]) == 1


def test_raw_generic_confirm_cannot_bypass_phase_resolution(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, _clock, _policy, _block, _terms_value, order_id = _accepted_order(
        tmp_path, profile_lease=lease, monkeypatch=monkeypatch,
    )
    before = store.snapshot()
    with pytest.raises(LedgerError, match="PHASE_RESOLUTION_REQUIRED"):
        store.confirm("raw-phase-confirm", before["version"], order_id, {"kind": "EVENT"})
    assert store.snapshot()["version"] == before["version"]
    assert store.command_receipt("raw-phase-confirm")["status"] == "ABSENT"
