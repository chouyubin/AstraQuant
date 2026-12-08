"""Controlled Ledger regressions for the opt-in /6 partial-fill contract."""

from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_CEILING
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import sqlite3
from threading import Barrier
from types import SimpleNamespace

import pytest

from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.execution.round_quota_ledger import RoundQuotaAdmission
from aq_next.persistence.ledger import (
    ClockReading,
    DECLARED_CAPACITY_EVENT_ALLOCATION,
    INTRADAY_MARKET_EVENT_TIMING,
    LedgerError,
    ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    PAPER_MINUTE_PARTICIPATION,
    PAPER_PARTIAL_FILL,
    PAPER_SIMULATED_BAR_VOLUME_BUDGET,
    PAPER_SIMULATED_COMMIT_DEADLINE,
    PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
    PAPER_SIMULATION_REFERENCE_SECONDS,
    PAPER_SIMULATION_SETTLE_SECONDS,
    OrderTerms,
    PaperLedgerStore,
    Resources,
    canonical,
    canonical_instrument_identity,
)
from aq_next.persistence.profile_lease import ProfileLease


DAY_1 = "2026-10-05"
DAY_2 = "2026-10-06"
DAY_3 = "2026-10-07"
CALENDAR = (DAY_1, DAY_2, DAY_3)


class ControlledClock:
    def __init__(self, value, *, origin="SYNTHETIC"):
        self.value = value
        self.origin = origin

    def set(self, day, clock):
        self.value = f"{day}T{clock}+08:00"

    def __call__(self):
        now = datetime.fromisoformat(self.value)
        return ClockReading(now, now, self.origin)


class ControlledPolicy:
    """Bounded synthetic policy; it does not model exchange or production fees."""

    def __init__(self, policy_id="partial-10@1", *, rate="0.10", partial=True):
        self.policy_id = policy_id
        self.rate = rate
        self.partial = partial

    def manifest(self):
        closeout = {
            "policy_id": (
                PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
                if self.partial else PAPER_SIMULATED_COMMIT_DEADLINE
            ),
            "execution_mode": "PAPER_SIMULATION",
            "reference_interval_seconds": PAPER_SIMULATION_REFERENCE_SECONDS,
            "timestamp_alignment": "MINUTE",
            "settle_after_seconds": PAPER_SIMULATION_SETTLE_SECONDS,
            "capacity_policy_id": (
                PAPER_MINUTE_PARTICIPATION
                if self.partial else PAPER_SIMULATED_BAR_VOLUME_BUDGET
            ),
        }
        manifest = {
            "policy_id": self.policy_id,
            "execution_timing": {
                "policy_id": INTRADAY_MARKET_EVENT_TIMING,
                "timezone": "Asia/Shanghai",
                "sessions": [{"start": "09:30", "end": "15:00"}],
            },
            "event_allocation": {"policy_id": DECLARED_CAPACITY_EVENT_ALLOCATION},
            "simulation_closeout": closeout,
        }
        if self.partial:
            manifest["partial_fill"] = {
                "policy_id": PAPER_PARTIAL_FILL,
                "capacity_policy_id": PAPER_MINUTE_PARTICIPATION,
                "participation_rate": self.rate,
                "fee_policy_id": ORDER_CUMULATIVE_GROSS_FEE_DELTA,
            }
        return manifest

    def resources(self, terms, account):
        if terms.side == "SELL":
            return Resources(Decimal("5.02"), terms.quantity, "CONTROLLED_PREFIX_BOUND")
        cash = Decimal(terms.limit_price) * terms.quantity + Decimal("10.00")
        return Resources(cash, 0, "CONTROLLED_LIMIT_BOUND")

    def fee(self, terms, price, evidence):
        return Decimal("1.00")

    def fee_breakdown(self, terms, price, evidence):
        return Decimal("1.00"), (("commission", "1.00"),)

    def fee_breakdown_for_gross(self, terms, cumulative_gross, cumulative_quantity, evidence):
        # Include a small upward fee step after profitable prefixes so the
        # reserve equation exercises signed (including negative) cash deltas.
        tier = (cumulative_gross / Decimal("1000")).to_integral_value(rounding=ROUND_CEILING)
        total = Decimal("5.00") + Decimal("0.02") * tier
        total = total.quantize(Decimal("0.01"))
        return total, (("commission", format(total, ".2f")),)

    def validate_event(self, terms, evidence):
        if (
            evidence.get("instrument_id") is None
            or canonical_instrument_identity(evidence.get("instrument_id"))
            != canonical_instrument_identity(terms.instrument_id)
            or evidence.get("target_date") != terms.target_date
            or evidence.get("origin") != "OBSERVED_FREE"
            or evidence.get("price_basis") != "RAW"
            or evidence.get("policy_id") != self.policy_id
            or evidence.get("fee_resolution") != "DETERMINED"
            or evidence.get("timing_policy_id") != INTRADAY_MARKET_EVENT_TIMING
        ):
            raise LedgerError("EVENT_BINDING_INVALID")
        if evidence.get("kind") not in {"EVENT", "NO_EVENT", "MISSING", "CONFLICT"}:
            raise LedgerError("EVENT_KIND_INVALID")


@pytest.fixture
def profile_lease(tmp_path):
    lease = ProfileLease.acquire(tmp_path)
    try:
        yield lease
    finally:
        lease.close()


def make_store(tmp_path, *, profile_lease: ProfileLease, policies=None, at=f"{DAY_1}T09:30:00+08:00"):
    policies = policies or {"partial-10@1": ControlledPolicy()}
    clock = ControlledClock(at)
    store = PaperLedgerStore(
        tmp_path / "partial-ledger.sqlite",
        policies=policies,
        calendars={"calendar@1": CALENDAR},
        clock=clock,
    profile_lease=profile_lease,
    )
    store.initialize("controlled-partial", "100000.00", origin="SYNTHETIC")
    store.control("start", 0, "resume")
    return store, clock


def terms(
    *, policy_id="partial-10@1", instrument_id="600000.SH", side="BUY",
    quantity=100, target_date=DAY_1, limit_price="10.00", freeze="10:05:00",
    partial=True,
):
    expires_at = f"{target_date}T{freeze}+08:00"
    settle_by = (
        datetime.fromisoformat(expires_at) + timedelta(seconds=PAPER_SIMULATION_SETTLE_SECONDS)
    ).isoformat()
    return OrderTerms(
        instrument_id=instrument_id,
        side=side,
        quantity=quantity,
        target_date=target_date,
        decision_at=f"{target_date}T09:29:00+08:00",
        knowledge_cutoff=f"{target_date}T09:28:00+08:00",
        policy_id=policy_id,
        calendar_id="calendar@1",
        strategy_id="controlled@1",
        limit_price=limit_price,
        expires_at=expires_at,
        timing_policy_id=INTRADAY_MARKET_EVENT_TIMING,
        market_session_start=f"{target_date}T09:30:00+08:00",
        market_session_end=f"{target_date}T15:00:00+08:00",
        event_allocation_policy_id=DECLARED_CAPACITY_EVENT_ALLOCATION,
        simulation_closeout_policy_id=(
            PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
            if partial else PAPER_SIMULATED_COMMIT_DEADLINE
        ),
        reference_interval_seconds=PAPER_SIMULATION_REFERENCE_SECONDS,
        settle_by=settle_by,
        fill_policy_id=PAPER_PARTIAL_FILL if partial else None,
    )


def event_for(
    t, policy, *, end="09:32:00", price="10.00", volume=1000,
    hash_token="bar-1", available_at=None, kind="EVENT", **extra,
):
    end_dt = datetime.fromisoformat(f"{t.target_date}T{end}+08:00")
    start_dt = end_dt - timedelta(seconds=PAPER_SIMULATION_REFERENCE_SECONDS)
    rate = Decimal(policy.rate) if policy.partial else Decimal("1")
    capacity = int(Decimal(volume) * rate) if policy.partial else volume
    digest = hashlib.sha256(f"{hash_token}:{end_dt.isoformat()}".encode()).hexdigest()
    evidence = {
        "kind": kind,
        "definition": "PAPER_SIMULATED_INTRADAY_QUOTE",
        "origin": "OBSERVED_FREE",
        "instrument_id": t.instrument_id,
        "target_date": t.target_date,
        "price_basis": "RAW",
        "policy_id": policy.policy_id,
        "fee_resolution": "DETERMINED",
        "timing_policy_id": INTRADAY_MARKET_EVENT_TIMING,
        "execution_policy_digest": hashlib.sha256(
            canonical(policy.manifest()).encode()
        ).hexdigest(),
        "execution_mode": "PAPER_SIMULATION",
        "liquidity_basis": "PAPER_SIMULATED_QUOTE",
        "event_reference": f"{t.instrument_id}:{end_dt.isoformat()}",
        "occurred_at": end_dt.isoformat(),
        "available_at": available_at or (end_dt + timedelta(seconds=1)).isoformat(),
        "source_provider": "controlled-source@1",
        "source_quote_hash": digest,
        "source_quote_time": end_dt.isoformat(),
        "reference_interval_seconds": PAPER_SIMULATION_REFERENCE_SECONDS,
        "timestamp_alignment": "MINUTE",
        "simulation_closeout_policy_id": t.simulation_closeout_policy_id,
        "simulation_capacity_policy_id": (
            PAPER_MINUTE_PARTICIPATION
            if policy.partial else PAPER_SIMULATED_BAR_VOLUME_BUDGET
        ),
        "source_volume": volume,
        "source_volume_unit": "SHARE",
        "simulation_quantity": capacity,
        "participation_rate": policy.rate if policy.partial else "1",
        "bar_start": start_dt.isoformat(),
        "bar_end": end_dt.isoformat(),
        "bar_timestamp_basis": "END",
        "price": price,
    }
    evidence.update(extra)
    return evidence


def accept(store, key, t):
    return store.accept(key, store.snapshot()["version"], t)


def confirm(store, key, order_id, evidence):
    return store.confirm(key, store.snapshot()["version"], order_id, evidence)


def _rechain_tampered_state(store, state):
    state_body = canonical(state)
    with sqlite3.connect(store.path) as db:
        db.execute("UPDATE state SET body=? WHERE id=1", (state_body,))
        seq, body, previous, _digest = db.execute(
            "SELECT seq,body,previous,digest FROM audit ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        event = json.loads(body)
        event["state_hash"] = hashlib.sha256(state_body.encode()).hexdigest()
        new_body = canonical(event)
        new_digest = hashlib.sha256((previous + new_body).encode()).hexdigest()
        db.execute("UPDATE audit SET body=?,digest=? WHERE seq=?", (new_body, new_digest, seq))
        db.commit()


def test_partial_bars_share_capacity_across_rate_and_symbol_alias(tmp_path, profile_lease):
    policy10 = ControlledPolicy("partial-10@1", rate="0.10")
    policy20 = ControlledPolicy("partial-20@1", rate="0.20")
    store, clock = make_store(tmp_path, profile_lease=profile_lease, policies={
        policy10.policy_id: policy10,
        policy20.policy_id: policy20,
    })
    first_terms = terms(policy_id=policy10.policy_id, quantity=60)
    second_terms = terms(
        policy_id=policy20.policy_id,
        instrument_id="CN.SH.600000",
        quantity=60,
    )
    first = accept(store, "first", first_terms)
    second = accept(store, "second", second_terms)
    clock.set(DAY_1, "09:32:30")
    first_result = confirm(
        store, "first-fill", first["order_id"], event_for(first_terms, policy10)
    )
    second_result = confirm(
        store, "second-fill", second["order_id"], event_for(second_terms, policy20)
    )

    assert first_result["result"]["fill_quantity"] == 60
    assert second_result["result"]["fill_quantity"] == 40
    assert second_result["fill_progress"]["filled_quantity"] == 40
    assert second_result["fill_progress"]["remaining_quantity"] == 20
    assert store.snapshot()["orders"][first["order_id"]]["terms"]["instrument_id"] == "600000.SH"
    reopened = PaperLedgerStore(
        store.path, policies=store.policies, calendars=store.calendars, clock=clock,
    profile_lease=profile_lease,
    )
    assert reopened.snapshot()["orders"][second["order_id"]]["fill_progress"] == second_result["fill_progress"]


def test_physical_bar_capacity_is_shared_across_providers_with_different_hashes(tmp_path, profile_lease):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease)
    first_terms = terms(quantity=60)
    second_terms = terms(quantity=60, instrument_id="CN.SH.600000")
    first_order = accept(store, "provider-a-order", first_terms)
    second_order = accept(store, "provider-b-order", second_terms)
    clock.set(DAY_1, "09:32:30")

    provider_a = event_for(
        first_terms, policy, volume=1000, hash_token="provider-a-raw"
    )
    first = confirm(store, "provider-a-fill", first_order["order_id"], provider_a)
    provider_b = event_for(
        second_terms, policy, volume=1000, hash_token="provider-b-raw",
        source_provider="other-adapter@1",
    )
    second = confirm(store, "provider-b-fill", second_order["order_id"], provider_b)

    assert provider_a["source_quote_hash"] != provider_b["source_quote_hash"]
    assert len(provider_a["source_quote_hash"]) == len(provider_b["source_quote_hash"]) == 64
    assert first["result"]["fill_quantity"] == 60
    assert second["result"]["fill_quantity"] == 40
    first_observation = first["fill_progress"]["event_observations"][0]
    second_observation = second["fill_progress"]["event_observations"][0]
    assert first_observation["event_identity"] == second_observation["event_identity"]
    assert first_observation["raw_facts_digest"] == second_observation["raw_facts_digest"]
    assert first_observation["source_observations"][0]["source_provider"] == "controlled-source@1"
    assert second_observation["source_observations"][0]["source_provider"] == "other-adapter@1"
    assert first_observation["source_observations"][0]["source_quote_hash"] == provider_a["source_quote_hash"]
    assert second_observation["source_observations"][0]["source_quote_hash"] == provider_b["source_quote_hash"]

    reopened = PaperLedgerStore(
        store.path, policies=store.policies, calendars=store.calendars, clock=clock,
    profile_lease=profile_lease,
    )
    assert reopened.snapshot()["orders"][second_order["order_id"]]["fill_progress"] == second["fill_progress"]


def test_same_provider_refetch_with_new_hash_uses_only_residual_bar_capacity(tmp_path, profile_lease):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease)
    t = terms(quantity=200)
    accepted = accept(store, "same-provider-order", t)
    clock.set(DAY_1, "09:32:30")
    first_evidence = event_for(t, policy, volume=1000, hash_token="provider-refetch-a")
    first = confirm(store, "same-provider-first", accepted["order_id"], first_evidence)
    refetched = event_for(t, policy, volume=1000, hash_token="provider-refetch-b")
    second = confirm(store, "same-provider-second", accepted["order_id"], refetched)

    assert first["result"]["fill_quantity"] == 100
    assert second["result"]["fill_quantity"] == 0
    observation = second["fill_progress"]["event_observations"][0]
    assert observation["event_identity"] == first["fill_progress"]["event_observations"][0]["event_identity"]
    assert len(observation["source_observations"]) == 2
    assert len({item["source_quote_hash"] for item in observation["source_observations"]}) == 2
    assert len(second["fill_progress"]["fills"]) == 1
    assert second["fill_progress"]["remaining_quantity"] == 100
    reopened = PaperLedgerStore(
        store.path, policies=store.policies, calendars=store.calendars, clock=clock,
    profile_lease=profile_lease,
    )
    assert reopened.snapshot()["orders"][accepted["order_id"]]["fill_progress"] == second["fill_progress"]


@pytest.mark.parametrize("changed", [
    {"price": "10.01"},
    {"volume": 1001},
])
def test_same_physical_slot_rejects_changed_price_or_volume_across_providers(tmp_path, profile_lease, changed):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease)
    first_terms = terms(quantity=100)
    second_terms = terms(quantity=100, instrument_id="CN.SH.600000")
    first_order = accept(store, "conflict-provider-a-order", first_terms)
    second_order = accept(store, "conflict-provider-b-order", second_terms)
    clock.set(DAY_1, "09:32:30")
    first = event_for(first_terms, policy, volume=1000, hash_token="same-slot-source-a")
    confirm(store, "conflict-provider-a-fill", first_order["order_id"], first)

    changed_evidence = {"volume": 1000, **changed}
    second = event_for(
        second_terms, policy, hash_token="same-slot-source-b",
        source_provider="other-adapter@1", **changed_evidence,
    )
    before = store.snapshot()
    with pytest.raises(LedgerError, match="EVENT_REFERENCE_EVIDENCE_CONFLICT"):
        confirm(store, "conflict-provider-b-fill", second_order["order_id"], second)
    assert store.snapshot() == before


def test_zero_fill_observation_is_durable_and_changed_raw_facts_roll_back(tmp_path, profile_lease):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease)
    t = terms(quantity=50, limit_price="9.00")
    accepted = accept(store, "accept", t)
    clock.set(DAY_1, "09:32:30")
    first_event = event_for(t, policy, price="10.00")
    result = confirm(store, "observe", accepted["order_id"], first_event)
    progress = result["fill_progress"]
    assert result["state"] == "ACCEPTED"
    assert progress["filled_quantity"] == 0
    assert len(progress["event_observations"]) == 1

    refetched = event_for(
        t, policy, price="10.00", available_at=f"{DAY_1}T09:32:05+08:00"
    )
    refetch_result = confirm(store, "refetch", accepted["order_id"], refetched)
    assert len(refetch_result["fill_progress"]["event_observations"]) == 1
    assert len(refetch_result["fill_progress"]["event_observations"][0]["bindings"]) == 2

    missing = dict(first_event, kind="MISSING")
    missing_result = confirm(store, "missing-after-observation", accepted["order_id"], missing)
    assert missing_result["state"] == "AWAITING_EVIDENCE"
    assert missing_result["fill_progress"]["event_observations"]

    same_bar_new_hash = event_for(
        t, policy, price="10.00", hash_token="same-provider-refetch"
    )
    new_hash_result = confirm(
        store, "same-bar-new-hash", accepted["order_id"], same_bar_new_hash
    )
    observation = new_hash_result["fill_progress"]["event_observations"][0]
    assert len(observation["source_observations"]) == 3
    assert {
        item["source_quote_hash"] for item in observation["source_observations"]
    } == {first_event["source_quote_hash"], same_bar_new_hash["source_quote_hash"]}

    before = store.snapshot()
    changed = event_for(t, policy, price="10.00", volume=1001, hash_token="changed-raw-bar")
    with pytest.raises(LedgerError, match="EVENT_REFERENCE_EVIDENCE_CONFLICT"):
        confirm(store, "changed", accepted["order_id"], changed)
    assert store.snapshot() == before

    no_event = dict(first_event)
    no_event.update(
        kind="NO_EVENT",
        order_id=accepted["order_id"],
        coverage_start=f"{DAY_1}T09:30:00+08:00",
        coverage_end=t.expires_at,
        available_at=f"{DAY_1}T10:05:01+08:00",
    )
    clock.set(DAY_1, "10:05:02")
    with pytest.raises(LedgerError, match="NO_EVENT_COVERAGE_CONFLICT"):
        confirm(store, "fake-no-event", accepted["order_id"], no_event)
    assert store.snapshot()["orders"][accepted["order_id"]]["fill_progress"]["filled_quantity"] == 0


def test_bar_start_must_be_strictly_after_durable_acceptance(tmp_path, profile_lease):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease)
    t = terms(quantity=10)
    accepted = accept(store, "accept", t)
    clock.set(DAY_1, "09:32:30")
    invalid = event_for(t, policy, end="09:31:00", volume=100)
    with pytest.raises(LedgerError, match="PARTIAL_BAR_EVENT_QUALIFICATION_INVALID"):
        confirm(store, "pre-accept-minute", accepted["order_id"], invalid)
    assert store.snapshot()["orders"][accepted["order_id"]]["fill_progress"]["event_observations"] == []


def test_partial_acceptance_requires_time_for_a_complete_future_bar(tmp_path, profile_lease):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease, at=f"{DAY_1}T10:00:01+08:00")
    t = terms(quantity=10, freeze="10:01:50")
    with pytest.raises(LedgerError, match="NO_REFERENCE_OPPORTUNITY"):
        accept(store, "no-complete-bar", t)
    assert store.snapshot()["orders"] == {}


def test_lost_accept_receipt_cannot_cross_the_last_legal_bar_start(tmp_path, profile_lease):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease, at=f"{DAY_1}T09:59:59+08:00")
    t = terms(quantity=10, freeze="10:01:50")

    def lose_after_commit(stage):
        if stage == "after_commit":
            raise RuntimeError("LOST_ACCEPT_RESPONSE")

    store.fault = lose_after_commit
    with pytest.raises(RuntimeError, match="LOST_ACCEPT_RESPONSE"):
        store.accept("lost", store.snapshot()["version"], t)
    order_id = "O-" + hashlib.sha256(b"lost").hexdigest()[:24]
    store.fault = lambda _stage: None
    clock.set(DAY_1, "10:00:00")
    reopened = PaperLedgerStore(
        store.path, policies=store.policies, calendars=store.calendars, clock=clock,
    profile_lease=profile_lease,
    )
    with pytest.raises(LedgerError, match="COMMIT_TIME_UNCERTAIN"):
        reopened.recover_pending_durability()
    pending_view = reopened.snapshot()
    order = pending_view["pending_changes"]["orders"][order_id]
    assert order["accepted_at"] is None
    assert pending_view["hard_lock"] is True


def test_old_full_fill_and_partial_fill_share_one_verified_bar(tmp_path, profile_lease):
    full = ControlledPolicy("full@2", partial=False)
    partial = ControlledPolicy("partial@6", rate="0.10")
    store, clock = make_store(tmp_path, profile_lease=profile_lease, policies={full.policy_id: full, partial.policy_id: partial})
    full_terms = terms(policy_id=full.policy_id, quantity=60, partial=False)
    partial_terms = terms(policy_id=partial.policy_id, quantity=60)
    old_order = accept(store, "old-full", full_terms)
    partial_order = accept(store, "new-partial", partial_terms)
    clock.set(DAY_1, "09:32:30")
    old_evidence = event_for(
        full_terms, full, volume=1000, hash_token="legacy-provider-a"
    )
    old_evidence["source_provider"] = "legacy-provider@1"
    old_result = confirm(store, "old-fill", old_order["order_id"], old_evidence)
    assert old_result["state"] == "FILLED"

    new_evidence = event_for(
        partial_terms, partial, volume=1000, hash_token="partial-provider-b",
        source_provider="partial-provider@1",
    )
    new_result = confirm(store, "new-fill", partial_order["order_id"], new_evidence)
    assert old_evidence["source_quote_hash"] != new_evidence["source_quote_hash"]
    assert new_result["result"]["fill_quantity"] == 40
    assert new_result["fill_progress"]["remaining_quantity"] == 20
    assert old_result["result"]["gross"] == "600.00"


def test_partial_bar_refuses_possible_legacy_fill_without_share_qualification(tmp_path, profile_lease):
    full = ControlledPolicy("full@2", partial=False)
    partial = ControlledPolicy("partial@6", rate="0.10")
    store, clock = make_store(tmp_path, profile_lease=profile_lease, policies={full.policy_id: full, partial.policy_id: partial})
    full_terms = terms(policy_id=full.policy_id, quantity=60, partial=False)
    partial_terms = terms(policy_id=partial.policy_id, quantity=60)
    old_order = accept(store, "old-unqualified-full", full_terms)
    new_order = accept(store, "new-partial-after-unqualified-full", partial_terms)
    clock.set(DAY_1, "09:32:30")

    legacy_evidence = event_for(full_terms, full, volume=1000)
    legacy_evidence.pop("source_volume_unit")
    old_receipt = confirm(store, "old-unqualified-fill", old_order["order_id"], legacy_evidence)
    assert old_receipt["state"] == "FILLED"

    new_evidence = event_for(partial_terms, partial, volume=1000)
    before = store.snapshot()
    with pytest.raises(LedgerError, match="PARTIAL_CAPACITY_CROSS_CONTRACT_UNVERIFIABLE"):
        confirm(store, "new-partial-must-not-assume-zero-use", new_order["order_id"], new_evidence)
    assert store.snapshot() == before


def test_capacity_projection_rejects_unqualified_legacy_fill_matching_partial_slot(tmp_path, profile_lease):
    partial = ControlledPolicy("partial@6", rate="0.10")
    full = ControlledPolicy("full@2", partial=False)
    store, clock = make_store(tmp_path, profile_lease=profile_lease, policies={partial.policy_id: partial, full.policy_id: full})
    partial_terms = terms(policy_id=partial.policy_id, quantity=60)
    accepted = accept(store, "partial-before-legacy-recovery", partial_terms)
    clock.set(DAY_1, "09:32:30")
    confirm(store, "partial-before-legacy-recovery-fill", accepted["order_id"], event_for(partial_terms, partial))

    state = store.snapshot()
    legacy_evidence = event_for(
        terms(policy_id=full.policy_id, quantity=60, partial=False), full, volume=1000
    )
    legacy_evidence.pop("source_volume_unit")
    state["orders"]["unqualified-legacy-history"] = {
        "state": "FILLED",
        "terms": state["orders"][accepted["order_id"]]["terms"],
        "result": {"evidence": legacy_evidence},
    }

    with pytest.raises(LedgerError, match="PARTIAL_CAPACITY_CROSS_CONTRACT_UNVERIFIABLE"):
        PaperLedgerStore._verify_partial_capacity_projection(state)


def test_old_full_consumer_cannot_ignore_existing_partial_bar_use(tmp_path, profile_lease):
    full = ControlledPolicy("full@2", partial=False)
    partial = ControlledPolicy("partial@6", rate="0.10")
    store, clock = make_store(tmp_path, profile_lease=profile_lease, policies={full.policy_id: full, partial.policy_id: partial})
    full_terms = terms(policy_id=full.policy_id, quantity=51, partial=False)
    partial_terms = terms(policy_id=partial.policy_id, quantity=50)
    old_order = accept(store, "old-full", full_terms)
    partial_order = accept(store, "new-partial", partial_terms)
    clock.set(DAY_1, "09:32:30")
    partial_result = confirm(
        store, "new-fill", partial_order["order_id"], event_for(partial_terms, partial)
    )
    assert partial_result["result"]["fill_quantity"] == 50

    old_evidence = event_for(full_terms, full, volume=1000)
    before = store.snapshot()
    with pytest.raises(LedgerError, match="EVENT_REFERENCE_ALREADY_CONSUMED"):
        confirm(store, "old-fill", old_order["order_id"], old_evidence)
    assert store.snapshot() == before


def test_old_full_consumer_rejects_unqualified_possible_partial_bar_overlap(tmp_path, profile_lease):
    full = ControlledPolicy("full@2", partial=False)
    partial = ControlledPolicy("partial@6", rate="0.10")
    store, clock = make_store(tmp_path, profile_lease=profile_lease, policies={full.policy_id: full, partial.policy_id: partial})
    full_terms = terms(policy_id=full.policy_id, quantity=50, partial=False)
    partial_terms = terms(policy_id=partial.policy_id, quantity=50)
    old_order = accept(store, "old-full-after-partial", full_terms)
    new_order = accept(store, "new-partial-first", partial_terms)
    clock.set(DAY_1, "09:32:30")
    confirm(store, "new-partial-fill", new_order["order_id"], event_for(partial_terms, partial))

    legacy_evidence = event_for(full_terms, full, volume=1000)
    legacy_evidence.pop("source_volume_unit")
    before = store.snapshot()
    with pytest.raises(LedgerError, match="PARTIAL_CAPACITY_CROSS_CONTRACT_UNVERIFIABLE"):
        confirm(store, "old-full-must-not-assume-zero-partial-use", old_order["order_id"], legacy_evidence)
    assert store.snapshot() == before


def test_buy_and_sell_aliases_share_capacity_and_sell_uses_t_plus_one_lots(tmp_path, profile_lease):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease)
    day1_buy = terms(quantity=100, target_date=DAY_1)
    buy_order = accept(store, "day1-buy", day1_buy)
    clock.set(DAY_1, "09:32:30")
    confirm(store, "day1-buy-fill", buy_order["order_id"], event_for(day1_buy, policy, volume=1000))

    same_day_sell = terms(
        instrument_id="CN.SH.600000", side="SELL", quantity=10,
        target_date=DAY_1, limit_price="0.01",
    )
    clock.set(DAY_1, "09:33:00")
    with pytest.raises(LedgerError, match="INSUFFICIENT_SELLABLE"):
        accept(store, "same-day-alias-sell", same_day_sell)

    clock.set(DAY_2, "09:30:00")
    buy2 = terms(quantity=60, target_date=DAY_2)
    sell2 = terms(
        instrument_id="CN.SH.600000", side="SELL", quantity=60,
        target_date=DAY_2, limit_price="0.01",
    )
    buy2_order = accept(store, "day2-buy", buy2)
    sell2_order = accept(store, "day2-sell", sell2)
    assert store.snapshot()["orders"][sell2_order["order_id"]]["lot_allocations"]

    clock.set(DAY_2, "10:02:30")
    buy_fill = confirm(store, "day2-buy-fill", buy2_order["order_id"], event_for(buy2, policy, end="10:02:00"))
    sell_fill = confirm(store, "day2-sell-fill", sell2_order["order_id"], event_for(sell2, policy, end="10:02:00"))
    assert buy_fill["result"]["fill_quantity"] == 60
    assert sell_fill["result"]["fill_quantity"] == 40
    assert sell_fill["fill_progress"]["filled_quantity"] == 40
    assert canonical_instrument_identity("600000.SH") == canonical_instrument_identity("CN.SH.600000")


@pytest.mark.parametrize("operation", ["cancel", "replace", "expire"])
def test_partial_terminal_actions_release_only_remainder(tmp_path, profile_lease, operation):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease)
    t = terms(quantity=200, freeze="10:05:00")
    accepted = accept(store, "accept", t)
    clock.set(DAY_1, "09:32:30")
    first = confirm(store, "first-fill", accepted["order_id"], event_for(t, policy))
    assert first["result"]["fill_quantity"] == 100

    current_version = store.snapshot()["version"]
    if operation == "cancel":
        result = store.cancel("cancel", current_version, accepted["order_id"])
        assert result["state"] == "CANCELLED"
    elif operation == "replace":
        replacement = terms(quantity=50, freeze="10:05:00")
        result = store.replace("replace", current_version, accepted["order_id"], replacement)
        assert result["state"] == "ACCEPTED"
        assert store.snapshot()["orders"][accepted["order_id"]]["state"] == "REPLACED"
    else:
        clock.set(DAY_1, "10:07:01")
        result = store.expire_unfilled("expire", current_version, accepted["order_id"])
        assert result["state"] == "EXPIRED_PARTIAL"

    order = store.snapshot()["orders"][accepted["order_id"]]
    assert order["fill_progress"]["filled_quantity"] == 100
    assert order["fill_progress"]["remaining_quantity"] == 0
    assert order["fill_progress"]["cancelled_quantity"] == 100
    assert order["reserved_cash"] == "0.00"
    reopened = PaperLedgerStore(
        store.path, policies=store.policies, calendars=store.calendars, clock=clock,
    profile_lease=profile_lease,
    )
    assert reopened.snapshot()["orders"][accepted["order_id"]]["fill_progress"] == order["fill_progress"]


def test_partial_sell_reserve_tracks_signed_cumulative_cash_and_reopens(tmp_path, profile_lease):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease)
    buy_t = terms(quantity=7, limit_price="100.00")
    buy = accept(store, "seed-buy", buy_t)
    clock.set(DAY_1, "09:32:30")
    buy_evidence = event_for(buy_t, policy, volume=70, price="100.00")
    buy_result = confirm(store, "seed-buy-fill", buy["order_id"], buy_evidence)
    assert buy_result["state"] == "FILLED"

    clock.set(DAY_2, "09:30:00")
    sell_t = terms(
        instrument_id="CN.SH.600000", side="SELL", quantity=7,
        target_date=DAY_2, limit_price="0.01", freeze="10:15:00",
    )
    sell = accept(store, "sell-seven", sell_t)
    prices = ["0.01", "999.99", "0.01", "999.99", "0.01", "999.99", "0.01"]
    for index, price in enumerate(prices, start=2):
        end = f"10:{index:02d}:00"
        clock.set(DAY_2, f"10:{index:02d}:01")
        result = confirm(
            store,
            f"sell-fill-{index}",
            sell["order_id"],
            event_for(
                sell_t, policy, end=end, price=price, volume=10,
                hash_token=f"price-step-{index}",
            ),
        )
        progress = result["fill_progress"]
        order = store.snapshot()["orders"][sell["order_id"]]
        commitment = order["partial_resource_commitment"]
        expected = (
            Decimal(commitment["initial_cash"])
            + Decimal(progress["cumulative_gross"])
            - Decimal(progress["cumulative_fees"])
        )
        if order["state"] == "FILLED":
            assert order["reserved_cash"] == "0.00"
        else:
            assert Decimal(order["reserved_cash"]) == expected
    final_order = store.snapshot()["orders"][sell["order_id"]]
    assert final_order["state"] == "FILLED"
    reopened = PaperLedgerStore(
        store.path, policies=store.policies, calendars=store.calendars, clock=clock,
    profile_lease=profile_lease,
    )
    assert reopened.snapshot()["orders"][sell["order_id"]]["fill_progress"] == final_order["fill_progress"]


@pytest.mark.parametrize("tamper", ["increase", "decrease", "zero"])
def test_partial_buy_reserved_cash_must_match_initial_commitment_and_fills(tmp_path, profile_lease, tamper):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease)
    t = terms(quantity=200)
    accepted = accept(store, "buy-reserve-equation", t)
    clock.set(DAY_1, "09:32:30")
    confirm(store, "buy-reserve-equation-fill", accepted["order_id"], event_for(t, policy))

    state = store.snapshot()
    order = state["orders"][accepted["order_id"]]
    assert order["state"] == "PARTIALLY_FILLED"
    assert order["reserved_cash"] == "1004.98"
    if tamper == "increase":
        order["reserved_cash"] = "1004.99"
    elif tamper == "decrease":
        order["reserved_cash"] = "1004.97"
    else:
        order["reserved_cash"] = "0.00"
    _rechain_tampered_state(store, state)

    with pytest.raises(LedgerError, match="PARTIAL_BUY_RESERVATION_EQUATION_INVALID"):
        PaperLedgerStore(
            store.path, policies=store.policies, calendars=store.calendars, clock=clock,
        profile_lease=profile_lease,
        ).snapshot()


def test_terminal_partial_buy_cannot_retain_a_cash_reservation(tmp_path, profile_lease):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease)
    t = terms(quantity=200)
    accepted = accept(store, "terminal-buy-reserve", t)
    clock.set(DAY_1, "09:32:30")
    confirm(store, "terminal-buy-reserve-fill", accepted["order_id"], event_for(t, policy))
    store.cancel("terminal-buy-reserve-cancel", store.snapshot()["version"], accepted["order_id"])

    state = store.snapshot()
    order = state["orders"][accepted["order_id"]]
    assert order["state"] == "CANCELLED"
    assert order["reserved_cash"] == "0.00"
    order["reserved_cash"] = "0.01"
    _rechain_tampered_state(store, state)

    with pytest.raises(LedgerError, match="PARTIAL_FILL_TERMINAL_RESERVATION_INVALID"):
        PaperLedgerStore(
            store.path, policies=store.policies, calendars=store.calendars, clock=clock,
        profile_lease=profile_lease,
        ).snapshot()


def test_recovery_rejects_cost_redistribution_between_partial_buy_lots(tmp_path, profile_lease):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease)
    first_terms = terms(quantity=100)
    second_terms = terms(quantity=100)
    first = accept(store, "lot-guard-first-buy", first_terms)
    second = accept(store, "lot-guard-second-buy", second_terms)
    clock.set(DAY_1, "09:32:30")
    confirm(store, "lot-guard-first-fill", first["order_id"], event_for(first_terms, policy))
    clock.set(DAY_1, "09:33:30")
    confirm(
        store, "lot-guard-second-fill", second["order_id"],
        event_for(second_terms, policy, end="09:33:00", hash_token="lot-guard-second"),
    )

    state = store.snapshot()
    assert [lot["cost"] for lot in state["lots"]] == ["1005.02", "1005.02"]
    state["lots"][0]["cost"] = "1006.02"
    state["lots"][1]["cost"] = "1004.02"
    _rechain_tampered_state(store, state)

    with pytest.raises(LedgerError, match="PAPER_LOT_HISTORY_INVALID"):
        PaperLedgerStore(
            store.path, policies=store.policies, calendars=store.calendars, clock=clock,
        profile_lease=profile_lease,
        ).snapshot()


def test_recovery_rejects_pending_sell_fifo_allocation_rewrite(tmp_path, profile_lease):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease)
    first_terms = terms(quantity=100, limit_price="10.00")
    second_terms = terms(quantity=100, limit_price="20.00")
    first = accept(store, "pending-lot-first-buy", first_terms)
    second = accept(store, "pending-lot-second-buy", second_terms)
    clock.set(DAY_1, "09:32:30")
    confirm(store, "pending-lot-first-fill", first["order_id"], event_for(first_terms, policy))
    clock.set(DAY_1, "09:33:30")
    confirm(
        store, "pending-lot-second-fill", second["order_id"],
        event_for(second_terms, policy, end="09:33:00", price="20.00", hash_token="pending-lot-second"),
    )

    clock.set(DAY_2, "09:30:00")
    sell_terms = terms(
        instrument_id="CN.SH.600000", side="SELL", quantity=50,
        target_date=DAY_2, limit_price="0.01",
    )
    sell = accept(store, "pending-lot-sell", sell_terms)
    state = store.snapshot()
    order = state["orders"][sell["order_id"]]
    assert order["lot_allocations"] == [
        {"lot_id": f"{first['order_id']}:F1", "quantity": 50}
    ]
    order["lot_allocations"] = [
        {"lot_id": f"{second['order_id']}:F1", "quantity": 50}
    ]
    _rechain_tampered_state(store, state)

    with pytest.raises(LedgerError, match="PAPER_LOT_HISTORY_INVALID"):
        PaperLedgerStore(
            store.path, policies=store.policies, calendars=store.calendars, clock=clock,
        profile_lease=profile_lease,
        ).snapshot()


def test_profile_factory_initialization_command_is_replayed_before_partial_orders(tmp_path, profile_lease):
    from aq_next.paper_account import initialize_account
    from aq_next.persistence.profile_lease import ProfileLease

    profile = tmp_path / "paper-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    try:
        initialize_account(
            profile,
            lease,
            command_key="profile-init-for-partial-recovery",
            initial_cash="100000.00",
            precommit_guard=lambda: None,
        )
    finally:
        lease.close()

    policy = paper_default_policy_from_config(
        policy_id="profile-partial-recovery@6",
        known_at=f"{DAY_1}T00:00:00+08:00",
        instruments=("600000.SH",),
        lower="0.01",
        upper="100000.00",
        max_position_lots=8,
        max_cash_fraction="1.00",
        simulation_closeout_policy_id=PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
        max_order_quantity=100,
        partial_fill_policy_id=PAPER_PARTIAL_FILL,
        capacity_policy_id=PAPER_MINUTE_PARTICIPATION,
        participation_rate="0.10",
        fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    )
    clock = ControlledClock(
        f"{DAY_1}T09:30:00+08:00", origin="CONTROLLED_PAPER_DEFAULT_CLOCK"
    )
    store = PaperLedgerStore(
        profile / "paper.sqlite3",
        policies={policy.policy_id: policy},
        calendars={"calendar@1": CALENDAR},
        clock=clock,
    profile_lease=profile_lease,
    )
    bound = store.bind_execution_policy(
        "profile-partial-bind", store.snapshot()["version"],
        policy=policy, calendar_id="calendar@1", calendar_days=CALENDAR,
    )
    store.control("profile-partial-resume", bound["version"], "resume")
    order_terms = replace(
        terms(policy_id=policy.policy_id, quantity=100),
        market_session_end=f"{DAY_1}T11:30:00+08:00",
    )
    accepted = accept(store, "profile-partial-accept", order_terms)
    clock.set(DAY_1, "09:32:30")
    event_policy = SimpleNamespace(
        policy_id=policy.policy_id,
        rate=policy.participation_rate,
        partial=True,
        manifest=policy.manifest,
    )
    confirm(
        store, "profile-partial-confirm", accepted["order_id"],
        event_for(order_terms, event_policy, volume=500),
    )
    reopened = PaperLedgerStore(
        store.path, policies=store.policies, calendars=store.calendars, clock=clock,
    profile_lease=profile_lease,
    )
    assert reopened.snapshot()["orders"][accepted["order_id"]]["fill_progress"]["filled_quantity"] == 50


def test_partial_fill_quota_keeps_completed_quantity_after_cancel(tmp_path, profile_lease):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease)
    t = terms(quantity=200)
    state = store.snapshot()
    admission = RoundQuotaAdmission.from_payload({
        "account_id": state["account_id"],
        "ledger_version": state["version"],
        "round_key": "partial-quota-round",
        "trading_day": t.target_date,
        "risk_policy_version": 1,
        "caps": {
            "round_max_orders": 3,
            "round_max_buy_qty": 500,
            "round_max_sell_qty": 500,
            "round_max_total_qty": 500,
            "round_max_amount": "10000.00",
        },
        "input_digest": hashlib.sha256(b"controlled-risk-inputs").hexdigest(),
    })
    accepted = store.accept("quota-order", state["version"], t, risk_admission=admission)
    clock.set(DAY_1, "09:32:30")
    result = confirm(
        store, "quota-fill", accepted["order_id"], event_for(t, policy, volume=600)
    )
    assert result["fill_progress"]["filled_quantity"] == 60
    store.cancel("quota-cancel", store.snapshot()["version"], accepted["order_id"])
    usage = store.quota_view("partial-quota-round")
    assert usage["bought_qty"] == 60
    assert usage["total_qty"] == 60
    assert usage["orders_used"] == 1
    assert Decimal(usage["buy_amount"]) == Decimal("600.00")


def test_lost_partial_confirm_response_recovers_once_and_replays(tmp_path, profile_lease):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease)
    t = terms(quantity=200)
    accepted = accept(store, "accept", t)
    clock.set(DAY_1, "09:32:30")
    evidence = event_for(t, policy)
    expected_version = store.snapshot()["version"]

    def lose_after_commit(stage):
        if stage == "after_commit":
            raise RuntimeError("LOST_PARTIAL_CONFIRM_RESPONSE")

    store.fault = lose_after_commit
    with pytest.raises(RuntimeError, match="LOST_PARTIAL_CONFIRM_RESPONSE"):
        store.confirm("lost-fill", expected_version, accepted["order_id"], evidence)

    store.fault = lambda _stage: None
    reopened = PaperLedgerStore(
        store.path, policies=store.policies, calendars=store.calendars, clock=clock,
    profile_lease=profile_lease,
    )
    recovered = reopened.recover_pending_durability()
    assert recovered["state"] == "PARTIALLY_FILLED"
    progress = reopened.snapshot()["orders"][accepted["order_id"]]["fill_progress"]
    assert progress["filled_quantity"] == 100
    replay = reopened.confirm("lost-fill", expected_version, accepted["order_id"], evidence)
    assert replay == recovered
    assert reopened.snapshot()["orders"][accepted["order_id"]]["fill_progress"] == progress


def test_recovery_rejects_fill_price_that_disagrees_with_confirm_receipt_and_raw_observation(tmp_path, profile_lease):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease)
    t = terms(quantity=100)
    accepted = accept(store, "price-audit-order", t)
    clock.set(DAY_1, "09:32:30")
    confirmed = confirm(
        store, "price-audit-fill", accepted["order_id"], event_for(t, policy, volume=500)
    )
    assert confirmed["fill_progress"]["filled_quantity"] == 50

    state = store.snapshot()
    order = state["orders"][accepted["order_id"]]
    progress = order["fill_progress"]
    observation = progress["event_observations"][0]
    observation["raw_facts"]["price"] = "9.00"
    physical_facts = {
        key: value for key, value in observation["raw_facts"].items()
        if key not in {"source_provider", "source_quote_hash"}
    }
    digest = hashlib.sha256(canonical(physical_facts).encode()).hexdigest()
    observation["raw_facts_digest"] = digest
    fill = progress["fills"][0]
    fill.update(price="9.00", gross="450.00", cumulative_gross="450.00", raw_facts_digest=digest)
    progress["cumulative_gross"] = "450.00"
    _rechain_tampered_state(store, state)

    with pytest.raises(LedgerError, match="PARTIAL_FILL_AUDIT_INVALID|PARTIAL_BUY_RESERVATION_EQUATION_INVALID"):
        PaperLedgerStore(
            store.path, policies=store.policies, calendars=store.calendars, clock=clock,
        profile_lease=profile_lease,
        ).snapshot()


def test_recovery_rejects_fee_amount_that_disagrees_with_policy_receipt(tmp_path, profile_lease):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease)
    t = terms(quantity=100)
    accepted = accept(store, "fee-audit-order", t)
    clock.set(DAY_1, "09:32:30")
    confirmed = confirm(
        store, "fee-audit-fill", accepted["order_id"], event_for(t, policy, volume=500)
    )
    assert confirmed["fill_progress"]["cumulative_fees"] == "5.02"

    state = store.snapshot()
    progress = state["orders"][accepted["order_id"]]["fill_progress"]
    progress["cumulative_fees"] = "99.99"
    progress["cumulative_fee_lines"] = {"commission": "99.99"}
    fill = progress["fills"][0]
    fill.update(
        fees="99.99", fee_lines={"commission": "99.99"},
        cumulative_fees="99.99", cumulative_fee_lines={"commission": "99.99"},
    )
    _rechain_tampered_state(store, state)

    with pytest.raises(LedgerError, match="PARTIAL_FILL_AUDIT_INVALID|PARTIAL_BUY_RESERVATION_EQUATION_INVALID"):
        PaperLedgerStore(
            store.path, policies=store.policies, calendars=store.calendars, clock=clock,
        profile_lease=profile_lease,
        ).snapshot()


def test_paper_default_policy_fee_tamper_is_rejected_during_recovery(tmp_path, profile_lease):
    policy = paper_default_policy_from_config(
        policy_id="paper-partial-recovery@6",
        known_at=f"{DAY_1}T00:00:00+08:00",
        instruments=("600000.SH",),
        lower="0.01",
        upper="100000.00",
        max_position_lots=8,
        max_cash_fraction="1.00",
        simulation_closeout_policy_id=PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
        max_order_quantity=100,
        partial_fill_policy_id=PAPER_PARTIAL_FILL,
        capacity_policy_id=PAPER_MINUTE_PARTICIPATION,
        participation_rate="0.10",
        fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    )
    clock = ControlledClock(
        f"{DAY_1}T09:30:00+08:00", origin="CONTROLLED_PAPER_DEFAULT_CLOCK"
    )
    store = PaperLedgerStore(
        tmp_path / "paper-default-partial.sqlite",
        policies={policy.policy_id: policy},
        calendars={"calendar@1": CALENDAR},
        clock=clock,
    profile_lease=profile_lease,
    )
    store.initialize("paper-default-partial", "100000.00", origin="PAPER_DEFAULT")
    bound = store.bind_execution_policy(
        "bind-paper-default-partial", store.snapshot()["version"],
        policy=policy, calendar_id="calendar@1", calendar_days=CALENDAR,
    )
    store.control("resume-paper-default-partial", bound["version"], "resume")
    order_terms = replace(
        terms(policy_id=policy.policy_id, quantity=100, limit_price="10.00"),
        market_session_end=f"{DAY_1}T11:30:00+08:00",
    )
    accepted = accept(store, "accept-paper-default-partial", order_terms)
    clock.set(DAY_1, "09:32:30")
    event_policy = SimpleNamespace(
        policy_id=policy.policy_id,
        rate=policy.participation_rate,
        partial=True,
        manifest=policy.manifest,
    )
    receipt = confirm(
        store,
        "confirm-paper-default-partial",
        accepted["order_id"],
        event_for(order_terms, event_policy, volume=500),
    )
    assert receipt["state"] == "PARTIALLY_FILLED"
    assert receipt["fill_progress"]["cumulative_fees"] != "0.00"

    state = store.snapshot()
    progress = state["orders"][accepted["order_id"]]["fill_progress"]
    tampered_fee = "99.99"
    progress["cumulative_fees"] = tampered_fee
    progress["cumulative_fee_lines"] = {"commission": tampered_fee}
    progress["fills"][0].update(
        fees=tampered_fee,
        fee_lines={"commission": tampered_fee},
        cumulative_fees=tampered_fee,
        cumulative_fee_lines={"commission": tampered_fee},
    )
    _rechain_tampered_state(store, state)

    with pytest.raises(LedgerError, match="PARTIAL_FILL_AUDIT_INVALID|PARTIAL_BUY_RESERVATION_EQUATION_INVALID"):
        PaperLedgerStore(
            store.path,
            policies=store.policies,
            calendars=store.calendars,
            clock=clock,
        profile_lease=profile_lease,
        ).snapshot()


def test_recovery_rejects_partial_fill_quantity_above_receipt_and_bar_capacity(tmp_path, profile_lease):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease)
    t = terms(quantity=100)
    accepted = accept(store, "quantity-audit-order", t)
    clock.set(DAY_1, "09:32:30")
    confirm(
        store, "quantity-audit-fill", accepted["order_id"], event_for(t, policy, volume=500)
    )

    state = store.snapshot()
    progress = state["orders"][accepted["order_id"]]["fill_progress"]
    progress["filled_quantity"] = 51
    progress["remaining_quantity"] = 49
    fill = progress["fills"][0]
    fill.update(
        quantity=51, gross="510.00", cumulative_quantity=51,
        cumulative_gross="510.00",
    )
    progress["cumulative_gross"] = "510.00"
    _rechain_tampered_state(store, state)

    with pytest.raises(LedgerError):
        PaperLedgerStore(
            store.path, policies=store.policies, calendars=store.calendars, clock=clock,
        profile_lease=profile_lease,
        ).snapshot()


def test_two_ledger_instances_racing_cancel_and_partial_confirm_use_one_cas(tmp_path, profile_lease):
    policy = ControlledPolicy()
    first, clock = make_store(tmp_path, profile_lease=profile_lease)
    second = PaperLedgerStore(
        first.path, policies=first.policies, calendars=first.calendars, clock=clock,
    profile_lease=profile_lease,
    )
    t = terms(quantity=200)
    accepted = accept(first, "accept", t)
    clock.set(DAY_1, "09:32:30")
    evidence = event_for(t, policy)
    expected_version = first.snapshot()["version"]
    barrier = Barrier(2)

    def cancel():
        barrier.wait()
        try:
            receipt = first.cancel("race-cancel", expected_version, accepted["order_id"])
            return "cancel", receipt, None
        except LedgerError as exc:
            return "cancel", None, exc.code

    def confirm_fill():
        barrier.wait()
        try:
            receipt = second.confirm(
                "race-confirm", expected_version, accepted["order_id"], evidence
            )
            return "confirm", receipt, None
        except LedgerError as exc:
            return "confirm", None, exc.code

    with ThreadPoolExecutor(max_workers=2) as pool:
        attempts = list(pool.map(lambda action: action(), (cancel, confirm_fill)))
    winners = [item for item in attempts if item[1] is not None]
    losers = [item for item in attempts if item[2] is not None]
    assert len(winners) == len(losers) == 1
    winning_action, winning_receipt, _ = winners[0]
    losing_action, _losing_receipt, losing_code = losers[0]
    assert winning_receipt["state"] == (
        "CANCELLED" if winning_action == "cancel" else "PARTIALLY_FILLED"
    )
    assert losing_code in {"VERSION_CONFLICT", "RECOVERY_TIMING_UNVERIFIED"}
    current = first.snapshot()
    order = current["orders"][accepted["order_id"]]
    assert order["state"] == winning_receipt["state"]
    if losing_code == "RECOVERY_TIMING_UNVERIFIED":
        assert first.command_receipt(
            "race-cancel" if losing_action == "cancel" else "race-confirm"
        )["status"] == "ABSENT"
    if winning_action == "confirm" and losing_action == "cancel":
        # The first stale attempt may have met an in-flight durability check.
        # Once the winner is durable, the same pre-race version must fail CAS.
        before_stale_cancel = first.snapshot()
        with pytest.raises(LedgerError, match="VERSION_CONFLICT"):
            first.cancel("race-cancel-after-confirm", expected_version, accepted["order_id"])
        assert first.snapshot() == before_stale_cancel
        assert first.command_receipt("race-cancel-after-confirm")["status"] == "ABSENT"
    progress = order["fill_progress"]
    assert progress["filled_quantity"] in {0, 100}
    assert (
        progress["filled_quantity"]
        + progress["remaining_quantity"]
        + progress["cancelled_quantity"]
        == 200
    )
    if order["state"] == "CANCELLED":
        assert progress["remaining_quantity"] == 0
        assert progress["cancelled_quantity"] == 200
    else:
        assert progress["remaining_quantity"] == 100
        assert progress["cancelled_quantity"] == 0


def test_failed_partial_replace_leaves_filled_old_order_and_receipt_absent(tmp_path, profile_lease):
    policy = ControlledPolicy()
    store, clock = make_store(tmp_path, profile_lease=profile_lease)
    t = terms(quantity=200)
    accepted = accept(store, "accept", t)
    clock.set(DAY_1, "09:32:30")
    confirm(store, "first-fill", accepted["order_id"], event_for(t, policy))
    before = store.snapshot()
    too_large = terms(quantity=20000)
    with pytest.raises(LedgerError, match="INSUFFICIENT_CASH"):
        store.replace("replace-failed", before["version"], accepted["order_id"], too_large)
    assert store.snapshot() == before
    assert store.command_receipt("replace-failed")["status"] == "ABSENT"
    expected_new_order_id = "O-" + hashlib.sha256(b"replace-failed").hexdigest()[:24]
    assert expected_new_order_id not in store.snapshot()["orders"]
    progress = store.snapshot()["orders"][accepted["order_id"]]["fill_progress"]
    assert progress["filled_quantity"] == 100
    assert progress["remaining_quantity"] == 100
    assert progress["cancelled_quantity"] == 0


def test_legacy_terms_keep_partial_fields_omitted():
    legacy = replace(
        OrderTerms(
            "600000.SH", "BUY", 10, DAY_1,
            f"{DAY_1}T09:29:00+08:00", f"{DAY_1}T09:28:00+08:00",
            "full@2", "calendar@1", "controlled@1", "10.00",
        ),
    )
    serialized = legacy.persisted()
    assert "fill_policy_id" not in serialized
    assert "partial_resource_commitment" not in serialized

