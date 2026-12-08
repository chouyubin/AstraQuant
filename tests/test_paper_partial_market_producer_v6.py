"""Controlled source tests for the dedicated /6 partial-bar producer seam."""
from copy import deepcopy
from datetime import datetime, timedelta
from hashlib import sha256
from pathlib import Path
from threading import RLock
from types import MappingProxyType, SimpleNamespace

import pytest

import aq_next.data.paper_market_data as paper_market_data
from aq_next.data.akshare_free_market_data import AkshareAshareProvider
from aq_next.data.free_market_data import EfinanceAshareProvider
from aq_next.data.paper_market_data import (
    PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID,
    ObservedPaperMarketData,
    PaperMarketDataError,
)
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.evidence_backoff import EvidenceBackoff
from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.paper_application import PaperApplication
from aq_next.persistence.ledger import (
    ClockReading,
    ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    PAPER_MINUTE_PARTICIPATION,
    PAPER_PARTIAL_FILL,
    PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
    OrderTerms,
    PaperLedgerStore,
)
from aq_next.runtime_activity import RuntimeActivity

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


DAY = "2026-09-25"
SYMBOL = "688001.SH"
POLICY_ID = "partial-market-producer-policy@1"
CALENDAR_ID = "partial-market-producer-calendar@1"
PROVIDER_A_ID = "CONTROLLED_PARTIAL_SOURCE_A"
PROVIDER_A_CONTRACT = "CONTROLLED_PARTIAL_SOURCE_A/1"
PROVIDER_B_ID = "CONTROLLED_PARTIAL_SOURCE_B"
PROVIDER_B_CONTRACT = "CONTROLLED_PARTIAL_SOURCE_B/1"


def _at(value: str) -> datetime:
    return datetime.fromisoformat(f"{DAY}T{value}+08:00")


class _Clock:
    def __init__(self, value: str = "10:00:00"):
        self.value = _at(value)

    def set(self, value: str):
        self.value = _at(value)

    def __call__(self):
        return ClockReading(self.value, self.value, "CONTROLLED_PARTIAL_SOURCE_CLOCK")

    def commit_reading(self):
        return self()


def _policy():
    return paper_default_policy_from_config(
        policy_id=POLICY_ID,
        known_at=f"{DAY}T00:00:00+08:00",
        instruments=(SYMBOL,),
        lower="0.01",
        upper="100000.00",
        max_position_lots=8,
        max_cash_fraction="1.00",
        simulation_closeout_policy_id=PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
        max_order_quantity=100_000,
        partial_fill_policy_id=PAPER_PARTIAL_FILL,
        capacity_policy_id=PAPER_MINUTE_PARTICIPATION,
        participation_rate="0.10",
        fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    )


def _accepted_orders(tmp_path: Path, clock: _Clock, *, count: int = 1):
    policy = _policy()
    calendar = (DAY, "2026-09-28")
    ledger = PaperLedgerStore(
        tmp_path / "ledger.sqlite3", profile_lease=_lease_support.for_path(tmp_path / 'ledger.sqlite3'),
        policies={policy.policy_id: policy},
        calendars={CALENDAR_ID: calendar},
        clock=clock,
    )
    ledger.initialize("partial-market-producer-account", "100000.00", origin="PAPER_DEFAULT")
    bound = ledger.bind_execution_policy(
        "bind-partial-market-producer",
        ledger.snapshot()["version"],
        policy=policy,
        calendar_id=CALENDAR_ID,
        calendar_days=calendar,
    )
    ledger.control("resume-partial-market-producer", bound["version"], "resume")
    coordinator = PaperCoordinator(ledger, tmp_path / "jobs.sqlite3", profile_lease=ledger.profile_lease)
    order_ids = []
    for index in range(count):
        receipt = coordinator.submit_manual_order(
            command_key=f"producer-order-{index}",
            instrument_id=SYMBOL,
            side="BUY",
            quantity=200,
            limit_price="10.00",
            target_date=DAY,
            policy_id=POLICY_ID,
            calendar_id=CALENDAR_ID,
        )
        assert receipt["state"] == "ACCEPTED"
        order_ids.append(receipt["order_id"])
    return policy, ledger, tuple(order_ids)


class _Provider:
    provider_id = PROVIDER_A_ID
    provider_contract_id = PROVIDER_A_CONTRACT

    def __init__(self, rows):
        self.rows = tuple(rows)
        self.calls = 0

    def partial_bar_evidence_contract(self):
        return {
            "source_evidence_contract_id": PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID,
            "source_provider_contract_id": self.provider_contract_id,
            "reference_interval_seconds": 60,
            "timestamp_alignment": "MINUTE",
            "bar_timestamp_basis": "END",
            "source_volume_unit": "SHARE",
            "price_basis": "RAW",
        }

    def fetch_intraday(self, *_args, **_kwargs):
        self.calls += 1
        return self.rows


class _ProviderB(_Provider):
    provider_id = PROVIDER_B_ID
    provider_contract_id = PROVIDER_B_CONTRACT


def _row(order, provider, *, start="10:01:00", end="10:02:00", volume=1000):
    terms = order["terms"]
    end_at = f"{DAY}T{end}+08:00"
    return {
        "instrument_id": terms["instrument_id"],
        "target_date": terms["target_date"],
        "bar_start": f"{DAY}T{start}+08:00",
        "bar_end": end_at,
        "event_time": end_at,
        "bar_timestamp_basis": "END",
        "reference_interval_seconds": 60,
        "source_quote_time": end_at,
        "source_volume": volume,
        "source_volume_unit": "SHARE",
        "close": "10.00",
        "price_basis": "RAW",
        "source_provider": provider.provider_id,
        "source_evidence_contract_id": PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID,
        "source_provider_contract_id": provider.provider_contract_id,
    }


def _register(monkeypatch, *providers):
    registry = {
        type(provider): (provider.provider_id, provider.provider_contract_id)
        for provider in providers
    }
    monkeypatch.setattr(
        paper_market_data,
        "_REGISTERED_PARTIAL_SOURCE_PROVIDERS",
        MappingProxyType(registry),
    )


def _market(provider, clock):
    market = ObservedPaperMarketData((SYMBOL,), clock)
    market.provider = provider
    return market


def _mutate_window(snapshot, order_id, *, accepted, freeze):
    result = deepcopy(snapshot)
    order = result["orders"][order_id]
    order["accepted_at"] = f"{DAY}T{accepted}+08:00"
    order["freeze_at"] = f"{DAY}T{freeze}+08:00"
    order["terms"]["settle_by"] = (
        datetime.fromisoformat(order["freeze_at"]) + timedelta(seconds=120)
    ).isoformat()
    return result


def test_partial_resolver_uses_same_snapshot_manifest_rate_for_capacity(tmp_path, monkeypatch):
    clock = _Clock()
    policy, ledger, (order_id,) = _accepted_orders(tmp_path, clock)
    order = ledger.snapshot()["orders"][order_id]
    provider = _Provider(())
    provider.rows = (_row(order, provider, volume=1000),)
    _register(monkeypatch, provider)
    clock.set("10:02:05")
    market = _market(provider, clock)

    contract = market.partial_simulation_closeout_contract()
    event = market.resolve_partial_order(ledger.snapshot(), order_id)

    assert contract == {
        "policy_id": PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        "execution_mode": "PAPER_SIMULATION",
        "reference_interval_seconds": 60,
        "timestamp_alignment": "MINUTE",
        "capacity_policy_id": PAPER_MINUTE_PARTICIPATION,
        "source_evidence_contract_id": PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID,
        "source_provider_contract_id": PROVIDER_A_CONTRACT,
    }
    assert event["simulation_quantity"] == 100
    assert event["simulation_quantity"] < order["terms"]["quantity"]
    assert event["participation_rate"] == "0.10"
    assert event["source_volume"] == 1000
    assert event["source_volume_unit"] == "SHARE"
    assert event["source_evidence_contract_id"] == PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID
    assert event["source_provider_contract_id"] == PROVIDER_A_CONTRACT
    assert event["available_at"] == clock().upper.isoformat()
    assert ledger.policies[POLICY_ID].validate_event(OrderTerms(**order["terms"]), event) is None


def test_zero_capacity_is_qualified_but_missing_schema_is_not_zero(tmp_path, monkeypatch):
    clock = _Clock()
    _policy_value, ledger, (order_id,) = _accepted_orders(tmp_path, clock)
    order = ledger.snapshot()["orders"][order_id]
    zero = _Provider(())
    zero.rows = (_row(order, zero, volume=9),)
    _register(monkeypatch, zero)
    clock.set("10:02:05")
    market = _market(zero, clock)

    event = market.resolve_partial_order(ledger.snapshot(), order_id)
    assert event is not None
    assert event["source_volume"] == 9
    assert event["simulation_quantity"] == 0

    missing = _Provider(())
    incomplete = _row(order, missing, volume=9)
    incomplete.pop("source_volume_unit")
    missing.rows = (incomplete,)
    _register(monkeypatch, missing)
    with pytest.raises(PaperMarketDataError) as caught:
        _market(missing, clock).resolve_partial_order(ledger.snapshot(), order_id)
    assert caught.value.code == "PAPER_PARTIAL_SOURCE_EVIDENCE_NOT_READY"


@pytest.mark.parametrize("damage", ["order_digest", "manifest_capability"])
def test_snapshot_digest_or_partial_capability_error_prevents_source_fetch(
    tmp_path, monkeypatch, damage
):
    import json

    clock = _Clock()
    _policy_value, ledger, (order_id,) = _accepted_orders(tmp_path, clock)
    snapshot = ledger.snapshot()
    provider = _Provider(())
    _register(monkeypatch, provider)
    if damage == "order_digest":
        snapshot["orders"][order_id]["execution_policy_digest"] = "0" * 64
    else:
        manifest = json.loads(snapshot["policy_bindings"][POLICY_ID])
        manifest.pop("partial_fill")
        from aq_next.persistence.ledger import canonical
        snapshot["policy_bindings"][POLICY_ID] = canonical(manifest)
        snapshot["orders"][order_id]["execution_policy_digest"] = sha256(
            canonical(manifest).encode("utf-8")
        ).hexdigest()
    clock.set("10:02:05")

    with pytest.raises(PaperMarketDataError) as caught:
        _market(provider, clock).resolve_partial_order(snapshot, order_id)
    assert caught.value.code == "PAPER_PARTIAL_POLICY_BINDING_INVALID"
    assert provider.calls == 0


def test_unregistered_sources_and_legacy_resolver_cannot_bypass_partial_snapshot(
    tmp_path, monkeypatch
):
    clock = _Clock()
    _policy_value, ledger, (order_id,) = _accepted_orders(tmp_path, clock)
    order = ledger.snapshot()["orders"][order_id]
    provider = _Provider((_row(order, _Provider(())),))
    market = _market(provider, clock)

    assert market.partial_simulation_closeout_contract() is None
    with pytest.raises(PaperMarketDataError) as caught:
        market.resolve_partial_order(ledger.snapshot(), order_id)
    assert caught.value.code == "PAPER_PARTIAL_SOURCE_NOT_READY"
    with pytest.raises(PaperMarketDataError) as caught:
        market.resolve_order(order)
    assert caught.value.code == "PAPER_PARTIAL_SNAPSHOT_REQUIRED"
    assert provider.calls == 0
    assert EfinanceAshareProvider not in paper_market_data._REGISTERED_PARTIAL_SOURCE_PROVIDERS
    assert AkshareAshareProvider not in paper_market_data._REGISTERED_PARTIAL_SOURCE_PROVIDERS


def test_provider_refetch_keeps_one_physical_slot_and_ledger_capacity(tmp_path, monkeypatch):
    clock = _Clock()
    _policy_value, ledger, order_ids = _accepted_orders(tmp_path, clock, count=2)
    snapshot = ledger.snapshot()
    first_order = snapshot["orders"][order_ids[0]]
    second_order = snapshot["orders"][order_ids[1]]
    provider_a = _Provider(())
    provider_b = _ProviderB(())
    provider_a.rows = (_row(first_order, provider_a, volume=1000),)
    provider_b.rows = (_row(second_order, provider_b, volume=1000),)
    _register(monkeypatch, provider_a, provider_b)
    clock.set("10:02:05")
    event_a = _market(provider_a, clock).resolve_partial_order(snapshot, order_ids[0])
    event_b = _market(provider_b, clock).resolve_partial_order(snapshot, order_ids[1])

    assert event_a["event_reference"] == event_b["event_reference"]
    assert event_a["simulation_quantity"] == event_b["simulation_quantity"] == 100
    assert event_a["source_quote_hash"] != event_b["source_quote_hash"]
    assert event_a["source_provider_contract_id"] != event_b["source_provider_contract_id"]

    first = ledger.confirm(
        "producer-provider-a-confirm", ledger.snapshot()["version"], order_ids[0], event_a
    )
    second = ledger.confirm(
        "producer-provider-b-confirm", ledger.snapshot()["version"], order_ids[1], event_b
    )
    assert first["state"] == "PARTIALLY_FILLED"
    assert first["result"]["fill_quantity"] == 100
    assert second["state"] == "ACCEPTED"
    assert second["result"]["fill_quantity"] == 0
    assert second["result"]["reason"] == "BAR_CAPACITY_EXHAUSTED"


def test_phase_freeze_and_settle_boundaries_do_not_emit_partial_events(tmp_path, monkeypatch):
    clock = _Clock()
    _policy_value, ledger, (order_id,) = _accepted_orders(tmp_path, clock)
    snapshot = ledger.snapshot()
    order = snapshot["orders"][order_id]

    # The last full continuous minute ends at 14:57; a bar starting there is auction time.
    last_minute = _Provider(())
    last_minute.rows = (_row(order, last_minute, start="14:56:00", end="14:57:00"),)
    auction_minute = _Provider(())
    auction_minute.rows = (_row(order, auction_minute, start="14:57:00", end="14:58:00"),)
    _register(monkeypatch, last_minute, auction_minute)
    clock.set("14:58:05")
    window = _mutate_window(snapshot, order_id, accepted="13:00:00", freeze="14:59:00")
    assert _market(last_minute, clock).resolve_partial_order(window, order_id) is not None
    assert _market(auction_minute, clock).resolve_partial_order(window, order_id) is None

    at_freeze = _Provider(())
    at_freeze.rows = (_row(order, at_freeze, start="10:04:00", end="10:05:00"),)
    _register(monkeypatch, at_freeze)
    clock.set("10:05:05")
    before_freeze = _mutate_window(snapshot, order_id, accepted="10:00:00", freeze="10:05:00")
    assert _market(at_freeze, clock).resolve_partial_order(before_freeze, order_id) is None

    deadline = _Provider(())
    deadline.rows = (_row(order, deadline),)
    _register(monkeypatch, deadline)
    clock.set("10:07:00")
    with pytest.raises(PaperMarketDataError) as caught:
        _market(deadline, clock).resolve_partial_order(snapshot, order_id)
    assert caught.value.code == "PAPER_PARTIAL_SETTLE_WINDOW_CLOSED"


class _LegacyFakeEfinance(EfinanceAshareProvider):
    @property
    def provider_id(self):
        return "CONTROLLED_LEGACY_EFINANCE"

    def __init__(self, rows):
        self.rows = tuple(rows)

    def fetch_intraday(self, *_args, **_kwargs):
        return self.rows


@pytest.mark.parametrize(
    ("closeout_id", "expected_quantity", "expected_capacity"),
    [
        (None, 100, None),
        ("PAPER_SIMULATED_COMMIT_DEADLINE@1", 100, None),
        ("PAPER_SIMULATED_COMMIT_DEADLINE@2", 1000, "PAPER_SIMULATED_BAR_VOLUME_BUDGET@1"),
    ],
)
def test_legacy_full_order_resolver_preserves_old_volume_and_closeout_behavior(
    closeout_id, expected_quantity, expected_capacity
):
    clock = _Clock()
    raw = {
        "instrument_id": "CN.SH.688001",
        "event_time": f"{DAY}T10:02:00+08:00",
        "open": "10.00",
        "high": "10.00",
        "low": "10.00",
        "close": "10.00",
        "volume": 1000,
        "symbol": SYMBOL,
    }
    market = _market(_LegacyFakeEfinance((raw,)), clock)
    terms = {
        "instrument_id": "CN.SH.688001",
        "target_date": DAY,
        "quantity": 100,
        "policy_id": "legacy-policy@1",
    }
    if closeout_id is not None:
        terms.update(
            simulation_closeout_policy_id=closeout_id,
            reference_interval_seconds=60,
        )
    old_order = {
        "order_id": "legacy-order",
        "accepted_at": f"{DAY}T10:00:00+08:00",
        "freeze_at": f"{DAY}T10:05:00+08:00",
        "execution_policy_digest": "a" * 64,
        "terms": terms,
    }
    clock.set("10:02:05")

    event = market.resolve_order(old_order)

    assert event["simulation_quantity"] == expected_quantity
    assert event.get("simulation_capacity_policy_id") == expected_capacity
    assert "source_volume_unit" not in event
    assert "source_evidence_contract_id" not in event


class _ConfirmResultUnknown(RuntimeError):
    code = "CONFIRM_RESULT_UNKNOWN"


class _Runtime:
    def __init__(self, ledger):
        self._ledger = ledger
        self.expected_versions = {}
        self.lost_one_response = False
        self.confirm_keys = []
        self.reads = []

    def read_ledger(self):
        snapshot = self._ledger.snapshot()
        self.reads.append(snapshot)
        return snapshot

    def confirm(self, key, order_id, event):
        self.confirm_keys.append(key)
        expected = self.expected_versions.setdefault(key, self._ledger.snapshot()["version"])
        receipt = self._ledger.confirm(key, expected, order_id, event)
        if not self.lost_one_response:
            self.lost_one_response = True
            raise _ConfirmResultUnknown()
        return receipt


def test_application_dispatches_same_snapshot_and_response_loss_is_idempotent(
    tmp_path, monkeypatch
):
    clock = _Clock()
    _policy_value, ledger, (order_id,) = _accepted_orders(tmp_path, clock)
    order = ledger.snapshot()["orders"][order_id]
    provider = _Provider(())
    provider.rows = (_row(order, provider),)
    _register(monkeypatch, provider)
    clock.set("10:02:05")
    market = _market(provider, clock)
    calls = []
    original = market.resolve_partial_order

    def tracked(snapshot, requested_order_id):
        calls.append((snapshot, requested_order_id))
        return original(snapshot, requested_order_id)

    market.resolve_partial_order = tracked
    app = object.__new__(PaperApplication)
    app._lock = RLock()
    app._fill_diagnostics_lock = RLock()
    app._fill_errors = {}
    app._evidence_backoff = EvidenceBackoff()
    app._pending_fill_evidence = {}
    app._runtime = _Runtime(ledger)
    app._event_resolver = market
    app._spec = SimpleNamespace(paper_fill_ready=True)
    app._activity = RuntimeActivity()

    with pytest.raises(_ConfirmResultUnknown):
        app._process_pending_fills()
    app._process_pending_fills()

    after = ledger.snapshot()
    order_after = after["orders"][order_id]
    assert len(calls) == 1
    assert calls[0][1] == order_id
    assert app._runtime.reads[0] is calls[0][0]
    assert order_after["state"] == "PARTIALLY_FILLED"
    assert order_after["fill_progress"]["filled_quantity"] == 100
    assert len(order_after["fill_progress"]["fills"]) == 1
    assert len(app._runtime.confirm_keys) == 2
    assert app._runtime.confirm_keys[0] == app._runtime.confirm_keys[1]
    assert provider.calls == 1


def test_application_keeps_unregistered_partial_source_not_ready_without_fetch(
    tmp_path,
):
    clock = _Clock()
    _policy_value, ledger, (order_id,) = _accepted_orders(tmp_path, clock)
    order = ledger.snapshot()["orders"][order_id]
    provider = _Provider(())
    provider.rows = (_row(order, provider),)
    market = _market(provider, clock)
    assert market.partial_simulation_closeout_contract() is None
    app = object.__new__(PaperApplication)
    app._lock = RLock()
    app._fill_diagnostics_lock = RLock()
    app._fill_errors = {}
    app._evidence_backoff = EvidenceBackoff()
    app._pending_fill_evidence = {}
    app._runtime = _Runtime(ledger)
    app._event_resolver = market
    app._spec = SimpleNamespace(paper_fill_ready=True)
    app._activity = RuntimeActivity()

    app._process_pending_fills()

    assert app._fill_errors[order_id] == "PAPER_FILL_NOT_READY"
    assert provider.calls == 0
    assert app._runtime.confirm_keys == []
