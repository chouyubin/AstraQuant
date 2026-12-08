"""Independent offline checks for the /7 minute-source consumer boundary."""
from datetime import datetime, timedelta
import hashlib
import json
from pathlib import Path
import sqlite3
from types import MappingProxyType

import pytest

import aq_next.data.paper_market_data as paper_market_data
import aq_next.execution.ashare_market_rules as market_rules_module
import aq_next.execution.coordinator as coordinator_module
import aq_next.execution.paper_default_policy as policy_module
import aq_next.paper_application as application_module
import aq_next.persistence.ledger as ledger_module
from aq_next.data.paper_market_data import (
    PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID,
    ObservedPaperMarketData,
    PaperMarketDataError,
)
from aq_next.execution.ashare_market_rules import (
    continuous_minute_bar_opportunity,
    validate_continuous_minute_bar,
)
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT
from aq_next.execution.paper_default_policy import (
    paper_default_policy_from_config,
    paper_default_policy_from_manifest,
    paper_default_policy_from_registered_sources,
)
from aq_next.persistence.ledger import (
    ClockReading,
    LedgerError,
    ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID,
    PAPER_CONTINUOUS_BAR_RULE_VERSION,
    PAPER_MINUTE_PARTICIPATION,
    PAPER_PARTIAL_FILL,
    PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
    PaperLedgerStore,
)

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
POLICY_ID = "partial-market-consumer-v7@1"
CALENDAR_ID = "partial-market-consumer-v7-calendar@1"
SOURCE_A = "CONTROLLED_V7_SOURCE_A/1"
SOURCE_B = "CONTROLLED_V7_SOURCE_B/1"


def _at(value: str) -> datetime:
    return datetime.fromisoformat(f"{DAY}T{value}+08:00")


class _Clock:
    def __init__(self, value="14:54:00"):
        self.value = _at(value)

    def set(self, value):
        self.value = _at(value)

    def __call__(self):
        return ClockReading(self.value, self.value, "CONTROLLED_V7_CLOCK")

    def commit_reading(self):
        return self()


def _policy(provider_ids=(SOURCE_A, SOURCE_B)):
    config = dict(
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
    if provider_ids is not None:
        config["minute_bar_source_provider_contract_ids"] = tuple(provider_ids)
    return paper_default_policy_from_config(**config)


class _Provider:
    provider_id = "CONTROLLED_V7_SOURCE_A"
    provider_contract_id = SOURCE_A

    def __init__(self, rows=()):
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

    def minute_bar_source_contract(self):
        return {
            "contract_id": "AQN-PAPER-MINUTE-BAR-SHARE/1",
            "provider_contract_id": self.provider_contract_id,
            "phase_contract_id": PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID,
            "volume_unit": "SHARE",
            "price_basis": "RAW",
            "timestamp_basis": "END",
            "interval_seconds": 60,
            "rule_version": PAPER_CONTINUOUS_BAR_RULE_VERSION,
        }

    def fetch_intraday(self, *_args, **_kwargs):
        self.calls += 1
        return self.rows


class _ProviderB(_Provider):
    provider_id = "CONTROLLED_V7_SOURCE_B"
    provider_contract_id = SOURCE_B


class _ProviderC(_Provider):
    provider_id = "CONTROLLED_V7_SOURCE_C"
    provider_contract_id = "CONTROLLED_V7_SOURCE_C/1"


def _register(monkeypatch, *providers):
    monkeypatch.setattr(
        paper_market_data,
        "_REGISTERED_PARTIAL_SOURCE_PROVIDERS",
        MappingProxyType({
            type(provider): (provider.provider_id, provider.provider_contract_id)
            for provider in providers
        }),
    )


def _row(order, provider, *, start="14:56:00", end="14:57:00", volume=1000, **overrides):
    end_at = f"{DAY}T{end}+08:00"
    row = {
        "instrument_id": order["terms"]["instrument_id"],
        "target_date": order["terms"]["target_date"],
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
        "phase_contract_id": PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID,
        "source_rule_version": PAPER_CONTINUOUS_BAR_RULE_VERSION,
    }
    row.update(overrides)
    return row


def _accepted_orders(tmp_path: Path, monkeypatch, clock: _Clock, *, count=1):
    provider = _Provider()
    provider_b = _ProviderB()
    _register(monkeypatch, provider, provider_b)
    policy = _policy()
    calendar = (DAY, "2026-09-28")
    ledger_path = tmp_path / "ledger-v7.sqlite3"
    ledger = PaperLedgerStore(
        ledger_path, profile_lease=_lease_support.for_path(ledger_path), policies={policy.policy_id: policy},
        calendars={CALENDAR_ID: calendar}, clock=clock,
    )
    ledger.initialize("partial-market-consumer-v7-account", "100000.00", origin="PAPER_DEFAULT")
    bound = ledger.bind_execution_policy(
        "bind-v7", ledger.snapshot()["version"],
        policy=policy, calendar_id=CALENDAR_ID, calendar_days=calendar,
    )
    ledger.control("resume-v7", bound["version"], "resume")
    coordinator = PaperCoordinator(ledger, tmp_path / "jobs-v7.sqlite3", profile_lease=ledger.profile_lease)
    order_ids = []
    for index in range(count):
        receipt = coordinator.submit_manual_order(
            command_key=f"manual-v7-{index}", instrument_id=SYMBOL,
            side="BUY", quantity=200, limit_price="10.00", target_date=DAY,
            policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        )
        assert receipt["state"] == "ACCEPTED"
        order_ids.append(receipt["order_id"])
    return policy, ledger, tuple(order_ids), calendar, ledger_path


def _market(provider, clock):
    market = ObservedPaperMarketData((SYMBOL,), clock)
    market.provider = provider
    return market


def test_pytest_process_imports_the_six_workspace_sources():
    root = Path(__file__).resolve().parents[1]
    modules = (
        policy_module, ledger_module, paper_market_data, market_rules_module,
        coordinator_module, application_module,
    )
    expected = {
        "paper_default_policy.py", "ledger.py", "paper_market_data.py",
        "ashare_market_rules.py", "coordinator.py", "paper_application.py",
    }
    actual = {Path(module.__file__).resolve().name for module in modules}
    assert actual == expected
    assert all(Path(module.__file__).resolve().is_relative_to(root / "src" / "aq_next")
               for module in modules)


def test_v7_static_manifest_restore_does_not_consult_current_registry(monkeypatch):
    policy = _policy((SOURCE_B, SOURCE_A))
    manifest = policy.manifest()
    assert manifest["implementation"] == "paper-default-policy/7"
    assert manifest["execution_timing"]["sessions"][-1] == {
        "start": "13:00:00", "end": "15:00:00",
    }
    assert manifest["minute_bar_source"] == {
        "contract_id": "AQN-PAPER-MINUTE-BAR-SHARE/1",
        "provider_contract_ids": [SOURCE_B, SOURCE_A],
        "phase_contract_id": PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID,
        "volume_unit": "SHARE", "price_basis": "RAW",
        "timestamp_basis": "END", "interval_seconds": 60,
        "rule_version": PAPER_CONTINUOUS_BAR_RULE_VERSION,
    }
    assert manifest["minute_bar_source"]["provider_contract_ids"] == [SOURCE_B, SOURCE_A]

    active_provider = _Provider()
    _register(monkeypatch, active_provider)
    resolver = _market(active_provider, _Clock())
    assert application_module._partial_resolver_contract_ready(resolver, manifest)
    _register(monkeypatch)
    assert not application_module._partial_resolver_contract_ready(resolver, manifest)

    _register(monkeypatch, active_provider)
    issued = paper_default_policy_from_registered_sources(
        policy_id=POLICY_ID, known_at=f"{DAY}T00:00:00+08:00",
        instruments=(SYMBOL,), lower="0.01", upper="100000.00",
        max_position_lots=8, max_cash_fraction="1.00",
        simulation_closeout_policy_id=PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
        max_order_quantity=100_000, partial_fill_policy_id=PAPER_PARTIAL_FILL,
        capacity_policy_id=PAPER_MINUTE_PARTICIPATION, participation_rate="0.10",
        fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    )
    assert issued.manifest()["minute_bar_source"]["provider_contract_ids"] == [SOURCE_A]

    _register(monkeypatch)
    persisted_manifest = json.loads(json.dumps(manifest, ensure_ascii=False))
    restored = paper_default_policy_from_manifest(persisted_manifest)
    assert json.dumps(restored.manifest(), ensure_ascii=False, sort_keys=True) == json.dumps(
        persisted_manifest, ensure_ascii=False, sort_keys=True,
    )
    missing_source = json.loads(json.dumps(persisted_manifest))
    missing_source.pop("minute_bar_source")
    with pytest.raises(LedgerError) as caught:
        paper_default_policy_from_manifest(missing_source)
    assert caught.value.code == "PAPER_DEFAULT_POLICY_MANIFEST_INVALID"
    with pytest.raises(LedgerError) as caught:
        paper_default_policy_from_registered_sources(
            policy_id=POLICY_ID, known_at=f"{DAY}T00:00:00+08:00",
            instruments=(SYMBOL,), simulation_closeout_policy_id=PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
            quantity_contract_id=A_SHARE_QUANTITY_CONTRACT, max_order_quantity=100_000,
            partial_fill_policy_id=PAPER_PARTIAL_FILL,
            capacity_policy_id=PAPER_MINUTE_PARTICIPATION, participation_rate="0.10",
            fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        )
    assert caught.value.code == "PAPER_PARTIAL_SOURCE_NOT_READY"


def test_v7_adds_only_source_binding_and_leaves_v2_through_v6_manifests_unchanged():
    v7 = _policy().manifest()
    v6 = _policy(None).manifest()
    v7_without_source = json.loads(json.dumps(v7, ensure_ascii=False))
    v7_without_source.pop("minute_bar_source")
    v7_without_source["implementation"] = "paper-default-policy/6"
    assert json.dumps(v7_without_source, sort_keys=True) == json.dumps(
        json.loads(json.dumps(v6, ensure_ascii=False)), sort_keys=True,
    )

    common = dict(
        policy_id=POLICY_ID,
        known_at=f"{DAY}T00:00:00+08:00",
        instruments=(SYMBOL,), lower="0.01", upper="100000.00",
        max_position_lots=8, max_cash_fraction="1.00",
    )
    legacy_manifests = [
        paper_default_policy_from_config(**common).manifest(),
        paper_default_policy_from_config(
            **common, simulation_closeout_policy_id="PAPER_SIMULATED_COMMIT_DEADLINE@1",
        ).manifest(),
        paper_default_policy_from_config(
            **common, simulation_closeout_policy_id="PAPER_SIMULATED_COMMIT_DEADLINE@2",
        ).manifest(),
        paper_default_policy_from_config(
            **common, quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
            max_order_quantity=100_000,
        ).manifest(),
    ]
    assert [manifest["implementation"] for manifest in legacy_manifests] == [
        "paper-default-policy/2", "paper-default-policy/3",
        "paper-default-policy/4", "paper-default-policy/5",
    ]
    assert all("minute_bar_source" not in manifest for manifest in legacy_manifests)


def test_continuous_bar_and_opportunity_share_strict_whole_interval_rules():
    common = dict(
        target_date=DAY,
        occurred_at=f"{DAY}T14:57:00+08:00",
        source_quote_time=f"{DAY}T14:57:00+08:00",
        available_at=f"{DAY}T14:57:01+08:00",
        accepted_at=f"{DAY}T14:55:00+08:00",
        freeze_at=f"{DAY}T15:00:00+08:00",
        phase_contract_id=PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID,
        rule_version=PAPER_CONTINUOUS_BAR_RULE_VERSION,
        volume_unit="SHARE", price_basis="RAW", timestamp_basis="END",
        interval_seconds=60,
    )
    assert validate_continuous_minute_bar(
        **common, bar_start=f"{DAY}T14:56:00+08:00", bar_end=f"{DAY}T14:57:00+08:00",
    ) == (_at("14:56:00"), _at("14:57:00"))
    opportunity = continuous_minute_bar_opportunity(
        f"{DAY}T14:55:00+08:00", f"{DAY}T15:00:00+08:00", DAY,
    )
    assert opportunity.last_start == _at("14:56:00")
    assert opportunity.last_end == _at("14:57:00")

    with pytest.raises(LedgerError) as caught:
        validate_continuous_minute_bar(
            **{**common, "occurred_at": f"{DAY}T14:58:00+08:00",
               "source_quote_time": f"{DAY}T14:58:00+08:00",
               "available_at": f"{DAY}T14:58:01+08:00"},
            bar_start=f"{DAY}T14:57:00+08:00", bar_end=f"{DAY}T14:58:00+08:00",
        )
    assert caught.value.code == "CONTINUOUS_BAR_PHASE_INVALID"
    with pytest.raises(LedgerError) as caught:
        continuous_minute_bar_opportunity(
            f"{DAY}T14:56:00+08:00", f"{DAY}T15:00:00+08:00", DAY,
        )
    assert caught.value.code == "NO_PARTIAL_REFERENCE_OPPORTUNITY"

    # The 14:56–14:57 bar is excluded when expiry equals its end, but remains
    # the last eligible bar when expiry is strictly later.
    with pytest.raises(LedgerError) as caught:
        continuous_minute_bar_opportunity(
            f"{DAY}T14:55:00+08:00", f"{DAY}T14:57:00+08:00", DAY,
        )
    assert caught.value.code == "NO_PARTIAL_REFERENCE_OPPORTUNITY"
    inclusive = continuous_minute_bar_opportunity(
        f"{DAY}T14:55:00+08:00", f"{DAY}T14:57:01+08:00", DAY,
    )
    assert inclusive.last_start == _at("14:56:00")
    assert inclusive.last_end == _at("14:57:00")


def test_v7_final_bar_source_dispatch_and_disabled_registry_recovery(tmp_path, monkeypatch):
    clock = _Clock()
    policy, ledger, (order_id,), calendar, ledger_path = _accepted_orders(
        tmp_path, monkeypatch, clock,
    )
    order = ledger.snapshot()["orders"][order_id]
    provider = _Provider((_row(order, _Provider()),))
    _register(monkeypatch, provider)
    clock.set("14:58:05")
    market = _market(provider, clock)
    event = market.resolve_partial_order(ledger.snapshot(), order_id)
    assert event["occurred_at"] == f"{DAY}T14:57:00+08:00"
    assert event["phase_contract_id"] == PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID
    assert event["source_rule_version"] == PAPER_CONTINUOUS_BAR_RULE_VERSION
    assert event["simulation_quantity"] == 100
    receipt = ledger.confirm(
        "confirm-v7", ledger.snapshot()["version"], order_id, event,
    )
    assert receipt["state"] == "PARTIALLY_FILLED"
    assert receipt["result"]["fill_quantity"] == 100

    _register(monkeypatch)
    restored = PaperLedgerStore(
        ledger_path, profile_lease=_lease_support.for_path(ledger_path), policies={policy.policy_id: policy},
        calendars={CALENDAR_ID: calendar}, clock=clock,
    )
    state = restored.snapshot()
    assert state["orders"][order_id]["fill_progress"]["filled_quantity"] == 100
    with pytest.raises(PaperMarketDataError) as caught:
        market.resolve_partial_order(state, order_id)
    assert caught.value.code == "PAPER_PARTIAL_SOURCE_NOT_READY"
    cancelled = restored.cancel("cancel-after-disable", state["version"], order_id)
    assert cancelled["state"] == "CANCELLED"


def test_v7_revoked_source_blocks_confirm_without_blocking_cancel(tmp_path, monkeypatch):
    clock = _Clock()
    policy, ledger, (order_id,), _calendar, _ledger_path = _accepted_orders(
        tmp_path, monkeypatch, clock,
    )
    order = ledger.snapshot()["orders"][order_id]
    provider = _Provider((_row(order, _Provider()),))
    _register(monkeypatch, provider)
    clock.set("14:58:05")
    event = _market(provider, clock).resolve_partial_order(ledger.snapshot(), order_id)
    before = ledger.snapshot()

    _register(monkeypatch)
    with pytest.raises(LedgerError) as caught:
        ledger.confirm(
            "confirm-revoked-v7", before["version"], order_id, event,
        )
    assert caught.value.code == "PAPER_PARTIAL_SOURCE_NOT_READY"
    after = ledger.snapshot()
    assert after["version"] == before["version"]
    assert after["orders"][order_id] == before["orders"][order_id]
    cancelled = ledger.cancel("cancel-revoked-v7", after["version"], order_id)
    assert cancelled["state"] == "CANCELLED"


def test_v7_provider_event_contract_and_phase_must_match(tmp_path, monkeypatch):
    clock = _Clock()
    policy, ledger, (order_id,), _calendar, _ledger_path = _accepted_orders(
        tmp_path, monkeypatch, clock,
    )
    order = ledger.snapshot()["orders"][order_id]
    wrong_phase = _Provider((
        _row(
            order, _Provider(), start="14:57:00", end="14:58:00",
        ),
    ))
    _register(monkeypatch, wrong_phase)
    clock.set("14:58:05")
    with pytest.raises(PaperMarketDataError) as caught:
        _market(wrong_phase, clock).resolve_partial_order(ledger.snapshot(), order_id)
    assert caught.value.code == "PAPER_PARTIAL_SOURCE_EVIDENCE_INVALID"

    wrong_contract = _Provider((
        _row(order, _Provider(), phase_contract_id="CALL_AUCTION/1"),
    ))
    _register(monkeypatch, wrong_contract)
    with pytest.raises(PaperMarketDataError) as caught:
        _market(wrong_contract, clock).resolve_partial_order(ledger.snapshot(), order_id)
    assert caught.value.code == "PAPER_PARTIAL_SOURCE_EVIDENCE_NOT_READY"


def test_v7_unknown_provider_is_not_authorized_by_accepted_manifest(tmp_path, monkeypatch):
    clock = _Clock()
    _policy_value, ledger, (order_id,), _calendar, _ledger_path = _accepted_orders(
        tmp_path, monkeypatch, clock,
    )
    order = ledger.snapshot()["orders"][order_id]
    unknown = _ProviderC((_row(order, _ProviderC()),))
    _register(monkeypatch, unknown)
    clock.set("14:58:05")
    with pytest.raises(PaperMarketDataError) as caught:
        _market(unknown, clock).resolve_partial_order(ledger.snapshot(), order_id)
    assert caught.value.code == "PAPER_PARTIAL_SOURCE_NOT_READY"
    assert ledger.snapshot()["orders"][order_id]["fill_progress"]["event_observations"] == []


def test_v7_zero_volume_is_observed_but_empty_rows_are_not_success(tmp_path, monkeypatch):
    clock = _Clock()
    policy, ledger, (order_id,), calendar, ledger_path = _accepted_orders(
        tmp_path, monkeypatch, clock,
    )
    order = ledger.snapshot()["orders"][order_id]
    provider = _Provider((_row(order, _Provider(), volume=0),))
    _register(monkeypatch, provider)
    clock.set("14:58:05")
    market = _market(provider, clock)
    event = market.resolve_partial_order(ledger.snapshot(), order_id)
    assert event["kind"] == "EVENT"
    assert event["source_volume"] == 0
    assert event["simulation_quantity"] == 0
    result = ledger.confirm(
        "confirm-zero-volume-v7", ledger.snapshot()["version"], order_id, event,
    )
    assert result["state"] == "ACCEPTED"
    assert result["result"]["reason"] == "SIMULATION_CAPACITY_ZERO"
    reopened = PaperLedgerStore(
        ledger_path, profile_lease=_lease_support.for_path(ledger_path), policies={policy.policy_id: policy},
        calendars={CALENDAR_ID: calendar}, clock=clock,
    )
    observations = reopened.snapshot()["orders"][order_id]["fill_progress"]["event_observations"]
    assert len(observations) == 1
    assert observations[0]["raw_facts"]["source_volume"] == 0

    empty = _Provider(())
    _register(monkeypatch, empty)
    assert _market(empty, clock).resolve_partial_order(reopened.snapshot(), order_id) is None
    with pytest.raises(LedgerError) as caught:
        reopened.confirm(
            "confirm-empty-v7", reopened.snapshot()["version"], order_id,
            {"kind": "NO_EVENT", "origin": "OBSERVED_FREE"},
        )
    assert caught.value.code in {
        "MINUTE_BAR_SOURCE_EVIDENCE_INVALID", "PAPER_DEFAULT_EVENT_NOT_PROVEN",
    }


def test_v7_acceptance_requires_time_for_a_full_1456_to_1457_bar(tmp_path, monkeypatch):
    clock = _Clock("14:55:59")
    _register(monkeypatch, _Provider(), _ProviderB())
    _policy_value, ledger, (order_id,), _calendar, _ledger_path = _accepted_orders(
        tmp_path, monkeypatch, clock,
    )
    order = ledger.snapshot()["orders"][order_id]
    assert order["accepted_at"] == f"{DAY}T14:55:59+08:00"
    assert order["freeze_at"] == f"{DAY}T15:00:00+08:00"

    late_dir = tmp_path / "late-accept"
    late_dir.mkdir()
    late_clock = _Clock("14:56:00")
    _register(monkeypatch, _Provider(), _ProviderB())
    with pytest.raises(LedgerError) as caught:
        _accepted_orders(late_dir, monkeypatch, late_clock)
    assert caught.value.code == "NO_PARTIAL_REFERENCE_OPPORTUNITY"


def test_v7_pending_accept_null_timestamp_is_exactly_scoped(tmp_path, monkeypatch):
    clock = _Clock()
    policy, ledger, (order_id,), _calendar, ledger_path = _accepted_orders(
        tmp_path, monkeypatch, clock,
    )
    settled = ledger.snapshot()
    state_without_accept_time = json.loads(json.dumps(settled))
    state_without_accept_time["orders"][order_id]["accepted_at"] = None
    with pytest.raises(LedgerError) as caught:
        PaperLedgerStore._verify_partial_fill_history(state_without_accept_time, {})
    assert caught.value.code == "MINUTE_BAR_SOURCE_OPPORTUNITY_HISTORY_INVALID"

    commands = {}
    with sqlite3.connect(ledger_path) as db:
        for key, body, result in db.execute("SELECT key,body,result FROM commands"):
            commands[key] = (body, result)
    acceptance = None
    for key, (body, _result) in commands.items():
        request = json.loads(body)
        payload = request.get("payload", {})
        if payload.get("action") == "ACCEPT" and (
            "O-" + hashlib.sha256(key.encode()).hexdigest()[:24]
        ) == order_id:
            acceptance = key
            break
    assert acceptance is not None

    matching_pending = json.loads(json.dumps(state_without_accept_time))
    matching_pending["pending_commit"] = {"key": acceptance, "before_state": {}}
    PaperLedgerStore._verify_partial_fill_history(matching_pending, commands)

    acceptance_body, acceptance_result = commands[acceptance]
    tampered_request = json.loads(acceptance_body)
    tampered_request["payload"]["terms"]["limit_price"] = "10.01"
    tampered_commands = dict(commands)
    tampered_commands[acceptance] = (
        json.dumps(tampered_request), acceptance_result,
    )
    with pytest.raises(LedgerError) as caught:
        PaperLedgerStore._verify_partial_fill_history(matching_pending, tampered_commands)
    assert caught.value.code == "MINUTE_BAR_SOURCE_OPPORTUNITY_HISTORY_INVALID"

    mismatched_pending = json.loads(json.dumps(state_without_accept_time))
    mismatched_pending["pending_commit"] = {
        "key": "unrelated-command", "before_state": {},
    }
    with pytest.raises(LedgerError) as caught:
        PaperLedgerStore._verify_partial_fill_history(mismatched_pending, commands)
    assert caught.value.code == "MINUTE_BAR_SOURCE_OPPORTUNITY_HISTORY_INVALID"


def test_v7_cross_provider_retrievals_share_one_physical_capacity(tmp_path, monkeypatch):
    clock = _Clock()
    _policy_value, ledger, order_ids, _calendar, _ledger_path = _accepted_orders(
        tmp_path, monkeypatch, clock, count=2,
    )
    snapshot = ledger.snapshot()
    order_a, order_b = (snapshot["orders"][item] for item in order_ids)
    provider_a = _Provider((_row(order_a, _Provider()),))
    provider_b = _ProviderB((_row(order_b, _ProviderB()),))
    _register(monkeypatch, provider_a, provider_b)
    clock.set("14:58:05")
    event_a = _market(provider_a, clock).resolve_partial_order(snapshot, order_ids[0])
    event_b = _market(provider_b, clock).resolve_partial_order(snapshot, order_ids[1])
    assert event_a["simulation_quantity"] == event_b["simulation_quantity"] == 100
    assert event_a["source_quote_hash"] != event_b["source_quote_hash"]

    first = ledger.confirm(
        "confirm-v7-a", ledger.snapshot()["version"], order_ids[0], event_a,
    )
    second = ledger.confirm(
        "confirm-v7-b", ledger.snapshot()["version"], order_ids[1], event_b,
    )
    assert first["result"]["fill_quantity"] == 100
    assert second["result"]["fill_quantity"] == 0
    assert second["result"]["reason"] == "BAR_CAPACITY_EXHAUSTED"
