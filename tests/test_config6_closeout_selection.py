"""Controlled runtime checks for the CONFIG6 partial-closeout selection."""
from dataclasses import replace
from datetime import datetime, timedelta
import hashlib
import json
from types import MappingProxyType

import pytest

import aq_next.data.paper_market_data as paper_market_data
from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.paper_phase_evidence import (
    PHASE_ORDER_SELECTION_PREPARATION_REQUEST_SCHEMA,
    PhaseOrderSelectionPreparationRequest,
)
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT
from aq_next.execution.paper_default_policy import (
    paper_default_policy_from_config,
    paper_default_policy_from_manifest,
)
from aq_next.paper_application import _replacement_terms
from aq_next.runtime import _expiration_receipt_matches_current_order
from aq_next.persistence.ledger import (
    ClockReading,
    INTRADAY_MARKET_EVENT_TIMING,
    LedgerError,
    ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    OrderTerms,
    PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID,
    PAPER_CONTINUOUS_BAR_RULE_VERSION,
    PAPER_MINUTE_PARTICIPATION,
    PAPER_PARTIAL_FILL,
    PAPER_SIMULATED_COMMIT_DEADLINE,
    PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
    PAPER_SIMULATION_REFERENCE_SECONDS,
    PAPER_SIMULATION_SETTLE_SECONDS,
    PaperLedgerStore,
    canonical,
    simulation_closeout_settle_by,
)
from aq_next.research.decision_pipeline import ResearchIntent

import _lease_support
import test_paper_phase_continuous_consumer_v1 as phase_continuous_fixture
import test_paper_phase_order_v2_consumer as phase_order_fixture
import test_paper_phase_selection_source as phase_selection_fixture


DAY = "2026-09-25"
SYMBOL = "688001.SH"
CALENDAR_ID = "config6-closeout-calendar@1"
SOURCE_ID = "CONTROLLED_C66_MINUTE_SOURCE/1"


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


class _Clock:
    def __init__(self, value="14:55:59"):
        self.value = datetime.fromisoformat(f"{DAY}T{value}+08:00")

    def set(self, value):
        self.value = datetime.fromisoformat(f"{DAY}T{value}+08:00")

    def __call__(self):
        return ClockReading(self.value, self.value, "CONTROLLED_C66_CLOCK")

    def commit_reading(self):
        return self()


class _Provider:
    provider_id = "CONTROLLED_C66_MINUTE_SOURCE"
    provider_contract_id = SOURCE_ID

    def __init__(self):
        self.rows = ()

    def partial_bar_evidence_contract(self):
        return {
            "source_evidence_contract_id": paper_market_data.PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID,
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
        return self.rows


def _register(monkeypatch, provider):
    monkeypatch.setattr(
        paper_market_data,
        "_REGISTERED_PARTIAL_SOURCE_PROVIDERS",
        MappingProxyType({type(provider): (provider.provider_id, provider.provider_contract_id)}),
    )


def _policy(policy_id, selected_closeout):
    return paper_default_policy_from_config(
        policy_id=policy_id,
        known_at=f"{DAY}T00:00:00+08:00",
        instruments=(SYMBOL,),
        lower="0.01",
        upper="100000.00",
        max_position_lots=8,
        max_cash_fraction="1.00",
        simulation_closeout_policy_id=selected_closeout,
        quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
        max_order_quantity=100_000,
        partial_fill_policy_id=PAPER_PARTIAL_FILL,
        capacity_policy_id=PAPER_MINUTE_PARTICIPATION,
        participation_rate="0.10",
        fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        minute_bar_source_provider_contract_ids=(SOURCE_ID,),
    )


def _open_case(tmp_path, provider, name, selected_closeout, *, clock=None):
    clock = clock or _Clock()
    policy = _policy(f"config6-closeout-{name}@1", selected_closeout)
    calendar = (DAY, "2026-09-28")
    ledger_path = tmp_path / f"{name}.sqlite3"
    lease = _lease_support.for_path(ledger_path)
    ledger = PaperLedgerStore(
        ledger_path,
        profile_lease=lease,
        policies={policy.policy_id: policy},
        calendars={CALENDAR_ID: calendar},
        clock=clock,
    )
    ledger.initialize(f"config6-closeout-account-{name}", "100000.00", origin="PAPER_DEFAULT")
    bound = ledger.bind_execution_policy(
        f"bind-{name}", ledger.snapshot()["version"],
        policy=policy, calendar_id=CALENDAR_ID, calendar_days=calendar,
    )
    ledger.control(f"resume-{name}", bound["version"], "resume")
    coordinator = PaperCoordinator(
        ledger, tmp_path / f"jobs-{name}.sqlite3", profile_lease=lease,
    )
    return clock, policy, ledger, coordinator, lease, calendar, ledger_path


def _accept(coordinator, name):
    policy_id = next(iter(coordinator.ledger.policies))
    return coordinator.submit_manual_order(
        command_key=f"manual-{name}", instrument_id=SYMBOL,
        side="BUY", quantity=200, limit_price="10.00", target_date=DAY,
        policy_id=policy_id, calendar_id=CALENDAR_ID,
    )


def _set_bar(provider, order):
    provider.rows = ({
        "instrument_id": order["terms"]["instrument_id"],
        "target_date": order["terms"]["target_date"],
        "bar_start": f"{DAY}T14:56:00+08:00",
        "bar_end": f"{DAY}T14:57:00+08:00",
        "event_time": f"{DAY}T14:57:00+08:00",
        "bar_timestamp_basis": "END",
        "reference_interval_seconds": 60,
        "source_quote_time": f"{DAY}T14:57:00+08:00",
        "source_volume": 1000,
        "source_volume_unit": "SHARE",
        "close": "10.00",
        "price_basis": "RAW",
        "source_provider": provider.provider_id,
        "source_evidence_contract_id": paper_market_data.PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID,
        "source_provider_contract_id": provider.provider_contract_id,
        "phase_contract_id": PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID,
        "source_rule_version": PAPER_CONTINUOUS_BAR_RULE_VERSION,
    },)


def _resolve(provider, clock, ledger, order_id):
    market = ObservedPaperMarketData((SYMBOL,), clock)
    market.provider = provider
    return market.resolve_partial_order(ledger.snapshot(), order_id)


def _finance_tuple(ledger, receipt, order_id):
    order = ledger.snapshot()["orders"][order_id]
    result = receipt["result"]
    progress = order["fill_progress"]
    return (
        receipt["state"], result["fill_quantity"], result["gross"], result["fees"],
        result["cumulative_gross"], result["cumulative_fees"],
        progress["filled_quantity"], progress["remaining_quantity"],
        ledger.snapshot()["cash"], tuple(
            (lot["quantity"], lot["cost"], lot["sellable_date"])
            for lot in ledger.snapshot()["lots"]
        ),
    )


def test_selected_closeout_controls_original_coordinator_and_ledger_boundary(
    tmp_path, monkeypatch,
):
    provider = _Provider()
    _register(monkeypatch, provider)

    early_clock, early_policy, early_ledger, early_coordinator, lease, calendar, _ = _open_case(
        tmp_path, provider, "window-early", None,
    )
    early_accepted = _accept(early_coordinator, "window-early")
    early_id = early_accepted["order_id"]
    early_order = early_ledger.snapshot()["orders"][early_id]
    early_terms = early_order["terms"]
    assert "selected_closeout_policy_id" in early_terms
    assert early_terms["selected_closeout_policy_id"] is None
    assert early_terms["simulation_closeout_policy_id"] == PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
    assert early_terms["fill_policy_id"] == PAPER_PARTIAL_FILL
    assert early_terms["settle_by"] == early_order["freeze_at"]
    assert early_policy.manifest()["simulation_closeout"]["settle_after_seconds"] == PAPER_SIMULATION_SETTLE_SECONDS

    provider.rows = ()
    early_clock.set("14:59:30")
    _set_bar(provider, early_order)
    early_event = _resolve(provider, early_clock, early_ledger, early_id)
    assert early_event["occurred_at"] == f"{DAY}T14:57:00+08:00"
    assert early_event["available_at"] == f"{DAY}T14:59:30+08:00"
    early_receipt = early_ledger.confirm(
        "confirm-window-early", early_ledger.snapshot()["version"], early_id, early_event,
    )
    assert early_receipt["state"] == "PARTIALLY_FILLED"

    late_clock, late_policy, late_ledger, late_coordinator, _, _, late_path = _open_case(
        tmp_path, provider, "after-window", PAPER_SIMULATED_COMMIT_DEADLINE,
    )
    late_accepted = _accept(late_coordinator, "after-window")
    late_id = late_accepted["order_id"]
    late_order = late_ledger.snapshot()["orders"][late_id]
    late_terms = late_order["terms"]
    expected_late_settle = datetime.fromisoformat(late_order["freeze_at"]) + timedelta(
        seconds=PAPER_SIMULATION_SETTLE_SECONDS,
    )
    assert late_terms["selected_closeout_policy_id"] == PAPER_SIMULATED_COMMIT_DEADLINE
    assert late_terms["settle_by"] == expected_late_settle.isoformat()
    assert late_policy.manifest()["simulation_closeout"] == early_policy.manifest()["simulation_closeout"]
    assert late_policy.manifest()["partial_fill"] == early_policy.manifest()["partial_fill"]

    late_clock.set("15:01:30")
    _set_bar(provider, late_order)
    late_event = _resolve(provider, late_clock, late_ledger, late_id)
    assert late_event["occurred_at"] < late_order["freeze_at"]
    assert late_event["available_at"] > late_order["freeze_at"]
    assert late_event["available_at"] < late_terms["settle_by"]
    late_expected_version = late_ledger.snapshot()["version"]
    late_receipt = late_ledger.confirm(
        "confirm-after-window", late_expected_version, late_id, late_event,
    )
    assert late_receipt["state"] == "PARTIALLY_FILLED"
    assert late_receipt["result"]["fill_quantity"] == 100
    assert _finance_tuple(early_ledger, early_receipt, early_id) == _finance_tuple(
        late_ledger, late_receipt, late_id,
    )

    committed = late_ledger.snapshot()
    reopened = PaperLedgerStore(
        late_path,
        profile_lease=lease,
        policies={late_policy.policy_id: late_policy},
        calendars={CALENDAR_ID: calendar},
        clock=late_clock,
    )
    assert reopened.confirm(
        "confirm-after-window", late_expected_version, late_id, late_event,
    ) == late_receipt
    assert reopened.snapshot() == committed


def test_window_evidence_only_rejects_commit_at_freeze_and_missing_selection_tamper(
    tmp_path, monkeypatch,
):
    provider = _Provider()
    _register(monkeypatch, provider)
    clock, policy, ledger, coordinator, lease, calendar, path = _open_case(
        tmp_path, provider, "window-boundary", None,
    )

    raw_plan = coordinator._manual_plan(
        instrument_id=SYMBOL, side="BUY", quantity=200, limit_price="10.00",
        policy_id=policy.policy_id, calendar_id=CALENDAR_ID, target_date=DAY,
    )
    tampered_terms = dict(raw_plan["terms"])
    tampered_terms.pop("selected_closeout_policy_id")
    before_tamper = ledger.snapshot()
    with pytest.raises(LedgerError) as caught:
        ledger.accept(
            "tampered-selection-absent", raw_plan["expected_version"],
            OrderTerms(**tampered_terms),
        )
    assert caught.value.code == "SIMULATION_CLOSEOUT_SELECTION_BINDING_MISMATCH"
    assert ledger.snapshot() == before_tamper

    accepted = _accept(coordinator, "window-boundary")
    order_id = accepted["order_id"]
    order = ledger.snapshot()["orders"][order_id]
    clock.set("14:59:30")
    _set_bar(provider, order)
    event = _resolve(provider, clock, ledger, order_id)
    assert event["available_at"] < order["freeze_at"]
    clock.set("15:00:00")
    before_commit = ledger.snapshot()
    with pytest.raises(LedgerError) as caught:
        ledger.confirm(
            "window-exact-freeze", before_commit["version"], order_id, event,
        )
    assert caught.value.code == "SIMULATION_SETTLE_DEADLINE_REACHED"
    assert ledger.snapshot() == before_commit
    expired = ledger.expire_unfilled(
        "expire-window-exact-freeze", before_commit["version"], order_id,
    )
    assert expired["state"] == "EXPIRED_UNFILLED"
    assert expired["result"]["settle_by"] == order["freeze_at"]
    restored = PaperLedgerStore(
        path, profile_lease=lease, policies={policy.policy_id: policy},
        calendars={CALENDAR_ID: calendar}, clock=clock,
    )
    assert restored.snapshot()["orders"][order_id]["state"] == "EXPIRED_UNFILLED"
    assert _expiration_receipt_matches_current_order(
        restored.snapshot(), order_id, expired,
    )


def test_old_partial_manifest_and_order_keep_absent_selection_and_120_second_deadline():
    policy = _policy("config6-closeout-legacy@1", PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE)
    manifest = policy.manifest()
    assert "selected_closeout_policy_id" not in manifest

    freeze = f"{DAY}T15:00:00+08:00"
    old_terms = OrderTerms(
        instrument_id=SYMBOL, side="BUY", quantity=200, target_date=DAY,
        decision_at=f"{DAY}T14:55:59+08:00", knowledge_cutoff=f"{DAY}T14:55:59+08:00",
        policy_id=policy.policy_id, calendar_id=CALENDAR_ID,
        strategy_id="legacy-partial@1", limit_price="10.00",
        expires_at=freeze, timing_policy_id=INTRADAY_MARKET_EVENT_TIMING,
        market_session_start=f"{DAY}T13:00:00+08:00",
        market_session_end=f"{DAY}T15:00:00+08:00",
        simulation_closeout_policy_id=PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        reference_interval_seconds=PAPER_SIMULATION_REFERENCE_SECONDS,
        settle_by=f"{DAY}T15:02:00+08:00", fill_policy_id=PAPER_PARTIAL_FILL,
    ).persisted()
    assert "selected_closeout_policy_id" not in old_terms
    assert canonical(old_terms) == canonical({
        "instrument_id": SYMBOL,
        "side": "BUY",
        "quantity": 200,
        "target_date": DAY,
        "decision_at": f"{DAY}T14:55:59+08:00",
        "knowledge_cutoff": f"{DAY}T14:55:59+08:00",
        "policy_id": policy.policy_id,
        "calendar_id": CALENDAR_ID,
        "strategy_id": "legacy-partial@1",
        "limit_price": "10.00",
        "expires_at": freeze,
        "timing_policy_id": INTRADAY_MARKET_EVENT_TIMING,
        "market_session_start": f"{DAY}T13:00:00+08:00",
        "market_session_end": f"{DAY}T15:00:00+08:00",
        "simulation_closeout_policy_id": PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        "reference_interval_seconds": PAPER_SIMULATION_REFERENCE_SECONDS,
        "settle_by": f"{DAY}T15:02:00+08:00",
        "fill_policy_id": PAPER_PARTIAL_FILL,
    })
    assert simulation_closeout_settle_by(manifest, freeze).isoformat() == f"{DAY}T15:02:00+08:00"

    replacement = _replacement_terms(old_terms, quantity=200)
    assert "selected_closeout_policy_id" not in replacement.persisted()
    explicit_null = dict(old_terms, selected_closeout_policy_id=None)
    replacement_null = _replacement_terms(explicit_null, quantity=200)
    assert replacement_null.persisted()["selected_closeout_policy_id"] is None


@pytest.mark.parametrize(
    ("selected_closeout", "expected_settle_time"),
    [(None, "09:25:00"), (PAPER_SIMULATED_COMMIT_DEADLINE, "09:27:00")],
)
def test_phase_coordinator_and_ledger_keep_phase_endpoint_with_selected_deadline(
    tmp_path, monkeypatch, selected_closeout, expected_settle_time,
):
    target = phase_order_fixture.TARGET
    monkeypatch.setattr(phase_selection_fixture, "DAY", target)
    monkeypatch.setattr(phase_selection_fixture, "PREVIOUS", "2026-09-11")
    base_policy, block = phase_order_fixture._policy_and_manifest()
    manifest = json.loads(canonical(base_policy.manifest()))
    manifest["selected_closeout_policy_id"] = selected_closeout
    policy = paper_default_policy_from_manifest(manifest)

    clock = _Clock()
    clock.value = datetime.fromisoformat(f"{target}T09:18:00+08:00")
    calendar = (target, "2026-09-15", "2026-09-16")
    ledger_path = tmp_path / f"phase-{expected_settle_time.replace(':', '')}.sqlite3"
    lease = _lease_support.for_path(ledger_path)
    ledger = PaperLedgerStore(
        ledger_path,
        profile_lease=lease,
        policies={policy.policy_id: policy},
        calendars={phase_order_fixture.CALENDAR_ID: calendar},
        clock=clock,
    )
    ledger.initialize("config6-phase-closeout-account", "100000.00", origin="PAPER_DEFAULT")
    bound = ledger.bind_execution_policy(
        f"bind-phase-{expected_settle_time}", ledger.snapshot()["version"],
        policy=policy, calendar_id=phase_order_fixture.CALENDAR_ID,
        calendar_days=calendar,
    )
    ledger.control(f"resume-phase-{expected_settle_time}", bound["version"], "resume")

    preparation = PhaseOrderSelectionPreparationRequest(
        schema_id=PHASE_ORDER_SELECTION_PREPARATION_REQUEST_SCHEMA,
        action_kind="MANUAL",
        account_id=ledger.snapshot()["account_id"],
        order_id=f"phase-closeout-{expected_settle_time}",
        expected_ledger_version=ledger.snapshot()["version"],
        instrument_id="CN.SH.600000",
        target_date=target,
        candidate_phase_id="OPEN_AUCTION",
        order_kind="LIMIT",
        policy_digest=hashlib.sha256(canonical(policy.manifest()).encode()).hexdigest(),
        phase_manifest_digest=block.manifest_digest,
        resources_scope_digest="3" * 64,
    )
    context = phase_selection_fixture._context(preparation, hhmmss="09:18:00")
    context = replace(
        context,
        market_context=replace(context.market_context, clock=clock()),
    )
    registry, _counters, context = phase_selection_fixture._registry(preparation, context)
    prepared = registry.prepare_phase_order_selection_context(preparation)
    coordinator = PaperCoordinator(
        ledger, tmp_path / f"phase-jobs-{expected_settle_time.replace(':', '')}.sqlite3",
        profile_lease=lease,
    )
    plan = coordinator._phase_order_plan(
        instrument_id="600000.SH", side="BUY", quantity=100,
        limit_price="10.00", policy_id=policy.policy_id,
        calendar_id=phase_order_fixture.CALENDAR_ID, target_date=target,
        phase_id="OPEN_AUCTION", prepared_context=prepared, action_kind="MANUAL",
        decision_at=clock.value.isoformat(), knowledge_cutoff=clock.value.isoformat(),
    )
    terms = OrderTerms(**plan["terms"])
    assert terms.expires_at == f"{target}T09:25:00+08:00"
    assert terms.settle_by == f"{target}T{expected_settle_time}+08:00"
    assert terms.selected_closeout_policy_id == selected_closeout
    assert ledger._binding(ledger.snapshot(), terms) is policy
    freeze, _reading, _closeout = ledger._terms(
        terms, ledger.snapshot(), policy.manifest(),
    )
    assert freeze.isoformat() == terms.expires_at


def test_typed_v8_continuous_closeout_selection_commit_expiry_and_cold_replay(
    tmp_path, monkeypatch,
):
    finance_receipts = []
    cases = (
        (None, "15:00:00", "15:00:00"),
        (PAPER_SIMULATED_COMMIT_DEADLINE, "15:02:00", "15:02:00"),
    )
    for index, (selected_closeout, expected_settle, expiry_clock) in enumerate(cases):
        target = phase_continuous_fixture.TARGET
        profile = tmp_path / f"typed-v8-{index}"
        profile.mkdir()
        lease = _lease_support.at(profile)
        base_policy, _block = phase_continuous_fixture._policy_and_phase_block()
        manifest = json.loads(canonical(base_policy.manifest()))
        manifest["selected_closeout_policy_id"] = selected_closeout
        policy = paper_default_policy_from_manifest(manifest)
        clock = phase_continuous_fixture.ControlledClock(f"{target}T13:00:00+08:00")
        calendar = (target, "2026-09-15")
        ledger = PaperLedgerStore(
            profile / "ledger.sqlite3",
            profile_lease=lease,
            policies={policy.policy_id: policy},
            calendars={"calendar@1": calendar},
            clock=clock,
        )
        try:
            ledger.initialize(f"typed-v8-closeout-account-{index}", "100000.00", origin="PAPER_DEFAULT")
            assert ledger.control(f"typed-v8-resume-{index}", 0, "resume")["version"] == 1
            coordinator = PaperCoordinator(
                ledger, profile / "jobs.sqlite3", profile_lease=lease,
                price_resolver=lambda *_args: "10.00",
            )
            coordinator.initialize_storage()
            provider = _Provider()
            provider.provider_contract_id = "minute.v7.contract"
            _register(monkeypatch, provider)
            intent = ResearchIntent(
                task_id=f"typed-v8-closeout-{index}",
                snapshot_id="controlled-phase-snapshot@1",
                strategy_version="controlled-phase@8",
                instrument_id="600000.SH",
                action="BUY",
                rationale="controlled typed continuous closeout path",
                evidence_refs=("controlled.phase.source",),
                counter_evidence=("controlled.no-live-claim",),
                invalidation_conditions=("controlled.fixture-only",),
                expires_at=f"{target}T15:00:00+08:00",
                response_hash="a" * 64,
                model_origin="CONTROLLED_TEST",
                data_origin="OBSERVED_FREE",
            )
            accepted = coordinator.submit_intent(
                intent,
                target_date=target,
                policy_id=policy.policy_id,
                calendar_id="calendar@1",
                expected_version=1,
            )
            order_id = accepted["order_id"]
            order = ledger.snapshot()["orders"][order_id]
            terms = order["terms"]
            expected_settle_by = f"{target}T{expected_settle}+08:00"
            assert terms["selected_closeout_policy_id"] == selected_closeout
            assert terms["expires_at"] == f"{target}T15:00:00+08:00"
            assert terms["settle_by"] == expected_settle_by

            # The original /8 continuous fixture issues a typed resolution;
            # its phase cap can be earlier than the selected order deadline.
            clock.set("14:58:00")
            resolved = phase_continuous_fixture._resolve_empty_registry(
                ledger, clock, order_id,
            )
            raw, request, source_provider, _pre, _post = phase_continuous_fixture.make_evidence(
                resolved.request,
                provider_id="minute.v7",
                event_start=f"{target}T13:01:00+08:00",
                event_end=f"{target}T13:02:00+08:00",
                quantity=500,
            )
            assert request.phase_opportunity_end_at == f"{target}T14:57:00+08:00"
            phase_cap = min(
                datetime.fromisoformat(terms["settle_by"]),
                datetime.fromisoformat(request.phase_opportunity_end_at)
                + timedelta(seconds=PAPER_SIMULATION_SETTLE_SECONDS),
            ).isoformat()
            assert phase_cap == f"{target}T14:59:00+08:00"
            raw["acquired_at"] = f"{target}T14:58:02+08:00"
            refs = raw["source_evidence_refs"]
            pre = phase_continuous_fixture._receipt(
                refs["acquisition_pre_ref"], request,
                f"{target}T14:57:58+08:00", f"{target}T14:57:59+08:00",
                source_provider.provider_contract_id,
            )
            post = phase_continuous_fixture._receipt(
                refs["acquisition_post_ref"], request,
                f"{target}T14:58:01+08:00", f"{target}T14:58:02+08:00",
                source_provider.provider_contract_id,
            )
            evidence = phase_continuous_fixture.validate(
                raw, request, source_provider, pre, post,
            )
            registry = resolved.registry
            capability = object.__new__(phase_continuous_fixture.QualifiedPhaseEvidenceCapability)
            object.__setattr__(capability, "provider_contract_id", source_provider.provider_contract_id)
            object.__setattr__(capability, "request_digest", request.request_digest)
            object.__setattr__(capability, "evidence_digest", evidence.evidence_digest)
            object.__setattr__(capability, "registry_identity", registry._identity)
            source_capability = object.__new__(phase_continuous_fixture.RegisteredPhaseSourceCapability)
            object.__setattr__(source_capability, "provider_id", source_provider.provider_id)
            object.__setattr__(source_capability, "provider_contract_id", source_provider.provider_contract_id)
            object.__setattr__(source_capability, "registry_identity", registry._identity)
            object.__setattr__(source_capability, "_catalog_entry", object())
            object.__setattr__(capability, "_source_capability", source_capability)
            rights = {"active": True}

            def controlled_revalidate(self, candidate, candidate_request):
                if (
                    self is not registry or candidate is not capability
                    or candidate_request is not request
                    or candidate.registry_identity is not registry._identity
                    or not rights["active"]
                    or candidate.evidence_digest != evidence.evidence_digest
                ):
                    raise phase_continuous_fixture.phase.PhaseEvidenceError(
                        "PHASE_CAPABILITY_REVOKED", "controlled",
                    )
                return candidate

            monkeypatch.setattr(
                phase_continuous_fixture.PhaseEvidenceProviderRegistry,
                "revalidate_capability", controlled_revalidate,
            )
            result = phase_continuous_fixture.PhaseEvidenceResult(
                "PRESENT", request.request_digest, evidence, None, capability,
                "CONTROLLED_ONLY_AUTHORITY",
            )
            resolution = phase_continuous_fixture.PhaseOrderResolution(
                schema_id=phase_continuous_fixture.PAPER_PHASE_ORDER_RESOLUTION_SCHEMA_ID,
                order_id=order_id,
                ledger_version=resolved.ledger_version,
                terms_digest=resolved.terms_digest,
                execution_policy_digest=resolved.execution_policy_digest,
                phase_manifest_digest=resolved.phase_manifest_digest,
                request=request,
                result=result,
                registry=registry,
            )
            before_confirm = ledger.snapshot()
            confirmation_key = f"typed-v8-confirm-{index}"
            fill_receipt = ledger.confirm_phase(
                confirmation_key, before_confirm["version"], order_id, resolution,
            )
            assert fill_receipt["state"] == "PARTIALLY_FILLED"
            assert fill_receipt["must_commit_before"] == phase_cap
            assert fill_receipt["result"]["fill_quantity"] == 50
            finance_receipts.append((
                fill_receipt["result"]["fill_quantity"],
                fill_receipt["result"]["gross"],
                fill_receipt["result"]["fees"],
                fill_receipt["result"]["cumulative_gross"],
                fill_receipt["result"]["cumulative_fees"],
            ))

            filled_state = ledger.snapshot()
            rights["active"] = False
            clock.set(expiry_clock)
            expiry_key = f"typed-v8-expire-{index}"
            expiry_receipt = ledger.expire_unfilled(
                expiry_key, filled_state["version"], order_id,
            )
            assert expiry_receipt["state"] == "EXPIRED_PARTIAL"
            expired_state = ledger.snapshot()
            assert expired_state["orders"][order_id]["fill_progress"]["filled_quantity"] == 50
            assert expired_state["orders"][order_id]["fill_progress"]["remaining_quantity"] == 0
            assert expired_state["orders"][order_id]["fill_progress"]["cancelled_quantity"] == (
                terms["quantity"] - 50
            )

            def forbidden_clock():
                raise AssertionError("typed /8 receipt replay must not read the current clock")

            reopened = PaperLedgerStore(
                ledger.path,
                profile_lease=lease,
                policies={policy.policy_id: policy},
                calendars={"calendar@1": calendar},
                clock=forbidden_clock,
            )
            assert reopened.confirm_phase(
                confirmation_key, before_confirm["version"], order_id, resolution,
            ) == fill_receipt
            assert reopened.expire_unfilled(
                expiry_key, filled_state["version"], order_id,
            ) == expiry_receipt
            assert reopened.snapshot() == expired_state
        finally:
            lease.close()

    assert finance_receipts[0] == finance_receipts[1]

