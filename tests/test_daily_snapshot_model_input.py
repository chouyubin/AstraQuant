"""CONTROLLED daily snapshot model-input verification on the original owners.

No production source, model, account, network or credential path is touched:
the EF wire is the shared controlled in-process double behind the original
attempt guard, the SOURCE rights come from the test-only sealed callback
catalog, and the opaque runtime acquisition receipt is minted only by the
original guarded host path.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import fields
from datetime import datetime
from decimal import Decimal
import hashlib
import json
import re
from types import SimpleNamespace

import pytest

import aq_next.data.snapshot_source_evidence as evidence_module
from aq_next.data.akshare_free_market_data import (
    AKSHARE_PROVIDER_ID,
    AKSHARE_TENCENT_CONTRACT_ID,
    AKSHARE_TENCENT_UPSTREAM,
)
from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
from aq_next.data.paper_daily_acquisition import acquire_daily_snapshot_from_runtime
from aq_next.data.paper_daily_source_consumer import (
    DAILY_FACTS_PURPOSE,
    _context,
    _current_rights,
)
from aq_next.data.paper_daily_source_rights import (
    DAILY_MODEL_PURPOSE,
    assert_daily_source_field_scope,
)
from aq_next.data.paper_daily_snapshot_model_input import (
    build_daily_snapshot_model_input_registrations,
)
from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.data.snapshot_model_input import (
    LOCAL_MODEL_INPUT,
    REMOTE_MODEL_INPUT,
    SnapshotModelInputError,
    SnapshotModelInputRegistry,
    SnapshotModelInputRightsEvidence,
    SnapshotModelInputRightsRequest,
    SnapshotModelInputSelection,
    _canonical,
    _select_records,
)
from aq_next.paper_application import PaperApplication
from aq_next.paper_runtime_resources import PaperRuntimeResources

from test_daily_acquisition_receipt import _controlled_host_clock
from test_daily_source_consumer_binding import (  # noqa: F401 - fixture dependency
    daily_source_host,
)
from test_paper_daily_acquisition import (  # noqa: F401 - shared fixture
    MODEL_SOURCE_USE,
    acquisition_case,
)

INSTRUMENT_ID = "CN.SH.600000"
CAPTURE_AT = datetime.fromisoformat("2026-09-21T16:30:00+08:00")
BETWEEN_AVAILABLE_AND_CAPTURE = datetime.fromisoformat("2026-09-21T16:00:00+08:00")
PENDING_USE = "SNAPSHOT_MODEL_INPUT_DAILY_USE_AUTHORIZATION_PENDING"
_SHA256 = re.compile(r"[0-9a-f]{64}")


@pytest.fixture
def daily_model_case(acquisition_case, monkeypatch):
    """One guarded-host acquisition with an opaque runtime receipt."""
    case = acquisition_case
    rights = case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host_clock(case, monkeypatch)
    # The existing synthetic clock now also needs a stable source identity for
    # the host's before/after binding fence. This is not a real NTP observation.
    monkeypatch.setattr(case.clock, "_source", object(), raising=False)
    snapshot = acquire_daily_snapshot_from_runtime(
        case.market, SimpleNamespace(task_key="controlled-daily-model-input"),
    )
    store = case.market._runtime._snapshot_store
    cutoff = snapshot.knowledge_cutoff
    selection = SnapshotModelInputSelection(INSTRUMENT_ID, "MARKET", ("close",), "RAW")
    records, reason = _select_records(snapshot, selection, "close", cutoff, 5)
    assert reason is None and records
    binding_digest = hashlib.sha256(
        b"CONTROLLED-DAILY-MODEL-INPUT-BINDING"
    ).hexdigest()

    def request(
        *,
        knowledge_cutoff=None,
        required_uses=(LOCAL_MODEL_INPUT,),
        domain="MARKET",
        field="close",
        price_basis="RAW",
        binding=None,
    ):
        return SnapshotModelInputRightsRequest(
            snapshot_store=store,
            snapshot=snapshot,
            binding_digest=binding or binding_digest,
            account_id=case.app.spec.account_id,
            configuration_digest=case.app.spec.account_configuration_digest,
            knowledge_cutoff=(knowledge_cutoff or cutoff).isoformat(),
            snapshot_knowledge_cutoff=cutoff.isoformat(),
            instrument_id=INSTRUMENT_ID,
            domain=domain,
            field=field,
            price_basis=price_basis,
            records_json=_canonical(records),
            required_uses=required_uses,
        )

    return SimpleNamespace(
        case=case,
        market=case.market,
        app=case.app,
        clock=case.clock,
        rights=rights,
        snapshot=snapshot,
        store=store,
        cutoff=cutoff,
        selection=selection,
        records=records,
        request=request,
    )


def _verify(registrations, *, provider_id=EFINANCE_PROVIDER_ID):
    registration = next(
        item for item in registrations if item.provider_id == provider_id
    )
    return registration.verify


def _registry_application(case, registrations):
    lease = case.app._profile_lease
    registry = SnapshotModelInputRegistry(
        snapshot_store=case.store,
        profile_lease=lease,
        registrations=registrations,
    )
    resources = object.__new__(PaperRuntimeResources)
    resources.snapshot_store = case.store
    resources.snapshot_model_input_registry = registry
    application = object.__new__(PaperApplication)
    application._profile_lease = lease
    application._runtime = case.app._runtime
    application._runtime_qualification_resources = resources
    application._spec = case.app._spec
    application._account_configuration_digest = case.app._account_configuration_digest
    application._closed = application._closing = False
    return registry, application


def test_pending_use_denial_and_local_approval_never_cover_remote(daily_model_case):
    case = daily_model_case
    # Default approved_uses=() denies every request with one stable code.
    deny = build_daily_snapshot_model_input_registrations(market_owner=case.market)
    with pytest.raises(SnapshotModelInputError, match=PENDING_USE):
        _verify(deny)(case.request(required_uses=(LOCAL_MODEL_INPUT,)))
    with pytest.raises(SnapshotModelInputError, match=PENDING_USE):
        _verify(deny)(case.request(required_uses=(REMOTE_MODEL_INPUT,)))

    local = build_daily_snapshot_model_input_registrations(
        market_owner=case.market,
        approved_uses=(LOCAL_MODEL_INPUT,),
    )
    with pytest.raises(SnapshotModelInputError, match=PENDING_USE):
        _verify(local)(case.request(required_uses=(REMOTE_MODEL_INPUT,)))

    # Both modes are implemented mechanically; only the trusted host chooses
    # which uses to approve, never this module or any source label.
    both = build_daily_snapshot_model_input_registrations(
        market_owner=case.market,
        approved_uses=(REMOTE_MODEL_INPUT, LOCAL_MODEL_INPUT),
    )
    evidence = _verify(both)(case.request(required_uses=(REMOTE_MODEL_INPUT,)))
    assert evidence.allowed_uses == (LOCAL_MODEL_INPUT, REMOTE_MODEL_INPUT)

    with pytest.raises(
        SnapshotModelInputError,
        match="SNAPSHOT_MODEL_INPUT_DAILY_APPROVED_USES_INVALID",
    ):
        build_daily_snapshot_model_input_registrations(
            market_owner=case.market,
            approved_uses=[LOCAL_MODEL_INPUT],
        )


def test_guarded_host_receipt_local_read_returns_exact_raw_values(daily_model_case):
    case = daily_model_case
    registrations = build_daily_snapshot_model_input_registrations(
        market_owner=case.market,
        approved_uses=(LOCAL_MODEL_INPUT,),
    )
    # Both original root containers route to this one daily verifier.
    assert [item.provider_id for item in registrations] == [
        EFINANCE_PROVIDER_ID,
        AKSHARE_PROVIDER_ID,
    ]
    assert len({item.registration_id for item in registrations}) == 2

    # Only test-local resource/application objects are built here; the shared
    # Resources instance is never touched.
    lease = case.app._profile_lease
    registry = SnapshotModelInputRegistry(
        snapshot_store=case.store,
        profile_lease=lease,
        registrations=registrations,
    )
    resources = object.__new__(PaperRuntimeResources)
    resources.snapshot_store = case.store
    resources.snapshot_model_input_registry = registry
    application = object.__new__(PaperApplication)
    application._profile_lease = lease
    application._runtime = case.app._runtime
    application._runtime_qualification_resources = resources
    application._spec = case.app._spec
    application._account_configuration_digest = (
        case.app._account_configuration_digest
    )
    application._closed = application._closing = False

    # The exact owner binding digest the registry itself computes, so the
    # direct verifier sees byte-for-byte the registry's own request identity.
    owner_binding = registry._binding(application)[0]
    request = case.request(binding=owner_binding)
    evidence = _verify(registrations)(request)
    assert type(evidence) is SnapshotModelInputRightsEvidence
    assert evidence.request_digest == request.request_digest
    assert evidence.allowed_uses == (LOCAL_MODEL_INPUT,)
    assert _SHA256.fullmatch(evidence.source_evidence_digest)
    assert _SHA256.fullmatch(evidence.rights_evidence_digest)
    assert evidence.source_evidence_digest != evidence.rights_evidence_digest
    assert [field.name for field in fields(evidence)] == [
        "request_digest",
        "allowed_uses",
        "source_evidence_digest",
        "rights_evidence_digest",
        "rights_generation",
        "revocation_generation",
    ]

    spec = _context(case.market)[1]
    capability = _current_rights(
        case.market, spec, (INSTRUMENT_ID,), purpose=DAILY_MODEL_PURPOSE,
    )
    assert evidence.rights_generation == str(capability.rights_generation)
    assert evidence.revocation_generation == str(capability.revocation_generation)

    # Exact original raw values, units and availability from the cold bytes.
    assert json.loads(request.records_json) == case.records == [
        {
            "value": "10",
            "unit": "CNY_PER_SHARE",
            "trade_date": "2026-09-21",
            "available_at": "2026-09-21T15:05:00+08:00",
            "price_basis": "RAW",
        },
    ]
    assert (
        Decimal(case.records[0]["value"])
        == case.snapshot.raw_prices[0].close
        == Decimal("10")
    )

    # The original registry re-calls this verifier and revalidates dispatch.
    resolution = registry.resolve(
        application=application,
        snapshot_id=case.snapshot.snapshot_id,
        content_hash=case.snapshot.content_hash,
        knowledge_cutoff=case.cutoff,
        snapshot_knowledge_cutoff=case.cutoff,
        selections=(case.selection,),
        required_uses=(LOCAL_MODEL_INPUT,),
    )
    assert resolution.status == "AVAILABLE"
    row = resolution.as_dict()["fields"][0]
    assert row["records"] == case.records
    assert row["rights_evidence"]["registration_id"] == (
        "paper-daily-snapshot-model-input:ef:1"
    )
    assert row["rights_evidence"]["provider_id"] == EFINANCE_PROVIDER_ID
    assert row["rights_evidence"]["request_digest"] == evidence.request_digest
    assert row["rights_evidence"]["allowed_uses"] == [LOCAL_MODEL_INPUT]
    assert row["rights_evidence"]["source_evidence_digest"] == (
        evidence.source_evidence_digest
    )
    assert row["rights_evidence"]["rights_evidence_digest"] == (
        evidence.rights_evidence_digest
    )
    assert resolution.capability is not None
    resolution.capability.revalidate_for_dispatch(
        payload=resolution.as_dict(),
        required_uses=(LOCAL_MODEL_INPUT,),
    )


def test_registry_reuses_one_daily_validation_scope_for_market_fields(daily_model_case, monkeypatch):
    case = daily_model_case
    registrations = build_daily_snapshot_model_input_registrations(
        market_owner=case.market,
        approved_uses=(LOCAL_MODEL_INPUT,),
    )
    registry, application = _registry_application(case, registrations)
    factory = case.market._provider_factories[0]
    original_scope = factory._local_validation_scope
    scope_events = []

    @contextmanager
    def observed_scope():
        scope_events.append("enter")
        try:
            with original_scope():
                yield
        finally:
            scope_events.append("exit")

    monkeypatch.setattr(factory, "_local_validation_scope", observed_scope)
    resolution = registry.resolve(
        application=application,
        snapshot_id=case.snapshot.snapshot_id,
        content_hash=case.snapshot.content_hash,
        knowledge_cutoff=case.cutoff,
        snapshot_knowledge_cutoff=case.cutoff,
        selections=(SnapshotModelInputSelection(
            INSTRUMENT_ID, "MARKET", ("close", "volume"), "RAW",
        ),),
        required_uses=(LOCAL_MODEL_INPUT,),
    )

    assert resolution.status == "AVAILABLE"
    rows = resolution.as_dict()["fields"]
    assert [row["field"] for row in rows] == ["close", "volume"]
    assert all(row["status"] == "AVAILABLE" for row in rows)
    assert all(row["rights_evidence"] is not None for row in rows)
    assert scope_events == ["enter", "exit"]

    resolution.capability.revalidate_for_dispatch(
        payload=resolution.as_dict(), required_uses=(LOCAL_MODEL_INPUT,),
    )
    assert scope_events == ["enter", "exit", "enter", "exit"]


def test_registry_batch_scope_exit_rechecks_saved_revision_and_drops_rights(daily_model_case, monkeypatch):
    case = daily_model_case
    registrations = build_daily_snapshot_model_input_registrations(
        market_owner=case.market,
        approved_uses=(LOCAL_MODEL_INPUT,),
    )
    registry, application = _registry_application(case, registrations)
    factory = case.market._provider_factories[0]
    original_scope = factory._local_validation_scope
    scope_events = []

    @contextmanager
    def observed_scope():
        scope_events.append("enter")
        try:
            with original_scope():
                yield
        finally:
            scope_events.append("exit")

    monkeypatch.setattr(factory, "_local_validation_scope", observed_scope)
    original_project = evidence_module.project_snapshot_model_input_evidence
    saved = []

    def save_same_value_during_batch(*args, **kwargs):
        result = original_project(*args, **kwargs)
        if not saved:
            factory._settings.save({"provider_id": "EFINANCE", "timeout": 7})
            saved.append(True)
        return result

    monkeypatch.setattr(
        evidence_module,
        "project_snapshot_model_input_evidence",
        save_same_value_during_batch,
    )
    resolution = registry.resolve(
        application=application,
        snapshot_id=case.snapshot.snapshot_id,
        content_hash=case.snapshot.content_hash,
        knowledge_cutoff=case.cutoff,
        snapshot_knowledge_cutoff=case.cutoff,
        selections=(SnapshotModelInputSelection(
            INSTRUMENT_ID, "MARKET", ("close", "volume"), "RAW",
        ),),
        required_uses=(LOCAL_MODEL_INPUT,),
    )

    assert saved == [True]
    assert scope_events == ["enter", "exit"]
    assert resolution.status == "NOT_READY"
    assert resolution.capability is None
    rows = resolution.as_dict()["fields"]
    assert all(row["status"] == "NOT_READY" for row in rows)
    assert all(row["reason_code"] == "CONFIGURED_DAILY_PAPER_SOURCE_REVISION_CHANGED" for row in rows)
    assert all(row["records"] == [] and row["rights_evidence"] is None for row in rows)

def test_future_and_foreign_source_proof_refuse(daily_model_case, monkeypatch):
    case = daily_model_case
    registrations = build_daily_snapshot_model_input_registrations(
        market_owner=case.market,
        approved_uses=(LOCAL_MODEL_INPUT,),
    )
    verify = _verify(registrations)
    request = case.request()

    # A capture observed after the request cutoff cannot establish knowledge
    # at that cutoff: no retiming, no future or historical-PIT promotion.
    assert (
        case.snapshot.raw_prices[0].available_at
        < BETWEEN_AVAILABLE_AND_CAPTURE
        < CAPTURE_AT
    )
    with pytest.raises(
        SnapshotModelInputError,
        match="SNAPSHOT_MODEL_INPUT_SOURCE_EVIDENCE_AFTER_CUTOFF",
    ):
        verify(case.request(knowledge_cutoff=BETWEEN_AVAILABLE_AND_CAPTURE))

    original_project = evidence_module.project_snapshot_model_input_evidence

    def projected_with(**changes):
        def project(*args, **kwargs):
            result = original_project(*args, **kwargs)
            for row in result["records"]:
                row["source"].update(changes)
            return result

        return project

    # Foreign source proof: an outside contract never matches the DAILY map,
    # even when the opaque runtime receipt itself is genuine.
    monkeypatch.setattr(
        evidence_module,
        "project_snapshot_model_input_evidence",
        projected_with(provider_contract_id="tushare-history@controlled-1"),
    )
    with pytest.raises(
        SnapshotModelInputError,
        match="SNAPSHOT_MODEL_INPUT_DAILY_SOURCE_CONTRACT_UNSUPPORTED",
    ):
        verify(request)

    # A real AK producer row still refuses under the configured EF factory;
    # the root container label can never authorize it.
    monkeypatch.setattr(
        evidence_module,
        "project_snapshot_model_input_evidence",
        projected_with(
            provider_contract_id=AKSHARE_TENCENT_CONTRACT_ID,
            provider_id=AKSHARE_PROVIDER_ID,
            upstream=AKSHARE_TENCENT_UPSTREAM,
        ),
    )
    with pytest.raises(
        SnapshotModelInputError,
        match="SNAPSHOT_MODEL_INPUT_DAILY_PRODUCER_MISMATCH",
    ):
        verify(request)


def test_static_source_right_without_runtime_receipt_still_refuses(daily_model_case):
    case = daily_model_case
    registrations = build_daily_snapshot_model_input_registrations(
        market_owner=case.market,
        approved_uses=(LOCAL_MODEL_INPUT,),
    )
    verify = _verify(registrations)
    request = case.request()
    assert type(verify(request)) is SnapshotModelInputRightsEvidence

    # The static MODEL_QUALIFICATION source right stays current on its own.
    spec = _context(case.market)[1]
    capability = _current_rights(
        case.market, spec, (INSTRUMENT_ID,), purpose=DAILY_MODEL_PURPOSE,
    )
    assert capability is not None

    # Removing the process-local receipt models only a missing runtime proof:
    # a restart must reacquire through the protected host, never inherit a
    # persisted trust claim from JSON, hashes or source.origin.
    case.market._daily_acquisition_receipts.clear()
    with pytest.raises(
        SnapshotModelInputError,
        match="PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED",
    ):
        verify(request)


def test_revoked_source_right_refuses_after_acquisition(daily_model_case):
    case = daily_model_case
    registrations = build_daily_snapshot_model_input_registrations(
        market_owner=case.market,
        approved_uses=(LOCAL_MODEL_INPUT,),
    )
    verify = _verify(registrations)
    request = case.request()
    assert type(verify(request)) is SnapshotModelInputRightsEvidence

    case.market.revoke_qualification_source_rights(
        case.rights[DAILY_FACTS_PURPOSE]
    )
    case.market.revoke_qualification_source_rights(
        case.rights[MODEL_SOURCE_USE]
    )
    with pytest.raises(
        SnapshotModelInputError,
        match="PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED",
    ):
        verify(request)


def test_local_field_validation_rechecks_same_value_save_before_return(daily_model_case, monkeypatch):
    case = daily_model_case
    registrations = build_daily_snapshot_model_input_registrations(
        market_owner=case.market, approved_uses=(LOCAL_MODEL_INPUT,),
    )
    factory = case.market._provider_factories[0]
    original_project = evidence_module.project_snapshot_model_input_evidence
    changed = []

    def save_during_local_projection(*args, **kwargs):
        result = original_project(*args, **kwargs)
        factory._settings.save({"provider_id": "EFINANCE", "timeout": 7})
        changed.append(True)
        return result

    monkeypatch.setattr(evidence_module, "project_snapshot_model_input_evidence", save_during_local_projection)
    with pytest.raises(SnapshotModelInputError, match="CONFIGURED_DAILY_PAPER_SOURCE_REVISION_CHANGED"):
        _verify(registrations)(case.request())
    assert changed == [True]


def test_adjusted_execution_financial_and_minute_fields_refuse(daily_model_case):
    case = daily_model_case
    registrations = build_daily_snapshot_model_input_registrations(
        market_owner=case.market,
        approved_uses=(LOCAL_MODEL_INPUT,),
    )
    verify = _verify(registrations)

    # RAW execution records can never be promoted into an adjusted selection.
    with pytest.raises(
        SnapshotModelInputError,
        match="SNAPSHOT_MODEL_INPUT_SOURCE_EVIDENCE_SELECTION_INVALID",
    ):
        verify(case.request(price_basis="RESEARCH_ADJUSTED"))

    # The original matrix keeps adjusted facts out of execution scope entirely.
    with pytest.raises(
        PaperMarketDataError,
        match="PAPER_DAILY_SOURCE_FIELD_BASIS_OUT_OF_SCOPE",
    ):
        assert_daily_source_field_scope(
            purpose=DAILY_FACTS_PURPOSE,
            price_basis="RESEARCH_ADJUSTED",
            field="close",
        )

    # F10 financials, minute observations and HFQ stay unavailable here.
    with pytest.raises(
        SnapshotModelInputError,
        match="SNAPSHOT_MODEL_INPUT_DAILY_DOMAIN_UNSUPPORTED",
    ):
        verify(case.request(domain="FINANCIAL", field="revenue"))
    with pytest.raises(
        SnapshotModelInputError,
        match="SNAPSHOT_MODEL_INPUT_DAILY_DOMAIN_UNSUPPORTED",
    ):
        verify(case.request(domain="MINUTE_MARKET"))
    with pytest.raises(
        SnapshotModelInputError,
        match="PAPER_DAILY_SOURCE_FIELD_BASIS_UNKNOWN",
    ):
        verify(case.request(price_basis="HFQ"))
