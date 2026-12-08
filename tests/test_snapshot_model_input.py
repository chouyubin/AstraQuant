"""CONTROLLED_SYNTHETIC checks of the original store's model-input boundary.

These registrations simulate a host verifier. They are not evidence of any
production source permission, Paper qualification, or real model dispatch.
"""
from __future__ import annotations

from contextlib import contextmanager
from copy import deepcopy
from dataclasses import replace
from datetime import date, datetime, timedelta
import hashlib
import json
from types import SimpleNamespace

import pytest

from aq_next.data.snapshot_model_input import (
    LOCAL_MODEL_INPUT,
    REMOTE_MODEL_INPUT,
    SnapshotModelInputError,
    SnapshotModelInputRegistry,
    SnapshotModelInputRightsEvidence,
    SnapshotModelInputSelection,
    SnapshotModelInputSourceRegistration,
    build_eastmoney_snapshot_model_input_registrations,
)
from aq_next.data.analysis_snapshot_acquisition import (
    AnalysisSnapshotAcquisitionError,
    build_eastmoney_analysis_source_preflight,
)
from aq_next.data.snapshots import SnapshotStore, SourceOrigin
from aq_next.paper_application import PaperApplication
from aq_next.paper_runtime_resources import PaperRuntimeResources
from test_data_snapshots import CUTOFF, _bar, _payload
from test_snapshot_lineage_record import CUTOFF as LINEAGE_CUTOFF, _payload as _lineage_payload
from test_analysis_snapshot_refresh import AT as CAPTURE_AT, _cold, _usage, refresh_case


_SOURCE = "controlled-synthetic-source@v1"
_CONFIG = hashlib.sha256(b"CONTROLLED_SYNTHETIC configuration").hexdigest()
_LOCAL = (LOCAL_MODEL_INPUT,)
_MARKET = SnapshotModelInputSelection("CN.SH.600519", "MARKET", ("close",))


class _ControlledVerifier:
    """Explicit fake of independent, locally rechecked source/rights evidence."""

    def __init__(self):
        self.allowed_uses = _LOCAL
        self.rights_generation = "CONTROLLED_SYNTHETIC-rights-1"
        self.revocation_generation = "CONTROLLED_SYNTHETIC-revocations-1"
        self.failure = None
        self.requests = []
        self.evidence_transform = lambda evidence: evidence

    def __call__(self, request):
        self.requests.append(request)
        if self.failure:
            raise SnapshotModelInputError(self.failure)
        return self.evidence_transform(SnapshotModelInputRightsEvidence(
            request_digest=request.request_digest,
            allowed_uses=self.allowed_uses,
            source_evidence_digest=hashlib.sha256(b"CONTROLLED_SYNTHETIC source evidence").hexdigest(),
            rights_evidence_digest=hashlib.sha256(b"CONTROLLED_SYNTHETIC rights evidence").hexdigest(),
            rights_generation=self.rights_generation,
            revocation_generation=self.revocation_generation,
        ))


@pytest.fixture
def build_case(tmp_path, isolated_profile_lease_factory):
    def build(*, payload=None, registered=True, stored_cutoff=CUTOFF, local_payload_scope=None):
        lease = isolated_profile_lease_factory(tmp_path)
        store = SnapshotStore(tmp_path / "imports", profile_lease=lease)
        document = deepcopy(payload) if payload is not None else _payload()
        document["source"]["provider_id"] = _SOURCE
        snapshot = store.import_json(
            json.dumps(document, ensure_ascii=False).encode("utf-8"),
            knowledge_cutoff=stored_cutoff,
            synthetic=True,
        )
        verifier = _ControlledVerifier()
        registrations = (SnapshotModelInputSourceRegistration(
            "CONTROLLED_SYNTHETIC-registration", _SOURCE, verifier,
            local_payload_scope=local_payload_scope,
        ),) if registered else ()
        registry = SnapshotModelInputRegistry(
            snapshot_store=store, profile_lease=lease, registrations=registrations,
        )
        # Exact original classes, with only their binding fields populated. No
        # bootstrapping, active account, network adapter, or model is involved.
        resources = object.__new__(PaperRuntimeResources)
        resources.snapshot_store = store
        resources.snapshot_model_input_registry = registry
        application = object.__new__(PaperApplication)
        application._profile_lease = lease
        application._runtime = SimpleNamespace(_snapshot_store=store, profile_lease=lease)
        application._runtime_qualification_resources = resources
        application._spec = SimpleNamespace(
            account_id="CONTROLLED_SYNTHETIC-account", account_configuration_digest=_CONFIG,
        )
        application._account_configuration_digest = _CONFIG
        application._closed = False
        application._closing = False

        def resolve(*, selections=(_MARKET,), required_uses=_LOCAL, cutoff=CUTOFF, **kwargs):
            return registry.resolve(
                application=application, snapshot_id=snapshot.snapshot_id,
                content_hash=snapshot.content_hash, knowledge_cutoff=cutoff,
                snapshot_knowledge_cutoff=stored_cutoff, selections=selections,
                required_uses=required_uses, **kwargs,
            )

        return SimpleNamespace(
            lease=lease, store=store, snapshot=snapshot, registry=registry,
            application=application, resources=resources, verifier=verifier, resolve=resolve,
        )

    return build


def test_current_vintage_rechecks_stored_bytes_after_field_projection(build_case):
    case = build_case()
    day = case.snapshot.raw_prices[0].trade_date
    result = case.resolve(market_day=day)
    assert result.capability is not None
    stored = case.snapshot.stored_path
    original = stored.read_bytes()

    def alter_after_field_read(evidence):
        stored.write_bytes(original + b" ")
        return evidence

    case.verifier.evidence_transform = alter_after_field_read
    try:
        with pytest.raises(SnapshotModelInputError, match="SNAPSHOT_MODEL_INPUT_STORE_IMMUTABLE_STORE_CONFLICT"):
            result.capability.revalidate_for_dispatch(payload=result.as_dict(), required_uses=_LOCAL)
    finally:
        stored.write_bytes(original)
    with pytest.raises(SnapshotModelInputError, match="SNAPSHOT_MODEL_INPUT_CAPABILITY_INVALIDATED"):
        result.capability.revalidate_for_dispatch(payload=result.as_dict(), required_uses=_LOCAL)


def test_empty_registration_has_exact_gap_and_never_exports_values(build_case):
    case = build_case(registered=False)
    result = case.resolve(selections=(
        _MARKET,
        SnapshotModelInputSelection("CN.SH.600519", "FINANCIAL", ("revenue",)),
    ))

    assert result.status == "NOT_READY"
    assert result.capability is None
    assert {item["reason_code"] for item in result.as_dict()["fields"]} == {
        "SNAPSHOT_MODEL_INPUT_SOURCE_REGISTRATION_REQUIRED",
    }
    assert all(item["records"] == [] and item["rights_evidence"] is None
               for item in result.as_dict()["fields"])
    assert not case.verifier.requests


def test_zero_financial_value_survives_partial_field_and_security_gaps(build_case):
    document = _payload()
    document["financials"][0]["fields"] = {"net_profit": "0.00"}
    case = build_case(payload=document)
    result = case.resolve(selections=(
        SnapshotModelInputSelection("CN.SH.600519", "FINANCIAL", ("net_profit", "revenue")),
        SnapshotModelInputSelection("CN.BJ.920001", "MARKET", ("close",)),
    ))
    fields = result.as_dict()["fields"]

    assert result.status == "PARTIAL"
    assert fields[0]["records"][0]["value"] == "0.00"
    assert fields[0]["records"][0]["unit"] == "CNY"
    assert fields[1]["reason_code"] == "SNAPSHOT_MODEL_INPUT_FIELD_MISSING"
    assert fields[2]["reason_code"] == "SNAPSHOT_MODEL_INPUT_INSTRUMENT_MISSING"
    assert fields[1]["records"] == fields[2]["records"] == []
    assert result.capability is not None
    result.capability.revalidate_for_dispatch(payload=result.as_dict(), required_uses=_LOCAL)
    assert len(case.verifier.requests) == 2  # Only the available field, once per pass.


def test_local_grant_does_not_allow_remote_request_or_dispatch(build_case):
    case = build_case()
    local = case.resolve()
    assert local.status == "AVAILABLE"
    assert local.capability is not None
    local.capability.revalidate_for_dispatch(payload=local.as_dict(), required_uses=_LOCAL)
    with pytest.raises(SnapshotModelInputError, match="SNAPSHOT_MODEL_INPUT_USE_NOT_ALLOWED"):
        local.capability.revalidate_for_dispatch(
            payload=local.as_dict(), required_uses=(REMOTE_MODEL_INPUT,),
        )

    remote = case.resolve(required_uses=(REMOTE_MODEL_INPUT,))
    assert remote.status == "NOT_READY"
    assert remote.capability is None
    assert remote.as_dict()["fields"][0]["reason_code"] == "SNAPSHOT_MODEL_INPUT_USE_NOT_ALLOWED"
    assert remote.as_dict()["fields"][0]["records"] == []


def test_verifier_receives_original_store_and_cold_untrusted_scoped_rows(build_case):
    case = build_case()
    result = case.resolve()
    request = case.verifier.requests[0]

    assert request.snapshot_store is case.store
    assert request.snapshot.content_hash == case.snapshot.content_hash
    assert request.snapshot.source.origin is SourceOrigin.IMPORTED_UNVERIFIED
    assert request.account_id == case.application._spec.account_id
    assert request.configuration_digest == _CONFIG
    assert request.instrument_id == "CN.SH.600519"
    assert request.field == "close"
    assert request.domain == "MARKET"
    assert json.loads(request.records_json) == result.as_dict()["fields"][0]["records"]
    assert result.as_dict()["fields"][0]["rights_evidence"]["request_digest"] == request.request_digest
    result.capability.revalidate_for_dispatch(payload=result.as_dict(), required_uses=_LOCAL)
    assert len(case.verifier.requests) == 2


def test_opt_in_payload_scope_is_fresh_for_each_resolution_and_dispatch(build_case):
    events = []

    @contextmanager
    def local_payload_scope():
        events.append("enter")
        try:
            yield
        finally:
            events.append("exit")

    case = build_case(local_payload_scope=local_payload_scope)
    selections = (
        _MARKET,
        SnapshotModelInputSelection("CN.SH.600519", "FINANCIAL", ("revenue",)),
    )
    result = case.resolve(selections=selections)

    assert result.status == "AVAILABLE"
    assert [field["status"] for field in result.as_dict()["fields"]] == [
        "AVAILABLE", "AVAILABLE",
    ]
    assert events == ["enter", "exit"]
    assert len(case.verifier.requests) == 2

    result.capability.revalidate_for_dispatch(payload=result.as_dict(), required_uses=_LOCAL)
    assert events == ["enter", "exit", "enter", "exit"]
    assert len(case.verifier.requests) == 4


def test_payload_scope_exit_failure_discards_every_field_right(build_case):
    @contextmanager
    def revoked_scope():
        yield
        raise SnapshotModelInputError("CONTROLLED_SYNTHETIC_SCOPE_REVOKED")

    case = build_case(local_payload_scope=revoked_scope)
    result = case.resolve(selections=(
        _MARKET,
        SnapshotModelInputSelection("CN.SH.600519", "FINANCIAL", ("revenue",)),
    ))

    assert result.status == "NOT_READY"
    assert result.capability is None
    fields = result.as_dict()["fields"]
    assert all(field["status"] == "NOT_READY" for field in fields)
    assert all(field["reason_code"] == "CONTROLLED_SYNTHETIC_SCOPE_REVOKED" for field in fields)
    assert all(field["records"] == [] and field["rights_evidence"] is None for field in fields)
    assert len(case.verifier.requests) == 2


@pytest.mark.parametrize("change", ["revoked", "rights_generation", "revocation_generation"])
def test_each_dispatch_rereads_current_rights_evidence(build_case, change):
    case = build_case()
    result = case.resolve()
    if change == "revoked":
        case.verifier.failure = "CONTROLLED_SYNTHETIC_RIGHTS_REVOKED"
    else:
        setattr(case.verifier, change, "CONTROLLED_SYNTHETIC-changed")

    with pytest.raises(SnapshotModelInputError, match="SNAPSHOT_MODEL_INPUT_EVIDENCE_CHANGED"):
        result.capability.revalidate_for_dispatch(payload=result.as_dict(), required_uses=_LOCAL)
    assert len(case.verifier.requests) == 2
    case.verifier.failure = None
    case.verifier.rights_generation = "CONTROLLED_SYNTHETIC-rights-1"
    case.verifier.revocation_generation = "CONTROLLED_SYNTHETIC-revocations-1"
    with pytest.raises(SnapshotModelInputError, match="SNAPSHOT_MODEL_INPUT_CAPABILITY_INVALIDATED"):
        result.capability.revalidate_for_dispatch(payload=result.as_dict(), required_uses=_LOCAL)
    assert len(case.verifier.requests) == 2  # An old capability cannot be revived by restoring evidence.


def test_detached_payload_mutation_is_rejected_without_altering_original(build_case):
    case = build_case()
    result = case.resolve()
    changed = result.as_dict()
    changed["fields"][0]["records"][0]["value"] = "999999.99"

    with pytest.raises(SnapshotModelInputError, match="SNAPSHOT_MODEL_INPUT_PAYLOAD_CHANGED"):
        result.capability.revalidate_for_dispatch(payload=changed, required_uses=_LOCAL)
    assert result.as_dict()["fields"][0]["records"][0]["value"] == "1500.00"


def test_each_dispatch_reloads_original_snapshot_bytes(build_case):
    case = build_case()
    result = case.resolve()
    case.snapshot.stored_path.write_bytes(case.snapshot.stored_path.read_bytes() + b"\n")

    with pytest.raises(SnapshotModelInputError, match="SNAPSHOT_MODEL_INPUT_EVIDENCE_CHANGED"):
        result.capability.revalidate_for_dispatch(payload=result.as_dict(), required_uses=_LOCAL)
    assert len(case.verifier.requests) == 1  # Corrupt source bytes never reach the verifier.
    reread = case.resolve()
    assert reread.capability is None
    assert reread.as_dict()["fields"][0]["reason_code"] == (
        "SNAPSHOT_MODEL_INPUT_STORE_IMMUTABLE_STORE_CONFLICT"
    )


@pytest.mark.parametrize("change", [
    "account", "config", "store", "registry", "resources", "runtime", "runtime_store", "runtime_lease", "closing",
])
def test_dispatch_fences_changed_account_configuration_and_original_owner(build_case, change):
    case = build_case()
    result = case.resolve()
    if change == "account":
        case.application._spec.account_id = "CONTROLLED_SYNTHETIC-other-account"
    elif change == "config":
        changed = hashlib.sha256(b"CONTROLLED_SYNTHETIC changed configuration").hexdigest()
        case.application._account_configuration_digest = changed
        case.application._spec.account_configuration_digest = changed
    elif change == "store":
        # Even a second original-class handle at the same root is a different owner.
        case.resources.snapshot_store = SnapshotStore(case.store.import_dir, profile_lease=case.lease)
    elif change == "registry":
        case.resources.snapshot_model_input_registry = SnapshotModelInputRegistry(
            snapshot_store=case.store, profile_lease=case.lease,
        )
    elif change == "resources":
        replacement = object.__new__(PaperRuntimeResources)
        replacement.snapshot_store = case.store
        replacement.snapshot_model_input_registry = case.registry
        case.application._runtime_qualification_resources = replacement
    elif change == "runtime":
        case.application._runtime = SimpleNamespace(_snapshot_store=case.store, profile_lease=case.lease)
    elif change == "runtime_store":
        case.application._runtime._snapshot_store = SnapshotStore(case.store.import_dir, profile_lease=case.lease)
    elif change == "runtime_lease":
        case.application._runtime.profile_lease = object()
    else:
        case.application._closing = True

    with pytest.raises(SnapshotModelInputError, match="SNAPSHOT_MODEL_INPUT_OWNER_(MISMATCH|CHANGED)"):
        result.capability.revalidate_for_dispatch(payload=result.as_dict(), required_uses=_LOCAL)
    assert len(case.verifier.requests) == 1


@pytest.mark.parametrize("change", ["request", "source_digest", "rights_digest"])
def test_unbound_or_malformed_evidence_never_releases_values(build_case, change):
    case = build_case()
    changes = {
        "request": {"request_digest": "0" * 64},
        "source_digest": {"source_evidence_digest": "unverified-source"},
        "rights_digest": {"rights_evidence_digest": "unverified-rights"},
    }
    case.verifier.evidence_transform = lambda evidence: replace(evidence, **changes[change])
    result = case.resolve()

    assert result.capability is None
    assert result.status == "NOT_READY"
    assert result.as_dict()["fields"][0]["records"] == []
    assert result.as_dict()["fields"][0]["reason_code"] == "SNAPSHOT_MODEL_INPUT_RIGHTS_EVIDENCE_INVALID"


def test_analysis_cutoff_filters_rows_after_loading_with_original_cutoff(build_case):
    document = _payload()
    later_bar = _bar("CN.SH.600519", "1600.00")
    later_bar.update(trade_date="2026-09-16", available_at="2026-09-16T15:05:00+08:00")
    document["prices"]["raw"].append(later_bar)
    document["financials"].append({
        "instrument_id": "CN.SH.600519", "period_end": "2026-08-31",
        "published_at": "2026-09-16T09:00:00+08:00",
        "available_at": "2026-09-16T09:01:00+08:00",
        "fields": {"revenue": "999.00", "basic_eps": "9.99"},
    })
    stored_cutoff = datetime.fromisoformat("2026-09-17T18:00:00+08:00")
    case = build_case(payload=document, stored_cutoff=stored_cutoff)
    result = case.resolve(selections=(
        _MARKET,
        SnapshotModelInputSelection("CN.SH.600519", "FINANCIAL", ("revenue", "basic_eps")),
    ))
    fields = result.as_dict()["fields"]

    assert result.status == "PARTIAL"
    assert [row["value"] for row in fields[0]["records"]] == ["1500.00"]
    assert [row["value"] for row in fields[1]["records"]] == ["100.00"]
    assert fields[2]["records"] == []
    assert fields[2]["reason_code"] == "SNAPSHOT_MODEL_INPUT_FIELD_AFTER_CUTOFF"
    assert result.as_dict()["snapshot_knowledge_cutoff"] == stored_cutoff.isoformat()
    assert all(request.knowledge_cutoff == CUTOFF.isoformat() for request in case.verifier.requests)
    assert all(request.snapshot_knowledge_cutoff == stored_cutoff.isoformat() for request in case.verifier.requests)
    assert all("1600.00" not in request.records_json and "999.00" not in request.records_json
               for request in case.verifier.requests)


def test_current_vintage_uses_exact_market_day_and_preserves_real_cutoff(build_case):
    document = _payload()
    later_bar = _bar("CN.SH.600519", "1600.00")
    later_bar.update(trade_date="2026-09-16", available_at="2026-09-16T15:05:00+08:00")
    document["prices"]["raw"].append(later_bar)
    document["financials"].append({
        "instrument_id": "CN.SH.600519", "period_end": "2026-08-31",
        "published_at": "2026-09-16T09:00:00+08:00",
        "available_at": "2026-09-16T09:01:00+08:00",
        "fields": {"revenue": "999.00"},
    })
    actual = datetime.fromisoformat("2026-09-17T18:00:00+08:00")
    case = build_case(payload=document, stored_cutoff=actual)
    market_day = date.fromisoformat(document["prices"]["raw"][0]["trade_date"])
    financial = SnapshotModelInputSelection("CN.SH.600519", "FINANCIAL", ("revenue",))
    result = case.resolve(selections=(_MARKET, financial), cutoff=actual,
                          market_day=market_day, max_records_per_field=1)
    settled = result.as_dict()
    assert settled["market_day"] == market_day.isoformat()
    assert settled["knowledge_cutoff"] == settled["snapshot_knowledge_cutoff"] == actual.isoformat()
    assert [field["records"][0]["value"] for field in settled["fields"]] == ["1500.00", "100.00"]
    result.capability.revalidate_for_dispatch(payload=settled, required_uses=_LOCAL)
    assert all(request.knowledge_cutoff == actual.isoformat() for request in case.verifier.requests)
    with pytest.raises(SnapshotModelInputError, match="SNAPSHOT_MODEL_INPUT_MARKET_DAY_INVALID"):
        case.resolve(cutoff=actual, market_day=market_day, required_uses=(REMOTE_MODEL_INPUT,))


def test_bounded_adjusted_records_keep_adjustment_version_and_original_units(build_case):
    case = build_case()
    result = case.resolve(selections=(SnapshotModelInputSelection(
        "CN.SH.600519", "MARKET", ("close", "volume"), "RESEARCH_ADJUSTED",
    ),), max_records_per_field=1)
    fields = result.as_dict()["fields"]

    assert result.status == "AVAILABLE"
    assert [row["unit"] for item in fields for row in item["records"]] == ["CNY_PER_SHARE", "SHARE"]
    assert all(len(item["records"]) == 1 for item in fields)
    assert all(item["records"][0]["adjustment_version"] == "QFQ-20260915-v1" for item in fields)


def test_lineage_snapshot_is_loaded_at_original_cutoff_for_later_analysis(build_case):
    document = _lineage_payload()
    document["historical_lineage"]["provider_id"] = _SOURCE
    case = build_case(payload=document, stored_cutoff=LINEAGE_CUTOFF)
    later_analysis = datetime.fromisoformat("2026-01-03T18:00:00+08:00")
    result = case.resolve(cutoff=later_analysis)

    assert result.status == "AVAILABLE"
    assert result.as_dict()["fields"][0]["records"][0]["value"] == "10"
    assert case.verifier.requests[0].snapshot.lineage_record is not None
    assert case.verifier.requests[0].knowledge_cutoff == later_analysis.isoformat()
    assert case.verifier.requests[0].snapshot_knowledge_cutoff == LINEAGE_CUTOFF.isoformat()
    result.capability.revalidate_for_dispatch(payload=result.as_dict(), required_uses=_LOCAL)

    wrong_original = case.registry.resolve(
        application=case.application, snapshot_id=case.snapshot.snapshot_id,
        content_hash=case.snapshot.content_hash, knowledge_cutoff=later_analysis,
        selections=(_MARKET,),
    )
    assert wrong_original.capability is None
    assert wrong_original.as_dict()["fields"][0]["reason_code"] == (
        "SNAPSHOT_MODEL_INPUT_STORE_SNAPSHOT_LINEAGE_INVALID"
    )


_ACQUIRED_MARKET_FIELDS = (
    "open", "high", "low", "close", "volume", "amount_cny", "turnover_rate_pct",
)
_ACQUIRED_FINANCIAL_FIELDS = (
    "revenue", "net_profit", "basic_eps", "weighted_roe_pct", "gross_margin_pct",
    "net_margin_pct", "debt_to_assets_pct", "operating_cash_per_share",
)


class _ControlledSourcePreflight:
    """CONTROLLED host dependency; the DATA budget is not its permission source."""

    def __init__(self):
        self.requests = []
        self.configuration = {
            "provider_id": "CONTROLLED_SYNTHETIC_SOURCE_OWNER",
            "configuration_digest": "d" * 64,
        }

    def __call__(self, request):
        self.requests.append(deepcopy(request))
        return self.configuration


def _captured_registry(case, snapshot, *, market_verify=None, financial_verify=None):
    registrations = build_eastmoney_snapshot_model_input_registrations(
        market_verify=market_verify, financial_verify=financial_verify,
    )
    registry = SnapshotModelInputRegistry(
        snapshot_store=case.store, profile_lease=case.lease, registrations=registrations,
    )
    resources = object.__new__(PaperRuntimeResources)
    resources.snapshot_store, resources.snapshot_model_input_registry = case.store, registry
    application = object.__new__(PaperApplication)
    application._runtime = case.runtime
    application._profile_lease = case.lease
    application._runtime_qualification_resources = resources
    application._spec = SimpleNamespace(
        account_id="CONTROLLED_CAPTURED_SOURCE", account_configuration_digest=_CONFIG,
    )
    application._account_configuration_digest = _CONFIG
    application._closed = application._closing = False

    def resolve(*, selections=(_MARKET,), cutoff=CAPTURE_AT, required_uses=_LOCAL):
        return registry.resolve(
            application=application, snapshot_id=snapshot.snapshot_id,
            content_hash=snapshot.content_hash, knowledge_cutoff=cutoff,
            snapshot_knowledge_cutoff=CAPTURE_AT, selections=selections,
            required_uses=required_uses,
        )

    return SimpleNamespace(registry=registry, registrations=registrations, resolve=resolve)


def _assert_public_source_projection(value):
    if isinstance(value, dict):
        assert not set(value) & {"body", "body_base64", "bodies", "source_row_json", "headers", "url", "token"}
        for item in value.values():
            _assert_public_source_projection(item)
    elif isinstance(value, list):
        for item in value:
            _assert_public_source_projection(item)
    else:
        assert not isinstance(value, bytes)


def test_captured_eastmoney_fields_require_independent_domain_verifiers(refresh_case):
    case = refresh_case
    market_acquisition, financial_acquisition = _ControlledSourcePreflight(), _ControlledSourcePreflight()
    acquired = case.refresh(preflight_data_usage=build_eastmoney_analysis_source_preflight(
        market_preflight=market_acquisition, financial_preflight=financial_acquisition,
    ))
    assert acquired["status"] == "SAVED", acquired
    snapshot = _cold(case, acquired)
    assert snapshot.source.origin is SourceOrigin.IMPORTED_UNVERIFIED
    assert snapshot.source.provider_id == "efinance-eastmoney@0.5.9"
    assert acquired["model_input_authorized"] is False
    assert len(case.daily_calls) == 2 and len(case.financial_transport.calls) == 1
    assert _usage(case).succeeded_calls == 3
    for reader, domain, fields in (
        (market_acquisition, "MARKET", _ACQUIRED_MARKET_FIELDS),
        (financial_acquisition, "FINANCIAL", _ACQUIRED_FINANCIAL_FIELDS),
    ):
        assert len(reader.requests) > 1  # Admission, wire, response and commit recheck the host reader.
        assert all(item["domain"] == domain and tuple(item["requested_fields"]) == fields
                   for item in reader.requests)

    selections = (
        SnapshotModelInputSelection("CN.SH.600519", "MARKET", ("close", "volume")),
        SnapshotModelInputSelection("CN.SH.600519", "FINANCIAL", ("net_profit", "basic_eps")),
    )
    unavailable = _captured_registry(case, snapshot).resolve(selections=selections)
    assert unavailable.status == "NOT_READY" and unavailable.capability is None
    assert [item["reason_code"] for item in unavailable.as_dict()["fields"]] == [
        "SNAPSHOT_MODEL_INPUT_EF_MARKET_RIGHTS_VERIFIER_REQUIRED",
        "SNAPSHOT_MODEL_INPUT_EF_MARKET_RIGHTS_VERIFIER_REQUIRED",
        "SNAPSHOT_MODEL_INPUT_F10_FINANCIAL_RIGHTS_VERIFIER_REQUIRED",
        "SNAPSHOT_MODEL_INPUT_F10_FINANCIAL_RIGHTS_VERIFIER_REQUIRED",
    ]
    assert all(item["records"] == [] for item in unavailable.as_dict()["fields"])

    market, financial = _ControlledVerifier(), _ControlledVerifier()
    partial = _captured_registry(case, snapshot, market_verify=market).resolve(selections=selections)
    assert partial.status == "PARTIAL" and partial.capability is not None
    assert [item["status"] for item in partial.as_dict()["fields"]] == [
        "AVAILABLE", "AVAILABLE", "NOT_READY", "NOT_READY",
    ]
    assert all(item["records"] == [] for item in partial.as_dict()["fields"][2:])
    assert financial.requests == []
    market.requests.clear()

    owner = _captured_registry(case, snapshot, market_verify=market, financial_verify=financial)
    available = owner.resolve(selections=selections)
    assert available.status == "AVAILABLE" and available.capability is not None
    public_fields = available.as_dict()["fields"]
    expected = {
        "close": ("MARKET", "CNY_PER_SHARE", "收盘", "IDENTITY"),
        "volume": ("MARKET", "SHARE", "成交量", "LOT_100_TO_SHARE"),
        "net_profit": ("FINANCIAL", "CNY", "PARENTNETPROFIT", "IDENTITY"),
        "basic_eps": ("FINANCIAL", "CNY_PER_SHARE", "EPSJB", "IDENTITY"),
    }
    manifest = json.loads(snapshot.source_evidence_json)
    assert manifest["rights_status"] == "RIGHTS_UNKNOWN"
    assert manifest["source_authenticity"] == "UNVERIFIED"
    for request, public in zip([*market.requests, *financial.requests], public_fields):
        domain, unit, upstream_field, conversion = expected[request.field]
        assert request.domain == domain
        assert request.snapshot_store is case.store
        assert request.snapshot.source.origin is SourceOrigin.IMPORTED_UNVERIFIED
        projection = json.loads(request.source_bindings_json)
        _assert_public_source_projection(projection)
        assert projection["instrument_id"] == "CN.SH.600519"
        assert projection["field"] == request.field and projection["domain"] == domain
        selected, = projection["records"]
        assert selected["record"] == public["records"][0]
        assert selected["record"]["unit"] == unit
        source, capture = selected["source"], selected["capture"]
        assert source["field_sources"] == {
            request.field: {"upstream_field": upstream_field, "unit": unit, "conversion": conversion},
        }
        assert source["verification_status"] == "RAW_RESPONSE_RENORMALIZED"
        assert capture == manifest["captures"][source["response_id"]]
        assert datetime.fromisoformat(capture["acquired_at_end"]) <= CAPTURE_AT
        assert capture["body_sha256"] in manifest["bodies"]
        if domain == "MARKET":
            assert (source["provider_id"], source["provider_contract_id"], source["upstream"]) == (
                "efinance-eastmoney@0.5.9", "efinance-eastmoney@0.5.9", "EASTMONEY",
            )
            assert selected["record"]["trade_date"] == "2026-10-23"
            assert selected["financial_provenance"] is None
        else:
            assert (source["provider_id"], source["provider_contract_id"], source["upstream"]) == (
                "eastmoney-f10-main-financials@public-v1", "AQN-EASTMONEY-F10-FINANCIAL-RESPONSE/1",
                "EASTMONEY_F10_PUBLIC_AGGREGATOR",
            )
            assert selected["record"]["period_end"] == "2026-06-30"
            provenance = selected["financial_provenance"]
            assert provenance["raw_sha256"] == capture["body_sha256"]
            assert provenance["row_sha256"] == source["declared_source_row_sha256"]
            assert provenance["field_sources"][request.field] == source["field_sources"][request.field]
            assert selected["first_observation_capture"] == capture
        outer = replace(request, source_bindings_json=None)
        assert request.request_digest != outer.request_digest
        assert public["rights_evidence"]["request_digest"] == outer.request_digest

    # Original selection binding refuses mutations before consulting the host reader.
    original = replace(market.requests[0], source_bindings_json=None)
    requests_before = len(market.requests)
    for changes, record_changes, reason in (
        ({"field": "volume"}, {}, "SELECTION_MISMATCH"),
        ({}, {"unit": "CNY"}, "SELECTION_MISMATCH"),
        ({}, {"trade_date": "2026-10-22"}, "ROW_MISSING"),
        ({"instrument_id": "CN.SZ.000001"}, {}, "ROW_MISSING"),
    ):
        records = json.loads(original.records_json)
        records[0].update(record_changes)
        changed = replace(original, records_json=json.dumps(records), **changes)
        with pytest.raises(SnapshotModelInputError, match="SNAPSHOT_MODEL_INPUT_SOURCE_EVIDENCE_" + reason):
            owner.registrations[0].verify(changed)
    assert len(market.requests) == requests_before


def test_eastmoney_enriched_digest_and_current_rights_gate_every_dispatch(refresh_case):
    case = refresh_case
    acquired = case.refresh()
    assert acquired["status"] == "SAVED", acquired
    snapshot = _cold(case, acquired)
    verifier = _ControlledVerifier()
    owner = _captured_registry(case, snapshot, market_verify=verifier)
    verifier.evidence_transform = lambda evidence: replace(
        evidence, request_digest=replace(verifier.requests[-1], source_bindings_json=None).request_digest,
    )
    unbound = owner.resolve()
    assert unbound.status == "NOT_READY" and unbound.capability is None
    assert unbound.as_dict()["fields"][0]["records"] == []
    assert unbound.as_dict()["fields"][0]["reason_code"] == "SNAPSHOT_MODEL_INPUT_RIGHTS_EVIDENCE_INVALID"

    verifier.evidence_transform = lambda evidence: evidence
    local = owner.resolve()
    assert local.status == "AVAILABLE" and local.capability is not None
    before = len(verifier.requests)
    local.capability.revalidate_for_dispatch(payload=local.as_dict(), required_uses=_LOCAL)
    assert len(verifier.requests) == before + 1
    assert verifier.requests[-1].source_bindings_json == verifier.requests[-2].source_bindings_json
    with pytest.raises(SnapshotModelInputError, match="SNAPSHOT_MODEL_INPUT_USE_NOT_ALLOWED"):
        local.capability.revalidate_for_dispatch(payload=local.as_dict(), required_uses=(REMOTE_MODEL_INPUT,))
    remote = owner.resolve(required_uses=(REMOTE_MODEL_INPUT,))
    assert remote.capability is None
    assert remote.as_dict()["fields"][0]["reason_code"] == "SNAPSHOT_MODEL_INPUT_USE_NOT_ALLOWED"
    assert remote.as_dict()["fields"][0]["records"] == []

    verifier.revocation_generation = "CONTROLLED_SYNTHETIC-revocations-2"
    with pytest.raises(SnapshotModelInputError, match="SNAPSHOT_MODEL_INPUT_EVIDENCE_CHANGED"):
        local.capability.revalidate_for_dispatch(payload=local.as_dict(), required_uses=_LOCAL)
    verifier.revocation_generation = "CONTROLLED_SYNTHETIC-revocations-1"
    with pytest.raises(SnapshotModelInputError, match="SNAPSHOT_MODEL_INPUT_CAPABILITY_INVALIDATED"):
        local.capability.revalidate_for_dispatch(payload=local.as_dict(), required_uses=_LOCAL)


def test_eastmoney_legacy_snapshot_without_response_manifest_never_reaches_rights_reader(refresh_case):
    case = refresh_case
    acquired = case.refresh()
    assert acquired["status"] == "SAVED", acquired
    snapshot = _cold(case, acquired)
    document = json.loads(snapshot.stored_path.read_bytes())
    document.pop("source_evidence")
    document["snapshot_id"] += "-CONTROLLED-legacy"
    document["revision_id"] += "-CONTROLLED-legacy"
    legacy = case.store.import_json(json.dumps(document).encode(), knowledge_cutoff=CAPTURE_AT)
    legacy = case.store.load_imported_snapshot(legacy.content_hash, knowledge_cutoff=CAPTURE_AT)
    assert legacy.raw_prices and legacy.financials and legacy.source_evidence_json is None
    market, financial = _ControlledVerifier(), _ControlledVerifier()
    result = _captured_registry(case, legacy, market_verify=market, financial_verify=financial).resolve(
        selections=(_MARKET, SnapshotModelInputSelection("CN.SH.600519", "FINANCIAL", ("net_profit",))),
    )
    assert result.status == "NOT_READY" and result.capability is None
    assert all(item["reason_code"] == "SNAPSHOT_MODEL_INPUT_SOURCE_EVIDENCE_MANIFEST_MISSING"
               and item["records"] == [] for item in result.as_dict()["fields"])
    assert market.requests == financial.requests == []


def test_eastmoney_capture_time_cannot_be_borrowed_for_an_earlier_selection(refresh_case):
    case = refresh_case
    acquired = case.refresh()
    assert acquired["status"] == "SAVED", acquired
    snapshot = _cold(case, acquired)
    cutoff = CAPTURE_AT - timedelta(seconds=1)
    assert snapshot.raw_prices[0].available_at < cutoff
    verifier = _ControlledVerifier()
    result = _captured_registry(case, snapshot, market_verify=verifier).resolve(cutoff=cutoff)
    assert result.status == "NOT_READY" and result.capability is None
    assert result.as_dict()["fields"][0]["reason_code"] == "SNAPSHOT_MODEL_INPUT_SOURCE_EVIDENCE_AFTER_CUTOFF"
    assert result.as_dict()["fields"][0]["records"] == [] and verifier.requests == []


def test_eastmoney_market_only_preflight_preserves_financial_gap_and_rejects_changed_scope(refresh_case):
    case = refresh_case
    reader = _ControlledSourcePreflight()
    preflight = build_eastmoney_analysis_source_preflight(market_preflight=reader)
    acquired = case.refresh(preflight_data_usage=preflight)
    assert acquired["status"] == "SAVED", acquired
    assert "ANALYSIS_SOURCE_F10_FINANCIAL_ENTITLEMENT_REQUIRED" in acquired["limitations"]
    assert "FINANCIAL_ACQUISITION_NOT_READY" in acquired["limitations"]
    assert len(case.daily_calls) == 2 and case.financial_transport.calls == []
    assert len(case.caps) == len(case.settled_after_save) == 2
    assert _usage(case).succeeded_calls == 2
    snapshot = _cold(case, acquired)
    assert snapshot.financials == () and len(snapshot.raw_prices) == len(snapshot.research_prices) == 1
    assert all(item["domain"] == "MARKET" and tuple(item["requested_fields"]) == _ACQUIRED_MARKET_FIELDS
               for item in reader.requests)
    request = deepcopy(reader.requests[0])
    request.pop("requested_fields")
    valid_public = preflight(request)
    assert valid_public == reader.configuration and valid_public is not reader.configuration
    count = len(reader.requests)
    for changes in (
        {"provider_contract_id": "akshare-stock-zh-a-hist-eastmoney-daily@1.18.95"},
        {"domain": "FINANCIAL"}, {"instrument_id": "CN.SZ.000001"},
        {"price_basis": "FINANCIAL"}, {"operation": "UNBOUNDED_HISTORY"},
        {"begin": "2025-01-01"}, {"requested_fields": ["close"]},
    ):
        with pytest.raises(AnalysisSnapshotAcquisitionError, match="ANALYSIS_SOURCE_ATTEMPT_SCOPE_INVALID"):
            preflight({**request, **changes})
    assert len(reader.requests) == count
