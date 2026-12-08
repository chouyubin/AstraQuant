"""Original-owner F10 research rights and guarded daily snapshot readers.

This distinct contract admits only the installed SH/SZ F10 field mapping for
personal noncommercial research. It lends no RAW execution, BJ coverage,
news, historical version archive or model-instance authority. D019 destination
approval is a separate explicit reader argument; the empty default denies use.
First-observed rows retain their real acquisition times. No network I/O,
registration or rights issuance occurs when constructing the readers.
"""
from __future__ import annotations

from collections.abc import Mapping
import hashlib
import re

from aq_next.data import observed_financials as _f10
from aq_next.data import baostock_observed_financials as _bs
from threading import RLock


FINANCIAL_SOURCE_USE_CONTRACT = "AQN-PAPER-DAILY-FINANCIAL-SOURCE-USE/1"
FINANCIAL_INPUT_PURPOSE = "DAILY_FINANCIAL_INPUT"
FINANCIAL_SOURCE_PROVIDER_ID = _f10.PROVIDER_ID
FINANCIAL_SOURCE_PUBLIC_EVIDENCE = (
    "https://akshare.akfamily.xyz/data/stock/stock.html",
    "https://akshare.akfamily.xyz/introduction.html",
)
_INSTRUMENT = re.compile(r"CN\.(SH|SZ)\.[0-9]{6}\Z")
_ALL_INSTRUMENT = re.compile(r"CN\.(SH|SZ|BJ)\.[0-9]{6}\Z")
_PROVIDER_TYPE = _f10.ObservedFinancialsProvider
_TRANSPORT_TYPE = _f10.RequestsFinancialTransport
_FETCH = _f10.ObservedFinancialsProvider.fetch
_REFRESH = _f10.ObservedFinancialsProvider._refresh
_REFRESH_ATTEMPT = _f10.ObservedFinancialsProvider._refresh_attempt
_PARSE = _f10.ObservedFinancialsProvider._parse_response
_PARAMS = _f10.ObservedFinancialsProvider._params
_TRANSPORT = _f10.RequestsFinancialTransport.__call__
_FIELD_MATRIX = tuple(
    (name, _f10._METRICS[name], tuple(_f10._FIELD_SOURCE_META[name]))
    for name in _f10._METRICS
)
_BS_TYPE = _bs.BaoStockObservedFinancialsProvider
_BS_FETCH = _BS_TYPE.fetch
_BS_NORMALIZE = _bs.normalize_capture
_BS_FIELDS = tuple(_bs.FIELD_SOURCES.items())
_PERSONAL_FACTORY = None
_FACTORY_LOCK = RLock()


def _producer(owner):
    from aq_next.data.personal_research_source import personal_source_policy

    return _bs if personal_source_policy(owner) is not None else _f10


def _fields(producer):
    return tuple(_bs.FIELD_SOURCES) if producer is _bs else tuple(_f10._METRICS)


def _reject(code):
    from aq_next.data.paper_market_data import PaperMarketDataError

    raise PaperMarketDataError(code)


def _digest(value):
    from aq_next.persistence.ledger import canonical

    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


def daily_financial_source_binding(owner, spec):
    """Read the original CONFIG7 context and exact installed F10 mapping."""
    from aq_next.data.paper_daily_source_consumer import daily_source_static_binding

    base = daily_source_static_binding(owner, spec)
    # The original binding already revalidated the exact configured factory
    # and its policy; do not reread the same settings on every grant check.
    if base.get("research_policy", {}).get("mode") == "PERSONAL_LOCAL_RESEARCH":
        if (_bs.BaoStockObservedFinancialsProvider is not _BS_TYPE
                or _BS_TYPE.fetch is not _BS_FETCH or _bs.normalize_capture is not _BS_NORMALIZE
                or tuple(_bs.FIELD_SOURCES.items()) != _BS_FIELDS
                or _bs.PROVIDER_ID != "baostock-profit-observed@v1"
                or _bs.SOURCE_RESPONSE_CONTRACT != "AQN-BAOSTOCK-PROFIT-SDK-RESPONSE/1"):
            _reject("PAPER_DAILY_FINANCIAL_PRODUCER_BINDING_CHANGED")
        return {
            "contract_id": FINANCIAL_SOURCE_USE_CONTRACT, "provider_id": _bs.PROVIDER_ID,
            "data_contract_id": _bs.SOURCE_RESPONSE_CONTRACT, "upstream": _bs.SOURCE_NAME,
            "endpoint": _bs.ENDPOINT, "configuration_digest": spec.account_configuration_digest,
            "daily_context_digest": _digest(base), "usage_purpose": "PERSONAL_NONCOMMERCIAL_LOCAL",
            "decision_ids": ["D041"], "third_party_rights": "UNKNOWN",
            "field_matrix": [[name, raw, [unit, conversion]]
                             for name, (raw, unit, conversion) in _BS_FIELDS],
            "point_in_time_policy": _bs.POINT_IN_TIME_POLICY,
            "published_day_precision": _bs.PUBLISHED_DAY_PRECISION,
            "historical_pit_qualified": False, "exchange_scope": ["SH", "SZ"],
            "capture_kind": _bs.CAPTURE_KIND, "unverified_units": dict(_bs.UNVERIFIED_UNITS),
        }
    if (
        _f10.ObservedFinancialsProvider is not _PROVIDER_TYPE
        or _f10.RequestsFinancialTransport is not _TRANSPORT_TYPE
        or _f10.ObservedFinancialsProvider.fetch is not _FETCH
        or _f10.ObservedFinancialsProvider._refresh is not _REFRESH
        or _f10.ObservedFinancialsProvider._refresh_attempt is not _REFRESH_ATTEMPT
        or _f10.ObservedFinancialsProvider._parse_response is not _PARSE
        or _f10.ObservedFinancialsProvider._params is not _PARAMS
        or _f10.RequestsFinancialTransport.__call__ is not _TRANSPORT
        or _f10.PROVIDER_ID != "eastmoney-f10-main-financials@public-v1"
        or _f10.SOURCE_RESPONSE_CONTRACT != "AQN-EASTMONEY-F10-FINANCIAL-RESPONSE/1"
        or _f10.SOURCE_NAME != "EASTMONEY_F10_PUBLIC_AGGREGATOR"
        or _f10.ENDPOINT != "https://datacenter.eastmoney.com/securities/api/data/get"
        or _f10.POINT_IN_TIME_POLICY != "FIRST_OBSERVED_ROW_REVISION"
        or tuple((name, _f10._METRICS[name], tuple(_f10._FIELD_SOURCE_META[name]))
                 for name in _f10._METRICS) != _FIELD_MATRIX
    ):
        _reject("PAPER_DAILY_FINANCIAL_PRODUCER_BINDING_CHANGED")
    return {
        "contract_id": FINANCIAL_SOURCE_USE_CONTRACT,
        "provider_id": FINANCIAL_SOURCE_PROVIDER_ID,
        "data_contract_id": _f10.SOURCE_RESPONSE_CONTRACT,
        "upstream": _f10.SOURCE_NAME,
        "endpoint": _f10.ENDPOINT,
        "configuration_digest": spec.account_configuration_digest,
        "daily_context_digest": _digest(base),
        "usage_purpose": "PERSONAL_NONCOMMERCIAL_RESEARCH",
        "decision_ids": ["D-016", "D-019", "D-021", "D-022"],
        "field_matrix": [[name, raw, list(meta)] for name, raw, meta in _FIELD_MATRIX],
        "point_in_time_policy": _f10.POINT_IN_TIME_POLICY,
        "published_day_precision": _f10.PUBLISHED_DAY_PRECISION,
        "historical_pit_qualified": False,
        "exchange_scope": ["SH", "SZ"],
    }


def _verify_request(owner, request):
    from aq_next.data.paper_daily_source_rights import _verify_request as verify_context

    if (
        not isinstance(request, Mapping)
        or request.get("provider_contract_id") != FINANCIAL_SOURCE_USE_CONTRACT
        or request.get("purpose") != FINANCIAL_INPUT_PURPOSE
    ):
        _reject("PAPER_DAILY_FINANCIAL_REQUEST_INVALID")
    symbols = request.get("symbols")
    if (type(symbols) is not tuple or not symbols
            or any(type(item) is not str or re.fullmatch(r"[0-9]{6}\.(SH|SZ)", item) is None
                   for item in symbols)):
        _reject("PAPER_DAILY_FINANCIAL_SCOPE_UNSUPPORTED")
    # Only the original daily context predicate is reused. Its RAW/model grant
    # is never issued or returned here; the financial grant is independent.
    projected = dict(request)
    projected["provider_contract_id"] = "AQN-PAPER-DAILY-SOURCE-USE/1"
    projected["purpose"] = "DAILY_PAPER_FACTS"
    from aq_next.data.paper_daily_source_rights import _current_binding

    spec, _base = _current_binding(owner, policy_digest=request["policy_digest"])
    verify_context(owner, projected,
                   personal=_base.get("research_policy", {}).get("mode") == "PERSONAL_LOCAL_RESEARCH")
    binding = daily_financial_source_binding(owner, spec)
    if request.get("daily_financial_binding") != binding:
        _reject("PAPER_DAILY_FINANCIAL_BINDING_STALE")
    return binding


def _financial_source_rights_factory(*, _personal=False):
    """Construct, but do not register, one sealed independent source factory."""
    import aq_next.data.paper_market_data as market

    token = market._PIT_RIGHTS_OWNER_CONTRACT_TOKEN
    qualification = "PERSONAL_RESEARCH" if _personal else "SOURCE"
    provider_id = _bs.PROVIDER_ID if _personal else FINANCIAL_SOURCE_PROVIDER_ID
    public_evidence = (_bs.ENDPOINT,) if _personal else FINANCIAL_SOURCE_PUBLIC_EVIDENCE

    def verify(owner, req):
        binding = _verify_request(owner, req)
        if (binding["provider_id"] == _bs.PROVIDER_ID) is not _personal:
            _reject("PAPER_DAILY_FINANCIAL_BINDING_STALE")
        return binding

    def bind(owner, request):
        verify(owner, request)
        state = {"contract": None, "grant": None, "revoked": False,
                 "generation": owner._qualification_source_rights_generation}

        def identity(actual, grant):
            if (actual is not owner or type(grant) is not market._PITSourceRightsOwnerGrant
                    or state["grant"] is not grant or grant._owner is not owner
                    or grant._contract is not state["contract"]
                    or grant._issuer_token is not token
                    or grant.provider_contract_id != FINANCIAL_SOURCE_USE_CONTRACT
                    or grant.qualification != qualification):
                _reject("PAPER_DAILY_FINANCIAL_GRANT_NOT_CURRENT")

        def request_digest(req):
            body = dict(req)
            if type(body.get("symbols")) is tuple:
                body["symbols"] = list(body["symbols"])
            return _digest(body)

        def issue(actual, req):
            if (actual is not owner or state["grant"] is not None
                    or owner._qualification_source_rights_generation != state["generation"]):
                _reject("PAPER_DAILY_FINANCIAL_GRANT_STATE_INVALID")
            binding = verify(owner, req)
            grant = market._PITSourceRightsOwnerGrant._issue(
                issuer_token=token, provider_contract_id=FINANCIAL_SOURCE_USE_CONTRACT,
                request_digest=request_digest(req), source_generation=1, rights_generation=1,
                revocation_generation=state["generation"] + 1, qualification=qualification,
                evidence_digest=_digest([binding, list(public_evidence)]),
                _contract=state["contract"], _owner=owner, _issuer_token=token,
            )
            state["grant"] = grant
            return grant

        def revalidate(actual, grant, req):
            identity(actual, grant)
            binding = verify(owner, req)
            if (state["revoked"] or owner._qualification_source_rights_generation != state["generation"]
                    or grant.request_digest != request_digest(req)
                    or grant.revocation_generation != state["generation"] + 1
                    or grant.source_generation != 1 or grant.rights_generation != 1
                    or grant.evidence_digest != _digest([binding, list(public_evidence)])):
                _reject("PAPER_DAILY_FINANCIAL_GRANT_NOT_CURRENT")
            return grant

        def revoke(actual, grant):
            identity(actual, grant)
            state["revoked"] = True

        contract = market._PITSourceRightsOwnerContract._admit(
            issuer_token=token, provider_contract_id=FINANCIAL_SOURCE_USE_CONTRACT,
            provider_id=provider_id, market_owner=owner, qualification=qualification,
            issue_owner_grant=issue, revalidate_owner_grant=revalidate, revoke_owner_grant=revoke,
        )
        state["contract"] = contract
        return contract

    return market._PITSourceRightsOwnerFactory._admit(
        issuer_token=market._PIT_RIGHTS_OWNER_FACTORY_TOKEN,
        provider_contract_id=FINANCIAL_SOURCE_USE_CONTRACT,
        provider_id=provider_id,
        adapter_type=market.ObservedPaperMarketData, qualification=qualification, bind_owner=bind,
    )


def personal_financial_source_factory():
    """Exact D041 factory for the original owner; never a SOURCE catalog entry."""
    global _PERSONAL_FACTORY
    with _FACTORY_LOCK:
        if _PERSONAL_FACTORY is None:
            _PERSONAL_FACTORY = _financial_source_rights_factory(_personal=True)
        return _PERSONAL_FACTORY


def _current_financial_rights(owner, spec, instruments):
    from aq_next.data.paper_market_data import PaperMarketQualificationSourceRights
    from aq_next.data.paper_daily_source_consumer import _daily_source_scope_symbols

    if (type(instruments) is not tuple or not instruments
            or any(type(item) is not str or _INSTRUMENT.fullmatch(item) is None for item in instruments)
            or instruments != tuple(sorted(set(instruments)))):
        _reject("PAPER_DAILY_FINANCIAL_SCOPE_UNSUPPORTED")
    symbols = tuple(f"{item.split('.')[2]}.{item.split('.')[1]}" for item in instruments)
    _daily_source_scope_symbols(owner, spec, symbols)
    for entry in reversed(tuple(owner._qualification_source_rights_issued.values())):
        if type(entry) is not tuple or len(entry) != 5:
            continue
        capability = entry[0]
        if (type(capability) is not PaperMarketQualificationSourceRights
                or capability._owner is not owner or capability._runtime is not owner._runtime
                or capability._policy is not spec.policy
                or (capability.provider_id, capability.qualification) not in {
                    (FINANCIAL_SOURCE_PROVIDER_ID, "SOURCE"), (_bs.PROVIDER_ID, "PERSONAL_RESEARCH")}
                or capability.provider_contract_id != FINANCIAL_SOURCE_USE_CONTRACT
                or capability.purpose != FINANCIAL_INPUT_PURPOSE
                or id(capability) in owner._qualification_source_rights_revoked
                or type(capability.symbols) is not tuple or not set(symbols).issubset(capability.symbols)):
            continue
        checked = owner.revalidate_qualification_source_rights(
            capability, resources=capability._resources, application=capability._application,
            profile_lease=capability._profile_lease, execution_policy=spec.policy,
            configuration_digest=capability.configuration_digest,
            resource_binding_digest=capability.resource_binding_digest,
            qualified_scope_digest=capability.qualified_scope_digest,
            symbols=capability.symbols, purpose=FINANCIAL_INPUT_PURPOSE,
        )
        if checked is capability:
            return checked
    _reject("PAPER_DAILY_FINANCIAL_SOURCE_RIGHTS_NOT_READY")


def build_daily_financial_source_readers(*, market_owner, approved_uses=()):
    """Return exact enriched-request readers; construction performs no I/O."""
    from aq_next.data.paper_daily_snapshot_model_input import _approved_uses, _instant
    from aq_next.data.paper_market_data import ObservedPaperMarketData, PaperMarketDataError
    from aq_next.data.snapshot_model_input import (
        SnapshotModelInputError, SnapshotModelInputRightsEvidence, SnapshotModelInputRightsRequest, _uses,
    )

    if type(market_owner) is not ObservedPaperMarketData:
        _reject("PAPER_DAILY_FINANCIAL_OWNER_INVALID")
    approved = _approved_uses(approved_uses)

    def preflight(request):
        from aq_next.data.analysis_snapshot_acquisition import MAX_REQUEST_BYTES, _public
        from aq_next.data.paper_daily_source_consumer import _context

        encoded, checked = _public(request)
        producer = _producer(market_owner)
        _runtime, spec, _state, _days, _reading = _context(market_owner)
        expected_scope = (_bs.request_scope(*_bs.current_report_period(_reading.upper)) if producer is _bs
                          else {"report_order": "REPORT_DATE_DESC", "max_rows": _f10.MAX_ROWS_PER_RESPONSE,
                                "max_reports": _f10.MAX_REPORTS_PER_SYMBOL})
        fields = {"provider_id", "provider_contract_id", "domain", "instrument_id", "price_basis",
                  "operation", "analysis_request_id", "analysis_instrument_ids", "upstream",
                  "scope", "max_response_bytes", "requested_fields"}
        instruments = checked.get("analysis_instrument_ids")
        selected = checked.get("instrument_id")
        if (len(encoded.encode("utf-8")) > MAX_REQUEST_BYTES or set(checked) != fields
                or checked.get("provider_id") != producer.PROVIDER_ID
                or checked.get("provider_contract_id") != producer.SOURCE_RESPONSE_CONTRACT
                or checked.get("upstream") != producer.SOURCE_NAME or checked.get("domain") != "FINANCIAL"
                or checked.get("price_basis") != "FINANCIAL"
                or checked.get("operation") != "FETCH_FINANCIAL_REPORTS"
                or checked.get("requested_fields") != list(_fields(producer))
                or checked.get("scope") != expected_scope
                or (producer is _bs and any(type(checked["scope"].get(k)) is not int for k in ("year", "quarter", "max_rows", "max_reports")))
                or type(checked.get("max_response_bytes")) is not int
                or checked["max_response_bytes"] != producer.MAX_RESPONSE_BYTES
                or type(instruments) is not list or not 1 <= len(instruments) <= _f10.MAX_SYMBOLS
                or any(type(item) is not str or _ALL_INSTRUMENT.fullmatch(item) is None for item in instruments)
                or instruments != sorted(set(instruments))
                or type(selected) is not str or _INSTRUMENT.fullmatch(selected) is None or selected not in instruments
                or type(checked.get("analysis_request_id")) is not str
                or re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", checked["analysis_request_id"]) is None):
            _reject("PAPER_DAILY_FINANCIAL_REQUEST_INVALID")
        scope_symbols = {f"{item.split('.')[2]}.{item.split('.')[1]}" for item in instruments}
        if not scope_symbols.issubset(spec.symbols):
            _reject("PAPER_DAILY_FINANCIAL_SCOPE_UNSUPPORTED")
        capability = _current_financial_rights(market_owner, spec, (selected,))
        return {
            "schema": "AQN-PAPER-DAILY-FINANCIAL-ACQUISITION-SOURCE/1",
            "provider_id": producer.PROVIDER_ID, "provider_contract_id": producer.SOURCE_RESPONSE_CONTRACT,
            "source_use_contract_id": FINANCIAL_SOURCE_USE_CONTRACT,
            "configuration_digest": spec.account_configuration_digest,
            "source_binding": daily_financial_source_binding(market_owner, spec),
            "source_rights_generation": market_owner._qualification_source_rights_generation,
            "rights_evidence_digest": capability.evidence_digest,
            "fields": list(_fields(producer)), "historical_pit_qualified": False,
        }

    def verify(request):
        from aq_next.data.paper_daily_acquisition_receipt import validate_daily_financial_snapshot_acquisition
        from aq_next.data.paper_daily_source_consumer import _context
        from aq_next.data.snapshot_source_evidence import (
            SnapshotSourceEvidenceError, project_snapshot_model_input_evidence,
        )
        from aq_next.data.snapshots import Snapshot, SnapshotImportError, SnapshotStore

        producer = _producer(market_owner)
        if (type(request) is not SnapshotModelInputRightsRequest or type(request.source_bindings_json) is not str
                or request.domain != "FINANCIAL" or request.price_basis != "RAW"
                or type(request.instrument_id) is not str or _INSTRUMENT.fullmatch(request.instrument_id) is None
                or type(request.field) is not str or request.field not in _fields(producer)):
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_DAILY_FINANCIAL_REQUEST_INVALID")
        if not set(_uses(request.required_uses)).issubset(approved):
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_DAILY_USE_AUTHORIZATION_PENDING")
        # The profit digits are the same text whichever model reads them; a
        # remote dispatch is authorized by the account's bound route, so the
        # producer's location no longer narrows the use set.
        if producer is _bs and set(request.required_uses) - {"LOCAL_MODEL_INPUT", "REMOTE_MODEL_INPUT"}:
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_DAILY_USE_AUTHORIZATION_PENDING")
        try:
            runtime, spec, _state, _days, reading = _context(market_owner)
            if (request.account_id != spec.account_id
                    or request.configuration_digest != spec.account_configuration_digest):
                raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_DAILY_ACCOUNT_MISMATCH")
            if (type(request.snapshot) is not Snapshot or type(request.snapshot_store) is not SnapshotStore
                    or request.snapshot_store is not runtime._snapshot_store):
                raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_DAILY_STORE_MISMATCH")
            cutoff = _instant(request.knowledge_cutoff, code="SNAPSHOT_MODEL_INPUT_DAILY_CUTOFF_INVALID")
            stored_cutoff = _instant(request.snapshot_knowledge_cutoff, code="SNAPSHOT_MODEL_INPUT_DAILY_CUTOFF_INVALID")
            if cutoff > stored_cutoff or stored_cutoff > reading.lower:
                raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_DAILY_CAPTURE_AFTER_CUTOFF")
            loaded = request.snapshot_store.load_imported_snapshot(
                request.snapshot.content_hash, knowledge_cutoff=stored_cutoff,
            )
            if (loaded.snapshot_id != request.snapshot.snapshot_id
                    or loaded.revision_id != request.snapshot.revision_id
                    or loaded.content_hash != request.snapshot.content_hash
                    or loaded.source.provider_id not in {"efinance-eastmoney@0.5.9", "akshare-tencent-sina@1.18.95"}):
                raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_DAILY_SNAPSHOT_IDENTITY_MISMATCH")
            instruments = (request.instrument_id,)
            receipt = validate_daily_financial_snapshot_acquisition(market_owner, loaded, instrument_ids=instruments)
            capability = _current_financial_rights(market_owner, spec, instruments)
            binding = daily_financial_source_binding(market_owner, spec)
            projection = project_snapshot_model_input_evidence(
                loaded, instrument_id=request.instrument_id, domain=request.domain, field=request.field,
                price_basis=request.price_basis, records_json=request.records_json,
                knowledge_cutoff=request.knowledge_cutoff,
            )
            from aq_next.persistence.ledger import canonical

            if canonical(projection) != request.source_bindings_json:
                raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_DAILY_FINANCIAL_PROJECTION_CHANGED")
            for row in projection["records"]:
                source = row["source"]
                if tuple(source.get(name) for name in ("provider_id", "provider_contract_id", "upstream")) != (
                    producer.PROVIDER_ID, producer.SOURCE_RESPONSE_CONTRACT, producer.SOURCE_NAME,
                ):
                    raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_SOURCE_CONTRACT_UNSUPPORTED")
                provenance = row["financial_provenance"]
                first_seen = _instant(provenance.get("first_observed_at"), code="SNAPSHOT_MODEL_INPUT_DAILY_CUTOFF_INVALID")
                if first_seen > cutoff:
                    raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_DAILY_CAPTURE_AFTER_CUTOFF")
                for capture in (row["capture"], row["first_observation_capture"]):
                    if capture is None:
                        continue
                    for name in ("acquired_at_start", "acquired_at_end"):
                        if _instant(capture.get(name), code="SNAPSHOT_MODEL_INPUT_DAILY_CUTOFF_INVALID") > cutoff:
                            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_DAILY_CAPTURE_AFTER_CUTOFF")
            # Repeat the actual owner/current rights checks immediately before
            # returning; public projections/digests never substitute for them.
            runtime2, spec2, _state2, _days2, _reading2 = _context(market_owner)
            if (runtime2 is not runtime or spec2.account_id != request.account_id
                    or spec2.account_configuration_digest != request.configuration_digest
                    or daily_financial_source_binding(market_owner, spec2) != binding
                    or validate_daily_financial_snapshot_acquisition(market_owner, loaded, instrument_ids=instruments) is not receipt
                    or _current_financial_rights(market_owner, spec2, instruments) is not capability):
                raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_DAILY_RIGHTS_CHANGED")
            return SnapshotModelInputRightsEvidence(
                request_digest=request.request_digest, allowed_uses=approved,
                source_evidence_digest=_digest({"projection": projection, "receipt": {
                    "content_hash": receipt.content_hash, "financial_scope": list(receipt.financial_scope),
                    "data_usage_ids": list(receipt.data_usage_ids), "source_manifest_digest": receipt.source_manifest_digest,
                }}),
                rights_evidence_digest=_digest({"binding": binding, "evidence": capability.evidence_digest,
                    "approved_uses": list(approved), "owner_generation": market_owner._qualification_source_rights_generation}),
                rights_generation=str(capability.rights_generation),
                revocation_generation=str(capability.revocation_generation),
            )
        except (PaperMarketDataError, SnapshotSourceEvidenceError, SnapshotImportError) as exc:
            raise SnapshotModelInputError(exc.code) from None

    return preflight, verify
