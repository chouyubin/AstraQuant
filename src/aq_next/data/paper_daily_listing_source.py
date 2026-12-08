"""Sealed static source-use contract for current Eastmoney listing metadata.

This module adds one distinct contract for the three fixed public listing
fields (``f57`` code, ``f58`` name and ``f189`` listing date).  It does not
register a catalog entry, issue a rights object during import, open a network
callback, or grant any model destination, ST/tradability, exchange-membership,
financial/news, historical PIT/minute/RAW-price or broker authority.  D016
approves personal non-commercial research use only; the actual source-use
qualification still has to be issued and revalidated through the original
sealed owner contract.
"""
from __future__ import annotations

from collections.abc import Mapping
import functools
import hashlib
import re
from typing import Any
from threading import RLock


LISTING_SOURCE_USE_CONTRACT = "AQN-PAPER-DAILY-LISTING-SOURCE-USE/1"
LISTING_FACTS_PURPOSE = "DAILY_LISTING_FACTS"
LISTING_SOURCE_PROVIDER_ID = "EASTMONEY_SINGLE_STOCK_LISTING_METADATA"
LISTING_SOURCE_USAGE_PURPOSE = "PERSONAL_NONCOMMERCIAL_RESEARCH"
LISTING_SOURCE_DECISION_ID = "D-016"
LISTING_SOURCE_QUALIFICATION = "SOURCE"
LISTING_SOURCE_FIELDS = ("f57", "f58", "f189")

# Public field/purpose evidence read by the controller on 2026-11-05.  These
# strings are evidence text only; they are not a network call or a licence.
LISTING_SOURCE_PUBLIC_EVIDENCE = (
    (
        "AKSHARE",
        "https://github.com/akfamily/akshare/blob/main/akshare/stock/stock_info_em.py",
        "stock_individual_info_em maps f57/f58/f189; endpoint push2.eastmoney.com/api/qt/stock/get",
    ),
    (
        "AKSHARE",
        "https://akshare.akfamily.xyz/introduction.html",
        "academic research purpose",
    ),
)
LISTING_SOURCE_BOUNDARY = (
    "D016 personal noncommercial research approved, not third-party extra permission",
    "data fields ONLY f57 code,f58 name,f189 listing date from fixed public endpoint",
    "local deterministic daily listing-age check only",
    "NO model destination, ST/tradability, current exchange membership, financial/news",
    "NO historical PIT/minute/RAW price or broker authority",
)

_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_INSTRUMENT_RE = re.compile(r"CN\.(?:SH|SZ|BJ)\.[0-9]{6}\Z")
_PERSONAL_FACTORY = None
_FACTORY_LOCK = RLock()


def _listing_identity(owner):
    from aq_next.data.personal_research_source import personal_source_policy
    from aq_next.data.official_listing_dates import PROVIDER_ID

    return ((PROVIDER_ID, "PERSONAL_RESEARCH") if personal_source_policy(owner) is not None
            else (LISTING_SOURCE_PROVIDER_ID, LISTING_SOURCE_QUALIFICATION))


def _official_listing_binding(owner, spec, base):
    from aq_next.data.official_listing_dates import OfficialListingDateProvider, PROVIDER_ID, CONTRACT_ID

    provider = getattr(owner, "_daily_listing_provider", None)
    issued = getattr(owner, "_daily_listing_provider_issued", None)
    if provider is None:
        _reject("PAPER_DAILY_LISTING_WAITING_OBSERVATION")
    if (type(provider) is not OfficialListingDateProvider or type(issued) is not tuple
            or len(issued) != 2 or issued[0] is not provider
            or provider._lease is not owner._runtime.profile_lease):
        _reject("PAPER_DAILY_LISTING_PROVIDER_BINDING_INVALID")
    for name in ("binding_snapshot", "fetch", "evidence_binding", "validate_capture"):
        method = getattr(provider, name, None)
        if (getattr(method, "__self__", None) is not provider
                or getattr(method, "__func__", None) is not getattr(OfficialListingDateProvider, name)):
            _reject("PAPER_DAILY_LISTING_PROVIDER_BINDING_INVALID")
    if (owner._daily_listing_fetch_issued is not OfficialListingDateProvider.fetch
            or issued[1] != provider.binding_snapshot()):
        _reject("PAPER_DAILY_LISTING_PROVIDER_BINDING_STALE")
    evidence = provider.evidence_binding()
    return dict(contract_id=LISTING_SOURCE_USE_CONTRACT, provider_id=PROVIDER_ID,
                data_contract_id=CONTRACT_ID, configuration_digest=spec.account_configuration_digest,
                provider_identity=id(provider),
                binding_digest=hashlib.sha256(repr((issued[1], evidence, base)).encode()).hexdigest(),
                usage_purpose="PERSONAL_NONCOMMERCIAL_LOCAL", decision_id="D041",
                third_party_rights="UNKNOWN", historical_pit_qualified=False,
                local_use="DAILY_LISTING_AGE_ONLY", directory=evidence)


def _reject(code: str) -> None:
    from aq_next.data.paper_market_data import PaperMarketDataError

    raise PaperMarketDataError(code)


def _is_digest(value: Any) -> bool:
    return type(value) is str and _SHA256.fullmatch(value) is not None


def _request_digest(request: Mapping[str, Any]) -> str:
    """Hash the complete request exactly like the original daily contract."""
    import aq_next.data.paper_market_data as market_data

    body = dict(request)
    if type(body.get("symbols")) is tuple:
        body["symbols"] = list(body["symbols"])
    return hashlib.sha256(
        market_data._canonical(body).encode("utf-8")
    ).hexdigest()


def _evidence_digest(binding: Mapping[str, Any]) -> str:
    """Digest only the fixed field/use evidence and current binding identity."""
    import aq_next.data.paper_market_data as market_data

    if binding.get("decision_id") == "D041":
        return hashlib.sha256(market_data._canonical(binding).encode("utf-8")).hexdigest()
    payload = [
        "AQN-PAPER-DAILY-LISTING-SOURCE-USE-EVIDENCE/1",
        LISTING_SOURCE_USE_CONTRACT,
        LISTING_SOURCE_PROVIDER_ID,
        LISTING_SOURCE_QUALIFICATION,
        binding["data_contract_id"],
        binding["configuration_digest"],
        binding["provider_identity"],
        binding["binding_digest"],
        LISTING_SOURCE_USAGE_PURPOSE,
        LISTING_SOURCE_DECISION_ID,
        [list(row) for row in LISTING_SOURCE_PUBLIC_EVIDENCE],
        list(LISTING_SOURCE_FIELDS),
        list(LISTING_SOURCE_BOUNDARY),
    ]
    return hashlib.sha256(
        market_data._canonical(payload).encode("utf-8")
    ).hexdigest()


def daily_listing_source_binding(owner: Any, spec: Any) -> dict[str, Any]:
    """Return the exact static listing-source binding without issuing rights.

    The original daily binding remains the CONFIG/7/Lease/source context
    predicate only.  The independent listing provider pin below is what makes
    this dictionary a listing-field binding; neither dictionary is a grant.
    """
    from aq_next.data.eastmoney_listing_dates import (
        CONTRACT_ID as READER_CONTRACT_ID,
        ENDPOINT as READER_ENDPOINT,
        FIELDS as READER_FIELDS,
        PROVIDER_ID as READER_PROVIDER_ID,
        EastmoneyListingDateProvider,
        _default_transport,
    )
    from aq_next.data.paper_daily_source_consumer import daily_source_static_binding
    from aq_next.data.paper_daily_source_rights import DAILY_SOURCE_USE_CONTRACT

    base = daily_source_static_binding(owner, spec)
    if type(base) is not dict or base.get("contract_id") != DAILY_SOURCE_USE_CONTRACT:
        _reject("PAPER_DAILY_SOURCE_BINDING_INVALID")
    if base.get("research_policy", {}).get("mode") == "PERSONAL_LOCAL_RESEARCH":
        return _official_listing_binding(owner, spec, base)

    provider = getattr(owner, "_daily_listing_provider", None)
    issued = getattr(owner, "_daily_listing_provider_issued", None)
    if type(provider) is not EastmoneyListingDateProvider:
        _reject("PAPER_DAILY_LISTING_PROVIDER_INVALID")
    if type(issued) is not tuple or len(issued) != 2 or issued[0] is not provider:
        _reject("PAPER_DAILY_LISTING_PROVIDER_BINDING_INVALID")
    captured = issued[1]
    if type(captured) is not tuple:
        _reject("PAPER_DAILY_LISTING_PROVIDER_BINDING_INVALID")
    # Only the original class method may describe the provider; an instance
    # override or same-named replacement cannot be pinned as this contract.
    snapshot_reader = getattr(provider, "binding_snapshot", None)
    if (getattr(snapshot_reader, "__self__", None) is not provider
            or getattr(snapshot_reader, "__func__", None) is not EastmoneyListingDateProvider.binding_snapshot):
        _reject("PAPER_DAILY_LISTING_PROVIDER_BINDING_INVALID")
    # A custom transport (including a same-named replacement) is never the
    # fixed public endpoint used by this contract.
    if getattr(provider, "_transport", None) is not _default_transport:
        _reject("PAPER_DAILY_LISTING_TRANSPORT_INVALID")

    current = provider.binding_snapshot()
    if type(current) is not tuple or captured != current:
        _reject("PAPER_DAILY_LISTING_PROVIDER_BINDING_STALE")

    fetch = getattr(provider, "fetch", None)
    fetch_issued = getattr(owner, "_daily_listing_fetch_issued", None)
    if (
        not callable(fetch)
        or getattr(fetch, "__self__", None) is not provider
        or getattr(fetch, "__func__", None) is not fetch_issued
        or fetch_issued is not EastmoneyListingDateProvider.fetch
    ):
        _reject("PAPER_DAILY_LISTING_FETCH_BINDING_INVALID")

    # The captured callback ids above pin the main clock closure.  Default
    # transport construction keeps the provider's original UTC clock; any
    # other clock must be a bound/partial callback captured at construction.
    clock = getattr(provider, "_clock", None)
    if not callable(clock):
        _reject("PAPER_DAILY_LISTING_CLOCK_INVALID")
    from aq_next.data.eastmoney_listing_dates import _utc_now

    if (
        clock is not _utc_now
        and (
            getattr(clock, "__self__", None) is provider
            or (
                not hasattr(clock, "__self__")
                and not isinstance(clock, functools.partial)
            )
        )
    ):
        _reject("PAPER_DAILY_LISTING_CLOCK_INVALID")

    configuration_digest = base.get("configuration_digest")
    if type(configuration_digest) is not str or not _is_digest(configuration_digest):
        _reject("PAPER_DAILY_SOURCE_BINDING_INVALID")
    if (
        base.get("provider_id") is None
        or READER_PROVIDER_ID != LISTING_SOURCE_PROVIDER_ID
        or READER_ENDPOINT != "https://push2.eastmoney.com/api/qt/stock/get"
        or tuple(READER_FIELDS) != LISTING_SOURCE_FIELDS
    ):
        _reject("PAPER_DAILY_LISTING_PROVIDER_BINDING_INVALID")

    return {
        "contract_id": LISTING_SOURCE_USE_CONTRACT,
        "provider_id": LISTING_SOURCE_PROVIDER_ID,
        "data_contract_id": READER_CONTRACT_ID,
        "configuration_digest": configuration_digest,
        "provider_identity": id(provider),
        "binding_digest": hashlib.sha256(
            repr(current).encode("utf-8")
        ).hexdigest(),
        "usage_purpose": LISTING_SOURCE_USAGE_PURPOSE,
        "decision_id": LISTING_SOURCE_DECISION_ID,
    }


def _listing_request_read_purpose_allowed(source_binding: Any) -> bool:
    """Keep account and committed-order grants outside manual listing use."""
    if type(source_binding) is not dict:
        return False
    read_purpose = source_binding.get("daily_read_purpose")
    return read_purpose is None or read_purpose == "MANUAL_NEW_ORDER"


def _verify_listing_request(owner: Any, request: Mapping[str, Any]) -> dict[str, Any]:
    """Validate one listing request inside its exact local source revision scope."""
    from aq_next.data.paper_daily_acquisition import _factory_policy_validation_scope

    # The projected daily check and listing binding are synchronous local
    # validation only. Reuse one entry snapshot across both; the scope rechecks
    # the protected configuration revision on exit and encloses no provider I/O.
    with _factory_policy_validation_scope(owner):
        return _verify_listing_request_current(owner, request)


def _verify_listing_request_current(owner: Any, request: Mapping[str, Any]) -> dict[str, Any]:
    """Validate this contract's request after the original daily predicate."""
    import aq_next.data.paper_market_data as market_data
    from aq_next.data.paper_daily_source_rights import (
        _DIGEST_FIELDS,
        _REQUEST_FIELDS,
        _is_digest as daily_is_digest,
        _verify_request as daily_verify_request,
    )

    if type(owner) is not market_data.ObservedPaperMarketData:
        _reject("PAPER_DAILY_SOURCE_OWNER_INVALID")
    if (
        not isinstance(request, Mapping)
        or not _REQUEST_FIELDS.issubset(request)
        or "daily_listing_binding" not in request
    ):
        _reject("PAPER_DAILY_LISTING_REQUEST_INVALID")
    if (
        request["schema_id"]
        != market_data.PAPER_MARKET_QUALIFICATION_SOURCE_RIGHTS_SCHEMA_ID
        or request["provider_contract_id"] != LISTING_SOURCE_USE_CONTRACT
        or request["purpose"] != LISTING_FACTS_PURPOSE
    ):
        _reject("PAPER_DAILY_LISTING_REQUEST_INVALID")
    if not all(daily_is_digest(request[name]) for name in _DIGEST_FIELDS):
        _reject("PAPER_DAILY_LISTING_REQUEST_INVALID")
    if not _listing_request_read_purpose_allowed(request.get("daily_source_binding")):
        _reject("PAPER_DAILY_LISTING_PURPOSE_INVALID")

    # The original daily request check is only a context predicate.  Project
    # the contract and purpose back to the already-audited daily contract;
    # this explicitly grants no listing field and its grant is never returned.
    projected = dict(request)
    projected["provider_contract_id"] = "AQN-PAPER-DAILY-SOURCE-USE/1"
    projected["purpose"] = "DAILY_PAPER_FACTS"
    from aq_next.data.paper_daily_source_rights import _current_binding

    spec, _base = _current_binding(
        owner, policy_digest=request["policy_digest"],
        daily_source_binding=request["daily_source_binding"],
    )
    context = daily_verify_request(owner, projected,
        personal=_base.get("research_policy", {}).get("mode") == "PERSONAL_LOCAL_RESEARCH")
    if type(context) is not dict or context != request["daily_source_binding"]:
        _reject("PAPER_DAILY_LISTING_CONTEXT_MISMATCH")

    fresh = daily_listing_source_binding(owner, spec)
    if request["daily_listing_binding"] != fresh:
        _reject("PAPER_DAILY_LISTING_BINDING_STALE")
    personal = fresh.get("decision_id") == "D041"
    from aq_next.data.official_listing_dates import PROVIDER_ID as official_id, CONTRACT_ID as official_contract
    if (
        fresh["contract_id"] != LISTING_SOURCE_USE_CONTRACT
        or fresh["provider_id"] != (official_id if personal else LISTING_SOURCE_PROVIDER_ID)
        or fresh["data_contract_id"] != (official_contract if personal else "EASTMONEY_SINGLE_STOCK_LISTING_METADATA/1")
        or fresh["usage_purpose"] != ("PERSONAL_NONCOMMERCIAL_LOCAL" if personal else LISTING_SOURCE_USAGE_PURPOSE)
        or fresh["decision_id"] != ("D041" if personal else LISTING_SOURCE_DECISION_ID)
        or fresh["configuration_digest"] != request["configuration_digest"]
    ):
        _reject("PAPER_DAILY_LISTING_BINDING_INVALID")
    return fresh


def _grant_identity(grant: Any, *, owner: Any, state: dict[str, Any]) -> bool:
    from aq_next.data.paper_market_data import _PITSourceRightsOwnerGrant

    return (
        type(grant) is _PITSourceRightsOwnerGrant
        and state["contract"] is not None
        and grant._contract is state["contract"]
        and grant._owner is owner
        and grant._issuer_token is _contract_token()
        and grant.provider_contract_id == LISTING_SOURCE_USE_CONTRACT
        and grant.qualification == state["qualification"]
        and id(grant) in state["issued"]
    )


def _contract_token() -> object:
    import aq_next.data.paper_market_data as market_data

    return market_data._PIT_RIGHTS_OWNER_CONTRACT_TOKEN


def _issue_grant(
    owner: Any, actual: Any, request: Mapping[str, Any], state: dict[str, Any],
) -> Any:
    from aq_next.data.paper_market_data import _PITSourceRightsOwnerGrant

    if actual is not owner or state["contract"] is None or state["issued"]:
        _reject("PAPER_DAILY_LISTING_GRANT_STATE_INVALID")
    binding = _verify_listing_request(owner, request)
    generation = owner._qualification_source_rights_generation
    grant = _PITSourceRightsOwnerGrant._issue(
        issuer_token=_contract_token(),
        provider_contract_id=LISTING_SOURCE_USE_CONTRACT,
        request_digest=_request_digest(request),
        source_generation=1,
        rights_generation=1,
        revocation_generation=generation + 1,
        qualification=state["qualification"],
        evidence_digest=_evidence_digest(binding),
        _contract=state["contract"],
        _owner=owner,
        _issuer_token=_contract_token(),
    )
    state["issued"].add(id(grant))
    state["owner_generation"] = generation
    state["request_digest"] = _request_digest(request)
    return grant


def _revalidate_grant(
    owner: Any, actual: Any, grant: Any, request: Mapping[str, Any],
    state: dict[str, Any],
) -> Any:
    if (
        actual is not owner
        or not _grant_identity(grant, owner=owner, state=state)
        or id(grant) in state["revoked"]
    ):
        _reject("PAPER_DAILY_LISTING_GRANT_NOT_CURRENT")
    binding = _verify_listing_request(owner, request)
    digest = _request_digest(request)
    if (
        state["owner_generation"] is None
        or state["request_digest"] != digest
        or grant.request_digest != digest
        or owner._qualification_source_rights_generation != state["owner_generation"]
        or grant.revocation_generation != state["owner_generation"] + 1
        or not _is_digest(grant.evidence_digest)
        or grant.evidence_digest != _evidence_digest(binding)
        or any(
            type(getattr(grant, name, None)) is not int
            or getattr(grant, name) <= 0
            for name in (
                "source_generation", "rights_generation", "revocation_generation",
            )
        )
    ):
        _reject("PAPER_DAILY_LISTING_GRANT_NOT_CURRENT")
    return grant


def _revoke_grant(owner: Any, actual: Any, grant: Any, state: dict[str, Any]) -> None:
    if actual is not owner or not _grant_identity(grant, owner=owner, state=state):
        _reject("PAPER_DAILY_LISTING_GRANT_REVOKE_INVALID")
    if id(grant) in state["revoked"]:
        return
    state["revoked"].add(id(grant))


def _bind_owner(owner: Any, request: Mapping[str, Any], *, personal=False) -> Any:
    from aq_next.data.paper_market_data import _PITSourceRightsOwnerContract

    provider_id, qualification = _listing_identity(owner)
    if (qualification == "PERSONAL_RESEARCH") is not personal:
        _reject("PAPER_DAILY_LISTING_PROVIDER_BINDING_INVALID")
    _verify_listing_request(owner, request)
    state: dict[str, Any] = {
        "contract": None,
        "issued": set(),
        "revoked": set(),
        "owner_generation": None,
        "request_digest": None,
        "qualification": qualification,
    }
    contract = _PITSourceRightsOwnerContract._admit(
        issuer_token=_contract_token(),
        provider_contract_id=LISTING_SOURCE_USE_CONTRACT,
        provider_id=provider_id,
        market_owner=owner,
        qualification=qualification,
        issue_owner_grant=lambda actual, req: _issue_grant(
            owner, actual, req, state,
        ),
        revalidate_owner_grant=lambda actual, grant, req: _revalidate_grant(
            owner, actual, grant, req, state,
        ),
        revoke_owner_grant=lambda actual, grant: _revoke_grant(
            owner, actual, grant, state,
        ),
    )
    state["contract"] = contract
    return contract


def _listing_source_rights_factory() -> Any:
    """Build (but do not register) the sealed listing-source factory."""
    import aq_next.data.paper_market_data as market_data

    return market_data._PITSourceRightsOwnerFactory._admit(
        issuer_token=market_data._PIT_RIGHTS_OWNER_FACTORY_TOKEN,
        provider_contract_id=LISTING_SOURCE_USE_CONTRACT,
        provider_id=LISTING_SOURCE_PROVIDER_ID,
        adapter_type=market_data.ObservedPaperMarketData,
        qualification=LISTING_SOURCE_QUALIFICATION,
        bind_owner=_bind_owner,
    )


def personal_listing_source_factory():
    """The exact D041 listing owner, outside the vendor SOURCE catalog."""
    global _PERSONAL_FACTORY
    from aq_next.data import paper_market_data as market
    from aq_next.data.official_listing_dates import PROVIDER_ID

    with _FACTORY_LOCK:
        if _PERSONAL_FACTORY is None:
            _PERSONAL_FACTORY = market._PITSourceRightsOwnerFactory._admit(
                issuer_token=market._PIT_RIGHTS_OWNER_FACTORY_TOKEN,
                provider_contract_id=LISTING_SOURCE_USE_CONTRACT, provider_id=PROVIDER_ID,
                adapter_type=market.ObservedPaperMarketData, qualification="PERSONAL_RESEARCH",
                bind_owner=lambda owner, request: _bind_owner(owner, request, personal=True),
            )
        return _PERSONAL_FACTORY


def _current_listing_rights(owner: Any, spec: Any, instrument_ids: Any) -> Any:
    """Return the exact currently issued listing SOURCE rights, if any."""
    import aq_next.data.paper_market_data as market_data
    from aq_next.data.paper_market_data import PaperMarketQualificationSourceRights

    if (
        type(instrument_ids) is not tuple
        or not instrument_ids
        or any(
            type(item) is not str or _INSTRUMENT_RE.fullmatch(item) is None
            for item in instrument_ids
        )
        or tuple(sorted(set(instrument_ids))) != instrument_ids
    ):
        _reject("PAPER_DAILY_SOURCE_SCOPE_INVALID")
    symbols = tuple(
        f"{item.split('.')[2]}.{item.split('.')[1]}" for item in instrument_ids
    )
    from aq_next.data.paper_daily_source_consumer import _daily_source_scope_symbols

    _daily_source_scope_symbols(owner, spec, symbols)

    from aq_next.daily_scope_source import (
        _SOURCE_REVALIDATE,
        current_daily_scope_source_view,
        daily_manual_source_rights_binding,
    )

    view = current_daily_scope_source_view(owner)
    manual_binding = None
    if view is not None:
        if view.purpose in {"ACCOUNT_OBSERVATION", "COMMITTED_ORDER"}:
            _reject("PAPER_DAILY_LISTING_SOURCE_RIGHTS_NOT_READY")
        if view.purpose == "MANUAL_NEW_ORDER":
            manual_binding = daily_manual_source_rights_binding(
                owner, purpose=LISTING_FACTS_PURPOSE,
            )

    if (
        market_data.ObservedPaperMarketData.revalidate_qualification_source_rights
        is not _SOURCE_REVALIDATE
    ):
        _reject("PAPER_DAILY_LISTING_SOURCE_RIGHTS_NOT_READY")

    policy = getattr(spec, "policy", None)
    provider_id, qualification = _listing_identity(owner)
    for entry in reversed(tuple(owner._qualification_source_rights_issued.values())):
        if type(entry) is not tuple or len(entry) != 5:
            continue
        capability = entry[0]
        if (
            type(capability) is not PaperMarketQualificationSourceRights
            or capability._owner is not owner
            or capability._runtime is not owner._runtime
            or capability._policy is not policy
            or capability.qualification != qualification
            or capability.provider_contract_id != LISTING_SOURCE_USE_CONTRACT
            or capability.provider_id != provider_id
            or capability.purpose != LISTING_FACTS_PURPOSE
            or id(capability) in owner._qualification_source_rights_revoked
            or type(capability.symbols) is not tuple
            or not set(symbols).issubset(set(capability.symbols))
        ):
            continue
        if manual_binding is not None:
            if (
                capability._resources is not manual_binding["resources"]
                or capability._application is not manual_binding["application"]
                or capability._profile_lease is not manual_binding["profile_lease"]
                or capability._policy is not manual_binding["execution_policy"]
                or capability.configuration_digest != manual_binding["configuration_digest"]
                or capability.resource_binding_digest
                    != manual_binding["resource_binding_digest"]
                or capability.qualified_scope_digest
                    != manual_binding["qualified_scope_digest"]
                or capability.symbols != manual_binding["symbols"]
            ):
                continue
            revalidation = manual_binding
        else:
            revalidation = {
                "resources": capability._resources,
                "application": capability._application,
                "profile_lease": capability._profile_lease,
                "execution_policy": policy,
                "configuration_digest": capability.configuration_digest,
                "resource_binding_digest": capability.resource_binding_digest,
                "qualified_scope_digest": capability.qualified_scope_digest,
                "symbols": capability.symbols,
                "purpose": LISTING_FACTS_PURPOSE,
            }
        checked = _SOURCE_REVALIDATE(owner, capability, **revalidation)
        if checked is capability:
            return capability
    _reject("PAPER_DAILY_LISTING_SOURCE_RIGHTS_NOT_READY")


__all__ = [
    "LISTING_SOURCE_USE_CONTRACT",
    "LISTING_FACTS_PURPOSE",
    "LISTING_SOURCE_PROVIDER_ID",
    "LISTING_SOURCE_USAGE_PURPOSE",
    "LISTING_SOURCE_DECISION_ID",
    "LISTING_SOURCE_QUALIFICATION",
    "LISTING_SOURCE_FIELDS",
    "LISTING_SOURCE_PUBLIC_EVIDENCE",
    "LISTING_SOURCE_BOUNDARY",
    "daily_listing_source_binding",
    "_current_listing_rights",
    "_listing_source_rights_factory",
]



