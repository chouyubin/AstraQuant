"""D041 current local research use on the original daily market owner.

This is not a vendor SOURCE registration.  The original owner retains every
capability, request digest, revoke counter and acquisition receipt.  This
module admits only the saved PERSONAL_LOCAL_RESEARCH Tencent daily path;
UNKNOWN third-party rights stay UNKNOWN.  No history, F10, listing, NEWS,
remote model use or execution permission is inferred from this capability.
"""
from __future__ import annotations

from collections.abc import Mapping
from threading import RLock

from aq_next.data.personal_research_policy import (
    PERSONAL_LOCAL_RESEARCH, STRICT, research_policy_metadata, _PolicyRefusal, _record_policy_refusal,
    validate_personal_tencent_scope,
)


PERSONAL_SOURCE_PROVIDER_ID = "PERSONAL_TENCENT_DAILY_RESEARCH"
PERSONAL_QUALIFICATION = "PERSONAL_RESEARCH"
_FACTORY = None
_FACTORY_LOCK = RLock()


def personal_source_policy(owner):
    """Read restrictions from the exact lazy factory, never a caller DTO."""
    from aq_next.data.configured_daily_paper import ConfiguredDailyPaperFactory
    from aq_next.data.paper_market_data import ObservedPaperMarketData, PaperMarketDataError

    if type(owner) is not ObservedPaperMarketData:
        raise PaperMarketDataError("PERSONAL_RESEARCH_POLICY_UNAVAILABLE")
    factories = owner._provider_factories
    if len(factories) != 1 or type(factories[0]) is not ConfiguredDailyPaperFactory:
        return None  # No new permission for an old/non-daily owner.
    factory = factories[0]
    # This property performs the original full Lease/revision/config check.
    # Do not repeat it via assert_current in this same description.
    policy = factory.research_policy
    mode = policy.get("mode") if type(policy) is dict else None
    if mode not in (STRICT, PERSONAL_LOCAL_RESEARCH) or policy != research_policy_metadata(mode):
        raise PaperMarketDataError("PERSONAL_RESEARCH_POLICY_UNAVAILABLE")
    if mode == STRICT:
        return None
    if factory.provider_id != "AKSHARE":
        raise PaperMarketDataError("PERSONAL_RESEARCH_UPSTREAM_EXCLUDED")
    return policy


def build_personal_research_policy_assertion(owner):
    """Capture one saved generation; a later STRICT save cannot revive it."""
    policy = personal_source_policy(owner)
    if policy is None:
        return None
    factory = owner._provider_factories[0]
    revision = factory.source_revision
    owner_generation = owner._qualification_source_rights_generation

    def assert_current():
        from aq_next.data.paper_market_data import PaperMarketDataError

        from aq_next.data.configured_daily_paper import ConfiguredDailyPaperError

        try:
            if len(owner._provider_factories) != 1 or owner._provider_factories[0] is not factory:
                branch = _PolicyRefusal.FACTORY
            elif owner._qualification_source_rights_generation != owner_generation:
                branch = _PolicyRefusal.SOURCE_GENERATION
            elif factory.source_revision != revision:
                branch = _PolicyRefusal.SOURCE_REVISION
            elif personal_source_policy(owner) != policy:
                branch = _PolicyRefusal.POLICY_METADATA
            else:
                branch = None
        except ConfiguredDailyPaperError as exc:
            branch = {
                "CONFIGURED_DAILY_PAPER_SOURCE_REVISION_CHANGED": _PolicyRefusal.SOURCE_REVISION,
                "CONFIGURED_DAILY_PAPER_LEASE_REVOKED": _PolicyRefusal.SOURCE_LEASE,
            }.get(exc.code, _PolicyRefusal.SOURCE_VALIDATION)
        except Exception:
            branch = _PolicyRefusal.SOURCE_VALIDATION
        if branch is not None:
            _record_policy_refusal(branch)
            raise PaperMarketDataError("PERSONAL_RESEARCH_POLICY_REVOKED") from None
        return research_policy_metadata(PERSONAL_LOCAL_RESEARCH)

    return assert_current


def personal_supported_symbols(owner, symbols):
    """Return the actual supported subset without widening the original scope."""
    policy = personal_source_policy(owner)
    if policy is None:
        return tuple(symbols)
    exchanges = policy["supported_exchanges"]
    return tuple(item for item in symbols if item.rsplit(".", 1)[-1] in exchanges)


def _validate_personal_source_metadata(owner, request: Mapping, *, binding):
    """Validate the actual saved policy and exact described field-use scope."""
    from aq_next.data.paper_daily_source_rights import DAILY_SOURCE_USE_CONTRACT
    from aq_next.data.paper_market_data import PaperMarketDataError

    policy = personal_source_policy(owner)
    source_binding = request.get("daily_source_binding")
    if (policy is None or type(source_binding) is not dict
            or source_binding != binding
            or source_binding.get("research_policy") != policy
            or source_binding.get("decision_id") != "D041"
            or source_binding.get("usage_purpose") != "PERSONAL_NONCOMMERCIAL_LOCAL"
            or request.get("provider_contract_id") != DAILY_SOURCE_USE_CONTRACT
            or request.get("purpose") not in {"DAILY_PAPER_FACTS", "MODEL_QUALIFICATION"}):
        raise PaperMarketDataError("PERSONAL_RESEARCH_POLICY_UNAVAILABLE")
    validate_personal_tencent_scope(request["symbols"])
    return source_binding


def _require_personal_tencent_contract(selected):
    from aq_next.data.akshare_free_market_data import AKSHARE_TENCENT_CONTRACT_ID
    from aq_next.data.paper_market_data import PaperMarketDataError

    if AKSHARE_TENCENT_CONTRACT_ID not in selected:
        raise PaperMarketDataError("PERSONAL_RESEARCH_SOURCE_CONTRACT_UNSUPPORTED")


def validate_personal_source_request(owner, request: Mapping, *, binding):
    source_binding = _validate_personal_source_metadata(owner, request, binding=binding)
    # The caller's execution policy must actually select the implemented
    # Tencent RAW contract. Other listed producers receive no permission.
    from aq_next.data.paper_daily_source_rights import _current_binding

    spec, _current = _current_binding(
        owner, policy_digest=request["policy_digest"], daily_source_binding=source_binding,
    )
    selected = spec.policy.manifest().get("daily_open_simulation", {}).get("source_provider_contract_ids", ())
    _require_personal_tencent_contract(selected)


def personal_source_factory():
    """Use the original sealed contract/grant machinery, outside SOURCE catalog."""
    global _FACTORY
    from aq_next.data import paper_market_data as market
    from aq_next.data.paper_daily_source_rights import DAILY_SOURCE_USE_CONTRACT, _bind_owner

    with _FACTORY_LOCK:
        if (type(_FACTORY) is not market._PITSourceRightsOwnerFactory
                or _FACTORY._issuer_token is not market._PIT_RIGHTS_OWNER_FACTORY_TOKEN):
            _FACTORY = market._PITSourceRightsOwnerFactory._admit(
                issuer_token=market._PIT_RIGHTS_OWNER_FACTORY_TOKEN,
                provider_contract_id=DAILY_SOURCE_USE_CONTRACT,
                provider_id=PERSONAL_SOURCE_PROVIDER_ID,
                adapter_type=market.ObservedPaperMarketData,
                qualification=PERSONAL_QUALIFICATION,
                bind_owner=lambda owner, request: _bind_owner(owner, request, personal=True),
            )
        return _FACTORY
