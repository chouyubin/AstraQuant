"""D041 fixed local-research restrictions, not source or model authority.

The saved choice belongs to DataSourceSettings and its original revision.
These pure checks never grant SOURCE, MODEL, DATA or execution eligibility.
SDK licensing does not establish upstream data rights; unknown stays UNKNOWN.
"""
from __future__ import annotations

from collections.abc import Mapping
from enum import Enum
from functools import lru_cache
import logging
import re
from urllib.parse import urlsplit


class _PolicyRefusal(Enum):
    FACTORY = "FACTORY"
    SOURCE_GENERATION = "SOURCE_GENERATION"
    SOURCE_REVISION = "SOURCE_REVISION"
    POLICY_METADATA = "POLICY_METADATA"
    SOURCE_LEASE = "SOURCE_LEASE"
    SOURCE_VALIDATION = "SOURCE_VALIDATION"
    OWNER_REVOKED = "OWNER_REVOKED"
    OWNER_RETIRED = "OWNER_RETIRED"
    APPLICATION_CLOSING = "APPLICATION_CLOSING"
    RESOURCE_BINDING = "RESOURCE_BINDING"


@lru_cache(maxsize=len(_PolicyRefusal))
def _record_policy_refusal(branch: _PolicyRefusal):
    """One bounded host-log marker per branch. Carries no authority or private state."""
    try:
        logging.getLogger("aq_next.personal_admission").warning("personal_policy_refusal=%s", branch.value)
    except Exception:
        # A broken diagnostic handler must not replace the original refusal.
        pass


STRICT = "STRICT"
PERSONAL_LOCAL_RESEARCH = "PERSONAL_LOCAL_RESEARCH"
COMPATIBILITY_UPSTREAMS = "COMPATIBILITY"
PERSONAL_TENCENT_DAILY = "PERSONAL_TENCENT_DAILY"
TENCENT_QUOTE_ENDPOINT = "https://qt.gtimg.cn/"
PERSONAL_RESEARCH_DISPATCH_ERRORS = frozenset({
    "PERSONAL_RESEARCH_POLICY_REVOKED",
    "PERSONAL_RESEARCH_POLICY_UNAVAILABLE",
    "PERSONAL_RESEARCH_MODEL_ROUTE_UNSUPPORTED",
    "PERSONAL_RESEARCH_PAPER_ONLY",
})
# Any user-configured endpoint the account may own: a loopback/LAN server the
# user runs, or a vendor HTTPS endpoint.  Deployment is a label on the route,
# not a permission: both kinds are admitted and the model owner still verifies
# credentials, budget, model identity and current grants before dispatch.
USER_CONFIGURED_DEPLOYMENTS = frozenset({"USER_CONFIGURED_LOCAL", "USER_CONFIGURED_REMOTE"})
_MODEL_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:/-]{0,511}")
_TENCENT_ENDPOINTS = {
    "TENCENT_START_DATE": "https://web.ifzq.gtimg.cn/other/klineweb/klineWeb/weekTrends",
    "TENCENT_START_DATE_FALLBACK": "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get",
    "TENCENT_DAILY": "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get",
}


class PersonalResearchPolicyError(ValueError):
    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def validate_research_policy_mode(value: str) -> str:
    if type(value) is not str or value not in {STRICT, PERSONAL_LOCAL_RESEARCH}:
        raise PersonalResearchPolicyError("DATA_SOURCE_RESEARCH_POLICY_INVALID")
    return value


def research_policy_metadata(mode: str) -> dict:
    """Fresh public description; callers cannot supply rights or decision text."""
    personal = validate_research_policy_mode(mode) == PERSONAL_LOCAL_RESEARCH
    return {
        "schema": "AQN-DATA-RESEARCH-POLICY/1",
        "mode": mode,
        "decision_id": "D041" if personal else None,
        "third_party_rights": "UNKNOWN",
        "usage_scope": "PERSONAL_NONCOMMERCIAL_LOCAL" if personal else "ORIGINAL_STRICT",
        "required_model_route": "USER_CONFIGURED" if personal else None,
        "required_execution_mode": "PAPER" if personal else None,
        "source_authorization": False,
        "broker_live_enabled": False,
        "upstream_policy": PERSONAL_TENCENT_DAILY if personal else COMPATIBILITY_UPSTREAMS,
        "supported_exchanges": ["SH", "SZ", "BJ"] if personal else [],
        "allowed_endpoints": dict(_TENCENT_ENDPOINTS) if personal else {},
        "allowed_quote_endpoints": {"TENCENT_EXPLICIT_QUOTES": TENCENT_QUOTE_ENDPOINT} if personal else {},
        "excluded_upstreams": ["EASTMONEY", "SINA"] if personal else [],
        "terms_checked_on": "2026-11-15" if personal else None,
        "terms_references": [
            {"upstream": "EASTMONEY", "url": "https://about.eastmoney.com/home/disclaimer",
             "clauses": ["VIII", "X"], "policy_result": "EXCLUDED"},
            {"upstream": "SINA", "url": "https://finance.sina.com.cn/roll/2021-05-12/doc-ikmxzfmm2033220.shtml",
             "clauses": ["2.5", "2.7"], "policy_result": "EXCLUDED"},
        ] if personal else [],
    }


def validate_personal_research_endpoint(*, upstream: str, endpoint: str) -> None:
    """Exact existing endpoints only; no domain-wide or SDK-wide permission."""
    if upstream in ("EASTMONEY", "SINA"):
        raise PersonalResearchPolicyError("PERSONAL_RESEARCH_UPSTREAM_EXCLUDED")
    if type(upstream) is not str or upstream != "TENCENT" or type(endpoint) is not str or endpoint not in _TENCENT_ENDPOINTS.values():
        raise PersonalResearchPolicyError("PERSONAL_RESEARCH_ENDPOINT_UNSUPPORTED")


def validate_personal_tencent_scope(symbols) -> None:
    from aq_next.data.free_market_data import _validated_symbol_scope

    identities = _validated_symbol_scope(symbols)
    if any(exchange not in {"SH", "SZ", "BJ"} for _code, exchange in identities):
        raise PersonalResearchPolicyError("PERSONAL_RESEARCH_SCOPE_UNSUPPORTED")


def validate_personal_tencent_quote_endpoint(endpoint: str) -> None:
    """Only the observed quote endpoint; no SQT or domain-wide fallback."""
    if type(endpoint) is not str or endpoint != TENCENT_QUOTE_ENDPOINT:
        raise PersonalResearchPolicyError("PERSONAL_RESEARCH_ENDPOINT_UNSUPPORTED")


def validate_personal_research_attempt(identity: Mapping) -> None:
    """Check original killable-worker request metadata before its BEGIN_ACK.

    analysis_akshare_worker validates the actual URL and disables redirects.
    This does not authenticate arbitrary payloads as source-owner evidence.
    """
    from aq_next.data.akshare_free_market_data import AKSHARE_PROVIDER_ID, AKSHARE_TENCENT_CONTRACT_ID

    if not isinstance(identity, Mapping):
        raise PersonalResearchPolicyError("PERSONAL_RESEARCH_ENDPOINT_UNSUPPORTED")
    role = identity.get("endpoint_role")
    if role in ("EASTMONEY_DAILY", "SINA_MINUTE"):
        raise PersonalResearchPolicyError("PERSONAL_RESEARCH_UPSTREAM_EXCLUDED")
    if (type(role) is not str or role not in _TENCENT_ENDPOINTS
            or identity.get("provider_id") != AKSHARE_PROVIDER_ID
            or identity.get("provider_contract_id") != AKSHARE_TENCENT_CONTRACT_ID
            or identity.get("operation") != "DAILY_HISTORY"
            or identity.get("domain") != "MARKET"
            or identity.get("price_basis") not in ("RAW", "RESEARCH_ADJUSTED")):
        raise PersonalResearchPolicyError("PERSONAL_RESEARCH_ENDPOINT_UNSUPPORTED")
    endpoint = identity.get("endpoint_url")
    validate_personal_research_endpoint(upstream="TENCENT", endpoint=endpoint)
    if endpoint != _TENCENT_ENDPOINTS[role]:
        raise PersonalResearchPolicyError("PERSONAL_RESEARCH_ENDPOINT_UNSUPPORTED")
    instrument = identity.get("instrument_id")
    if type(instrument) is not str or re.fullmatch(r"CN\.(SH|SZ|BJ)\.[0-9]{6}", instrument) is None:
        raise PersonalResearchPolicyError("PERSONAL_RESEARCH_SCOPE_UNSUPPORTED")
    _country, exchange, code = instrument.split(".")
    validate_personal_tencent_scope((f"{code}.{exchange}",))


def validate_personal_research_model_route(route: Mapping, *, execution_mode: str) -> None:
    """Pure shape check on an original bound route, never a model grant.

    Personal research may run on any user-configured model endpoint: a local
    runtime (LM Studio, Ollama, llama.cpp) or a vendor cloud API.  What stays
    refused is a route the product cannot honour: an unknown deployment label,
    an endpoint that is not absolute HTTP(S), an endpoint carrying credentials,
    a query or a fragment, and -- for a declared cloud deployment -- plaintext
    HTTP, which would put the API key on the wire.  Execution stays PAPER only.

    The original model owner must verify the saved route, credentials, budget,
    model identity and current policy before sending, including every fallback.
    A model name here is a declared identity, not proof of the server's weights.
    """
    if execution_mode != "PAPER":
        raise PersonalResearchPolicyError("PERSONAL_RESEARCH_PAPER_ONLY")
    try:
        if not isinstance(route, Mapping):
            raise ValueError()
        deployment = route.get("deployment")
        endpoint = route.get("endpoint_identity")
        model = route.get("requested_model_id")
        if (deployment not in USER_CONFIGURED_DEPLOYMENTS
                or type(endpoint) is not str or type(model) is not str
                or _MODEL_ID.fullmatch(model) is None):
            raise ValueError()
        if any(char.isspace() for char in endpoint):
            raise ValueError()
        parsed = urlsplit(endpoint)
        if (parsed.scheme not in {"http", "https"} or parsed.username or parsed.password
                or parsed.query or parsed.fragment or not parsed.hostname):
            raise ValueError()
        parsed.port  # Reject malformed ports without echoing the endpoint.
        if deployment == "USER_CONFIGURED_REMOTE" and parsed.scheme != "https":
            raise ValueError()
    except (AttributeError, TypeError, ValueError):
        raise PersonalResearchPolicyError("PERSONAL_RESEARCH_MODEL_ROUTE_UNSUPPORTED") from None
