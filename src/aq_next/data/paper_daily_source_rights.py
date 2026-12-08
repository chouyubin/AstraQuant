"""Static daily source-use rights factory for the observed Paper market owner.

The original audited catalog owns registration.  This module only builds one
sealed ``_PITSourceRightsOwnerFactory`` that the integrator may reference
under ``AQN-PAPER-DAILY-SOURCE-USE/1``.  Nothing here registers itself, opens
a UI self-sign path, or bypasses the original grant: issuance, revalidation,
revocation and the owner generation fence stay inside the original owner in
``aq_next.data.paper_market_data``.

D016 recorded the user's purpose as personal, non-commercial research.  That
declaration is the approved *use*, not a third-party licence: it never widens
the public terms of efinance or AKShare, never adds a paid, registered or
credential-gated source, and never covers data this factory does not read.

Covered by this static contract (re-checked on every bind/issue/revalidate):

* the one already-saved, credential-free ``EFINANCE`` or ``AKSHARE`` daily
  factory bound to the exact CONFIG/7 ``PaperApplicationSpec``; the original
  ``ConfiguredDailyPaperFactory.assert_current`` revalidates the Lease, the
  saved binding revision and the fixed credential-free endpoint contract;
* ``DAILY_PAPER_FACTS`` may use only the normalized RAW fact fields from the
  original FACTS_ONLY daily builder: ``open``, ``high``, ``low``, ``close``,
  ``volume`` and ``amount_cny`` at ``price_basis`` ``RAW``.
  ``turnover_rate_pct`` is produced by the adapters but is not a daily-fact
  field in that builder;
* ``MODEL_QUALIFICATION`` remains a static-source model-input preflight only.
  It may check the implemented daily market fields ``open``, ``high``,
  ``low``, ``close``, ``volume``, ``amount_cny`` and ``turnover_rate_pct``
  at ``price_basis`` ``RAW`` or ``RESEARCH_ADJUSTED`` (the installed
  efinance/AKShare qfq path).  That preflight never substitutes for the
  original ``SnapshotModelInputRegistry``, a real per-call collection, any
  of the five actual model-role calls, or a real destination/instance/input
  decision.

Never covered: F10 fundamentals, CNinfo news, minute or point-in-time history
reads, paid iFinD/Fuyao access, redistribution or transfer of data to a third
party, adjusted execution facts under ``DAILY_PAPER_FACTS``, or any HFQ basis
(the efinance API documents fqt2, but the installed adapter admits only fqt0
and fqt1).  A basis outside the implemented matrix stays UNKNOWN and is
never signed as SOURCE; no cloud-transfer or model-destination permission is
inferred here.

Public purpose references, read 2026-11-05 (URLs only, no secrets):

* efinance README ``https://github.com/Micro-sheep/efinance/blob/main/README.md``
  - "learning exchange only, must not be used for commercial purposes".
* efinance API ``https://efinance.readthedocs.io/en/latest/api.html``
  - klt101 daily history with fqt0 raw, fqt1 qfq and fqt2 hfq; the installed
    adapter implements fqt0/fqt1 only.
* AKShare introduction ``https://akshare.akfamily.xyz/introduction.html``
  - interfaces and data "for academic research only", with an explicit
  commercial-risk warning, and an official AI-assistant (MCP) entry point.
* AKShare README ``https://github.com/akfamily/akshare/blob/main/README.md``
  - official AI-assistant / MCP usage description.
* AKShare stock API ``https://akshare.akfamily.xyz/data/stock/stock.html``
  - stock_zh_a_hist_tx adjust qfq and stock_zh_a_hist eastmoney; the installed
    adapter implements their raw/qfq daily paths.

Those documents describe the upstream projects' stated use or API shape; they
are not re-read or re-fetched here, are not a licence grant, do not grant a
specific model destination, and do not by themselves qualify any field.  The
exact field/basis bounds above come from the implemented daily snapshot
pipeline, not from a recommendation.
"""
from __future__ import annotations

from collections.abc import Mapping
import hashlib
import re
from typing import Any


DAILY_SOURCE_USE_CONTRACT = "AQN-PAPER-DAILY-SOURCE-USE/1"
DAILY_FACTS_PURPOSE = "DAILY_PAPER_FACTS"
DAILY_MODEL_PURPOSE = "MODEL_QUALIFICATION"
DAILY_SOURCE_USAGE_PURPOSE = "PERSONAL_NONCOMMERCIAL_RESEARCH"
DAILY_SOURCE_DECISION_ID = "D-016"
# Catalog-level label for this factory; the exact producer EF/AK identity is
# carried per request by ``daily_source_binding`` and re-checked against the
# owner's single configured factory.
DAILY_SOURCE_PROVIDER_ID = "PAPER_DAILY_SOURCE_STATIC"
DAILY_SOURCE_QUALIFICATION = "SOURCE"
RAW_DAILY_PRICE_BASIS = "RAW"
RESEARCH_ADJUSTED_DAILY_PRICE_BASIS = "RESEARCH_ADJUSTED"
RAW_DAILY_FIELDS = (
    "open",
    "high",
    "low",
    "close",
    "volume",
    "amount_cny",
)
RESEARCH_DAILY_FIELDS = RAW_DAILY_FIELDS + ("turnover_rate_pct",)
# The exact implemented purpose/basis/field matrix.  Facts stay RAW-only;
# the static model-input preflight also covers the installed qfq path.
DAILY_SOURCE_FIELD_MATRIX = (
    (DAILY_FACTS_PURPOSE, RAW_DAILY_PRICE_BASIS, RAW_DAILY_FIELDS),
    (DAILY_MODEL_PURPOSE, RAW_DAILY_PRICE_BASIS, RESEARCH_DAILY_FIELDS),
    (
        DAILY_MODEL_PURPOSE,
        RESEARCH_ADJUSTED_DAILY_PRICE_BASIS,
        RESEARCH_DAILY_FIELDS,
    ),
)
SUPPORTED_DAILY_PROVIDER_IDS = ("EFINANCE", "AKSHARE")

DAILY_SOURCE_PUBLIC_EVIDENCE = (
    (
        "EFINANCE",
        "https://github.com/Micro-sheep/efinance/blob/main/README.md",
        "official README: learning exchange only, no commercial use",
    ),
    (
        "EFINANCE",
        "https://efinance.readthedocs.io/en/latest/api.html",
        "official API: klt101 fqt0/fqt1/fqt2; adapter implements fqt0/fqt1",
    ),
    (
        "AKSHARE",
        "https://akshare.akfamily.xyz/introduction.html",
        "official introduction: academic research only, commercial risk warning",
    ),
    (
        "AKSHARE",
        "https://github.com/akfamily/akshare/blob/main/README.md",
        "official README: AI assistant / MCP usage description",
    ),
    (
        "AKSHARE",
        "https://akshare.akfamily.xyz/data/stock/stock.html",
        "official stock API: hist_tx qfq and hist eastmoney; raw/qfq implemented",
    ),
)

_REQUEST_FIELDS = frozenset({
    "schema_id",
    "provider_contract_id",
    "account_id",
    "configuration_digest",
    "resource_binding_digest",
    "qualified_scope_digest",
    "symbols",
    "purpose",
    "policy_digest",
    "profile_binding_digest",
    "lease_generation_digest",
    "registry_identity",
    "owner_generation",
    "daily_source_binding",
})
_BINDING_FIELDS = frozenset({
    "contract_id",
    "configuration_digest",
    "provider_id",
    "source_revision",
    "factory_identity",
    "adapter_type",
})
_D016_FIELDS = frozenset({"usage_purpose", "decision_id"})
_DIGEST_FIELDS = (
    "configuration_digest",
    "resource_binding_digest",
    "qualified_scope_digest",
    "policy_digest",
    "profile_binding_digest",
    "lease_generation_digest",
)
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_SYMBOL = re.compile(r"[0-9]{6}\.(SH|SZ|BJ)\Z")

__all__ = [
    "DAILY_SOURCE_DECISION_ID",
    "DAILY_SOURCE_PUBLIC_EVIDENCE",
    "DAILY_SOURCE_USE_CONTRACT",
    "DAILY_SOURCE_USAGE_PURPOSE",
    "DAILY_FACTS_PURPOSE",
    "DAILY_MODEL_PURPOSE",
    "DAILY_SOURCE_FIELD_MATRIX",
    "RAW_DAILY_FIELDS",
    "RAW_DAILY_PRICE_BASIS",
    "RESEARCH_ADJUSTED_DAILY_PRICE_BASIS",
    "RESEARCH_DAILY_FIELDS",
    "_daily_source_rights_factory",
    "assert_daily_source_field_scope",
]


def _reject(code: str) -> None:
    from aq_next.data.paper_market_data import PaperMarketDataError

    raise PaperMarketDataError(code)


def _contract_token() -> object:
    import aq_next.data.paper_market_data as market_data

    return market_data._PIT_RIGHTS_OWNER_CONTRACT_TOKEN


def _is_digest(value: Any) -> bool:
    return type(value) is str and _SHA256.fullmatch(value) is not None


def _request_digest(request: Mapping[str, Any]) -> str:
    """Hash exactly like the original owner, tuple symbols as a JSON list."""
    import aq_next.data.paper_market_data as market_data

    body = dict(request)
    if type(body.get("symbols")) is tuple:
        body["symbols"] = list(body["symbols"])
    return hashlib.sha256(
        market_data._canonical(body).encode("utf-8")
    ).hexdigest()


def assert_daily_source_field_scope(
    *, purpose: str, price_basis: str, field: str,
) -> None:
    """Refuse any daily field outside the implemented purpose matrix.

    This is a read-only scope predicate: it issues nothing, revalidates
    nothing and replaces no original owner check.  RAW daily facts remain
    RAW-only; MODEL_QUALIFICATION may statically check RAW or the installed
    RESEARCH_ADJUSTED qfq path.  A basis or field outside that matrix stays
    UNKNOWN/out of scope and is never treated as SOURCE-qualified.
    """
    if type(purpose) is not str or purpose not in (
        DAILY_FACTS_PURPOSE, DAILY_MODEL_PURPOSE,
    ):
        _reject("PAPER_DAILY_SOURCE_PURPOSE_OUT_OF_SCOPE")
    allowed_fields: tuple[str, ...] | None = None
    for row_purpose, row_basis, row_fields in DAILY_SOURCE_FIELD_MATRIX:
        if row_purpose == purpose and row_basis == price_basis:
            allowed_fields = row_fields
            break
    if allowed_fields is None:
        if (
            purpose == DAILY_FACTS_PURPOSE
            and price_basis == RESEARCH_ADJUSTED_DAILY_PRICE_BASIS
        ):
            # This basis is implemented, but never as an execution fact.
            _reject("PAPER_DAILY_SOURCE_FIELD_BASIS_OUT_OF_SCOPE")
        _reject("PAPER_DAILY_SOURCE_FIELD_BASIS_UNKNOWN")
    if type(field) is not str or field not in allowed_fields:
        _reject("PAPER_DAILY_SOURCE_FIELD_OUT_OF_SCOPE")


def _current_binding(owner: Any, *, policy_digest=None, daily_source_binding=None) -> tuple[Any, dict[str, Any]]:
    """Re-read the exact configured EF/AK factory through the original path."""
    spec, binding, _view = _current_binding_context(
        owner, policy_digest=policy_digest, daily_source_binding=daily_source_binding,
    )
    return spec, binding


def _current_binding_context(owner: Any, *, policy_digest=None, daily_source_binding=None):
    """Also retain the exact original view, only for this verifier's closing check."""
    from aq_next.data.paper_market_data import _canonical as market_canonical
    from aq_next.data.paper_daily_source_consumer import (
        _daily_source_static_binding, daily_source_static_binding,
    )

    runtime = getattr(owner, "_runtime", None)
    spec = getattr(runtime, "_daily_research_spec", None)
    if spec is None:
        _reject("PAPER_DAILY_SOURCE_RUNTIME_NOT_BOUND")
    view = None
    read_purpose = daily_source_binding.get("daily_read_purpose") if type(daily_source_binding) is dict else None
    if read_purpose in {
        "RESEARCH_TASK", "ACCOUNT_OBSERVATION", "COMMITTED_ORDER", "MANUAL_NEW_ORDER",
    }:
        from aq_next.daily_scope_source import current_daily_scope_source_view

        view = current_daily_scope_source_view(owner)
        if view is None or view.purpose != read_purpose:
            _reject("PAPER_DAILY_SOURCE_BINDING_STALE")
        spec = view.spec
        if read_purpose == "RESEARCH_TASK":
            context = view.research_read_context
            expected = {
                "daily_task_key": context.task_key if context is not None else None,
                "daily_scope_id": context.scope_id if context is not None else None,
                "daily_read_symbols_digest": (
                    hashlib.sha256(market_canonical(list(context.read_symbols)).encode("utf-8")).hexdigest()
                    if context is not None else None
                ),
                "daily_book_version": context.ledger_version if context is not None else None,
                "daily_book_state_digest": context.ledger_state_digest if context is not None else None,
                "daily_scheduler_head": list(context.scheduler_head) if context is not None else None,
                "daily_research_read_context": context.binding() if context is not None else None,
            }
            if context is None or any(
                daily_source_binding.get(name) != value
                for name, value in expected.items()
            ):
                _reject("PAPER_DAILY_SOURCE_BINDING_STALE")
    committed_view = view if read_purpose == "COMMITTED_ORDER" else None
    if policy_digest is not None and hashlib.sha256(
        market_canonical(spec.policy.manifest()).encode("utf-8")
    ).hexdigest() != policy_digest:
        from aq_next.daily_scope_source import current_daily_scope_source_view

        # The original changed-policy fallback is a separate fresh read.
        committed_view = None
        view = current_daily_scope_source_view(owner)
        if view is None or hashlib.sha256(
            market_canonical(view.spec.policy.manifest()).encode("utf-8")
        ).hexdigest() != policy_digest:
            _reject("PAPER_DAILY_SOURCE_POLICY_CHANGED")
        spec = view.spec
    # The original binding revalidates Lease lifecycle, saved configuration
    # and the public source revision, and refuses any second factory or any
    # provider other than the exact configured EF/AK adapter class.
    binding = (
        daily_source_static_binding(owner, spec)
        if committed_view is None
        else _daily_source_static_binding(owner, spec, _committed_order_view=committed_view)
    )
    if type(binding) is not dict:
        _reject("PAPER_DAILY_SOURCE_BINDING_INVALID")
    return spec, binding, view


def _verify_request(owner: Any, request: Mapping[str, Any], *, personal: bool = False) -> dict[str, Any]:
    """Prove one complete owner request against the current exact state."""
    import aq_next.data.paper_market_data as market_data
    from aq_next.data.akshare_free_market_data import AKSHARE_PROVIDER_ID
    from aq_next.data.configured_daily_paper import ConfiguredDailyPaperFactory
    from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
    from aq_next.data.paper_daily_market_data import _SUPPORTED_DAILY_FACT_SOURCES

    if type(owner) is not market_data.ObservedPaperMarketData:
        _reject("PAPER_DAILY_SOURCE_OWNER_INVALID")
    if not isinstance(request, Mapping) or not _REQUEST_FIELDS.issubset(request):
        _reject("PAPER_DAILY_SOURCE_REQUEST_INVALID")
    if (
        request["schema_id"]
        != market_data.PAPER_MARKET_QUALIFICATION_SOURCE_RIGHTS_SCHEMA_ID
        or request["provider_contract_id"] != DAILY_SOURCE_USE_CONTRACT
    ):
        _reject("PAPER_DAILY_SOURCE_REQUEST_INVALID")
    if type(request["purpose"]) is not str or request["purpose"] not in (
        DAILY_FACTS_PURPOSE, DAILY_MODEL_PURPOSE,
    ):
        _reject("PAPER_DAILY_SOURCE_PURPOSE_OUT_OF_SCOPE")
    if not all(_is_digest(request[name]) for name in _DIGEST_FIELDS):
        _reject("PAPER_DAILY_SOURCE_REQUEST_INVALID")
    if type(request["owner_generation"]) is not int or request["owner_generation"] < 0:
        _reject("PAPER_DAILY_SOURCE_REQUEST_INVALID")
    if request["owner_generation"] != owner._qualification_source_rights_generation:
        _reject("PAPER_DAILY_SOURCE_OWNER_GENERATION_STALE")
    if type(request["account_id"]) is not str or not request["account_id"].strip():
        _reject("PAPER_DAILY_SOURCE_REQUEST_INVALID")

    claimed_binding = request["daily_source_binding"]
    live_task_view = None
    if (personal is True and type(claimed_binding) is dict
            and claimed_binding.get("daily_read_purpose") == "RESEARCH_TASK"):
        spec, binding, live_task_view = _current_binding_context(
            owner, policy_digest=request["policy_digest"], daily_source_binding=claimed_binding,
        )
        if (live_task_view is None or live_task_view.purpose != "RESEARCH_TASK"
                or live_task_view.spec is not spec
                or binding.get("daily_read_purpose") != "RESEARCH_TASK"):
            _reject("PAPER_DAILY_SOURCE_BINDING_STALE")
        live_task = live_task_view.task
        live_context = live_task_view.research_read_context
    else:
        spec, binding = _current_binding(
            owner, policy_digest=request["policy_digest"], daily_source_binding=claimed_binding,
        )
    if (
        request["account_id"] != getattr(spec, "account_id", None)
        or request["configuration_digest"]
        != getattr(spec, "account_configuration_digest", None)
    ):
        _reject("PAPER_DAILY_SOURCE_SPEC_MISMATCH")
    registry = owner._phase_evidence_registry
    expected_registry = id(registry) if registry is not None else None
    if request["registry_identity"] != expected_registry:
        _reject("PAPER_DAILY_SOURCE_REGISTRY_MISMATCH")

    # The original policy selects the RAW daily contracts; the actual
    # configured producer must be one of them, never a substituted vendor.
    policy = getattr(spec, "policy", None)
    try:
        manifest = policy.manifest()
        if type(manifest) is not dict:
            raise TypeError
        policy_digest = hashlib.sha256(
            market_data._canonical(manifest).encode("utf-8")
        ).hexdigest()
    except Exception:
        _reject("PAPER_DAILY_SOURCE_POLICY_INVALID")
        raise
    if policy_digest != request["policy_digest"]:
        _reject("PAPER_DAILY_SOURCE_POLICY_CHANGED")
    block = manifest.get("daily_open_simulation")
    selected = block.get("source_provider_contract_ids") if type(block) is dict else None
    factory = owner._provider_factories[0]
    if type(factory) is not ConfiguredDailyPaperFactory:
        _reject("PAPER_DAILY_SOURCE_BINDING_INVALID")
    producers = {
        "EFINANCE": EFINANCE_PROVIDER_ID,
        "AKSHARE": AKSHARE_PROVIDER_ID,
    }
    producer = producers.get(factory.provider_id)
    if (
        producer is None
        or type(selected) is not list
        or not any(
            item in _SUPPORTED_DAILY_FACT_SOURCES
            and _SUPPORTED_DAILY_FACT_SOURCES[item][0] == producer
            for item in selected
        )
    ):
        _reject("PAPER_DAILY_SOURCE_POLICY_PRODUCER_MISMATCH")

    source_binding = request["daily_source_binding"]
    if type(source_binding) is not dict or not _BINDING_FIELDS.issubset(source_binding):
        _reject("PAPER_DAILY_SOURCE_BINDING_INVALID")
    # The D016 fields must exist and match exactly; they are the only
    # purpose declaration this factory reads, and nothing else can stand in
    # for them.  Unknown extra binding fields grant nothing.
    if live_task_view is not None:
        from aq_next.data.personal_research_source import (
            _require_personal_tencent_contract, _validate_personal_source_metadata,
        )

        _validate_personal_source_metadata(owner, request, binding=binding)
        # This predicate only needs the contracts of the policy whose digest
        # was just verified. A new read of the full task cannot select them.
        _require_personal_tencent_contract(selected)
    elif personal:
        from aq_next.data.personal_research_source import validate_personal_source_request

        validate_personal_source_request(owner, request, binding=binding)
    elif not _D016_FIELDS.issubset(source_binding) or (
        source_binding["usage_purpose"] != DAILY_SOURCE_USAGE_PURPOSE
        or source_binding["decision_id"] != DAILY_SOURCE_DECISION_ID
    ):
        # D016 approves this use; it is a purpose declaration, never a
        # third-party authorization.
        _reject("PAPER_DAILY_SOURCE_D016_USAGE_INVALID")
    if source_binding["contract_id"] != DAILY_SOURCE_USE_CONTRACT:
        _reject("PAPER_DAILY_SOURCE_CONTRACT_MISMATCH")
    if source_binding["provider_id"] not in SUPPORTED_DAILY_PROVIDER_IDS:
        _reject("PAPER_DAILY_SOURCE_PROVIDER_UNSUPPORTED")
    if source_binding["configuration_digest"] != request["configuration_digest"]:
        _reject("PAPER_DAILY_SOURCE_SPEC_MISMATCH")
    # Byte-for-byte equality with the freshly read binding rejects a stale
    # revision, a replaced factory identity, or a doctored provider/adapter.
    if source_binding != binding:
        _reject("PAPER_DAILY_SOURCE_BINDING_STALE")

    symbols = request["symbols"]
    if (
        type(symbols) is not tuple
        or not symbols
        or len(set(symbols)) != len(symbols)
        or any(type(item) is not str or _SYMBOL.fullmatch(item) is None
               for item in symbols)
    ):
        _reject("PAPER_DAILY_SOURCE_SCOPE_INVALID")
    if live_task_view is not None:
        from aq_next.daily_scope_source import current_daily_scope_source_view

        # One fresh original owner proof at the same closing boundary, not
        # the start proof cached through this check. It re-reads the Lease,
        # selected task, pinned book/head and current source revision.
        if (current_daily_scope_source_view(owner) is not live_task_view
                or live_task_view.spec is not spec or live_task_view.task is not live_task
                or live_task_view.research_read_context is not live_context
                or request["owner_generation"] != owner._qualification_source_rights_generation):
            _reject("PAPER_DAILY_SOURCE_BINDING_STALE")
        read_symbols = live_task_view.read_symbols
    else:
        from aq_next.daily_scope_source import daily_source_read_symbols

        read_symbols = daily_source_read_symbols(owner, spec)
    if not set(symbols).issubset(set(read_symbols)):
        _reject("PAPER_DAILY_SOURCE_SCOPE_OUT_OF_OWNER")
    return binding


def _evidence_digest(binding: Mapping[str, Any], *, personal: bool = False) -> str:
    """Digest only public, non-secret purpose and field-bound evidence."""
    import aq_next.data.paper_market_data as market_data

    if personal:
        payload = [
            "AQN-PERSONAL-DAILY-RESEARCH-EVIDENCE/1", dict(binding),
            "PERSONAL_RESEARCH", "UNKNOWN",
            [list(row) for row in DAILY_SOURCE_FIELD_MATRIX],
        ]
        return hashlib.sha256(market_data._canonical(payload).encode("utf-8")).hexdigest()
    payload = [
        "AQN-PAPER-DAILY-SOURCE-USE-EVIDENCE/1",
        DAILY_SOURCE_USE_CONTRACT,
        DAILY_SOURCE_PROVIDER_ID,
        DAILY_SOURCE_QUALIFICATION,
        binding["provider_id"],
        binding["adapter_type"],
        binding["source_revision"],
        DAILY_SOURCE_USAGE_PURPOSE,
        DAILY_SOURCE_DECISION_ID,
        [url for _provider, url, _note in DAILY_SOURCE_PUBLIC_EVIDENCE],
        [list(row) for row in DAILY_SOURCE_FIELD_MATRIX],
    ]
    return hashlib.sha256(
        market_data._canonical(payload).encode("utf-8")
    ).hexdigest()


def _grant_identity(grant: Any, *, owner: Any, state: dict[str, Any]) -> bool:
    from aq_next.data.paper_market_data import _PITSourceRightsOwnerGrant

    return (
        type(grant) is _PITSourceRightsOwnerGrant
        and state["contract"] is not None
        and grant._contract is state["contract"]
        and grant._owner is owner
        and grant._issuer_token is _contract_token()
        and grant.provider_contract_id == DAILY_SOURCE_USE_CONTRACT
        and grant.qualification == state["qualification"]
        and id(grant) in state["issued"]
    )


def _issue_grant(
    owner: Any, actual: Any, request: Mapping[str, Any], state: dict[str, Any],
) -> Any:
    from aq_next.data.paper_market_data import _PITSourceRightsOwnerGrant

    if (
        actual is not owner
        or state["contract"] is None
        or state["issued"]
    ):
        _reject("PAPER_DAILY_SOURCE_GRANT_STATE_INVALID")
    binding = _verify_request(owner, request, personal=state["personal"])
    generation = owner._qualification_source_rights_generation
    grant = _PITSourceRightsOwnerGrant._issue(
        issuer_token=_contract_token(),
        provider_contract_id=DAILY_SOURCE_USE_CONTRACT,
        request_digest=_request_digest(request),
        # One bound contract admits one observed source configuration and one
        # static issuance; any change invalidates this grant instead of
        # advancing it.  The owner's own generation stays the monotonic fence.
        source_generation=1,
        rights_generation=1,
        # The generation this owner reaches when this grant is revoked; it
        # rises monotonically with the original owner's revocation counter.
        revocation_generation=generation + 1,
        qualification=state["qualification"],
        evidence_digest=_evidence_digest(binding, personal=state["personal"]),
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
        _reject("PAPER_DAILY_SOURCE_GRANT_NOT_CURRENT")
    _verify_request(owner, request, personal=state["personal"])
    digest = _request_digest(request)
    if (
        state["owner_generation"] is None
        or state["request_digest"] != digest
        or grant.request_digest != digest
        or owner._qualification_source_rights_generation != state["owner_generation"]
        or grant.revocation_generation != state["owner_generation"] + 1
        or not _is_digest(grant.evidence_digest)
        or any(
            type(getattr(grant, name, None)) is not int
            or getattr(grant, name) <= 0
            for name in (
                "source_generation", "rights_generation", "revocation_generation",
            )
        )
    ):
        _reject("PAPER_DAILY_SOURCE_GRANT_NOT_CURRENT")
    # The exact same immutable grant object is returned; it is never edited
    # to renew, widen or re-date a rights fact.
    return grant


def _revoke_grant(owner: Any, actual: Any, grant: Any, state: dict[str, Any]) -> None:
    if actual is not owner or not _grant_identity(grant, owner=owner, state=state):
        _reject("PAPER_DAILY_SOURCE_GRANT_REVOKE_INVALID")
    if id(grant) in state["revoked"]:
        return
    state["revoked"].add(id(grant))


def _bind_owner(owner: Any, request: Mapping[str, Any], *, personal: bool = False) -> Any:
    from aq_next.data.paper_market_data import _PITSourceRightsOwnerContract

    _verify_request(owner, request, personal=personal)
    provider_id = DAILY_SOURCE_PROVIDER_ID
    qualification = DAILY_SOURCE_QUALIFICATION
    if personal:
        from aq_next.data.personal_research_source import PERSONAL_SOURCE_PROVIDER_ID

        provider_id = PERSONAL_SOURCE_PROVIDER_ID
        qualification = "PERSONAL_RESEARCH"
    state: dict[str, Any] = {
        "contract": None,
        "issued": set(),
        "revoked": set(),
        "owner_generation": None,
        "request_digest": None,
        "personal": personal,
        "qualification": qualification,
    }
    contract = _PITSourceRightsOwnerContract._admit(
        issuer_token=_contract_token(),
        provider_contract_id=DAILY_SOURCE_USE_CONTRACT,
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


def _daily_source_rights_factory() -> Any:
    """Build the sealed factory the original audited catalog may reference.

    Call once while populating ``_AUDITED_PIT_SOURCE_RIGHTS_CATALOG`` (an
    integrator-owned write).  The factory carries no owner instance, no
    request, no credential and no provider handle: it only binds the exact
    current owner and issues through the original sealed contract/grant
    seams, with the original revoke and generation machinery.
    """
    import aq_next.data.paper_market_data as market_data
    from aq_next.data.paper_daily_source_consumer import (
        DAILY_FACTS_PURPOSE as _consumer_purpose,
        DAILY_SOURCE_USE_CONTRACT as _consumer_contract,
    )

    if (DAILY_SOURCE_USE_CONTRACT, DAILY_FACTS_PURPOSE) != (
        _consumer_contract, _consumer_purpose,
    ):
        _reject("PAPER_DAILY_SOURCE_CONTRACT_DRIFT")
    return market_data._PITSourceRightsOwnerFactory._admit(
        issuer_token=market_data._PIT_RIGHTS_OWNER_FACTORY_TOKEN,
        provider_contract_id=DAILY_SOURCE_USE_CONTRACT,
        provider_id=DAILY_SOURCE_PROVIDER_ID,
        adapter_type=market_data.ObservedPaperMarketData,
        qualification=DAILY_SOURCE_QUALIFICATION,
        bind_owner=_bind_owner,
    )
