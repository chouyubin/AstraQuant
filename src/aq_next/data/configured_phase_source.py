"""Read-only gates for the configured continuous Paper phase source.

This module does not register a source, create a capability, or probe a
provider. It inspects the already-configured provider factory and the original
phase/minute catalogs. The selection read delegates to ObservedPaperMarketData
only after the original phase owner reports a production-bound catalog entry.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping

from aq_next.data.akshare_free_market_data import (
    AKSHARE_SINA_MINUTE_CONTRACT_ID,
    AKSHARE_TENCENT_CONTRACT_ID,
    AkshareAshareProvider,
)
from aq_next.data.paper_market_data import (
    ObservedPaperMarketData,
    PaperMarketDataError,
    registered_minute_bar_source_provider_contract_ids,
)
from aq_next.data.paper_phase_evidence import (
    PHASE_ORDER_SELECTION_PREPARATION_REQUEST_SCHEMA,
    PhaseEvidenceProviderRegistry,
    PhaseOrderSelectionPreparationRequest,
)


_CONTINUOUS_PHASE_ID = "CONTINUOUS"
_ASSESSMENT_SCHEMA = "AQN-PAPER-CONFIGURED-PHASE-SOURCE-ASSESSMENT/1"


@dataclass(frozen=True)
class ConfiguredPhaseSourceAssessment:
    schema_id: str
    phase_id: str
    state: str
    provider_id: str | None
    provider_contract_id: str | None
    selection_context_ready: bool
    minute_bar_consumer_ready: bool
    blockers: tuple[str, ...]
    source_gaps: tuple[str, ...]
    phase_catalog_status: Mapping[str, object] | None
    minute_source_descriptor: Mapping[str, object] | None


def inspect_configured_phase_source(
    market_data: ObservedPaperMarketData,
    *,
    phase_id: str = _CONTINUOUS_PHASE_ID,
) -> ConfiguredPhaseSourceAssessment:
    """Assess existing bindings without constructing a provider or reading data."""
    blockers: list[str] = []
    source_gaps: list[str] = []
    descriptor: Mapping[str, object] | None = None
    catalog_status: Mapping[str, object] | None = None
    provider_id: str | None = None
    provider_contract_id: str | None = None

    if phase_id != _CONTINUOUS_PHASE_ID:
        return ConfiguredPhaseSourceAssessment(
            _ASSESSMENT_SCHEMA, phase_id, "NOT_READY", None, None,
            False, False, ("PHASE_SOURCE_PHASE_UNSUPPORTED",), (), None, None,
        )
    if type(market_data) is not ObservedPaperMarketData:
        return ConfiguredPhaseSourceAssessment(
            _ASSESSMENT_SCHEMA, phase_id, "NOT_READY", None, None,
            False, False, ("PAPER_DATA_RUNTIME_BINDING_INVALID",), (), None, None,
        )

    provider = market_data.provider
    if provider is None:
        candidate_types = market_data.configured_provider_factory_types
        if candidate_types.count(AkshareAshareProvider) == 1:
            provider_type = AkshareAshareProvider
        else:
            provider_type = None
    else:
        provider_type = type(provider)

    if provider_type is AkshareAshareProvider:
        descriptor = AkshareAshareProvider.sina_minute_source_descriptor()
        provider_id = str(descriptor["provider_id"])
        provider_contract_id = str(descriptor["provider_contract_id"])
        if provider_contract_id != AKSHARE_SINA_MINUTE_CONTRACT_ID:
            blockers.append("PAPER_CONFIGURED_PROVIDER_BINDING_MISMATCH")
        if provider is not None and (
            getattr(provider, "provider_id", None) != provider_id
            or getattr(provider, "provider_contract_id", None)
            != AKSHARE_TENCENT_CONTRACT_ID
        ):
            blockers.append("PAPER_CONFIGURED_PROVIDER_BINDING_MISMATCH")
    else:
        blockers.append("PAPER_CONFIGURED_PROVIDER_PHASE_SOURCE_UNSUPPORTED")

    registry = market_data._phase_evidence_registry
    if type(registry) is PhaseEvidenceProviderRegistry:
        catalog_status = registry.source_catalog_status()
    else:
        blockers.append("PHASE_SUBMISSION_SOURCE_NOT_READY")

    selection_context_ready = False
    if catalog_status is not None:
        bindings = catalog_status.get("source_provider_bindings", ())
        registered_binding = (
            provider_id,
            provider_contract_id,
        ) in bindings
        selection_context_ready = bool(
            catalog_status.get("owner_delegation_ready") is True
            and registered_binding
            and _CONTINUOUS_PHASE_ID
            in catalog_status.get("source_phase_ids", ())
        )
        if not selection_context_ready:
            blockers.append("PHASE_SUBMISSION_SOURCE_NOT_READY")
        if catalog_status.get("data_usage_factory_bound") is not True:
            blockers.append("PAPER_DATA_USAGE_OWNER_NOT_READY")
        if catalog_status.get("runtime_binding_bound") is not True:
            blockers.append("PHASE_SOURCE_RUNTIME_BINDING_NOT_READY")

    minute_bar_consumer_ready = False
    if descriptor is not None:
        try:
            minute_contracts = set(
                registered_minute_bar_source_provider_contract_ids()
            )
        except Exception:
            minute_contracts = set()
        if provider_contract_id not in minute_contracts:
            blockers.append("PAPER_PARTIAL_SOURCE_NOT_READY")
        timestamp_basis = descriptor.get("timestamp_basis")
        volume_unit = descriptor.get("volume_unit")
        if timestamp_basis != "END":
            blockers.append("PHASE_MINUTE_TIMESTAMP_BASIS_UNVERIFIED")
        if volume_unit != "SHARE":
            blockers.append("PHASE_MINUTE_VOLUME_UNIT_UNVERIFIED")
        if descriptor.get("paper_confirmation") is not True:
            blockers.append("PAPER_MINUTE_SOURCE_NOT_QUALIFIED")
        minute_bar_consumer_ready = bool(
            provider_contract_id in minute_contracts
            and timestamp_basis == "END"
            and volume_unit == "SHARE"
            and descriptor.get("paper_confirmation") is True
        )
        for descriptor_key, gap_code in (
            ("publisher_available_at_field", "SINA_PUBLISHER_AVAILABLE_AT_UNAVAILABLE"),
            ("trade_events", "SINA_TRADE_EVENTS_UNAVAILABLE"),
            ("best_bid_ask", "SINA_ORDER_BOOK_UNAVAILABLE"),
            ("security_status", "SINA_SECURITY_STATUS_UNAVAILABLE"),
            ("calendar_evidence", "SINA_CALENDAR_EVIDENCE_UNAVAILABLE"),
            ("executable_capacity", "SINA_EXECUTABLE_CAPACITY_UNAVAILABLE"),
        ):
            if descriptor.get(descriptor_key) in (None, False):
                source_gaps.append(gap_code)

    ordered_blockers = tuple(dict.fromkeys(blockers))
    state = (
        "READY_FOR_OWNER_DELEGATION"
        if selection_context_ready and minute_bar_consumer_ready and not ordered_blockers
        else "NOT_READY"
    )
    return ConfiguredPhaseSourceAssessment(
        schema_id=_ASSESSMENT_SCHEMA,
        phase_id=phase_id,
        state=state,
        provider_id=provider_id,
        provider_contract_id=provider_contract_id,
        selection_context_ready=selection_context_ready,
        minute_bar_consumer_ready=minute_bar_consumer_ready,
        blockers=ordered_blockers,
        source_gaps=tuple(source_gaps),
        phase_catalog_status=catalog_status,
        minute_source_descriptor=descriptor,
    )


def read_configured_phase_order_selection_context(
    market_data: ObservedPaperMarketData,
    request: PhaseOrderSelectionPreparationRequest,
):
    """Delegate continuous selection reads through the existing original owner."""
    if (
        type(request) is not PhaseOrderSelectionPreparationRequest
        or request.schema_id != PHASE_ORDER_SELECTION_PREPARATION_REQUEST_SCHEMA
        or request.candidate_phase_id != _CONTINUOUS_PHASE_ID
    ):
        raise PaperMarketDataError("PHASE_SELECTION_PREPARATION_REQUEST_INVALID")
    assessment = inspect_configured_phase_source(
        market_data, phase_id=request.candidate_phase_id,
    )
    if not assessment.selection_context_ready:
        raise PaperMarketDataError("PHASE_SUBMISSION_SOURCE_NOT_READY")
    # ObservedPaperMarketData rebinds account/Ledger/symbol identity and the
    # original Registry revalidates its lease, rights, clock and generations.
    return market_data.prepare_phase_order_selection_context(request)


__all__ = [
    "ConfiguredPhaseSourceAssessment",
    "inspect_configured_phase_source",
    "read_configured_phase_order_selection_context",
]
