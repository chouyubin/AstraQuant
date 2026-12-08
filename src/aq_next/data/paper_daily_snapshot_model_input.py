"""Actual source/field evidence verifier for daily Snapshot model input.

The integrator may pass the registrations returned here to the original
``SnapshotModelInputRegistry`` constructor; this module registers itself in
no Resources object or source catalog, issues no grant, and exposes no source
qualification switch.  Every verification re-reads the original market
owner's bound ApplicationRuntime, CONFIG/7 spec, frozen policy, ProfileLease,
SnapshotStore and clock, requires the original owner's opaque process-local
runtime acquisition receipt for the exact cold snapshot bytes (a static
SOURCE right, a cold body hash, a declared provenance or ``source.origin``
never substitutes), and reprojects the requested records against the original
source-evidence manifest.

``approved_uses`` is a trusted host argument only: an immutable tuple of the
original LOCAL_MODEL_INPUT/REMOTE_MODEL_INPUT values, default empty.  D016
covers the user's personal non-commercial research purpose, not a third-party
licence. D019 permits the user's configured local/cloud destinations within
verified source scope; the host must still pass that approval explicitly,
so an empty default denies every request with one stable pending-authorization
code.  Approved uses never widen the original source field/purpose matrix and
never replace the original registry's per-model permit, account, cutoff,
current settings or dispatch checks.
"""
from __future__ import annotations

from contextlib import contextmanager, nullcontext
from datetime import datetime
from threading import local
from typing import Any

from aq_next.data.snapshot_model_input import (
    LOCAL_MODEL_INPUT,
    REMOTE_MODEL_INPUT,
    SnapshotModelInputError,
    SnapshotModelInputRightsEvidence,
    SnapshotModelInputRightsRequest,
    SnapshotModelInputSourceRegistration,
    _CODE,
    _INSTRUMENT,
    _USES,
    _digest,
    _uses,
)

__all__ = ["build_daily_snapshot_model_input_registrations"]

_PENDING_USE = "SNAPSHOT_MODEL_INPUT_DAILY_USE_AUTHORIZATION_PENDING"
_APPROVED_USES_INVALID = "SNAPSHOT_MODEL_INPUT_DAILY_APPROVED_USES_INVALID"


def _approved_uses(value: tuple[str, ...]) -> tuple[str, ...]:
    """Validate the host's explicit use approval; empty means deny-all."""
    if (
        type(value) is not tuple
        or any(type(item) is not str or item not in _USES for item in value)
        or len(set(value)) != len(value)
    ):
        raise SnapshotModelInputError(_APPROVED_USES_INVALID)
    return tuple(sorted(value))


def _instant(value: Any, *, code: str) -> datetime:
    if type(value) is not str:
        raise SnapshotModelInputError(code)
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise SnapshotModelInputError(code) from None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise SnapshotModelInputError(code)
    return parsed


def build_daily_snapshot_model_input_registrations(
    *,
    market_owner: Any,
    approved_uses: tuple[str, ...] = (),
    financial_verify=None,
) -> tuple[SnapshotModelInputSourceRegistration, ...]:
    """Bind the original EF/AK root containers to one daily evidence verifier.

    Both registrations share one verifier because either original container
    may carry daily rows; the selected rows themselves must still match the
    original DAILY producer map and the owner's single configured factory,
    never the root container label.  The owner is only type-checked here:
    runtime/CONFIG7/factory binding is re-established on every call, so a
    restart or rebind can never inherit this construction-time trust.
    """
    from aq_next.data.akshare_free_market_data import AKSHARE_PROVIDER_ID
    from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
    from aq_next.data.paper_market_data import ObservedPaperMarketData

    if type(market_owner) is not ObservedPaperMarketData:
        raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_DAILY_OWNER_INVALID")
    approved = _approved_uses(approved_uses)
    from aq_next.data.personal_research_source import build_personal_research_policy_assertion

    personal_policy_assert_current = build_personal_research_policy_assertion(market_owner)
    if financial_verify is not None and not callable(financial_verify):
        raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_RIGHTS_VERIFIER_INVALID")
    financial_adapter = None
    if financial_verify is not None:
        from aq_next.data.snapshot_model_input import (
            build_eastmoney_snapshot_model_input_registrations,
            build_baostock_snapshot_model_input_registrations,
        )

        # Dispatch through the original enriched F10 adapter inside each root
        # route; duplicate EF/AK registrations would shadow one another.
        financial_builder = (build_baostock_snapshot_model_input_registrations
                             if personal_policy_assert_current is not None
                             else build_eastmoney_snapshot_model_input_registrations)
        financial_adapter = financial_builder(
            financial_verify=financial_verify,
        )[0].verify

    payload_validation = local()

    def verify(
        request: SnapshotModelInputRightsRequest,
    ) -> SnapshotModelInputRightsEvidence:
        from aq_next.data.akshare_free_market_data import AKSHARE_PROVIDER_ID
        from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
        from aq_next.data.paper_daily_acquisition_receipt import (
            validate_daily_snapshot_acquisition,
        )
        from aq_next.data.paper_daily_market_data import _SUPPORTED_DAILY_FACT_SOURCES
        from aq_next.data.paper_daily_source_consumer import (
            _context,
            _current_rights,
            daily_source_static_binding,
        )
        from aq_next.data.paper_daily_source_rights import (
            DAILY_MODEL_PURPOSE,
            assert_daily_source_field_scope,
        )
        from aq_next.data.paper_market_data import PaperMarketDataError
        from aq_next.data.snapshot_source_evidence import (
            SnapshotSourceEvidenceError,
            project_snapshot_model_input_evidence,
        )
        from aq_next.data.snapshots import Snapshot, SnapshotImportError, SnapshotStore

        if (
            type(request) is not SnapshotModelInputRightsRequest
            or request.source_bindings_json is not None
            or type(request.instrument_id) is not str
            or _INSTRUMENT.fullmatch(request.instrument_id) is None
        ):
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_DAILY_REQUEST_INVALID")
        # A missing or unknown use is never approved here: the stable pending
        # code keeps absent host approval fail-closed.  A personal account may
        # hold a local or a cloud route, so the personal policy is re-asserted
        # but no longer restricts which approved model-input use is requested.
        uses = _uses(request.required_uses)
        if personal_policy_assert_current is not None:
            personal_policy_assert_current()
        if not set(uses).issubset(approved):
            raise SnapshotModelInputError(_PENDING_USE)
        if request.domain == "FINANCIAL" and financial_adapter is not None:
            result = financial_adapter(request)
            if personal_policy_assert_current is not None:
                personal_policy_assert_current()
            return result
        try:
            # Exact original owner: ApplicationRuntime, CONFIG/7 spec, frozen
            # policy, ProfileLease, SnapshotStore and clock in one binding.
            runtime, spec, _state, _days, _reading = _context(market_owner)
            if (
                type(spec.account_id) is not str
                or spec.account_id != request.account_id
                or type(spec.account_configuration_digest) is not str
                or spec.account_configuration_digest != request.configuration_digest
            ):
                raise SnapshotModelInputError(
                    "SNAPSHOT_MODEL_INPUT_DAILY_ACCOUNT_MISMATCH"
                )
            # This verifier's market branch stays daily-only. F10 requires
            # the explicitly supplied independent financial reader above.
            if request.domain != "MARKET":
                raise SnapshotModelInputError(
                    "SNAPSHOT_MODEL_INPUT_DAILY_DOMAIN_UNSUPPORTED"
                )
            # Original field matrix: MODEL raw/qfq(7) rows only, so HFQ and
            # any out-of-matrix field or basis stay UNKNOWN and refused.
            assert_daily_source_field_scope(
                purpose=DAILY_MODEL_PURPOSE,
                price_basis=request.price_basis,
                field=request.field,
            )
            if type(request.snapshot) is not Snapshot:
                raise SnapshotModelInputError(
                    "SNAPSHOT_MODEL_INPUT_DAILY_REQUEST_INVALID"
                )
            if (
                type(request.snapshot_store) is not SnapshotStore
                or request.snapshot_store is not runtime._snapshot_store
            ):
                raise SnapshotModelInputError(
                    "SNAPSHOT_MODEL_INPUT_DAILY_STORE_MISMATCH"
                )
            cutoff = _instant(
                request.knowledge_cutoff,
                code="SNAPSHOT_MODEL_INPUT_DAILY_CUTOFF_INVALID",
            )
            stored_cutoff = _instant(
                request.snapshot_knowledge_cutoff,
                code="SNAPSHOT_MODEL_INPUT_DAILY_CUTOFF_INVALID",
            )
            # Reload the exact original bytes from the original store; the
            # caller-supplied Snapshot object is never trusted as the proof.
            try:
                loaded = request.snapshot_store.load_imported_snapshot(
                    request.snapshot.content_hash,
                    knowledge_cutoff=stored_cutoff,
                )
            except SnapshotImportError as exc:
                code = getattr(exc, "code", None)
                raise SnapshotModelInputError(
                    "SNAPSHOT_MODEL_INPUT_STORE_"
                    + (
                        code
                        if type(code) is str and _CODE.fullmatch(code) is not None
                        else "READ_FAILED"
                    )
                ) from None
            if (
                loaded.snapshot_id != request.snapshot.snapshot_id
                or loaded.revision_id != request.snapshot.revision_id
                or loaded.content_hash != request.snapshot.content_hash
            ):
                raise SnapshotModelInputError(
                    "SNAPSHOT_MODEL_INPUT_DAILY_SNAPSHOT_IDENTITY_MISMATCH"
                )
            if loaded.source.provider_id not in (
                EFINANCE_PROVIDER_ID,
                AKSHARE_PROVIDER_ID,
            ):
                raise SnapshotModelInputError(
                    "SNAPSHOT_MODEL_INPUT_DAILY_CONTAINER_UNSUPPORTED"
                )
            # The opaque process-local runtime receipt (guarded SDK + original
            # DATA settlement + real-clock checks) plus both current static
            # source rights; nothing here may mint or persist that receipt.
            receipt = validate_daily_snapshot_acquisition(
                market_owner,
                loaded,
                instrument_ids=(request.instrument_id,),
            )
            capability = _current_rights(
                market_owner,
                spec,
                (request.instrument_id,),
                purpose=DAILY_MODEL_PURPOSE,
            )
            if personal_policy_assert_current is not None and capability.qualification != "PERSONAL_RESEARCH":
                raise SnapshotModelInputError("PERSONAL_RESEARCH_POLICY_UNAVAILABLE")
            binding = daily_source_static_binding(market_owner, spec)
            expected_wire = {
                "EFINANCE": EFINANCE_PROVIDER_ID,
                "AKSHARE": AKSHARE_PROVIDER_ID,
            }.get(binding.get("provider_id"))
            if expected_wire is None:
                raise SnapshotModelInputError(
                    "SNAPSHOT_MODEL_INPUT_DAILY_FACTORY_UNSUPPORTED"
                )
            try:
                projection = project_snapshot_model_input_evidence(
                    loaded,
                    instrument_id=request.instrument_id,
                    domain=request.domain,
                    field=request.field,
                    price_basis=request.price_basis,
                    records_json=request.records_json,
                    knowledge_cutoff=request.knowledge_cutoff,
                )
            except SnapshotSourceEvidenceError as exc:
                raise SnapshotModelInputError(
                    "SNAPSHOT_MODEL_INPUT_" + exc.code
                ) from None
            # Reproject every actual producer/contract/upstream against the
            # original DAILY map and the configured factory (never the root
            # container), and refuse any capture observed after the request
            # cutoff: no retiming, no future or historical-PIT promotion.
            for selected in projection["records"]:
                source = selected["source"]
                contract = source.get("provider_contract_id")
                if personal_policy_assert_current is not None:
                    from aq_next.data.akshare_free_market_data import AKSHARE_TENCENT_CONTRACT_ID

                    if contract != AKSHARE_TENCENT_CONTRACT_ID:
                        raise SnapshotModelInputError("PERSONAL_RESEARCH_SOURCE_CONTRACT_UNSUPPORTED")
                producer = (
                    _SUPPORTED_DAILY_FACT_SOURCES.get(contract)
                    if type(contract) is str
                    else None
                )
                if producer is None or producer != (
                    source.get("provider_id"),
                    source.get("upstream"),
                ):
                    raise SnapshotModelInputError(
                        "SNAPSHOT_MODEL_INPUT_DAILY_SOURCE_CONTRACT_UNSUPPORTED"
                    )
                if source.get("provider_id") != expected_wire:
                    raise SnapshotModelInputError(
                        "SNAPSHOT_MODEL_INPUT_DAILY_PRODUCER_MISMATCH"
                    )
                for meta in (
                    selected.get("capture"),
                    selected.get("first_observation_capture"),
                ):
                    if type(meta) is not dict:
                        continue
                    for key in ("acquired_at_start", "acquired_at_end"):
                        stamp = _instant(
                            meta.get(key),
                            code="SNAPSHOT_MODEL_INPUT_DAILY_CAPTURE_TIME_INVALID",
                        )
                        if stamp > cutoff:
                            raise SnapshotModelInputError(
                                "SNAPSHOT_MODEL_INPUT_DAILY_CAPTURE_AFTER_CUTOFF"
                            )
            # A digest identifies exactly this verified proof; it creates no
            # authority.  Response bodies, keys and headers stay out of both
            # the projection and these public evidence fields.
            source_evidence_digest = _digest(
                {
                    "schema_id": "AQN-PAPER-DAILY-SNAPSHOT-MODEL-INPUT-SOURCE/1",
                    "snapshot": {
                        "snapshot_id": loaded.snapshot_id,
                        "revision_id": loaded.revision_id,
                        "content_hash": loaded.content_hash,
                        "knowledge_cutoff": request.knowledge_cutoff,
                    },
                    "acquisition_receipt": {
                        "content_hash": receipt.content_hash,
                        "snapshot_id": receipt.snapshot_id,
                        "revision_id": receipt.revision_id,
                        "scope": list(receipt.scope),
                        "binding_json": receipt.binding_json,
                        "rights_generation": receipt.rights_generation,
                        "source_manifest_digest": receipt.source_manifest_digest,
                        "data_usage_ids": list(receipt.data_usage_ids),
                        "lifecycle_generation": receipt.lifecycle_generation,
                    },
                    "source_selection": projection,
                }
            )
            rights_evidence_digest = _digest(
                {
                    "schema_id": "AQN-PAPER-DAILY-SNAPSHOT-MODEL-INPUT-RIGHTS/1",
                    "contract_id": binding["contract_id"],
                    "purpose": DAILY_MODEL_PURPOSE,
                    "static_binding": binding,
                    "capability": {
                        "purpose": capability.purpose,
                        "qualification": capability.qualification,
                        "provider_contract_id": capability.provider_contract_id,
                        "rights_generation": capability.rights_generation,
                        "revocation_generation": capability.revocation_generation,
                        "evidence_digest": capability.evidence_digest,
                        "symbols": list(capability.symbols),
                        "configuration_digest": capability.configuration_digest,
                        "resource_binding_digest": capability.resource_binding_digest,
                        "qualified_scope_digest": capability.qualified_scope_digest,
                    },
                    "owner_generation": (
                        market_owner._qualification_source_rights_generation
                    ),
                    "approved_uses": list(approved),
                }
            )
            # Revalidate the original source/factory/rights/lease bindings
            # immediately before returning, so no stale proof can escape.
            runtime2, spec2, _state2, _days2, _reading2 = _context(market_owner)
            if (
                spec2.account_id != request.account_id
                or spec2.account_configuration_digest != request.configuration_digest
            ):
                raise SnapshotModelInputError(
                    "SNAPSHOT_MODEL_INPUT_DAILY_ACCOUNT_MISMATCH"
                )
            binding2 = daily_source_static_binding(market_owner, spec2)
            if binding2 != binding:
                raise SnapshotModelInputError(
                    "SNAPSHOT_MODEL_INPUT_DAILY_SOURCE_BINDING_CHANGED"
                )
            receipt2 = validate_daily_snapshot_acquisition(
                market_owner,
                loaded,
                instrument_ids=(request.instrument_id,),
            )
            if receipt2 is not receipt:
                raise SnapshotModelInputError(
                    "SNAPSHOT_MODEL_INPUT_DAILY_ACQUISITION_CHANGED"
                )
            capability2 = _current_rights(
                market_owner,
                spec2,
                (request.instrument_id,),
                purpose=DAILY_MODEL_PURPOSE,
            )
            if (
                capability2 is not capability
                or capability2.rights_generation != capability.rights_generation
                or capability2.revocation_generation
                != capability.revocation_generation
            ):
                raise SnapshotModelInputError(
                    "SNAPSHOT_MODEL_INPUT_DAILY_RIGHTS_CHANGED"
                )
            if personal_policy_assert_current is not None:
                personal_policy_assert_current()
            return SnapshotModelInputRightsEvidence(
                request_digest=request.request_digest,
                allowed_uses=approved,
                source_evidence_digest=source_evidence_digest,
                rights_evidence_digest=rights_evidence_digest,
                rights_generation=str(capability.rights_generation),
                revocation_generation=str(capability.revocation_generation),
            )
        except PaperMarketDataError as exc:
            # Preserve the original owner's stable refusal code inside the
            # registry's machine-readable reason space.
            code = getattr(exc, "code", None)
            raise SnapshotModelInputError(
                code
                if type(code) is str and _CODE.fullmatch(code) is not None
                else "SNAPSHOT_MODEL_INPUT_DAILY_RIGHTS_EVIDENCE_UNAVAILABLE"
            ) from None

    def _assert_factory_current(factory):
        if (len(market_owner._provider_factories) != 1
                or market_owner._provider_factories[0] is not factory):
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_DAILY_SOURCE_BINDING_CHANGED")

    def _projection_epoch(factory):
        # The memo never owns any of these authorities. Detect replacement,
        # new/revoked source rights and Lease lifecycle changes without another
        # protected config read or any clock/network operation.
        if market_owner._provider_factories != (factory,):
            return None
        runtime = market_owner._runtime
        if runtime is None or runtime.profile_lease is not factory._profile_lease:
            return None
        issued = market_owner._qualification_source_rights_issued
        return (
            id(runtime), id(runtime._snapshot_store), id(runtime._daily_research_spec),
            factory.source_revision, factory._profile_lease.lifecycle_generation,
            market_owner._qualification_source_rights_generation, id(issued), len(issued),
        )

    @contextmanager
    def local_payload_scope():
        from aq_next.data.configured_daily_paper import (
            ConfiguredDailyPaperError, ConfiguredDailyPaperFactory,
        )
        from aq_next.data.snapshot_source_evidence import _local_ak_cold_projection_memo

        factories = market_owner._provider_factories
        if len(factories) != 1 or type(factories[0]) is not ConfiguredDailyPaperFactory:
            # Keep invalid/legacy owners on the original per-field refusal path.
            yield
            return
        factory = factories[0]
        previous = getattr(payload_validation, "factory", None)
        projection_scope = (_local_ak_cold_projection_memo(lambda: _projection_epoch(factory))
                            if factory.provider_id == "AKSHARE" else nullcontext())
        try:
            with factory._local_validation_scope(), projection_scope:
                payload_validation.factory = factory
                try:
                    yield
                    _assert_factory_current(factory)
                finally:
                    if previous is None:
                        try:
                            del payload_validation.factory
                        except AttributeError:
                            pass
                    else:
                        payload_validation.factory = previous
        except ConfiguredDailyPaperError as exc:
            raise SnapshotModelInputError(
                "PERSONAL_RESEARCH_POLICY_REVOKED"
                if personal_policy_assert_current is not None else exc.code
            ) from None

    def verify_local(request):
        from aq_next.data.configured_daily_paper import (
            ConfiguredDailyPaperError, ConfiguredDailyPaperFactory,
        )

        factories = market_owner._provider_factories
        if type(request) is not SnapshotModelInputRightsRequest:
            return verify(request)
        if len(factories) != 1 or type(factories[0]) is not ConfiguredDailyPaperFactory:
            if getattr(payload_validation, "factory", None) is not None:
                raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_DAILY_SOURCE_BINDING_CHANGED")
            return verify(request)  # Preserve the original invalid-owner/request refusal.
        factory = factories[0]
        try:
            payload_factory = getattr(payload_validation, "factory", None)
            if payload_factory is not None:
                if factory is not payload_factory:
                    raise SnapshotModelInputError(
                        "SNAPSHOT_MODEL_INPUT_DAILY_SOURCE_BINDING_CHANGED"
                    )
                result = verify(request)
                _assert_factory_current(factory)
                return result
            # Only the synchronous, read-only field verifier shares policy
            # descriptions. All original proof/rights checks still execute;
            # no result escapes before a fresh exit Lease/config/revision read.
            with factory._local_validation_scope():
                result = verify(request)
                _assert_factory_current(factory)
                return result
        except ConfiguredDailyPaperError as exc:
            raise SnapshotModelInputError(
                "PERSONAL_RESEARCH_POLICY_REVOKED"
                if personal_policy_assert_current is not None else exc.code
            ) from None

    return tuple(
        SnapshotModelInputSourceRegistration(
            registration_id, provider_id, verify_local,
            local_payload_scope=local_payload_scope,
        )
        for registration_id, provider_id in (
            ("paper-daily-snapshot-model-input:ef:1", EFINANCE_PROVIDER_ID),
            ("paper-daily-snapshot-model-input:ak:1", AKSHARE_PROVIDER_ID),
        )
    )
