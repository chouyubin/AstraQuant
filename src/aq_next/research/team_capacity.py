"""Resources-owned lifecycle for audited counters used by the five-role router.

The production source catalog is intentionally empty: current hosted-model
materials do not prove tokenizer/template equivalence or tenant authorization.
The owner mechanics are present, while production issuance remains fail-closed.
"""
from __future__ import annotations

if "os" not in globals():
    import os
if "RLock" not in globals():
    from threading import RLock
if "get_ident" not in globals():
    from threading import get_ident
if "MappingProxyType" not in globals():
    from types import MappingProxyType
if "SimpleNamespace" not in globals():
    from types import SimpleNamespace
if "_LOGGER" not in globals():
    import logging
    _LOGGER = logging.getLogger(__name__)

# A module reload executes in the existing module dictionary. Carry forward
# the previous owner's actual synchronization and issuance state before any
# owner/catalog bindings are rebuilt. This also adopts a pre-r2 owner lock.
if "_CONFIG6_CAPACITY_OWNER_STATE" not in globals():
    _legacy_owner = "_CONFIG6_CAPACITY_OWNER_LOCK" in globals()
    _legacy_lock = globals().get("_CONFIG6_CAPACITY_OWNER_LOCK")
    _legacy_observations = globals().get("_CONFIG6_CAPACITY_OBSERVATIONS", {})
    _legacy_pin_depth = globals().get("_CONFIG6_CAPACITY_PIN_DEPTH", {})
    _CONFIG6_CAPACITY_OWNER_STATE = SimpleNamespace(
        lock=_legacy_lock if _legacy_lock is not None else RLock(),
        nonce=globals().get("_CONFIG6_CAPACITY_OWNER_NONCE"),
        generation=globals().get("_CONFIG6_CAPACITY_OWNER_GENERATION"),
        last_digest=globals().get("_CONFIG6_CAPACITY_LAST_STATE_DIGEST"),
        last_callbacks=globals().get("_CONFIG6_CAPACITY_LAST_CALLBACKS", ()),
        observations=_legacy_observations,
        pin_depth=_legacy_pin_depth,
        catalog=globals().get("_AUDITED_CAPACITY_SOURCES", MappingProxyType({})),
        process_id=os.getpid(),
        initialized=_legacy_owner,
        healthy=True,
        reload_count=0,
        reload_waiters=0,
        forking_thread_id=None,
        fork_active_pin_depth=0,
        atfork_registered=False,
    )
_reload_state = _CONFIG6_CAPACITY_OWNER_STATE
_reload_thread_id = get_ident()
if _reload_state.process_id != os.getpid():
    raise RuntimeError("PAPER_TEAM_CAPACITY_OWNER_PROCESS_MISMATCH")
if _reload_state.pin_depth.get(_reload_thread_id, 0) or _reload_state.fork_active_pin_depth:
    raise RuntimeError("PAPER_TEAM_CAPACITY_RELOAD_DURING_PIN")
_reload_state.reload_waiters += 1
try:
    _reload_state.lock.acquire()
finally:
    _reload_state.reload_waiters -= 1
_reload_was_initialized = _reload_state.initialized
_reload_succeeded = False
try:
    from contextlib import contextmanager
    from dataclasses import dataclass
    from datetime import datetime, timezone
    from typing import Any, Callable, Iterator, Mapping, TYPE_CHECKING
    from urllib.parse import urlsplit
    import copy
    import secrets
    import weakref

    from aq_next.contracts import digest
    from aq_next.providers.openai_compatible import (
        LOCAL_DEPLOYMENT_IDS,
        LOCAL_OUTPUT_TOKEN_CEILING,
        LOCAL_OUTPUT_TOKEN_FLOOR,
    )

    if TYPE_CHECKING:
        from aq_next.paper_account_config import (
            Config6OwnerGenerationObservation, Config6ProspectiveSubject,
        )
    _SHA256 = frozenset("0123456789abcdef")
    _OWNER_TOKEN = object()
    # The source page lists its update date as 2026-10-08. This is the actual
    # evidence capture time recorded for the 2026-10-11 Shanghai review.
    _CAPACITY_CATALOG_OBSERVED_AT = "2026-10-11T05:34:02+08:00"
    _CAPACITY_CATALOG_SOURCE = "https://mimo.mi.com/docs/en-US/quick-start/model"
    _CAPACITY_COUNTER_UNQUALIFIED = "PRECHECK_COUNTER_UNAVAILABLE"
    # Stable serialized reason label; it records the prior qualification basis and
    # does not assert that no counter or service exists outside reviewed evidence.
    _CAPACITY_COUNTER_SOURCE = "preflight-token-counter-not-published"
    _UNKNOWN_CAPACITY_SOURCE = "model-capacity-not-verified"
    _UNKNOWN_COUNTER_SOURCE = "model-counter-not-verified"
    _BOUNDED_COUNTER_SOURCE = "no-local-tokenizer-using-request-byte-and-output-bounds"
    _DEFAULT_MAX_RESPONSE_BYTES = 2 * 1024 * 1024
    _DEFAULT_MAX_INPUT_BYTES = 64_000
    _DEFAULT_OUTPUT_TOKENS = 512
    # A loopback deployment finishes its structured role answer at local decode
    # speed, so the remote-shaped 512 token envelope truncated its JSON before
    # the contract was complete. Only local deployments get the wider ceiling;
    # remote routes keep _DEFAULT_OUTPUT_TOKENS.  The floor itself lives with the
    # provider connection so a saved 512 token budget cannot pull it back down.
    _LOCAL_DEPLOYMENTS = LOCAL_DEPLOYMENT_IDS
    _LOCAL_OUTPUT_TOKENS = LOCAL_OUTPUT_TOKEN_FLOOR
    _LOCAL_OUTPUT_CEILING = LOCAL_OUTPUT_TOKEN_CEILING
    _MANUAL_CANDIDATE_FIELDS = frozenset({
        "provider_id", "requested_model_id", "protocol", "endpoint_identity",
        "deployment", "context_tokens", "max_output_tokens", "max_input_bytes",
        "max_response_bytes", "capacity_source_ref", "capacity_observed_at",
        "token_count_method_id", "token_count_source_ref", "counter_artifact_ref",
        "generation",
    })


    if "TeamCapacityError" not in globals():
        class TeamCapacityError(RuntimeError):
            def __init__(self, code: str) -> None:
                self.code = code
                super().__init__(code)


    if "ModelCapacityCatalogEntry" not in globals():
        @dataclass(frozen=True)
        class ModelCapacityCatalogEntry:
            """Official numeric limits that still need a qualified preflight counter."""
            provider_id: str
            endpoint_host: str
            protocol: str
            requested_model_id: str
            context_tokens: int
            max_output_tokens: int
            source_ref: str
            observed_at: str


    if "CapacityEvidenceCandidate" not in globals():
        @dataclass(frozen=True)
        class CapacityEvidenceCandidate:
            """Reserved B-path envelope; candidates always remain pending review.

    No candidate can be converted into an audited source here. Approval must
    be implemented by a separate review owner that revalidates evidence,
    tokenizer/wire equivalence, service authorization, and revocation.
    """
            schema: str
            evidence_kind: str
            review_status: str
            payload_digest: str


    # The public Xiaomi V2.6 model table identifies 1M context and 128K maximum
    # output for these two model IDs. The Chat Completions usage fields report
    # prompt token counts in responses. The official materials reviewed do not
    # provide a verifiable local tokenizer/template basis for counting this exact
    # serialized wire body before inference. These entries supply displayable
    # limits only and stay out of the production audited-counter catalog below.
    _OFFICIAL_MODEL_CAPACITY_CATALOG: Mapping[tuple[str, str, str], ModelCapacityCatalogEntry] = MappingProxyType({
        ("api.xiaomimimo.com", "openai-chat-completions", "mimo-v2.6-pro"):
            ModelCapacityCatalogEntry(
                "USER_CONFIGURED_OPENAI_COMPATIBLE", "api.xiaomimimo.com",
                "openai-chat-completions", "mimo-v2.6-pro", 1_048_576,
                131_072, _CAPACITY_CATALOG_SOURCE, _CAPACITY_CATALOG_OBSERVED_AT,
            ),
        ("api.xiaomimimo.com", "openai-chat-completions", "mimo-v2.6-flash"):
            ModelCapacityCatalogEntry(
                "USER_CONFIGURED_OPENAI_COMPATIBLE", "api.xiaomimimo.com",
                "openai-chat-completions", "mimo-v2.6-flash", 1_048_576,
                131_072, _CAPACITY_CATALOG_SOURCE, _CAPACITY_CATALOG_OBSERVED_AT,
            ),
    })


    def _official_capacity_entry(route: Mapping[str, Any]) -> ModelCapacityCatalogEntry | None:
        if not isinstance(route, Mapping):
            return None
        provider_type = route.get("provider_type")
        provider_id = route.get("provider_id")
        if provider_type is not None:
            if (
                provider_type != "openai-compatible"
                or provider_id not in (None, "USER_CONFIGURED_OPENAI_COMPATIBLE")
            ):
                return None
        elif provider_id != "USER_CONFIGURED_OPENAI_COMPATIBLE":
            # Persisted role routes contain a canonical endpoint/model identity
            # instead of the settings form's provider_type/base_url/model_id.
            return None
        try:
            endpoint_value = route.get("base_url")
            if endpoint_value is None:
                endpoint_value = route.get("endpoint_identity", "")
            model_value = route.get("model_id")
            if model_value is None:
                model_value = route.get("requested_model_id", "")
            endpoint = urlsplit(str(endpoint_value))
            if (
                endpoint.scheme != "https" or endpoint.username or endpoint.password
                or endpoint.port not in (None, 443)
                or endpoint.hostname is None
            ):
                return None
            host = endpoint.hostname.casefold().rstrip(".")
        except (TypeError, ValueError):
            return None
        key = (host, str(route.get("protocol", "")), str(model_value))
        entry = _OFFICIAL_MODEL_CAPACITY_CATALOG.get(key)
        return entry if entry is not None and entry.provider_id == "USER_CONFIGURED_OPENAI_COMPATIBLE" else None


    def model_capacity_catalog_status(route: Mapping[str, Any]) -> dict[str, Any]:
        """Return official limit metadata without implying counter or call readiness."""
        entry = _official_capacity_entry(route)
        if entry is None:
            return {
                "catalog_status": "NOT_CATALOGED",
                "context_tokens": None,
                "max_output_tokens": None,
                "counter_status": "NOT_QUALIFIED",
                "readiness": "NOT_READY",
                "reason": "PAPER_TEAM_CAPACITY_BASIS_UNKNOWN",
            }
        return {
            "catalog_status": "OFFICIAL_LIMITS_VERIFIED",
            "context_tokens": entry.context_tokens,
            "max_output_tokens": entry.max_output_tokens,
            "counter_status": "NOT_QUALIFIED",
            "readiness": "NOT_READY",
            "reason": "PAPER_TEAM_CAPACITY_COUNTER_NOT_QUALIFIED",
            "source_ref": entry.source_ref,
            "observed_at": entry.observed_at,
        }


    def build_team_capacity_diagnostics(
        global_config: Mapping[str, Any], team_config: object, *, configuration_valid: bool = True,
    ) -> dict[str, Any]:
        """Project saved configuration gaps without issuing or checking authority.

        No endpoints, credential references or arbitrary source text are returned.
        Catalog registration is not owner issuance, and no counter is executed.
        """
        from aq_next.providers.team_model_config import (
            MODEL_ROLE_IDS, TeamModelConfigError, resolve_team_model_routes, route_binding_identity,
        )
        result = {
            "schema": "AQN-TEAM-CAPACITY-DIAGNOSTICS/1",
            "scope": "CONFIGURATION_ONLY", "runtime_qualification": "NOT_CHECKED", "rows": [],
        }
        try:
            if configuration_valid is not True:
                raise TeamModelConfigError("TEAM_MODEL_CONFIGURATION_INVALID")
            roles = resolve_team_model_routes(global_config, team_config)
        except (TeamModelConfigError, TypeError, ValueError):
            result["rows"] = [{
                "role_id": role_id, "route_index": 0, "route_kind": "PRIMARY",
                "metadata_status": "INVALID_CONFIGURATION", "context_tokens": None,
                "max_output_tokens": None, "counter_status": "NOT_CHECKED",
                "full_team_readiness": "NOT_ESTABLISHED",
                "reason": "TEAM_MODEL_CONFIGURATION_INVALID",
                "missing_evidence": ["VALID_SAVED_ROLE_CONFIGURATION"],
                "next_actions": ["REVIEW_ROLE_CONFIGURATION"],
            } for role_id in MODEL_ROLE_IDS]
            return result
        for role in roles:
            for index, route in enumerate((role["primary"], *role["fallbacks"])):
                identity = route_binding_identity(route)
                catalog = model_capacity_catalog_status(route)
                configured_source = route.get("capacity_context_source", "UNKNOWN")
                context = route.get("capacity_context_tokens")
                metadata = configured_source
                output = None
                if configured_source == "UNKNOWN" and catalog["catalog_status"] == "OFFICIAL_LIMITS_VERIFIED":
                    metadata = "OFFICIAL_LIMITS_RECORDED"
                    context, output = catalog["context_tokens"], catalog["max_output_tokens"]
                elif configured_source == "UNKNOWN":
                    context = None
                # Merely finding an audited entry does not revalidate its owner,
                # account scope, generation, current grant or exact-wire counter.
                with _CONFIG6_CAPACITY_OWNER_STATE.lock:
                    registered = any(
                        source.provider_id == identity["provider_id"]
                        and source.requested_model_id == identity["requested_model_id"]
                        and source.protocol == identity["protocol"]
                        and source.endpoint_identity.rstrip("/") == identity["endpoint_identity"].rstrip("/")
                        and source.deployment == identity["deployment"]
                        for source in _AUDITED_CAPACITY_SOURCES.values()
                    )
                missing = [] if context is not None else ["MODEL_CONTEXT_LIMIT_SOURCE"]
                actions = [] if context is not None else ["REVIEW_ROLE_CAPACITY_SOURCE"]
                if not registered:
                    missing.extend(["AUDITED_TOKENIZER_TEMPLATE", "EXACT_WIRE_TOKEN_COUNTER"])
                    actions.append("CAPACITY_EVIDENCE_REVIEW_REQUIRED")
                missing.append("CURRENT_ACCOUNT_ROUTE_OWNER_ISSUANCE")
                actions.append("OWNER_QUALIFICATION_REQUIRED")
                result["rows"].append({
                    "role_id": role["role_id"], "route_index": index,
                    "route_kind": "PRIMARY" if index == 0 else "FALLBACK",
                    "metadata_status": metadata, "context_tokens": context,
                    "max_output_tokens": output,
                    "counter_status": "NOT_CHECKED" if registered else "NOT_QUALIFIED",
                    "full_team_readiness": "NOT_ESTABLISHED",
                    "reason": (
                        "PAPER_TEAM_CAPACITY_BASIS_UNKNOWN" if context is None else
                        "PAPER_TEAM_CAPACITY_OWNER_NOT_CHECKED" if registered else
                        "PAPER_TEAM_CAPACITY_COUNTER_NOT_QUALIFIED"
                    ),
                    "missing_evidence": missing, "next_actions": actions,
                })
        return result


    def make_manual_capacity_evidence_candidate(payload: object) -> CapacityEvidenceCandidate:
        """Create a digest-only B-path candidate that cannot enter the owner.

    This only reserves the submission/review boundary.  It does not persist
    evidence, approve claims, import a counter, or issue runtime authority.
    """
        if type(payload) is not dict or set(payload) != _MANUAL_CANDIDATE_FIELDS:
            raise TeamCapacityError("PAPER_TEAM_CAPACITY_CANDIDATE_INVALID")
        numeric = (
            "context_tokens", "max_output_tokens", "max_input_bytes",
            "max_response_bytes", "generation",
        )
        if any(type(payload.get(field)) is not int or payload[field] < 1 for field in numeric):
            raise TeamCapacityError("PAPER_TEAM_CAPACITY_CANDIDATE_INVALID")
        instant = payload.get("capacity_observed_at")
        try:
            parsed = datetime.fromisoformat(instant)
            if parsed.tzinfo is None or parsed.utcoffset() is None:
                raise ValueError
        except (TypeError, ValueError, OverflowError):
            raise TeamCapacityError("PAPER_TEAM_CAPACITY_CANDIDATE_INVALID") from None
        for field in _MANUAL_CANDIDATE_FIELDS - set(numeric) - {"capacity_observed_at"}:
            value = payload.get(field)
            if type(value) is not str or not value.strip() or len(value) > 2048:
                raise TeamCapacityError("PAPER_TEAM_CAPACITY_CANDIDATE_INVALID")
        return CapacityEvidenceCandidate(
            schema="AQN-CAPACITY-EVIDENCE-CANDIDATE/1",
            evidence_kind="RELIABLE_MANUAL",
            review_status="PENDING_REVIEW",
            payload_digest=digest(payload),
        )


    def build_config4_team_role_routes(
        global_config: Mapping[str, Any],
        team_config: object,
        *,
        max_input_bytes: int,
        max_output_tokens: int,
        timeout_seconds: int | float,
        max_response_bytes: int = _DEFAULT_MAX_RESPONSE_BYTES,
        unknown_observed_at: str | None = None,
    ) -> list[dict[str, Any]]:
        """Build complete CONFIG/4 route bindings from saved role settings.

        Routes use a separate BOUNDED admission policy until an owner-bound
    exact-wire counter is audited. Metadata and manual limits remain estimates;
    unknown context stays null. Every route still carries hard byte, output,
    response, timeout, and concurrency limits.
    """
        if (
            not isinstance(global_config, Mapping)
            or type(max_input_bytes) is not int or max_input_bytes < 1
            or type(max_output_tokens) is not int or max_output_tokens < 1
            or isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not 0 < float(timeout_seconds) <= 420
            or type(max_response_bytes) is not int or max_response_bytes < 1
        ):
            raise TeamCapacityError("PAPER_TEAM_CAPACITY_REQUEST_INVALID")
        try:
            from aq_next.providers.team_model_config import resolve_team_model_routes
            from aq_next.providers.team_model_config import route_binding_identity

            configured_roles = resolve_team_model_routes(global_config, team_config)
        except Exception as exc:
            raise TeamCapacityError("PAPER_TEAM_CAPACITY_ROUTE_CONFIG_INVALID") from exc
        if unknown_observed_at is None:
            unknown_observed_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        if TeamCapacityOwner._timestamp(unknown_observed_at) is None:
            raise TeamCapacityError("PAPER_TEAM_CAPACITY_REQUEST_INVALID")

        roles: list[dict[str, Any]] = []
        for role in configured_roles:
            built_routes: list[dict[str, Any]] = []
            for configured in (role["primary"], *role["fallbacks"]):
                identity = route_binding_identity(configured)
                output_ceiling = (
                    _LOCAL_OUTPUT_CEILING if identity["deployment"] in _LOCAL_DEPLOYMENTS
                    else _DEFAULT_OUTPUT_TOKENS
                )
                entry = _official_capacity_entry(configured)
                context_tokens = configured.get("capacity_context_tokens")
                capacity_source = configured.get("capacity_context_source", "UNKNOWN")
                capacity_source_ref = configured.get("capacity_context_source_ref")
                capacity_observed_at = configured.get("capacity_context_observed_at")
                if (
                    capacity_source != "UNKNOWN"
                    and configured.get("capacity_context_model_id") != configured.get("model_id")
                ):
                    capacity_source = "UNKNOWN"
                    context_tokens = None
                    capacity_source_ref = None
                    capacity_observed_at = None
                if capacity_source == "UNKNOWN" and entry is not None:
                    capacity_source = "PROVIDER_REPORTED"
                    context_tokens = entry.context_tokens
                    capacity_source_ref = entry.source_ref
                    capacity_observed_at = entry.observed_at
                if capacity_source == "UNKNOWN":
                    basis_kind = "CONSERVATIVE_UNKNOWN"
                    context_tokens = None
                    capacity_source_ref = _UNKNOWN_CAPACITY_SOURCE
                    capacity_observed_at = unknown_observed_at
                elif capacity_source == "MANUAL_DECLARED":
                    basis_kind = "MANUAL_DECLARED"
                    capacity_source_ref = capacity_source_ref or "USER_SETTINGS"
                elif capacity_source == "PROVIDER_REPORTED":
                    basis_kind = "PROVIDER_REPORTED"
                    capacity_source_ref = capacity_source_ref or "provider-model-directory"
                else:
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_SOURCE_INVALID")
                if TeamCapacityOwner._timestamp(capacity_observed_at) is None:
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_SOURCE_TIME_INVALID")
                bounded_output = min(
                    max_output_tokens,
                    output_ceiling,
                    entry.max_output_tokens if entry is not None else output_ceiling,
                )
                if context_tokens is not None:
                    bounded_output = min(bounded_output, context_tokens)
                capacity = {
                    "context_tokens": context_tokens,
                    "output_tokens": bounded_output,
                    "max_input_bytes": min(max_input_bytes, _DEFAULT_MAX_INPUT_BYTES),
                    "max_response_bytes": min(max_response_bytes, _DEFAULT_MAX_RESPONSE_BYTES),
                    "capacity_basis": {
                        "kind": basis_kind,
                        "source_ref": capacity_source_ref,
                        "observed_at": capacity_observed_at,
                    },
                    "token_count_method": {
                        "method_id": "TOKEN_COUNT_NOT_ESTIMATED",
                        "source_ref": _BOUNDED_COUNTER_SOURCE,
                    },
                    "admission_mode": "BOUNDED",
                }
                built_routes.append({
                    **identity,
                    "request_options": {},
                    "capacity": capacity,
                    "timeout_seconds": float(timeout_seconds),
                    "concurrency_limit": 1,
                })
            roles.append({
                "role_id": role["role_id"],
                "primary": built_routes[0],
                "fallbacks": built_routes[1:],
            })
        return roles


    if "TeamCapacityRouteStatus" not in globals():
        @dataclass(frozen=True)
        class TeamCapacityRouteStatus:
            state: str
            code: str
            route_digest: str
            owner_generation: int
            revocation_generation: int
            source_id: str | None = None


    if "_AuditedCapacitySource" not in globals():
        @dataclass(frozen=True)
        class _AuditedCapacitySource:
            """Only module-owned audited entries can supply a production counter."""
            source_id: str
            provider_id: str
            requested_model_id: str
            protocol: str
            endpoint_identity: str
            deployment: str
            basis_kind: str
            basis_source_ref: str
            basis_observed_at: str
            method_id: str
            method_source_ref: str
            max_context_tokens: int
            max_output_tokens: int
            max_input_bytes: int
            max_response_bytes: int
            generation: int
            counter: Callable[[bytes], int]
            # The exact OpenAIResponsesInputTokenCounter class selects its
            # per-request factory, never a global account/credential closure.
            # Registration still requires all independent audited source facts.
            # Return the current authority generation, or None when unavailable.
            revalidate: Callable[[], int | None]
            # Optional narrower validity scope; useful for source facts that are not
            # approved for every account-configuration generation.
            configuration_schema: str | None = None
            account_id: str | None = None


    # The same module-local catalog and owner state survive module re-execution.
    # Reload holds this original lock around the complete owner module body.
    if _CONFIG6_CAPACITY_OWNER_STATE.catalog is None:
        _CONFIG6_CAPACITY_OWNER_STATE.catalog = MappingProxyType({})
    _AUDITED_CAPACITY_SOURCES: Mapping[tuple[str, str, str, str, str], _AuditedCapacitySource] = (
        _CONFIG6_CAPACITY_OWNER_STATE.catalog
    )
    _CONFIG6_CAPACITY_OWNER_LOCK = _CONFIG6_CAPACITY_OWNER_STATE.lock
    _CONFIG6_CAPACITY_OWNER_NONCE: str | None = _CONFIG6_CAPACITY_OWNER_STATE.nonce
    _CONFIG6_CAPACITY_OWNER_GENERATION: int | None = _CONFIG6_CAPACITY_OWNER_STATE.generation
    _CONFIG6_CAPACITY_LAST_STATE_DIGEST: str | None = _CONFIG6_CAPACITY_OWNER_STATE.last_digest
    _CONFIG6_CAPACITY_LAST_CALLBACKS: tuple[object, ...] = _CONFIG6_CAPACITY_OWNER_STATE.last_callbacks
    _CONFIG6_CAPACITY_OBSERVATIONS = _CONFIG6_CAPACITY_OWNER_STATE.observations
    _CONFIG6_CAPACITY_PIN_DEPTH = _CONFIG6_CAPACITY_OWNER_STATE.pin_depth
    _CONFIG6_CAPACITY_STATE_DOMAIN = "AQN-PAPER-TEAM-CAPACITY-OWNER-STATE/1"
    _CONFIG6_CAPACITY_BLOCKER = "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED"


    def _config6_capacity_error(code: str) -> TeamCapacityError:
        return TeamCapacityError(code)


    def _config6_capacity_new_nonce() -> str:
        try:
            nonce = secrets.token_hex(32)
        except Exception as exc:
            raise _config6_capacity_error("PAPER_TEAM_CAPACITY_OWNER_NONCE_UNAVAILABLE") from exc
        if type(nonce) is not str or len(nonce) != 64 or any(character not in _SHA256 for character in nonce):
            raise _config6_capacity_error("PAPER_TEAM_CAPACITY_OWNER_NONCE_UNAVAILABLE")
        return nonce


    def _config6_capacity_assert_owner_process() -> None:
        state = _CONFIG6_CAPACITY_OWNER_STATE
        if state.process_id != os.getpid():
            raise _config6_capacity_error("PAPER_TEAM_CAPACITY_OWNER_PROCESS_MISMATCH")
        if not state.healthy:
            raise _config6_capacity_error("PAPER_TEAM_CAPACITY_OWNER_STATE_UNAVAILABLE")


    @contextmanager
    def _config6_capacity_owner_lock() -> Iterator[Any]:
        """Use the persistent owner lock; abandon its child copy after a fork."""
        _config6_capacity_assert_owner_process()
        state = _CONFIG6_CAPACITY_OWNER_STATE
        process_id = os.getpid()
        owner_lock = state.lock
        owner_lock.acquire()
        try:
            _config6_capacity_assert_owner_process()
            yield state
        finally:
            if os.getpid() == process_id:
                owner_lock.release()


    def _config6_capacity_state_digest_locked() -> str:
        """Hash the canonical owner catalog without invoking callbacks."""
        catalog = _CONFIG6_CAPACITY_OWNER_STATE.catalog
        if not isinstance(catalog, Mapping):
            raise _config6_capacity_error("PAPER_TEAM_CAPACITY_OWNER_STATE_UNAVAILABLE")
        entries: list[dict[str, object]] = []
        try:
            for key, source in catalog.items():
                if (
                    type(key) is not tuple or len(key) != 5
                    or any(type(part) is not str for part in key)
                    or type(source) is not _AuditedCapacitySource
                ):
                    raise ValueError("catalog entry shape")
                text_fields = (
                    "source_id", "provider_id", "requested_model_id", "protocol",
                    "endpoint_identity", "deployment", "basis_kind", "basis_source_ref",
                    "basis_observed_at", "method_id", "method_source_ref",
                )
                source_entry: dict[str, object] = {"key": key}
                for field in text_fields:
                    value = getattr(source, field)
                    if type(value) is not str or not value:
                        raise ValueError("catalog text field")
                    source_entry[field] = value
                for field in (
                    "max_context_tokens", "max_output_tokens", "max_input_bytes",
                    "max_response_bytes", "generation",
                ):
                    value = getattr(source, field)
                    if type(value) is not int or value < 1:
                        raise ValueError("catalog numeric field")
                    source_entry[field] = value
                for field in ("configuration_schema", "account_id"):
                    value = getattr(source, field)
                    if value is not None and type(value) is not str:
                        raise ValueError("catalog optional field")
                    source_entry[field] = value
                if not callable(source.counter) or not callable(source.revalidate):
                    raise ValueError("catalog callback")
                source_entry["counter_identity"] = id(source.counter)
                source_entry["revalidate_identity"] = id(source.revalidate)
                entries.append(source_entry)
        except Exception as exc:
            raise _config6_capacity_error(
                "PAPER_TEAM_CAPACITY_OWNER_STATE_UNAVAILABLE"
            ) from exc
        entries.sort(key=lambda entry: tuple(entry["key"]))
        try:
            return digest({"domain": _CONFIG6_CAPACITY_STATE_DOMAIN, "entries": entries})
        except Exception as exc:
            raise _config6_capacity_error(
                "PAPER_TEAM_CAPACITY_OWNER_STATE_UNAVAILABLE"
            ) from exc


    def _config6_capacity_sync_state_aliases(state: Any) -> None:
        global _CONFIG6_CAPACITY_OWNER_LOCK, _CONFIG6_CAPACITY_OWNER_NONCE
        global _CONFIG6_CAPACITY_OWNER_GENERATION, _CONFIG6_CAPACITY_LAST_STATE_DIGEST
        global _CONFIG6_CAPACITY_LAST_CALLBACKS, _CONFIG6_CAPACITY_OBSERVATIONS
        global _CONFIG6_CAPACITY_PIN_DEPTH, _AUDITED_CAPACITY_SOURCES
        _CONFIG6_CAPACITY_OWNER_LOCK = state.lock
        _CONFIG6_CAPACITY_OWNER_NONCE = state.nonce
        _CONFIG6_CAPACITY_OWNER_GENERATION = state.generation
        _CONFIG6_CAPACITY_LAST_STATE_DIGEST = state.last_digest
        _CONFIG6_CAPACITY_LAST_CALLBACKS = state.last_callbacks
        _CONFIG6_CAPACITY_OBSERVATIONS = state.observations
        _CONFIG6_CAPACITY_PIN_DEPTH = state.pin_depth
        _AUDITED_CAPACITY_SOURCES = state.catalog


    def _config6_capacity_owner_nonce_locked() -> str:
        global _CONFIG6_CAPACITY_OWNER_NONCE
        state = _CONFIG6_CAPACITY_OWNER_STATE
        if state.nonce is None:
            state.nonce = _config6_capacity_new_nonce()
            _CONFIG6_CAPACITY_OWNER_NONCE = state.nonce
        return state.nonce


    def _config6_capacity_snapshot_locked() -> tuple[int, str]:
        global _CONFIG6_CAPACITY_OWNER_GENERATION, _CONFIG6_CAPACITY_LAST_STATE_DIGEST
        global _CONFIG6_CAPACITY_LAST_CALLBACKS
        state = _CONFIG6_CAPACITY_OWNER_STATE
        _config6_capacity_owner_nonce_locked()
        state_digest = _config6_capacity_state_digest_locked()
        if state.generation is None:
            state.generation = 1
        elif state.last_digest != state_digest:
            state.generation += 1
        state.last_digest = state_digest
        state.last_callbacks = tuple(
            callback for source in state.catalog.values()
            for callback in (source.counter, source.revalidate)
        )
        _CONFIG6_CAPACITY_OWNER_GENERATION = state.generation
        _CONFIG6_CAPACITY_LAST_STATE_DIGEST = state.last_digest
        _CONFIG6_CAPACITY_LAST_CALLBACKS = state.last_callbacks
        return state.generation, state_digest
    def _config6_capacity_observation_snapshot(observation: object) -> tuple[object, ...]:
        return (
            observation.schema,
            observation.owner_id,
            observation.owner_instance_nonce,
            observation.observation_generation,
            observation.subject_digest,
            observation.source_state_digest,
            observation.state,
            tuple((item.owner, item.code) for item in observation.blockers),
        )


    def _drop_config6_capacity_observation(
        identity: int, reference: weakref.ReferenceType,
    ) -> None:
        with _config6_capacity_owner_lock() as state:
            current = state.observations.get(identity)
            if current is not None and current[0] is reference:
                state.observations.pop(identity, None)

    def _config6_capacity_candidate_routes(
        candidate: object, model_route_projection: object,
    ) -> tuple[list[dict[str, Any]] | None, str | None, str | None]:
        """Resolve one V2 candidate against the original audited counter catalog.

        This is prospective admission only. It reads the saved public route
        projection and immutable catalog records; it never constructs a runtime
        TeamCapacityOwner and never invokes either a counter or revalidator.
        """
        from aq_next.paper_account_config import (
            Config6ProspectiveCandidateV2, PaperAccountConfigError,
            dispatch_config6_prospective_candidate,
        )
        from aq_next.providers.settings import _model_route_digest
        from aq_next.providers.team_model_config import (
            TeamModelConfigError, resolve_team_model_routes, route_binding_identity,
        )

        try:
            verified = dispatch_config6_prospective_candidate(candidate)
        except PaperAccountConfigError as exc:
            raise _config6_capacity_error("PAPER_TEAM_CAPACITY_CANDIDATE_INVALID") from exc
        if type(verified) is not Config6ProspectiveCandidateV2:
            raise _config6_capacity_error("PAPER_TEAM_CAPACITY_CANDIDATE_INVALID")
        if type(candidate) is not Config6ProspectiveCandidateV2:
            raise _config6_capacity_error("PAPER_TEAM_CAPACITY_CANDIDATE_INVALID")
        if (
            type(model_route_projection) is not dict
            or set(model_route_projection) != {
                "schema", "state", "projection", "projection_digest", "generation", "blockers",
            }
            or model_route_projection.get("schema") != "AQN-MODEL-ROUTE-PUBLIC-PROJECTION/1"
            or model_route_projection.get("state") != "READY"
            or type(model_route_projection.get("projection")) is not dict
            or type(model_route_projection.get("projection_digest")) is not str
            or type(model_route_projection.get("generation")) is not int
            or model_route_projection.get("projection_digest")
                != verified.public_model_route_projection_digest
            or model_route_projection.get("generation")
                != verified.public_model_route_generation
        ):
            return None, "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED", None
        public = model_route_projection["projection"]
        try:
            computed = _model_route_digest(
                b"AQN-MODEL-ROUTE-PUBLIC-PROJECTION/1\n", public,
            )
        except Exception:
            computed = None
        if computed != verified.public_model_route_projection_digest:
            return None, "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED", None
        connection = public.get("connection")
        team_config = public.get("team_model_config")
        scope = verified.selected_source_route_scope_projection
        from aq_next.providers.configured_model import configured_provider_id

        expected_provider_id = (
            configured_provider_id(
                connection.get("provider_type"), connection.get("protocol"),
            ) if type(connection) is dict else None
        )
        if (
            type(connection) is not dict or type(team_config) is not dict
            or expected_provider_id is None
            or expected_provider_id != scope.get("provider_id")
            or connection.get("quick_model")
                != scope["requested_model_id"]
        ):
            return None, "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED", None
        expected_scope = {
            "provider_id": scope["provider_id"],
            "requested_model_id": scope["requested_model_id"],
            "endpoint_identity": scope["route_scope"]["endpoint_identity"],
        }
        try:
            roles = resolve_team_model_routes(connection, team_config)
            all_routes = []
            selected_found = False
            for role in roles:
                for configured in (role["primary"], *role["fallbacks"]):
                    identity = route_binding_identity(configured)
                    selected_found = selected_found or all(
                        identity.get(key) == value for key, value in expected_scope.items()
                    )
                    matches = [
                        source for source in _AUDITED_CAPACITY_SOURCES.values()
                        if type(source) is _AuditedCapacitySource
                        and source.provider_id == identity["provider_id"]
                        and source.requested_model_id == identity["requested_model_id"]
                        and source.protocol == identity["protocol"]
                        and source.endpoint_identity.rstrip("/")
                            == identity["endpoint_identity"].rstrip("/")
                        and source.deployment == identity["deployment"]
                    ]
                    if len(matches) != 1:
                        if not matches and _official_capacity_entry(configured) is not None:
                            return None, "PAPER_TEAM_CAPACITY_COUNTER_NOT_QUALIFIED", None
                        if not matches:
                            return None, "PAPER_TEAM_CAPACITY_BASIS_UNKNOWN", None
                        return None, "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED", None
                    source = matches[0]
                    if (
                        source.basis_kind == "CONSERVATIVE_UNKNOWN"
                        or source.method_id in {
                            _CAPACITY_COUNTER_UNQUALIFIED, "COUNTER_UNAVAILABLE",
                        }
                    ):
                        return None, (
                            "PAPER_TEAM_CAPACITY_BASIS_UNKNOWN"
                            if source.basis_kind == "CONSERVATIVE_UNKNOWN"
                            else "PAPER_TEAM_CAPACITY_COUNTER_NOT_QUALIFIED"
                        ), None
                    capacity = {
                        "context_tokens": source.max_context_tokens,
                        "output_tokens": min(
                            int(connection["max_output_tokens"]), source.max_output_tokens,
                        ),
                        "max_input_bytes": min(
                            int(connection["max_input_bytes"]), source.max_input_bytes,
                        ),
                        "max_response_bytes": min(
                            _DEFAULT_MAX_RESPONSE_BYTES, source.max_response_bytes,
                        ),
                        "capacity_basis": {
                            "kind": source.basis_kind,
                            "source_ref": source.basis_source_ref,
                            "observed_at": source.basis_observed_at,
                        },
                        "token_count_method": {
                            "method_id": source.method_id,
                            "source_ref": source.method_source_ref,
                        },
                    }
                    route = {
                        **identity,
                        "request_options": {},
                        "capacity": capacity,
                        "timeout_seconds": float(connection["timeout"]),
                        "concurrency_limit": 1,
                    }
                    if not TeamCapacityOwner._source_matches(
                        source, route, configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/6",
                        account_id=verified.account_id,
                    ):
                        return None, "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED", None
                    all_routes.append((role["role_id"], route))
            if not selected_found or len(all_routes) < 5:
                return None, "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED", None
        except TeamCapacityError:
            raise
        except Exception as exc:
            if isinstance(exc, TeamCapacityError):
                raise
            raise _config6_capacity_error(
                "PAPER_TEAM_CAPACITY_CANDIDATE_INVALID",
            ) from exc

        role_routes: list[dict[str, Any]] = []
        cursor = 0
        for role in roles:
            count = 1 + len(role["fallbacks"])
            role_routes.append({
                "role_id": role["role_id"],
                "primary": all_routes[cursor][1],
                "fallbacks": [item[1] for item in all_routes[cursor + 1:cursor + count]],
            })
            cursor += count
        projection_digest = digest({
            "schema": "AQN-PAPER-CONFIG6-CAPACITY-ROUTE-PROJECTION/1",
            "prospective_candidate_digest": verified.prospective_candidate_digest,
            "routes": role_routes,
        })
        return role_routes, None, projection_digest
    def observe_config6_generation(
        *, subject: Config6ProspectiveSubject, candidate: object | None = None,
        model_route_projection: object | None = None,
    ) -> Config6OwnerGenerationObservation:
        """Take one owner-local prospective snapshot for the unchanged catalog."""
        _config6_capacity_assert_owner_process()
        from aq_next.paper_account_config import (
            AdmissionBlocker, CONFIG6_OWNER_GENERATION_SCHEMA,
            Config6OwnerGenerationObservation,
            PaperAccountConfigError, validate_config6_prospective_subject,
            validate_config6_owner_generation_observation,
        )
        try:
            verified_subject = validate_config6_prospective_subject(subject)
        except PaperAccountConfigError as exc:
            raise _config6_capacity_error("PAPER_TEAM_CAPACITY_SUBJECT_INVALID") from exc
        with _config6_capacity_owner_lock() as state:
            generation, state_digest = _config6_capacity_snapshot_locked()
            state_value = "NOT_READY"
            blockers = (AdmissionBlocker("TEAM_CAPACITY", _CONFIG6_CAPACITY_BLOCKER),)
            if candidate is not None:
                _routes, code, _projection_digest = _config6_capacity_candidate_routes(
                    candidate, model_route_projection,
                )
                if code is None:
                    state_value, blockers = "READY", ()
                else:
                    state_value = "NOT_READY"
                    blockers = (AdmissionBlocker("TEAM_CAPACITY", code),)
            observation = Config6OwnerGenerationObservation(
                schema=CONFIG6_OWNER_GENERATION_SCHEMA,
                owner_id="TEAM_CAPACITY",
                owner_instance_nonce=state.nonce,
                observation_generation=generation,
                subject_digest=verified_subject.prospective_candidate_digest,
                source_state_digest=state_digest,
                state=state_value,
                blockers=blockers,
            )
            try:
                validate_config6_owner_generation_observation(
                    observation, expected_owner="TEAM_CAPACITY",
                    expected_subject_digest=verified_subject.prospective_candidate_digest,
                )
            except PaperAccountConfigError as exc:
                raise _config6_capacity_error("PAPER_TEAM_CAPACITY_OBSERVATION_INVALID") from exc
            identity = id(observation)
            reference = weakref.ref(
                observation,
                lambda current, observation_id=identity:
                    _drop_config6_capacity_observation(observation_id, current),
            )
            state.observations[identity] = (
                reference, _config6_capacity_observation_snapshot(observation),
                observation.state, tuple((item.owner, item.code) for item in observation.blockers),
            )
            return observation
    @contextmanager
    def pin_config6_generation(
        observed: Config6OwnerGenerationObservation, *,
        own_commit_continuation: object | None = None,
    ) -> Iterator[None]:
        """Hold the original owner fence while an exact observation is used."""
        _config6_capacity_assert_owner_process()
        from aq_next.paper_account_config import (
            PaperAccountConfigError, validate_config6_owner_generation_observation,
        )
        if own_commit_continuation is not None:
            raise _config6_capacity_error("PAPER_TEAM_CAPACITY_OWN_COMMIT_CONTINUATION_UNSUPPORTED")
        try:
            verified = validate_config6_owner_generation_observation(
                observed, expected_owner="TEAM_CAPACITY",
            )
        except PaperAccountConfigError as exc:
            raise _config6_capacity_error("PAPER_TEAM_CAPACITY_OBSERVATION_INVALID") from exc
        thread_id = get_ident()
        entry_process_id = os.getpid()
        with _config6_capacity_owner_lock() as state:
            generation, state_digest = _config6_capacity_snapshot_locked()
            issued = state.observations.get(id(verified))
            exact_issued = (
                issued is not None and issued[0]() is verified
                and issued[1] == _config6_capacity_observation_snapshot(verified)
            )
            exact_current = (
                exact_issued
                and verified.owner_instance_nonce == state.nonce
                and verified.observation_generation == generation
                and verified.source_state_digest == state_digest
                and len(issued) == 4
                and verified.state == issued[2]
                and tuple((item.owner, item.code) for item in verified.blockers) == issued[3]
            )
            if not exact_current:
                raise _config6_capacity_error("PAPER_TEAM_CAPACITY_GENERATION_STALE")
            if state.fork_active_pin_depth:
                raise _config6_capacity_error("PAPER_TEAM_CAPACITY_PIN_HELD")
            state.pin_depth[thread_id] = state.pin_depth.get(thread_id, 0) + 1
            _CONFIG6_CAPACITY_PIN_DEPTH = state.pin_depth
            try:
                yield None
            finally:
                remaining = state.pin_depth.get(thread_id, 0)
                if remaining < 1:
                    state.healthy = False
                    raise _config6_capacity_error("PAPER_TEAM_CAPACITY_PIN_STATE_UNAVAILABLE")
                if remaining == 1:
                    state.pin_depth.pop(thread_id, None)
                else:
                    state.pin_depth[thread_id] = remaining - 1
                if os.getpid() != entry_process_id and state.fork_active_pin_depth:
                    state.fork_active_pin_depth -= 1
                _CONFIG6_CAPACITY_PIN_DEPTH = state.pin_depth
    @contextmanager
    def _config6_capacity_catalog_mutation() -> Iterator[None]:
        """Fence the original owner catalog writer; no production writer exists yet."""
        global _CONFIG6_CAPACITY_OWNER_GENERATION, _CONFIG6_CAPACITY_LAST_STATE_DIGEST
        global _CONFIG6_CAPACITY_LAST_CALLBACKS
        thread_id = get_ident()
        with _config6_capacity_owner_lock() as state:
            if state.pin_depth.get(thread_id, 0) or state.fork_active_pin_depth:
                raise _config6_capacity_error("PAPER_TEAM_CAPACITY_PIN_HELD")
            before_digest = _config6_capacity_state_digest_locked()
            try:
                yield None
            finally:
                after_digest = _config6_capacity_state_digest_locked()
                if after_digest != before_digest:
                    if state.generation is not None:
                        state.generation += 1
                    state.last_digest = after_digest
                    state.last_callbacks = tuple(
                        callback for source in state.catalog.values()
                        for callback in (source.counter, source.revalidate)
                    )
                _CONFIG6_CAPACITY_OWNER_GENERATION = state.generation
                _CONFIG6_CAPACITY_LAST_STATE_DIGEST = state.last_digest
                _CONFIG6_CAPACITY_LAST_CALLBACKS = state.last_callbacks
                _config6_capacity_sync_state_aliases(state)


    def _config6_capacity_before_fork() -> None:
        _CONFIG6_CAPACITY_OWNER_STATE.forking_thread_id = get_ident()


    def _config6_capacity_after_fork_parent() -> None:
        _CONFIG6_CAPACITY_OWNER_STATE.forking_thread_id = None


    def _config6_capacity_after_fork_child() -> None:
        """Revoke inherited tickets and install a child-local owner fence."""
        state = _CONFIG6_CAPACITY_OWNER_STATE
        fork_thread_id = state.forking_thread_id
        inherited_depth = (
            state.pin_depth.get(fork_thread_id, 0)
            if type(fork_thread_id) is int else 0
        )
        state.lock = RLock()
        state.pin_depth = {fork_thread_id: inherited_depth} if inherited_depth > 0 else {}
        state.fork_active_pin_depth = inherited_depth
        state.reload_waiters = 0
        state.process_id = os.getpid()
        state.forking_thread_id = None
        state.observations.clear()
        state.generation = 1 if state.generation is None else state.generation + 1
        try:
            state.nonce = _config6_capacity_new_nonce()
            state.last_digest = _config6_capacity_state_digest_locked()
            state.last_callbacks = tuple(
                callback for source in state.catalog.values()
                for callback in (source.counter, source.revalidate)
            )
            state.healthy = True
        except TeamCapacityError:
            state.nonce = None
            state.healthy = False
        _config6_capacity_sync_state_aliases(state)
    def admit_candidate(
        candidate: object, *, subject: Config6ProspectiveSubject | None = None,
        model_route_projection: object | None = None,
    ) -> dict[str, Any]:
        """Read-only CONFIG/6 capacity admission against the audited source catalog.

    The candidate carries the planned MODEL grant's complete ``source_config``
    with five role routes. This seam never constructs ``TeamCapacityOwner`` or
    invokes a counter. The production audited catalog is empty, so today's
    result is necessarily NOT_READY even when public route limits are numeric.
    """
        from aq_next.paper_account_config import (
            CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
            Config6ProspectiveCandidateV2,
            PaperAccountConfigError,
            validate_config6_candidate_admission,
            validate_config6_prospective_candidate,
            validate_config6_prospective_candidate_v2,
            validate_config6_prospective_subject,
        )
        from aq_next.providers.budgeted import (
            BudgetedProviderError, _canonical_model_usage_source_config,
        )

        candidate_schema = (
            candidate.get("schema") if isinstance(candidate, Mapping)
            else getattr(candidate, "schema", None)
        )
        if candidate_schema == "AQN-PAPER-CONFIG6-PROSPECTIVE-CANDIDATE/2":
            try:
                verified_v2 = validate_config6_prospective_candidate_v2(candidate)
                verified_subject = validate_config6_prospective_subject(subject)
            except PaperAccountConfigError as exc:
                raise _config6_capacity_error(
                    "PAPER_TEAM_CAPACITY_CANDIDATE_INVALID",
                ) from exc
            if (
                type(candidate) is not Config6ProspectiveCandidateV2
                or verified_subject.account_id != verified_v2.account_id
                or verified_subject.initial_cash_minor != verified_v2.initial_cash_minor
                or verified_subject.profile_binding_hash != verified_v2.profile_binding_hash
                or verified_subject.prospective_candidate_digest
                    != verified_v2.prospective_candidate_digest
            ):
                raise _config6_capacity_error("PAPER_TEAM_CAPACITY_CANDIDATE_INVALID")
            with _config6_capacity_owner_lock() as state:
                generation, _state_digest = _config6_capacity_snapshot_locked()
                routes, code, route_projection_digest = _config6_capacity_candidate_routes(
                    verified_v2, model_route_projection,
                )
                result = {
                    "schema": CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
                    "owner": "TEAM_CAPACITY",
                    "state": "ADMISSIBLE" if code is None else "NOT_READY",
                    "prospective_candidate_digest": verified_v2.prospective_candidate_digest,
                    "owner_generation": generation,
                    "revocation_generation": 0,
                    "code": code,
                    "source_projection": (
                        None if code is not None else {
                            "schema": "AQN-PAPER-CONFIG6-CAPACITY-ROUTE-PROJECTION/1",
                            "route_count": len(routes or ()),
                            "route_set_digest": route_projection_digest,
                            "source_config": {"team_role_routes": routes},
                        }
                    ),
                }
                try:
                    return validate_config6_candidate_admission(
                        result,
                        expected_candidate_digest=verified_v2.prospective_candidate_digest,
                        expected_owner="TEAM_CAPACITY",
                    )
                except PaperAccountConfigError as exc:
                    raise _config6_capacity_error(
                        "PAPER_TEAM_CAPACITY_ADMISSION_INVALID",
                    ) from exc

        try:
            verified = validate_config6_prospective_candidate(candidate)
        except PaperAccountConfigError as exc:
            raise TeamCapacityError("PAPER_TEAM_CAPACITY_CANDIDATE_INVALID") from exc
        planned = verified["planned_model_grant"]
        expected_fields = {
            "grant_id", "grant_version", "account_id", "max_output_tokens",
            "max_input_bytes", "source_config",
        }
        if (
            type(planned) is not dict or set(planned) != expected_fields
            or planned.get("account_id") != verified["account_id"]
            or type(planned.get("grant_id")) is not str or not planned["grant_id"]
            or type(planned.get("grant_version")) is not int or planned["grant_version"] < 1
            or type(planned.get("max_output_tokens")) is not int or planned["max_output_tokens"] < 1
            or type(planned.get("max_input_bytes")) is not int or planned["max_input_bytes"] < 1
        ):
            raise TeamCapacityError("PAPER_TEAM_CAPACITY_CANDIDATE_INVALID")
        try:
            source_config = _canonical_model_usage_source_config(planned["source_config"])
        except BudgetedProviderError as exc:
            raise TeamCapacityError("PAPER_TEAM_CAPACITY_CANDIDATE_INVALID") from exc
        if type(source_config) is not dict or set(source_config) != {"team_role_routes"}:
            raise TeamCapacityError("PAPER_TEAM_CAPACITY_CANDIDATE_INVALID")

        reasons: set[str] = set()
        for role in source_config["team_role_routes"]:
            for route in (role["primary"], *role["fallbacks"]):
                capacity = route.get("capacity", {})
                basis = capacity.get("capacity_basis", {}) if isinstance(capacity, Mapping) else {}
                method = capacity.get("token_count_method", {}) if isinstance(capacity, Mapping) else {}
                if isinstance(basis, Mapping) and basis.get("kind") == "CONSERVATIVE_UNKNOWN":
                    reasons.add("PAPER_TEAM_CAPACITY_BASIS_UNKNOWN")
                elif (
                    isinstance(method, Mapping)
                    and method.get("method_id") in {
                        _CAPACITY_COUNTER_UNQUALIFIED, "COUNTER_UNAVAILABLE",
                    }
                ) or _official_capacity_entry(route) is not None:
                    reasons.add("PAPER_TEAM_CAPACITY_COUNTER_NOT_QUALIFIED")
                else:
                    reasons.add("PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED")

        # Current audited counters are intentionally absent. Do not turn the
        # published numeric limits or a test-only candidate into an owner proof.
        if not _AUDITED_CAPACITY_SOURCES:
            code = (
                "PAPER_TEAM_CAPACITY_BASIS_UNKNOWN"
                if "PAPER_TEAM_CAPACITY_BASIS_UNKNOWN" in reasons
                else "PAPER_TEAM_CAPACITY_COUNTER_NOT_QUALIFIED"
                if "PAPER_TEAM_CAPACITY_COUNTER_NOT_QUALIFIED" in reasons
                else "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED"
            )
        else:
            # The catalog currently has no owner-level admission generation or
            # revocation generation distinct from configured runtime issuance.
            # Keep the source boundary fail-closed until that original-owner fact
            # exists; never instantiate TeamCapacityOwner to simulate it.
            code = "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED"
        result = {
            "schema": CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
            "owner": "TEAM_CAPACITY",
            "state": "NOT_READY",
            "prospective_candidate_digest": verified["prospective_candidate_digest"],
            "owner_generation": None,
            "revocation_generation": None,
            "code": code,
            "source_projection": None,
        }
        return validate_config6_candidate_admission(
            result,
            expected_candidate_digest=verified["prospective_candidate_digest"],
            expected_owner="TEAM_CAPACITY",
        )


    if "_IssuedCapacity" not in globals():
        @dataclass(frozen=True)
        class _IssuedCapacity:
            route_digest: str
            configuration_digest: str
            account_id: str
            grant_identity: tuple[Any, ...]
            client_ref: weakref.ReferenceType
            owner_generation: int
            revocation_generation: int
            source: _AuditedCapacitySource


    if "TeamCapacityOwner" not in globals():
        class TeamCapacityOwner:
            """Private Resources owner that issues, revokes, and revalidates route counters."""

            __slots__ = (
                "_configuration_digest", "_configuration_schema", "_account_id", "_grant_identity", "_routes",
                "_clients", "_lock", "_generation", "_revocation", "_issued",
                "_blocked_source_ids", "_bounded_generation", "_retired", "__weakref__",
            )

            def __init__(
                self, *, configuration_digest: str, configuration_schema: str, account_id: str,
                grant_identity: tuple[Any, ...], routes: Mapping[str, Mapping[str, Any]],
                clients: Mapping[str, Any], _token: object,
            ) -> None:
                if _token is not _OWNER_TOKEN:
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_OWNER_PRIVATE")
                if (
                    type(configuration_digest) is not str or len(configuration_digest) != 64
                    or any(ch not in _SHA256 for ch in configuration_digest)
                    or type(configuration_schema) is not str or configuration_schema not in {
                        "AQN-PAPER-ACCOUNT-CONFIG/4", "AQN-PAPER-ACCOUNT-CONFIG/5",
                        "AQN-PAPER-ACCOUNT-CONFIG/6", "AQN-PAPER-ACCOUNT-CONFIG/7",
                    }
                    or type(account_id) is not str or not account_id
                    or type(grant_identity) is not tuple or len(grant_identity) != 4
                    or grant_identity[2] != account_id
                    or type(routes) is not dict or not routes or type(clients) is not dict
                    or set(routes) != set(clients)
                ):
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_OWNER_BINDING_INVALID")
                from aq_next.providers.budgeted import BudgetKind, BudgetedModelClient
                if grant_identity[3] is not BudgetKind.MODEL:
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_OWNER_BINDING_INVALID")
                route_copy: dict[str, dict[str, Any]] = {}
                for route_hash, route in routes.items():
                    client = clients[route_hash]
                    if (
                        type(route_hash) is not str or type(route) is not dict
                        or digest(route) != route_hash or type(client) is not BudgetedModelClient
                        or client.usage_grant_identity != grant_identity
                        or not TeamCapacityOwner._client_matches(client, route, grant_identity)
                    ):
                        raise TeamCapacityError("PAPER_TEAM_CAPACITY_OWNER_BINDING_INVALID")
                    route_copy[route_hash] = copy.deepcopy(route)
                self._configuration_digest = configuration_digest
                self._configuration_schema = configuration_schema
                self._account_id = account_id
                self._grant_identity = grant_identity
                self._routes = MappingProxyType(route_copy)
                self._clients = MappingProxyType(dict(clients))
                self._lock = RLock()
                self._generation = 0
                self._revocation = {key: 0 for key in route_copy}
                self._issued: dict[str, _IssuedCapacity] = {}
                self._blocked_source_ids: set[int] = set()
                self._bounded_generation = {key: 0 for key in route_copy}
                self._retired = False
                # This remains a no-op with today's intentionally empty catalog.
                for route_hash in route_copy:
                    self._issue_from_catalog(route_hash)

            @property
            def configuration_digest(self) -> str:
                return self._configuration_digest

            @property
            def owner_generation(self) -> int:
                with self._lock:
                    return self._generation

            def inspect_route(
                self, route: Mapping[str, Any], client: Any, *,
                configuration_digest: str, grant_identity: tuple[Any, ...],
            ) -> TeamCapacityRouteStatus:
                route_hash = digest(route) if type(route) is dict else "0" * 64
                with self._lock:
                    generation = self._generation
                    revoked = self._revocation.get(route_hash, 0)
                    record = self._issued.get(route_hash)
                    retired = self._retired
                if retired:
                    return TeamCapacityRouteStatus("NOT_READY", "PAPER_TEAM_CAPACITY_OWNER_RETIRED", route_hash, generation, revoked)
                if (
                    self._routes.get(route_hash) != dict(route)
                    or self._clients.get(route_hash) is not client
                    or configuration_digest != self._configuration_digest
                    or grant_identity != self._grant_identity
                    or getattr(client, "usage_grant_identity", None) != self._grant_identity
                ):
                    return TeamCapacityRouteStatus("NOT_READY", "PAPER_TEAM_CAPACITY_BINDING_MISMATCH", route_hash, generation, revoked)
                if record is None:
                    cap = route.get("capacity", {})
                    basis = cap.get("capacity_basis", {}) if isinstance(cap, Mapping) else {}
                    method = cap.get("token_count_method", {}) if isinstance(cap, Mapping) else {}
                    if cap.get("admission_mode") == "BOUNDED":
                        code = self._bounded_policy_error(route_hash, route, client)
                        return TeamCapacityRouteStatus(
                            "BOUNDED" if code is None else "NOT_READY",
                            "PAPER_TEAM_CAPACITY_BOUNDED_REQUEST_POLICY" if code is None else code,
                            route_hash, generation, revoked,
                        )
                    if basis.get("kind") == "CONSERVATIVE_UNKNOWN":
                        code = "PAPER_TEAM_CAPACITY_BASIS_UNKNOWN"
                    elif isinstance(method, Mapping) and method.get("method_id") == _CAPACITY_COUNTER_UNQUALIFIED:
                        code = "PAPER_TEAM_CAPACITY_COUNTER_NOT_QUALIFIED"
                    else:
                        code = "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED"
                    return TeamCapacityRouteStatus("NOT_READY", code, route_hash, generation, revoked)
                code = self._record_error(record, route_hash, route, client)
                with self._lock:
                    generation = self._generation
                    revoked = self._revocation.get(route_hash, 0)
                return TeamCapacityRouteStatus(
                    "VERIFIED" if code is None else "NOT_READY",
                    "PAPER_TEAM_CAPACITY_VERIFIED" if code is None else code,
                    route_hash, generation, revoked, record.source.source_id,
                )

            def qualification(self, route_hash: str):
                with self._lock:
                    record = self._issued.get(route_hash)
                if record is None:
                    return None
                route, client = self._routes.get(route_hash), self._clients.get(route_hash)
                if route is None or client is None or self._record_error(record, route_hash, route, client):
                    return None
                from aq_next.research.team_router import CapacityQualification
                owner_ref = weakref.ref(self)

                def count(wire_bytes: bytes) -> int:
                    owner = owner_ref()
                    if owner is None:
                        raise TeamCapacityError("PAPER_TEAM_CAPACITY_OWNER_RETIRED")
                    return owner.count_exact_wire(route_hash, wire_bytes)

                source = record.source
                return CapacityQualification(
                    route_hash, source.basis_kind, source.basis_source_ref,
                    source.basis_observed_at, source.method_id, source.method_source_ref, count,
                )

            def count_exact_wire(self, route_hash: str, wire_bytes: bytes) -> int:
                if type(wire_bytes) is not bytes:
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_REQUEST_INVALID")
                if self.requires_request_counter(route_hash):
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_REQUEST_CONTEXT_REQUIRED")
                with self._lock:
                    record = self._issued.get(route_hash)
                    route, client = self._routes.get(route_hash), self._clients.get(route_hash)
                if record is None or route is None or client is None:
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED")
                code = self._record_error(record, route_hash, route, client)
                if code is not None:
                    raise TeamCapacityError(code)
                try:
                    result = record.source.counter(wire_bytes)
                except Exception:
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_COUNTER_FAILED") from None
                if type(result) is not int or result < 0:
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_COUNTER_INVALID")
                with self._lock:
                    if self._issued.get(route_hash) is not record:
                        raise TeamCapacityError("PAPER_TEAM_CAPACITY_REVOKED")
                code = self._record_error(record, route_hash, route, client)
                if code is not None:
                    raise TeamCapacityError(code)
                return result

            def revalidate_exact_wire(self, route_hash: str, wire_bytes: bytes, expected_tokens: int) -> bool:
                if type(expected_tokens) is not int or expected_tokens < 0:
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_REQUEST_INVALID")
                return self.count_exact_wire(route_hash, wire_bytes) == expected_tokens

            def requires_request_counter(self, route_hash: str) -> bool:
                """Only an audited entry can explicitly select the remote factory.

                No model label, endpoint match, or BOUNDED metadata selects it.
                The class is the catalog's method identity, not a global client.
                """
                from aq_next.research.openai_responses_input_tokens import OpenAIResponsesInputTokenCounter
                with self._lock:
                    record = self._issued.get(route_hash)
                return record is not None and record.source.counter is OpenAIResponsesInputTokenCounter

            def count_request_wire(
                self, route_hash: str, wire_bytes: bytes, *, request_context: Mapping[str, Any],
                pre_dispatch_guard: Callable[[], str | None], replay_only: bool = False,
            ) -> int:
                """Count through this account's original client and prior source guard.

                This does not issue source rights. The trusted router must supply
                its independently issued input capability's revalidation. All
                locks below are short snapshots; none covers guard or transport.
                """
                from hashlib import sha256
                from aq_next.providers.budgeted import BudgetRequestType, ReservationStatus
                from aq_next.research.openai_responses_input_tokens import OpenAIResponsesInputTokenCounter
                if not self.requires_request_counter(route_hash):
                    return self.count_exact_wire(route_hash, wire_bytes)
                with self._lock:
                    record = self._issued.get(route_hash)
                    route, client = self._routes.get(route_hash), self._clients.get(route_hash)
                fields = {"account_id", "configuration_digest", "binding_hash", "role_id", "request_id",
                          "route_digest", "wire_body_digest", "wire_bytes"}
                if (record is None or route is None or client is None or type(wire_bytes) is not bytes
                        or not isinstance(request_context, Mapping) or set(request_context) != fields
                        or not callable(pre_dispatch_guard) or type(replay_only) is not bool):
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_REQUEST_INVALID")
                context = dict(request_context)
                if (context["account_id"] != self._account_id
                        or context["configuration_digest"] != self._configuration_digest
                        or context["route_digest"] != route_hash or context["wire_bytes"] != wire_bytes
                        or context["wire_body_digest"] != sha256(wire_bytes).hexdigest()
                        or any(type(context[name]) is not str or not context[name] for name in fields - {"wire_bytes"})
                        or len(context["binding_hash"]) != 64
                        or any(c not in _SHA256 for c in context["binding_hash"])):
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_BINDING_MISMATCH")
                identity = {key: value for key, value in context.items()
                            if key not in {"wire_bytes", "wire_body_digest"}}
                identity.update(source_id=record.source.source_id, source_generation=record.source.generation,
                                owner_generation=record.owner_generation,
                                revocation_generation=record.revocation_generation)
                request_id = "team-capacity:" + digest(identity)

                def guard():
                    code = self._record_error(record, route_hash, route, client)
                    if code is not None:
                        return code
                    return pre_dispatch_guard()

                if guard() is not None:
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_INPUT_NOT_AUTHORIZED")
                if replay_only:
                    receipt = client.reservation("INPUT-COUNT:" + request_id)
                    if (receipt is None or receipt.status is not ReservationStatus.SUCCEEDED
                            or receipt.request_type is not BudgetRequestType.RESPONSES_INPUT_TOKEN_COUNT):
                        raise TeamCapacityError("PAPER_TEAM_CAPACITY_COUNT_RECEIPT_UNAVAILABLE")
                counter = OpenAIResponsesInputTokenCounter.for_budgeted_client(
                    route, client=client, request_id=request_id, pre_dispatch_guard=guard,
                    replay_only=replay_only,
                )
                result = counter(wire_bytes)
                if guard() is not None:
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_INPUT_NOT_AUTHORIZED")
                return result

            def revalidate_request_wire(
                self, route_hash: str, wire_bytes: bytes, expected_tokens: int, *,
                request_context: Mapping[str, Any], pre_dispatch_guard: Callable[[], str | None],
            ) -> bool:
                if type(expected_tokens) is not int or expected_tokens < 0:
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_REQUEST_INVALID")
                return self.count_request_wire(
                    route_hash, wire_bytes, request_context=request_context,
                    pre_dispatch_guard=pre_dispatch_guard, replay_only=True,
                ) == expected_tokens

            def revalidate_bounded_request(
                self, route_hash: str, wire_bytes: bytes, expected_input_bytes: int,
            ) -> bool:
                if type(wire_bytes) is not bytes or type(expected_input_bytes) is not int:
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_REQUEST_INVALID")
                with self._lock:
                    route = self._routes.get(route_hash)
                    client = self._clients.get(route_hash)
                return (
                    route is not None and client is not None
                    and self._bounded_policy_error(route_hash, route, client) is None
                    and len(wire_bytes) == expected_input_bytes
                    and expected_input_bytes <= route["capacity"]["max_input_bytes"]
                )

            def validate_bounded_route(
                self, route_hash: str, route: Mapping[str, Any], client: Any,
            ) -> bool:
                return self._bounded_policy_error(route_hash, route, client) is None

            def _bounded_policy_error(self, route_hash: str, route: Mapping[str, Any], client: Any) -> str | None:
                capacity = route.get("capacity", {})
                basis = capacity.get("capacity_basis", {}) if isinstance(capacity, Mapping) else {}
                method = capacity.get("token_count_method", {}) if isinstance(capacity, Mapping) else {}
                with self._lock:
                    if self._retired:
                        return "PAPER_TEAM_CAPACITY_OWNER_RETIRED"
                    if route_hash not in self._routes or self._routes.get(route_hash) != dict(route):
                        return "PAPER_TEAM_CAPACITY_BINDING_MISMATCH"
                    if self._clients.get(route_hash) is not client:
                        return "PAPER_TEAM_CAPACITY_BINDING_MISMATCH"
                    if self._bounded_generation.get(route_hash) != self._revocation.get(route_hash):
                        return "PAPER_TEAM_CAPACITY_REVOKED"
                if (
                    digest(route) != route_hash
                    or capacity.get("admission_mode") != "BOUNDED"
                    or self._configuration_digest is None
                    or getattr(client, "usage_grant_identity", None) != self._grant_identity
                    or not self._client_matches(client, route, self._grant_identity)
                    or type(capacity.get("max_input_bytes")) is not int
                    or not 1 <= capacity["max_input_bytes"] <= _DEFAULT_MAX_INPUT_BYTES
                    or type(capacity.get("output_tokens")) is not int
                    or not 1 <= capacity["output_tokens"] <= (
                        _LOCAL_OUTPUT_CEILING
                        if route.get("deployment") in _LOCAL_DEPLOYMENTS
                        else _DEFAULT_OUTPUT_TOKENS
                    )
                    or type(capacity.get("max_response_bytes")) is not int
                    or not 1 <= capacity["max_response_bytes"] <= _DEFAULT_MAX_RESPONSE_BYTES
                    or type(route.get("timeout_seconds")) not in {int, float}
                    or not 0 < float(route["timeout_seconds"]) <= 420
                    or route.get("concurrency_limit") != 1
                    or not isinstance(basis, Mapping)
                    or basis.get("kind") not in {
                        "CONSERVATIVE_UNKNOWN", "MANUAL_DECLARED", "PROVIDER_REPORTED",
                    }
                    or self._timestamp(basis.get("observed_at")) is None
                    or not isinstance(method, Mapping)
                    or method.get("method_id") != "TOKEN_COUNT_NOT_ESTIMATED"
                ):
                    return "PAPER_TEAM_CAPACITY_BOUNDED_POLICY_INVALID"
                context = capacity.get("context_tokens")
                if context is not None and (type(context) is not int or context < 1):
                    return "PAPER_TEAM_CAPACITY_BOUNDED_POLICY_INVALID"
                if (basis.get("kind") == "CONSERVATIVE_UNKNOWN") != (context is None):
                    return "PAPER_TEAM_CAPACITY_BOUNDED_POLICY_INVALID"
                return None

            def revoke_route(self, route_hash: str) -> int:
                if type(route_hash) is not str or route_hash not in self._routes:
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_ROUTE_UNKNOWN")
                with self._lock:
                    self._revocation[route_hash] += 1
                    self._issued.pop(route_hash, None)
                    return self._revocation[route_hash]

            def reissue_route(self, route_hash: str) -> TeamCapacityRouteStatus:
                """Reissue only after a fresh local check against the audited owner."""
                if type(route_hash) is not str or route_hash not in self._routes:
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_ROUTE_UNKNOWN")
                with self._lock:
                    if self._retired:
                        raise TeamCapacityError("PAPER_TEAM_CAPACITY_OWNER_RETIRED")
                    self._revocation[route_hash] += 1
                    self._issued.pop(route_hash, None)
                    if self._routes[route_hash].get("capacity", {}).get("admission_mode") == "BOUNDED":
                        self._bounded_generation[route_hash] = self._revocation[route_hash]
                self._issue_from_catalog(route_hash)
                return self.inspect_route(
                    self._routes[route_hash], self._clients[route_hash],
                    configuration_digest=self._configuration_digest,
                    grant_identity=self._grant_identity,
                )

            def revoke_all(self) -> int:
                with self._lock:
                    self._generation += 1
                    for route_hash in self._revocation:
                        self._revocation[route_hash] += 1
                    self._issued.clear()
                    self._retired = True
                    return self._generation

            def _issue_from_catalog(self, route_hash: str) -> None:
                route = self._routes[route_hash]
                if route.get("capacity", {}).get("admission_mode") == "BOUNDED":
                    return
                source = _AUDITED_CAPACITY_SOURCES.get(self._source_key(route))
                if type(source) is not _AuditedCapacitySource or not self._source_matches(
                    source, route, configuration_schema=self._configuration_schema,
                    account_id=self._account_id,
                ):
                    return
                with self._lock:
                    if self._retired or id(source) in self._blocked_source_ids:
                        return
                    generation = self._generation
                    revocation_generation = self._revocation[route_hash]
                if self._timestamp(source.basis_observed_at) is None:
                    return
                try:
                    current = source.revalidate()
                except Exception:
                    current = None
                if type(current) is not int or current != source.generation:
                    with self._lock:
                        self._blocked_source_ids.add(id(source))
                    return
                client = self._clients[route_hash]
                with self._lock:
                    if (
                        self._retired
                        or self._generation != generation
                        or self._revocation[route_hash] != revocation_generation
                        or id(source) in self._blocked_source_ids
                    ):
                        return
                    self._issued[route_hash] = _IssuedCapacity(
                        route_hash, self._configuration_digest, self._account_id,
                        self._grant_identity, weakref.ref(client), self._generation,
                        self._revocation[route_hash], source,
                    )

            def _record_error(self, record: _IssuedCapacity, route_hash: str, route: Mapping[str, Any], client: Any) -> str | None:
                with self._lock:
                    if self._retired:
                        return "PAPER_TEAM_CAPACITY_OWNER_RETIRED"
                    if (
                        self._issued.get(route_hash) is not record
                        or record.owner_generation != self._generation
                        or record.revocation_generation != self._revocation.get(route_hash)
                    ):
                        return "PAPER_TEAM_CAPACITY_REVOKED"
                if (
                    record.route_digest != route_hash
                    or record.configuration_digest != self._configuration_digest
                    or record.account_id != self._account_id
                    or record.grant_identity != self._grant_identity
                    or record.client_ref() is not client
                    or self._routes.get(route_hash) != dict(route)
                    or self._clients.get(route_hash) is not client
                    or getattr(client, "usage_grant_identity", None) != self._grant_identity
                    or not self._client_matches(client, route, self._grant_identity)
                    or not self._source_matches(
                        record.source, route, configuration_schema=self._configuration_schema,
                        account_id=self._account_id,
                    )
                ):
                    return "PAPER_TEAM_CAPACITY_BINDING_MISMATCH"
                if self._timestamp(record.source.basis_observed_at) is None:
                    return "PAPER_TEAM_CAPACITY_TIME_NOT_QUALIFIED"
                try:
                    current = record.source.revalidate()
                except Exception:
                    current = None
                if type(current) is int and current == record.source.generation:
                    with self._lock:
                        if self._issued.get(route_hash) is not record:
                            return "PAPER_TEAM_CAPACITY_REVOKED"
                    return None
                with self._lock:
                    self._blocked_source_ids.add(id(record.source))
                    if self._issued.get(route_hash) is record:
                        self._issued.pop(route_hash, None)
                        self._revocation[route_hash] += 1
                return "PAPER_TEAM_CAPACITY_SOURCE_REVOKED"

            @staticmethod
            def _source_key(route: Mapping[str, Any]) -> tuple[str, str, str, str, str]:
                cap = route.get("capacity", {})
                method = cap.get("token_count_method", {}) if isinstance(cap, Mapping) else {}
                return (
                    str(route.get("provider_id", "")), str(route.get("requested_model_id", "")),
                    str(route.get("protocol", "")), str(route.get("endpoint_identity", "")).rstrip("/"),
                    str(method.get("method_id", "")) if isinstance(method, Mapping) else "",
                )

            @staticmethod
            def _client_matches(client: Any, route: Mapping[str, Any], grant_identity: tuple[Any, ...]) -> bool:
                capacity = route.get("capacity", {})
                try:
                    return (
                        getattr(client, "usage_grant_identity", None) == grant_identity
                        and client.model_id == route.get("requested_model_id")
                        and client.provider_id == route.get("provider_id")
                        and client.endpoint_identity.rstrip("/") == str(route.get("endpoint_identity", "")).rstrip("/")
                        and client.protocol == route.get("protocol")
                        and client.deployment == route.get("deployment")
                        and client.credential_ref == route.get("credential_ref")
                        and dict(client.request_options) == route.get("request_options")
                        and client.timeout_seconds == float(route.get("timeout_seconds"))
                        and client.max_input_bytes == capacity.get("max_input_bytes")
                        and client.max_output_tokens == capacity.get("output_tokens")
                        and client.max_response_bytes == capacity.get("max_response_bytes")
                    )
                except Exception:
                    return False

            @staticmethod
            def _source_matches(
                source: _AuditedCapacitySource, route: Mapping[str, Any], *,
                configuration_schema: str, account_id: str,
            ) -> bool:
                from aq_next.research.openai_responses_input_tokens import (
                    OpenAIResponsesInputTokenCounter, _official_endpoint,
                )
                if source.counter is OpenAIResponsesInputTokenCounter:
                    if route.get("protocol") != "openai-responses":
                        return False
                    try:
                        _official_endpoint(route.get("endpoint_identity"))
                    except ValueError:
                        return False
                cap = route.get("capacity", {})
                basis = cap.get("capacity_basis", {}) if isinstance(cap, Mapping) else {}
                method = cap.get("token_count_method", {}) if isinstance(cap, Mapping) else {}
                return (
                    type(source.source_id) is str and bool(source.source_id)
                    and type(source.generation) is int and source.generation > 0
                    and all(type(value) is int and value > 0 for value in (
                        source.max_context_tokens, source.max_output_tokens,
                        source.max_input_bytes, source.max_response_bytes,
                    ))
                    and source.provider_id == route.get("provider_id")
                    and source.requested_model_id == route.get("requested_model_id")
                    and source.protocol == route.get("protocol")
                    and source.endpoint_identity.rstrip("/") == str(route.get("endpoint_identity", "")).rstrip("/")
                    and source.deployment == route.get("deployment")
                    and isinstance(basis, Mapping)
                    and basis.get("kind") != "CONSERVATIVE_UNKNOWN"
                    and source.basis_kind == basis.get("kind")
                    and source.basis_source_ref == basis.get("source_ref")
                    and source.basis_observed_at == basis.get("observed_at")
                    and isinstance(method, Mapping)
                    and source.method_id == method.get("method_id")
                    and source.method_source_ref == method.get("source_ref")
                    and (
                        source.configuration_schema is None
                        or (type(source.configuration_schema) is str
                            and source.configuration_schema == configuration_schema)
                    )
                    and (
                        source.account_id is None
                        or (type(source.account_id) is str and source.account_id == account_id)
                    )
                    and type(cap.get("context_tokens")) is int
                    and 0 < cap["context_tokens"] <= source.max_context_tokens
                    and type(cap.get("output_tokens")) is int
                    and 0 < cap["output_tokens"] <= source.max_output_tokens
                    and type(cap.get("max_input_bytes")) is int
                    and 0 < cap["max_input_bytes"] <= source.max_input_bytes
                    and type(cap.get("max_response_bytes")) is int
                    and 0 < cap["max_response_bytes"] <= source.max_response_bytes
                    and callable(source.counter) and callable(source.revalidate)
                )

            @staticmethod
            def _timestamp(value: str) -> datetime | None:
                try:
                    parsed = datetime.fromisoformat(value)
                    return parsed.astimezone(timezone.utc) if parsed.tzinfo is not None else None
                except (TypeError, ValueError, OverflowError):
                    return None


        def _assert_config7_static_body(configuration: Mapping[str, Any]) -> None:
            """Re-verify the saved CONFIG/7 body before binding owner identity.

            CONFIG/7 proves only a cold static account, grant and route
            identity. It opens no capacity source, no model-input right and no
            Paper grant, and it never enters the CONFIG/6 prospective
            authorities. The original parser re-derives the daily bundle, the
            role routes, the account/model grant binding and the body digest,
            so a mixed or re-signed body never reaches the owner.
            """
            from aq_next.paper_account_config import _canonical, _parse_body

            try:
                exact_body = dict(configuration)
                verified = _parse_body((_canonical(exact_body) + "\n").encode("utf-8"))
            except Exception as exc:
                raise TeamCapacityError(
                    "PAPER_TEAM_CAPACITY_OWNER_BINDING_INVALID",
                ) from exc
            if verified != exact_body:
                raise TeamCapacityError("PAPER_TEAM_CAPACITY_OWNER_BINDING_INVALID")

        def _create_team_capacity_owner(
            configuration: Mapping[str, Any], route_clients: Mapping[str, Any], *, _token: object,
        ) -> TeamCapacityOwner:
            if _token is not _OWNER_TOKEN:
                raise TeamCapacityError("PAPER_TEAM_CAPACITY_OWNER_PRIVATE")
            from aq_next.providers.budgeted import BudgetKind
            if not isinstance(configuration, Mapping) or not isinstance(route_clients, Mapping):
                raise TeamCapacityError("PAPER_TEAM_CAPACITY_OWNER_BINDING_INVALID")
            if configuration.get("schema") == "AQN-PAPER-ACCOUNT-CONFIG/7":
                _assert_config7_static_body(configuration)
            elif configuration.get("schema") not in {
                "AQN-PAPER-ACCOUNT-CONFIG/4", "AQN-PAPER-ACCOUNT-CONFIG/5",
                "AQN-PAPER-ACCOUNT-CONFIG/6",
            }:
                raise TeamCapacityError("PAPER_TEAM_CAPACITY_OWNER_BINDING_INVALID")
            elif (
                "daily_execution_bundle" in configuration
                or "daily_bar_source_provider_contract_ids" in configuration
            ):
                # CONFIG/7-only body fields can never be mixed into a
                # CONFIG/4-/6 identity, including a re-signed relabel.
                raise TeamCapacityError("PAPER_TEAM_CAPACITY_OWNER_BINDING_INVALID")
            if (
                type(configuration.get("model_account_id")) is not str
                or configuration.get("model_account_id") != configuration.get("account_id")
                or type(configuration.get("model_grant_version")) is not int
                or configuration["model_grant_version"] < 1
                or type(configuration.get("team_role_routes")) is not list
            ):
                raise TeamCapacityError("PAPER_TEAM_CAPACITY_OWNER_BINDING_INVALID")
            routes: dict[str, dict[str, Any]] = {}
            for role in configuration.get("team_role_routes", ()):
                if not isinstance(role, Mapping):
                    raise TeamCapacityError("PAPER_TEAM_CAPACITY_OWNER_BINDING_INVALID")
                for route in (role.get("primary"), *tuple(role.get("fallbacks", ()))):
                    if not isinstance(route, Mapping):
                        raise TeamCapacityError("PAPER_TEAM_CAPACITY_OWNER_BINDING_INVALID")
                    route_hash = digest(route)
                    routes[route_hash] = dict(route)
            if set(routes) != set(route_clients):
                raise TeamCapacityError("PAPER_TEAM_CAPACITY_OWNER_BINDING_INVALID")
            grant_identity = (
                configuration.get("model_grant_id"), configuration.get("model_grant_version"),
                configuration.get("model_account_id"), BudgetKind.MODEL,
            )
            return TeamCapacityOwner(
                configuration_digest=configuration.get("digest"),
                configuration_schema=configuration.get("schema"),
                account_id=configuration.get("account_id"), grant_identity=grant_identity,
                routes=routes, clients=dict(route_clients), _token=_OWNER_TOKEN,
            )


    def is_team_capacity_owner(value: object) -> bool:
        return type(value) is TeamCapacityOwner


    __all__ = [
        "CapacityEvidenceCandidate", "ModelCapacityCatalogEntry", "TeamCapacityError",
        "TeamCapacityOwner", "TeamCapacityRouteStatus", "build_config4_team_role_routes",
        "admit_candidate", "is_team_capacity_owner", "make_manual_capacity_evidence_candidate",
        "model_capacity_catalog_status", "build_team_capacity_diagnostics",
    ]

    if (
        __name__ == "aq_next.research.team_capacity"
        and hasattr(os, "register_at_fork")
        and not _CONFIG6_CAPACITY_OWNER_STATE.atfork_registered
    ):
        os.register_at_fork(
            before=_config6_capacity_before_fork,
            after_in_parent=_config6_capacity_after_fork_parent,
            after_in_child=_config6_capacity_after_fork_child,
        )
        _CONFIG6_CAPACITY_OWNER_STATE.atfork_registered = True
    _reload_succeeded = True
finally:
    try:
        if _reload_succeeded:
            if _reload_was_initialized:
                _reload_state.observations.clear()
                _reload_state.nonce = None
                _reload_state.generation = (
                    1 if _reload_state.generation is None
                    else _reload_state.generation + 1
                )
                _reload_state.nonce = _config6_capacity_new_nonce()
                _reload_state.last_digest = _config6_capacity_state_digest_locked()
                _reload_state.last_callbacks = tuple(
                    callback
                    for source in _reload_state.catalog.values()
                    for callback in (source.counter, source.revalidate)
                )
                _reload_state.reload_count += 1
            _reload_state.process_id = os.getpid()
            _reload_state.healthy = True
            _reload_state.initialized = True
            _config6_capacity_sync_state_aliases(_reload_state)
        else:
            _reload_state.healthy = False
            _reload_state.observations.clear()
    except BaseException:
        _reload_state.healthy = False
        _reload_state.observations.clear()
        _reload_state.nonce = None
        raise
    finally:
        _reload_state.lock.release()
