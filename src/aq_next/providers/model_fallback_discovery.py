"""Bounded model discovery for an already-authorized research route.

This module never chooses or opens a provider endpoint. It lists models only
through a credential-bound capability for one of the current team's configured
services and returns public, bounded routes for the original Team router.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
import math
import re
from threading import RLock
from time import monotonic
from typing import Any

from aq_next.contracts import digest
from aq_next.providers.team_model_config import (
    default_model_fallback_policy,
    normalize_model_fallback_policy,
)


DISCOVERY_TOTAL_TIMEOUT_SECONDS = 8.0
DISCOVERY_SERVICE_LIMIT = 2
DISCOVERY_CANDIDATES_PER_ROLE = 3
DISCOVERY_CACHE_TTL_SECONDS = 120.0
DISCOVERY_FAILURE_CACHE_TTL_SECONDS = 20.0
_MODEL_ID = re.compile(r"^[A-Za-z0-9_.:/@+-]{1,512}$")


class ModelFallbackDiscoveryError(ValueError):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def route_service_identity(route: Mapping[str, Any]) -> dict[str, str]:
    """Return the exact public service identity, excluding the model id."""
    fields = (
        "provider_id", "public_connection_digest", "endpoint_identity",
        "protocol", "deployment", "credential_ref",
    )
    try:
        result = {field: route[field] for field in fields}
    except (KeyError, TypeError):
        raise ModelFallbackDiscoveryError("MODEL_FALLBACK_ROUTE_INVALID") from None
    if any(type(value) is not str for value in result.values()) or any(
        not result[field] for field in fields if field != "credential_ref"
    ):
        raise ModelFallbackDiscoveryError("MODEL_FALLBACK_ROUTE_INVALID")
    return result


def route_service_digest(route: Mapping[str, Any]) -> str:
    return digest(route_service_identity(route))


@dataclass(frozen=True)
class DiscoveryResult:
    routes_by_role: Mapping[str, tuple[dict[str, Any], ...]]
    status: str
    reason: str | None
    service_count: int
    candidate_count: int


class ModelFallbackDiscovery:
    """Per-resource discovery cache with one bounded pass per authorized call."""

    def __init__(
        self,
        directory_loader: Callable[..., Mapping[str, Any]],
        *,
        monotonic_clock: Callable[[], float] = monotonic,
        utc_clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
        total_timeout_seconds: float = DISCOVERY_TOTAL_TIMEOUT_SECONDS,
        max_services: int = DISCOVERY_SERVICE_LIMIT,
        candidates_per_role: int = DISCOVERY_CANDIDATES_PER_ROLE,
        success_ttl_seconds: float = DISCOVERY_CACHE_TTL_SECONDS,
        failure_ttl_seconds: float = DISCOVERY_FAILURE_CACHE_TTL_SECONDS,
    ) -> None:
        if (
            not callable(directory_loader) or not callable(monotonic_clock)
            or not callable(utc_clock)
            or not 0 < float(total_timeout_seconds) <= DISCOVERY_TOTAL_TIMEOUT_SECONDS
            or type(max_services) is not int or not 1 <= max_services <= DISCOVERY_SERVICE_LIMIT
            or type(candidates_per_role) is not int
            or not 1 <= candidates_per_role <= DISCOVERY_CANDIDATES_PER_ROLE
            or not 0 < float(success_ttl_seconds) <= 600
            or not 0 < float(failure_ttl_seconds) <= 60
        ):
            raise ModelFallbackDiscoveryError("MODEL_FALLBACK_DISCOVERY_POLICY_INVALID")
        self._directory_loader = directory_loader
        self._monotonic = monotonic_clock
        self._utc = utc_clock
        self._total_timeout = float(total_timeout_seconds)
        self._max_services = max_services
        self._candidates_per_role = candidates_per_role
        self._success_ttl = float(success_ttl_seconds)
        self._failure_ttl = float(failure_ttl_seconds)
        self._lock = RLock()
        self._cache: dict[
            tuple[str, str, str, str],
            tuple[float, tuple[dict[str, Any], ...], bool],
        ] = {}

    def clear(self) -> None:
        with self._lock:
            self._cache.clear()

    def discover(
        self,
        *,
        account_id: str,
        configuration_digest: str,
        role_routes: list[dict[str, Any]],
        route_capabilities: Mapping[str, Any],
        policy: object | None = None,
        manual_prices: Mapping[tuple[str, str], int | float] | None = None,
        service_is_current: Callable[[str, Mapping[str, Any]], bool] | None = None,
    ) -> DiscoveryResult:
        if (
            type(account_id) is not str or not account_id
            or type(configuration_digest) is not str or not configuration_digest
            or type(role_routes) is not list or not isinstance(route_capabilities, Mapping)
        ):
            raise ModelFallbackDiscoveryError("MODEL_FALLBACK_DISCOVERY_INPUT_INVALID")
        try:
            normalized_policy = normalize_model_fallback_policy(
                default_model_fallback_policy() if policy is None else policy,
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise ModelFallbackDiscoveryError(
                code if type(code) is str else "MODEL_FALLBACK_POLICY_INVALID",
            ) from None
        policy_digest = digest(normalized_policy)
        prices = manual_prices if isinstance(manual_prices, Mapping) else {}

        services: dict[str, tuple[dict[str, Any], Any]] = {}
        role_service_order: dict[str, list[str]] = {}
        configured_models: dict[str, set[tuple[str, str]]] = {}
        for role in role_routes:
            if type(role) is not dict or type(role.get("role_id")) is not str:
                raise ModelFallbackDiscoveryError("MODEL_FALLBACK_ROUTES_INVALID")
            role_id = role["role_id"]
            route_rows = [role.get("primary"), *role.get("fallbacks", ())]
            if not isinstance(route_rows[0], Mapping) or type(role.get("fallbacks")) is not list:
                raise ModelFallbackDiscoveryError("MODEL_FALLBACK_ROUTES_INVALID")
            ordered_services: list[str] = []
            existing: set[tuple[str, str]] = set()
            for route in route_rows:
                if not isinstance(route, Mapping):
                    continue
                service_hash = route_service_digest(route)
                existing.add((service_hash, str(route.get("requested_model_id", ""))))
                if service_hash not in ordered_services:
                    ordered_services.append(service_hash)
                route_capability = route_capabilities.get(digest(route))
                if service_hash not in services and route_capability is not None:
                    services[service_hash] = (dict(route), route_capability)
            role_service_order[role_id] = ordered_services
            configured_models[role_id] = existing

        now = self._monotonic()
        deadline = now + self._total_timeout
        policy_key = policy_digest
        discovered_by_service: dict[str, tuple[dict[str, Any], ...]] = {}
        errors = 0
        service_count = 0
        with self._lock:
            for service_hash, (template, capability) in services.items():
                if service_count >= self._max_services:
                    break
                try:
                    current = service_is_current(service_hash, template) if callable(service_is_current) else True
                except Exception:
                    current = False
                if current is not True:
                    errors += 1
                    continue
                service_count += 1
                cache_key = (account_id, configuration_digest, service_hash, policy_key)
                cached = self._cache.get(cache_key)
                observed: tuple[dict[str, Any], ...] | None = None
                failed = False
                if cached is not None and now < cached[0]:
                    observed = cached[1]
                    failed = cached[2]
                    if failed:
                        errors += 1
                if observed is None:
                    remaining = deadline - self._monotonic()
                    if remaining <= 0:
                        errors += 1
                        break
                    try:
                        result = self._directory_loader(
                            capability, timeout_seconds=min(8.0, remaining),
                        )
                        observed = self._sanitize_listing(result)
                        failed = not isinstance(result, Mapping) or result.get("status") not in {
                            "MODELS_LISTED", "MODELS_NOT_EXPOSED",
                        }
                        ttl = self._success_ttl if observed else self._failure_ttl
                    except Exception:
                        observed = ()
                        failed = True
                        ttl = self._failure_ttl
                    if failed:
                        errors += 1
                    self._cache[cache_key] = (self._monotonic() + ttl, observed, failed)
                discovered_by_service[service_hash] = observed

        observed_at = self._now_text()
        result_by_role: dict[str, tuple[dict[str, Any], ...]] = {}
        total = 0
        for role in role_routes:
            role_id = role["role_id"]
            static_routes = [role["primary"], *role["fallbacks"]]
            existing = configured_models[role_id]
            candidate_rows: list[dict[str, Any]] = []
            seen: set[tuple[str, str]] = set(existing)
            for service_hash in role_service_order[role_id]:
                listing = discovered_by_service.get(service_hash, ())
                template = next(
                    route for route in static_routes
                    if route_service_digest(route) == service_hash
                )
                listing_hash = digest(list(listing)) if listing else digest({"models": [], "service": service_hash})
                for detail in listing:
                    model_id = detail["id"]
                    identity = (service_hash, model_id)
                    if identity in seen:
                        continue
                    if normalized_policy["mode"] == "RESTRICTED" and model_id not in normalized_policy["allowed_models"]:
                        continue
                    price_status = "UNKNOWN"
                    price = detail.get("price_per_million_usd")
                    if price is not None:
                        price_status = "PROVIDER_REPORTED"
                    else:
                        price = prices.get((service_hash, model_id))
                        if price is not None:
                            try:
                                price = float(price)
                            except (TypeError, ValueError, OverflowError):
                                price = None
                            if price is not None and math.isfinite(price) and 0 <= price <= 1_000_000:
                                price_status = "MANUAL_ESTIMATE"
                            else:
                                price = None
                    ceiling = normalized_policy["max_price_per_million_usd"]
                    if normalized_policy["mode"] == "RESTRICTED" and ceiling is not None:
                        if price is None or float(price) > float(ceiling):
                            continue
                    seen.add(identity)
                    candidate_rows.append(self._candidate_route(
                        template, detail, service_hash=service_hash,
                        listing_digest=listing_hash, policy_digest=policy_digest,
                        observed_at=observed_at, price_status=price_status,
                        price=price,
                    ))
                    if len(candidate_rows) >= self._candidates_per_role:
                        break
                if len(candidate_rows) >= self._candidates_per_role:
                    break
            room = max(0, 8 - len(role["fallbacks"]))
            candidates = tuple(candidate_rows[:room])
            total += len(candidates)
            result_by_role[role_id] = candidates
        status = "DISCOVERED" if total else ("UNAVAILABLE" if errors else "NO_CANDIDATES")
        reason = "MODEL_DIRECTORY_UNAVAILABLE" if not total and errors else None
        return DiscoveryResult(result_by_role, status, reason, service_count, total)

    def _sanitize_listing(self, value: object) -> tuple[dict[str, Any], ...]:
        if not isinstance(value, Mapping) or value.get("status") != "MODELS_LISTED":
            return ()
        details = value.get("model_details")
        if not isinstance(details, (list, tuple)):
            return ()
        unique: dict[str, dict[str, Any]] = {}
        for item in details:
            if not isinstance(item, Mapping):
                continue
            model_id = item.get("id")
            if (
                type(model_id) is not str
                or not _MODEL_ID.fullmatch(model_id)
                or model_id.casefold().startswith(("sk-", "bearer", "token-"))
            ):
                continue
            context = item.get("context_window")
            output = item.get("max_output_tokens")
            context = context if type(context) is int and 1 <= context <= 10_000_000_000 else None
            output = output if type(output) is int and 1 <= output <= 10_000_000_000 else None
            pricing = item.get("pricing")
            price = None
            if isinstance(pricing, Mapping) and pricing.get("currency") == "USD":
                candidate_price = pricing.get("per_million")
                if not isinstance(candidate_price, bool) and isinstance(candidate_price, (int, float)):
                    try:
                        numeric_price = float(candidate_price)
                    except (TypeError, ValueError, OverflowError):
                        numeric_price = None
                    if (
                        numeric_price is not None and math.isfinite(numeric_price)
                        and 0 <= numeric_price <= 1_000_000
                    ):
                        price = numeric_price
            unique.setdefault(model_id, {
                "id": model_id,
                "context_window": context,
                "max_output_tokens": output,
                "context_source": str(item.get("context_source", "not_advertised"))[:80],
                "price_per_million_usd": price,
            })
        return tuple(unique[key] for key in sorted(unique))

    def _candidate_route(
        self, template: Mapping[str, Any], detail: Mapping[str, Any], *,
        service_hash: str, listing_digest: str, policy_digest: str,
        observed_at: str, price_status: str, price: int | float | None,
    ) -> dict[str, Any]:
        route = deepcopy(dict(template))
        route["requested_model_id"] = detail["id"]
        source_ref = f"model-directory:{service_hash[:16]}:{listing_digest[:32]}"
        context = detail.get("context_window")
        capacity = dict(route["capacity"])
        if context is not None:
            capacity.update({
                "context_tokens": context,
                "capacity_basis": {
                    "kind": "PROVIDER_REPORTED", "source_ref": source_ref,
                    "observed_at": observed_at,
                },
            })
        else:
            capacity.update({
                "context_tokens": None,
                "capacity_basis": {
                    "kind": "CONSERVATIVE_UNKNOWN", "source_ref": source_ref,
                    "observed_at": observed_at,
                },
            })
        output = detail.get("max_output_tokens")
        if output is not None:
            capacity["output_tokens"] = min(int(capacity["output_tokens"]), output)
        if context is not None:
            capacity["output_tokens"] = min(int(capacity["output_tokens"]), context)
        capacity["admission_mode"] = "BOUNDED"
        route["capacity"] = capacity
        route["timeout_seconds"] = min(float(route["timeout_seconds"]), 10.0)
        route["selection_evidence"] = {
            "source": "MODEL_DIRECTORY",
            "service_digest": service_hash,
            "listing_digest": listing_digest,
            "observed_at": observed_at,
            "policy_digest": policy_digest,
            "price_status": price_status,
            "price_per_million_usd": None if price is None else float(price),
        }
        return route

    def _now_text(self) -> str:
        now = self._utc()
        if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
            raise ModelFallbackDiscoveryError("MODEL_FALLBACK_CLOCK_INVALID")
        return now.astimezone(timezone.utc).isoformat(timespec="seconds")


def create_discovered_role_usage_client(
    capability: Any,
    route: Mapping[str, Any],
    *,
    store: Any,
    grant_id: str,
    grant_version: int,
    account_id: str,
    usage_profile_lease: Any,
    usage_policy_source_config: Mapping[str, Any],
):
    """Create a bounded client using the existing model, credential and grant owners.

    The policy source stays the original CONFIG6 route set. The discovered model
    id is admitted only with this same-endpoint MODEL_DIRECTORY receipt and is
    then bound into the immutable Team request before any provider content is
    sent.
    """
    from dataclasses import replace

    from aq_next.providers.budgeted import (
        BudgetKind, BudgetedModelClient, EvidenceOrigin, ModelLocation, ModelServiceEvidence,
    )
    from aq_next.providers.configured_model import (
        ConfiguredModelCapability,
        _issue_model_credential_binding,
        _ROLE_CLIENT_BINDINGS,
        _ROLE_CLIENT_BINDINGS_LOCK,
        configured_provider_id,
        endpoint_identity,
        public_connection_digest,
    )
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.providers.settings import LLMSettingsStore

    if (
        type(capability) is not ConfiguredModelCapability
        or not isinstance(route, Mapping)
        or not callable(getattr(store, "grant", None))
        or type(usage_profile_lease) is not ProfileLease
        or type(grant_id) is not str or not grant_id
        or type(grant_version) is not int or grant_version < 1
        or type(account_id) is not str or not account_id
        or not isinstance(usage_policy_source_config, Mapping)
    ):
        raise ModelFallbackDiscoveryError("MODEL_FALLBACK_ROUTE_CLIENT_INVALID")
    # Validate the complete original route; directory provenance is not a
    # license to bypass capacity shape/bounds or invent a selection receipt.
    from aq_next.research.team_binding import TeamBindingError, validate_team_role_route
    try:
        validate_team_role_route(route)
    except TeamBindingError as exc:
        raise ModelFallbackDiscoveryError("MODEL_FALLBACK_ROUTE_INVALID") from exc
    evidence = route.get("selection_evidence")
    service = route_service_identity(route)
    if (
        not isinstance(evidence, Mapping)
        or evidence.get("source") != "MODEL_DIRECTORY"
        or evidence.get("service_digest") != digest(service)
    ):
        raise ModelFallbackDiscoveryError("MODEL_FALLBACK_EVIDENCE_BINDING_MISMATCH")
    config = capability.config
    provider_id = configured_provider_id(config.provider_type, config.protocol)
    endpoint = endpoint_identity(config)
    connection = public_connection_digest(
        provider_id=provider_id, endpoint=endpoint, protocol=config.protocol,
        deployment=config.deployment, credential_ref=config.api_key_ref,
    )
    if (
        provider_id != route.get("provider_id")
        or endpoint.rstrip("/") != str(route.get("endpoint_identity", "")).rstrip("/")
        or connection != route.get("public_connection_digest")
        or config.protocol != route.get("protocol")
        or config.deployment != route.get("deployment")
        or config.api_key_ref != route.get("credential_ref")
        or config.deployment == "USER_CONFIGURED_REMOTE" and not capability.api_key
    ):
        raise ModelFallbackDiscoveryError("MODEL_FALLBACK_SERVICE_BINDING_MISMATCH")
    try:
        usage_profile_lease.assert_owner()
        grant = store.grant(grant_id)
        store.assert_active(grant_id)
        if (
            grant.kind is not BudgetKind.MODEL
            or grant.grant_version != grant_version
            or grant.account_id != account_id
            or getattr(store, "_profile_lease", None) is not usage_profile_lease
        ):
            raise ValueError("usage grant mismatch")
        credential_binding = capability._credential_binding
        if credential_binding is None:
            raise ValueError("credential owner missing")
        credential_lease = credential_binding._lease_ref()
        if type(credential_lease) is not ProfileLease:
            raise ValueError("credential owner revoked")
        credential_lease.assert_owner()
        if credential_lease._root_identity != usage_profile_lease._root_identity:
            raise ValueError("credential and usage owners differ")
        credential_identity = LLMSettingsStore(
            credential_lease.profile_root, profile_lease=credential_lease,
        )._credential_binding_identity()
        if credential_identity != (
            credential_binding._artifact_digest, credential_binding._revision,
        ):
            raise ValueError("credential owner changed")
    except Exception:
        raise ModelFallbackDiscoveryError("PAPER_MODEL_FALLBACK_OWNER_NOT_READY") from None

    capacity = route.get("capacity")
    if not isinstance(capacity, Mapping):
        raise ModelFallbackDiscoveryError("MODEL_FALLBACK_CAPACITY_INVALID")
    route_config = replace(
        config,
        quick_model=str(route["requested_model_id"]),
        deep_model=str(route["requested_model_id"]),
        max_retries=0,
        max_output_tokens=int(capacity["output_tokens"]),
        max_input_bytes=int(capacity["max_input_bytes"]),
        timeout=min(float(config.timeout), float(route["timeout_seconds"])),
    )
    location = ModelLocation(capability.model_location)
    origin = (
        EvidenceOrigin.USER_CONFIGURED_REMOTE
        if location is ModelLocation.REMOTE else EvidenceOrigin.USER_CONFIGURED_LOCAL
    )
    try:
        client = BudgetedModelClient(
            store=store,
            grant_id=grant_id,
            provider_config=route_config,
            api_key=capability.api_key or None,
            evidence=ModelServiceEvidence(origin, location, provider_id),
            request_worst_cost=grant.max_request_cost,
            max_output_tokens=int(capacity["output_tokens"]),
            timeout_seconds=float(route["timeout_seconds"]),
            max_response_bytes=int(capacity["max_response_bytes"]),
            request_options=dict(route.get("request_options", {})),
            enforce_budget=False,
            usage_policy_source_config=usage_policy_source_config,
        )
        client_binding = _issue_model_credential_binding(
            credential_lease,
            credential_binding._artifact_digest,
            credential_binding._revision,
            usage_profile_lease=usage_profile_lease,
        )
        with _ROLE_CLIENT_BINDINGS_LOCK:
            _ROLE_CLIENT_BINDINGS[client] = client_binding
        return client
    except Exception:
        raise ModelFallbackDiscoveryError("PAPER_MODEL_FALLBACK_CLIENT_NOT_READY") from None


__all__ = [
    "DISCOVERY_CANDIDATES_PER_ROLE", "DISCOVERY_SERVICE_LIMIT",
    "DISCOVERY_TOTAL_TIMEOUT_SECONDS", "DiscoveryResult",
    "ModelFallbackDiscovery", "ModelFallbackDiscoveryError",
    "create_discovered_role_usage_client",
    "route_service_digest", "route_service_identity",
]
