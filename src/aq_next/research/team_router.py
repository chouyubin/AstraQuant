"""Trusted routing of frozen five-role research requests.

The module is a narrow @2 adapter over the existing budget recorder and
append-only TeamRecordStore. It does not load settings, grant budget, infer
capacity, or provide a legacy callback fallback.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
import math
import re
from threading import BoundedSemaphore, RLock
from time import monotonic
from types import MappingProxyType
from typing import Any, Callable, Mapping, Sequence

from aq_next.contracts import digest
from aq_next.data.equity_disclosures import QualifiedNewsDispatchCapability
from aq_next.persistence.ledger import ClockReading
from aq_next.providers.budgeted import (
    BudgetKind,
    BudgetedModelClient,
    BudgetedProviderError,
    EvidenceOrigin,
    ModelCompletion,
    ModelCompletionEnvelope,
    ModelLocation,
    PreparedModelRequest,
    PreDispatchGuardRejected,
    ReservationStatus,
    UnselectedModelResponse,
)
from aq_next.providers.configured_model import public_connection_digest
from aq_next.providers.native_protocols import NATIVE_PROTOCOLS, build_native_request_body
from aq_next.research.team_binding import (
    CAPACITY_PREFLIGHT_SCHEMA_ID,
    TeamBindingError,
    effective_route_request_options,
    expected_role_wire_body,
    validate_role_capacity_preflight,
    validate_team_binding,
)


_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_REQUEST_SCHEMA = "AQN-TEAM-ROLE-REQUEST/2"
_START_SCHEMA_V2 = "AQN-TEAM-ROLE-ATTEMPT-START/2"
_START_SCHEMA = "AQN-TEAM-ROLE-ATTEMPT-START/3"
_RESULT_SCHEMA = "AQN-TEAM-ROLE-ATTEMPT-RESULT/1"
_TERMINAL_SCHEMA = "AQN-TEAM-ROLE-RESULT/2"
ROLE_OUTPUT_INVALID = "ROLE_OUTPUT_INVALID"
ROLE_OUTPUT_VALIDATION_UNAVAILABLE = "ROLE_OUTPUT_VALIDATION_UNAVAILABLE"
_NO_FALLBACK_ERRORS = frozenset({
    ROLE_OUTPUT_INVALID,
    "GRANT_REVOKED",
    "GRANT_BINDING_MISMATCH",
    "REQUEST_IN_PROGRESS",
    "REQUEST_TIMEOUT_BUDGET_EXHAUSTED",
    "PREDISPATCH_GUARD_REJECTED",
    "TRUSTED_CLOCK_NOT_READY",
    "TRUSTED_CLOCK_READING_INVALID",
    "TRUSTED_CLOCK_READING_ROLLBACK",
    "TEAM_BINDING_NOT_YET_VALID",
    "TEAM_BINDING_EXPIRED",
    "NEWS_DISPATCH_NOT_AUTHORIZED",
    "CAPACITY_QUALIFICATION_REVOKED",
    "CAPACITY_AUTHORITY_NOT_QUALIFIED",
    "CAPACITY_BOUNDED_POLICY_REVOKED",
    "PROVIDER_CONTEXT_LIMIT_EXCEEDED",
    "PROVIDER_REQUEST_REJECTED",
    "PROVIDER_RATE_LIMITED",
    "REMOTE_RATE_LIMITED",
    "REMOTE_PARAMETER_UNSUPPORTED",
    "ACTUAL_CONTEXT_CAPACITY_EXCEEDED",
    "PAPER_MODEL_CREDENTIAL_BINDING_NOT_QUALIFIED",
    "PAPER_MODEL_CREDENTIAL_BINDING_NOT_READY",
    "PAPER_MODEL_CREDENTIAL_BINDING_CHANGED",
    "PAPER_MODEL_CREDENTIAL_BINDING_REVOKED",
    "PAPER_MODEL_CREDENTIAL_BINDING_MISMATCH",
})


def _recorded_reserved_cost(value: Decimal | None) -> str:
    """Keep the append-only attempt wire string-compatible while showing unknown explicitly."""
    return "UNKNOWN" if value is None else str(value)


class TeamRoleRouterError(RuntimeError):
    """Stable, non-secret router failure code."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class CapacityQualification:
    """One runtime-authorized counter bound to the entire frozen route digest.

    An entry is only a qualification when it is supplied through the
    constructor-injected registry. The binding's capacity labels alone never
    create an entry or establish token-counting authority.
    """

    route_digest: str
    capacity_basis_kind: str
    capacity_basis_source_ref: str
    capacity_basis_observed_at: str
    token_count_method_id: str
    token_count_source_ref: str
    counter: Callable[[bytes], int]

    @classmethod
    def for_bound_route(
        cls, route: Mapping[str, Any], counter: Callable[[bytes], int],
    ) -> "CapacityQualification":
        capacity = route["capacity"]
        basis = capacity["capacity_basis"]
        method = capacity["token_count_method"]
        return cls(
            digest(route), basis["kind"], basis["source_ref"], basis["observed_at"],
            method["method_id"], method["source_ref"], counter,
        )

    def __post_init__(self) -> None:
        if not isinstance(self.route_digest, str) or not _SHA256.fullmatch(self.route_digest):
            raise ValueError("CAPACITY_QUALIFICATION_INVALID")
        for value in (
            self.capacity_basis_kind, self.capacity_basis_source_ref, self.capacity_basis_observed_at,
            self.token_count_method_id, self.token_count_source_ref,
        ):
            if not isinstance(value, str) or not value.strip():
                raise ValueError("CAPACITY_QUALIFICATION_INVALID")
        if not callable(self.counter):
            raise ValueError("CAPACITY_QUALIFICATION_INVALID")


class TrustedCapacityRegistry:
    """Router view over controlled fixtures or one Resources-owned authority.

    Constructor-injected rows remain useful to isolated router fixtures. The
    product qualification collector never treats those public rows as an
    owner-issued production capacity proof.
    """

    def __init__(
        self, qualifications: Sequence[CapacityQualification] = (), *,
        _owner: object | None = None,
    ) -> None:
        rows: dict[str, CapacityQualification] = {}
        for item in qualifications:
            if not isinstance(item, CapacityQualification) or item.route_digest in rows:
                raise ValueError("CAPACITY_REGISTRY_INVALID")
            rows[item.route_digest] = item
        if _owner is not None:
            from aq_next.research.team_capacity import is_team_capacity_owner
            if not is_team_capacity_owner(_owner):
                raise ValueError("CAPACITY_REGISTRY_OWNER_INVALID")
            if rows:
                raise ValueError("CAPACITY_REGISTRY_OWNER_MIXED_WITH_CALLER_ROWS")
        self._rows = MappingProxyType(rows)
        self._owner = _owner

    def qualification(self, route_digest: str) -> CapacityQualification | None:
        if self._owner is not None:
            return self._owner.qualification(route_digest)
        return self._rows.get(route_digest)

    @property
    def capacity_owner(self):
        """Exact original owner, or None for an isolated injected fixture."""
        return self._owner


class TrustedTeamRoleRouter:
    """Five-role @2 router using fixed route clients and original durable stores."""

    def __init__(
        self,
        *,
        binding: Mapping[str, Any],
        record_store,
        route_clients: Mapping[str, BudgetedModelClient],
        capacity_registry: TrustedCapacityRegistry,
        clock: Callable[[], ClockReading],
        clock_ready: Callable[[], bool],
        news_dispatch_capability: QualifiedNewsDispatchCapability | None = None,
        require_model_credential_binding: bool = False,
        on_configured_routes_exhausted: Callable[[str, str], None] | None = None,
        input_count_dispatch_guard: Callable[[Mapping[str, Any]], str | None] | None = None,
        personal_research_dispatch_guard: Callable[[Mapping[str, Any]], str | None] | None = None,
        current_vintage_guard: Callable[[], None] | None = None,
        record_model_response_clock: Callable[[float], ClockReading] | None = None,
    ) -> None:
        self._binding = validate_team_binding(binding)
        if (news_dispatch_capability is not None
                and type(news_dispatch_capability) is not QualifiedNewsDispatchCapability):
            raise TeamRoleRouterError("NEWS_DISPATCH_CAPABILITY_INVALID")
        if news_dispatch_capability is not None:
            try:
                news_dispatch_capability.assert_bound(
                    binding_hash=self._binding["binding_hash"],
                    evidence_digest=self._binding["evidence_digest"],
                )
            except Exception:
                raise TeamRoleRouterError("NEWS_DISPATCH_CAPABILITY_BINDING_MISMATCH") from None
        self._news_dispatch_capability = news_dispatch_capability
        if type(require_model_credential_binding) is not bool:
            raise TeamRoleRouterError("MODEL_CREDENTIAL_BINDING_POLICY_INVALID")
        self._require_model_credential_binding = require_model_credential_binding
        if on_configured_routes_exhausted is not None and not callable(on_configured_routes_exhausted):
            raise TeamRoleRouterError("MODEL_FALLBACK_CALLBACK_INVALID")
        self._on_configured_routes_exhausted = on_configured_routes_exhausted
        if input_count_dispatch_guard is not None and not callable(input_count_dispatch_guard):
            raise TeamRoleRouterError("CAPACITY_INPUT_GUARD_INVALID")
        # Trusted Resources wiring only: this must revalidate an independently
        # issued source capability. It is not a browser/configuration permission
        # switch, and absence never authorizes a remote token-count send.
        self._input_count_dispatch_guard = input_count_dispatch_guard
        if personal_research_dispatch_guard is not None and not callable(personal_research_dispatch_guard):
            raise TeamRoleRouterError("PERSONAL_RESEARCH_GUARD_INVALID")

        if current_vintage_guard is not None and (
                not callable(current_vintage_guard) or personal_research_dispatch_guard is None):
            raise TeamRoleRouterError("PERSONAL_RESEARCH_GUARD_INVALID")

        def check_current_vintage():
            if current_vintage_guard is not None:
                try:
                    current_vintage_guard()
                except Exception:
                    return "PERSONAL_RESEARCH_POLICY_REVOKED"
            return None

        self._check_current_vintage = check_current_vintage
        if record_model_response_clock is not None and (
                not callable(record_model_response_clock) or current_vintage_guard is None):
            raise TeamRoleRouterError("TRUSTED_CLOCK_NOT_READY")
        self._record_model_response_clock = record_model_response_clock

        def check_personal_policy(route, client, role_id, request_id, phase):
            # Only original Resources may inject this guard. It reopens the
            # saved policy/Lease/revision; request text supplies no authority.
            if personal_research_dispatch_guard is None:
                return None
            from aq_next.data.personal_research_policy import PERSONAL_RESEARCH_DISPATCH_ERRORS

            def client_identity():
                return {
                    "provider_id": client.provider_id,
                    "endpoint_identity": client.endpoint_identity,
                    "protocol": client.protocol,
                    "deployment": client.deployment,
                    "requested_model_id": client.model_id,
                    "public_connection_digest": public_connection_digest(
                        provider_id=client.provider_id, endpoint=client.endpoint_identity,
                        protocol=client.protocol, deployment=client.deployment,
                        credential_ref=client.credential_ref,
                    ),
                }

            try:
                identity = client_identity()
                if (identity["endpoint_identity"].rstrip("/") != route["endpoint_identity"].rstrip("/")
                        or any(identity[key] != route[key] for key in identity if key != "endpoint_identity")):
                    return "ROLE_CLIENT_BINDING_MISMATCH"
                context = MappingProxyType({
                    "account_id": self._binding["account_id"],
                    "configuration_digest": self._binding.get("configuration_digest", self._binding["preset_digest"]),
                    "binding_hash": self._binding["binding_hash"],
                    "role_id": role_id, "request_id": request_id,
                    "route_digest": digest(route), "phase": phase, **identity,
                })
                code = personal_research_dispatch_guard(context)
                if client_identity() != identity:
                    return "ROLE_CLIENT_BINDING_MISMATCH"
                if code is None:
                    return check_current_vintage() if phase == "TOKEN_COUNT" else None
                if type(code) is str and code in PERSONAL_RESEARCH_DISPATCH_ERRORS:
                    return code
            except Exception:
                pass
            return "PERSONAL_RESEARCH_POLICY_UNAVAILABLE"

        self._check_personal_policy = check_personal_policy
        self._record_store = record_store
        self._clock = clock
        self._clock_ready = clock_ready
        self._clock_reading_lock = RLock()
        self._last_clock_bounds: tuple[datetime, datetime] | None = None
        if not callable(clock) or not callable(clock_ready):
            raise TeamRoleRouterError("TRUSTED_CLOCK_NOT_READY")
        if not isinstance(capacity_registry, TrustedCapacityRegistry):
            raise TeamRoleRouterError("CAPACITY_REGISTRY_UNAVAILABLE")

        routes_by_role: dict[str, tuple[dict[str, Any], ...]] = {}
        route_by_digest: dict[str, dict[str, Any]] = {}
        for role in self._binding["roles"]:
            rows = tuple([role["primary"], *role["fallbacks"]])
            routes_by_role[role["role_id"]] = rows
            for route in rows:
                route_by_digest[digest(route)] = route
        if not isinstance(route_clients, Mapping) or set(route_clients) != set(route_by_digest):
            raise TeamRoleRouterError("ROLE_CLIENT_SET_MISMATCH")

        expected_grant = self._binding["usage_grant"]
        expected_identity = (
            expected_grant["grant_id"], expected_grant["version"], expected_grant["account_id"], BudgetKind.MODEL,
        )
        clients: dict[str, BudgetedModelClient] = {}
        shared_store = None
        semaphore_limits: dict[tuple[str, str, str, str], int] = {}
        for route_digest, route in route_by_digest.items():
            client = route_clients[route_digest]
            if not isinstance(client, BudgetedModelClient):
                raise TeamRoleRouterError("ROLE_CLIENT_UNQUALIFIED")
            try:
                client_digest = public_connection_digest(
                    provider_id=client.provider_id,
                    endpoint=client.endpoint_identity,
                    protocol=client.protocol,
                    deployment=client.deployment,
                    credential_ref=client.credential_ref,
                )
            except Exception as exc:
                raise TeamRoleRouterError("ROLE_CLIENT_BINDING_MISMATCH") from exc
            capacity = route["capacity"]
            if (
                client.usage_grant_identity != expected_identity
                or client.model_id != route["requested_model_id"]
                or client.provider_id != route["provider_id"]
                or client.endpoint_identity.rstrip("/") != route["endpoint_identity"].rstrip("/")
                or client.protocol != route["protocol"]
                or client.deployment != route["deployment"]
                or client.credential_ref != route["credential_ref"]
                or client_digest != route["public_connection_digest"]
                or dict(client.request_options) != route["request_options"]
                or client.timeout_seconds != float(route["timeout_seconds"])
                or client.max_input_bytes != capacity["max_input_bytes"]
                or client.max_output_tokens != capacity["output_tokens"]
                or client.max_response_bytes != capacity["max_response_bytes"]
            ):
                raise TeamRoleRouterError("ROLE_CLIENT_BINDING_MISMATCH")
            if require_model_credential_binding and client.evidence_origin in {
                EvidenceOrigin.USER_CONFIGURED_LOCAL, EvidenceOrigin.USER_CONFIGURED_REMOTE,
            }:
                from aq_next.providers.configured_model import _role_client_credential_binding_code

                credential_code = _role_client_credential_binding_code(client)
                if credential_code is not None:
                    raise TeamRoleRouterError(credential_code)
            if shared_store is None:
                shared_store = client.budget_store
            elif client.budget_store is not shared_store:
                raise TeamRoleRouterError("ROLE_BUDGET_STORE_MISMATCH")
            clients[route_digest] = client
            service_model = (
                route["provider_id"], route["public_connection_digest"],
                route["protocol"], route["requested_model_id"],
            )
            semaphore_limits[service_model] = min(
                semaphore_limits.get(service_model, route["concurrency_limit"]),
                route["concurrency_limit"],
            )

        self._routes_by_role = MappingProxyType(routes_by_role)
        self._route_by_digest = MappingProxyType(route_by_digest)
        self._clients = MappingProxyType(clients)
        self._capacity_registry = capacity_registry
        self._semaphore_limits = MappingProxyType(semaphore_limits)
        self._semaphores = {
            identity: BoundedSemaphore(limit) for identity, limit in semaphore_limits.items()
        }

    @property
    def record_store(self):
        """Expose the original immutable-store handle to the @2 runner."""
        return self._record_store

    @property
    def news_dispatch_capability(self) -> QualifiedNewsDispatchCapability | None:
        """Return the exact immutable NEWS guard constructor input."""
        return self._news_dispatch_capability

    def _check_news_dispatch(self) -> None:
        capability = self._news_dispatch_capability
        if capability is None:
            # Direct SOURCE router clients from the legacy controlled harness
            # remain non-formal and do not gain NEWS qualification.
            return
        try:
            capability.revalidate_for_dispatch(binding_hash=self._binding["binding_hash"])
        except Exception:
            raise TeamRoleRouterError("NEWS_DISPATCH_NOT_AUTHORIZED") from None

    def _check_bounded_model_policy_then_news(self, route, client, role_id, request_id) -> str | None:
        """Original policy and NEWS checks at one leading BOUNDED send fence."""
        code = self._check_personal_policy(route, client, role_id, request_id, "MODEL_DISPATCH")
        if code is not None:
            return code
        try:
            self._check_news_dispatch()
        except TeamRoleRouterError as exc:
            return exc.code
        return None

    def _assert_binding_durable(self) -> None:
        try:
            persisted = self._record_store.get_binding(self._binding["run_id"])
        except Exception:
            raise TeamRoleRouterError("TEAM_BINDING_NOT_DURABLE") from None
        if persisted != self._binding:
            raise TeamRoleRouterError("TEAM_BINDING_NOT_DURABLE")

    def preflight(
        self,
        role_id: str,
        request_id: str,
        messages: list[dict[str, Any]],
        response_format: dict[str, Any],
    ) -> dict[str, Any]:
        self._assert_binding_durable()
        self._check_clock(require_unexpired=True)
        routes = self._routes_by_role.get(role_id)
        if routes is None:
            raise TeamRoleRouterError("ROLE_NOT_BOUND")
        normalized_messages = self._messages(messages)
        if not isinstance(response_format, Mapping):
            raise TeamRoleRouterError("REQUEST_FORMAT_INVALID")
        rows = []
        for index, route in enumerate(routes):
            route_digest = digest(route)
            client = self._clients[route_digest]
            try:
                prepared = client.prepare_request(normalized_messages, response_format=response_format)
            except BudgetedProviderError:
                raise TeamRoleRouterError("REQUEST_PREPARATION_FAILED")
            rows.append(self._preflight_route(index, route, client, prepared, messages, response_format,
                                              role_id=role_id, request_id=request_id))
        value = {
            "schema_id": CAPACITY_PREFLIGHT_SCHEMA_ID,
            "binding_hash": self._binding["binding_hash"],
            "role_id": role_id,
            "request_id": request_id,
            "input_digest": digest({"messages": messages, "response_format": response_format}),
            "routes": rows,
        }
        self._check_clock(require_unexpired=True)
        try:
            return validate_role_capacity_preflight(
                value,
                binding=self._binding,
                role_id=role_id,
                request_id=request_id,
                messages=messages,
                response_format=response_format,
            )
        except TeamBindingError as exc:
            raise TeamRoleRouterError("ROLE_CAPACITY_PREFLIGHT_INVALID") from exc

    def _preflight_route(
        self,
        index: int,
        route: Mapping[str, Any],
        client: BudgetedModelClient,
        prepared: PreparedModelRequest,
        messages: Sequence[Mapping[str, Any]],
        response_format: Mapping[str, Any],
        *, role_id: str, request_id: str,
    ) -> dict[str, Any]:
        route_digest = digest(route)
        capacity = route["capacity"]
        basis = capacity["capacity_basis"]
        method = capacity["token_count_method"]
        input_bytes = len(prepared.wire_bytes)
        bounded = capacity.get("admission_mode") == "BOUNDED"
        input_tokens: int | None = None if bounded else 0
        reasons: list[str] = []
        def personal_check(phase):
            return self._check_personal_policy(route, client, role_id, request_id, phase)

        if personal_check("PREFLIGHT") is not None:
            reasons.append("ROUTE_POLICY_REJECTED")
        if not self._prepared_matches_route(route, client, prepared, messages, response_format):
            reasons.append("ROUTE_POLICY_REJECTED")
        if bounded:
            owner = self._capacity_registry.capacity_owner
            if owner is None or owner.validate_bounded_route(route_digest, route, client) is not True:
                reasons.append("ROUTE_POLICY_REJECTED")
            if input_bytes > capacity["max_input_bytes"]:
                reasons.append("INPUT_BYTES_EXCEED_LIMIT")
        else:
            qualification = self._capacity_registry.qualification(route_digest)
            qualification_matches = not (
                qualification is None
                or qualification.route_digest != route_digest
                or qualification.capacity_basis_kind != basis["kind"]
                or qualification.capacity_basis_source_ref != basis["source_ref"]
                or qualification.capacity_basis_observed_at != basis["observed_at"]
                or qualification.token_count_method_id != method["method_id"]
                or qualification.token_count_source_ref != method["source_ref"]
            )
            if basis["kind"] == "CONSERVATIVE_UNKNOWN":
                reasons.append("CAPACITY_BASIS_UNKNOWN")
            elif not qualification_matches:
                # A route cannot self-authorize an absent/mismatched qualification.
                # The frozen source label may be non-unknown, so report a stable
                # policy rejection accepted by the immutable public preflight schema.
                reasons.append("ROUTE_POLICY_REJECTED")
            else:
                try:
                    if reasons or personal_check("TOKEN_COUNT") is not None:
                        raise TeamRoleRouterError("ROUTE_POLICY_REJECTED")
                    owner = self._capacity_registry.capacity_owner
                    if owner is not None and owner.requires_request_counter(route_digest):
                        if reasons:
                            raise TeamRoleRouterError("ROUTE_POLICY_REJECTED")
                        context = self._count_request_context(role_id, request_id, route_digest, prepared)
                        deadline = monotonic() + float(route["timeout_seconds"])
                        guard = lambda: (
                            personal_check("TOKEN_COUNT")
                            or self._check_count_dispatch(context, client, deadline)
                            or personal_check("TOKEN_COUNT")
                        )
                        if guard() is not None:
                            raise TeamRoleRouterError("CAPACITY_INPUT_NOT_AUTHORIZED")
                        semaphore = self._semaphores[self._service_model(route)]
                        if not semaphore.acquire(timeout=max(0, deadline - monotonic())):
                            raise TeamRoleRouterError("ROLE_ROUTE_CONCURRENCY_TIMEOUT")
                        try:
                            from contextlib import nullcontext
                            from aq_next.providers.configured_model import _role_client_credential_dispatch_fence
                            fence = (_role_client_credential_dispatch_fence(client, deadline_monotonic=deadline)
                                     if client.evidence_origin in {EvidenceOrigin.USER_CONFIGURED_LOCAL,
                                                                  EvidenceOrigin.USER_CONFIGURED_REMOTE}
                                     else nullcontext())
                            with fence:
                                token_value = owner.count_request_wire(
                                    route_digest, prepared.wire_bytes, request_context=context,
                                    pre_dispatch_guard=guard,
                                )
                        finally:
                            semaphore.release()
                    else:
                        token_value = qualification.counter(prepared.wire_bytes)
                    if personal_check("TOKEN_COUNT") is not None:
                        raise TeamRoleRouterError("ROUTE_POLICY_REJECTED")
                except Exception:
                    token_value = None
                if type(token_value) is int and token_value >= 0:
                    input_tokens = token_value
                else:
                    reasons.append("ROUTE_POLICY_REJECTED")
            if input_bytes > capacity["max_input_bytes"]:
                reasons.append("INPUT_BYTES_EXCEED_LIMIT")
            if input_tokens is not None and input_tokens + capacity["output_tokens"] > capacity["context_tokens"]:
                reasons.append("TOKEN_CONTEXT_EXCEEDED")
        status = "REJECTED" if reasons else "BOUNDED" if bounded else "QUALIFIED"
        reason = reasons[0] if reasons else None
        return {
            "route_index": index,
            "route_digest": route_digest,
            "status": status,
            "reason": reason,
            "input_bytes": input_bytes,
            "input_tokens": input_tokens,
            "reserved_output_tokens": capacity["output_tokens"],
            "context_tokens": capacity["context_tokens"],
            "max_input_bytes": capacity["max_input_bytes"],
            "capacity_basis_kind": basis["kind"],
            "token_count_method": dict(method),
        }

    def _count_request_context(self, role_id, request_id, route_digest, prepared):
        return MappingProxyType({
            "account_id": self._binding["account_id"],
            "configuration_digest": self._binding.get("configuration_digest", self._binding["preset_digest"]),
            "binding_hash": self._binding["binding_hash"], "role_id": role_id,
            "request_id": request_id, "route_digest": route_digest,
            "wire_body_digest": prepared.body_digest, "wire_bytes": prepared.wire_bytes,
        })

    def _check_count_dispatch(self, context, client, deadline) -> str | None:
        """Prior source authorization, independent of token-count/preflight results."""
        if self._input_count_dispatch_guard is None:
            return "CAPACITY_INPUT_AUTHORIZATION_UNAVAILABLE"
        if monotonic() >= deadline:
            return "REQUEST_TIMEOUT_BUDGET_EXHAUSTED"
        try:
            self._assert_binding_durable()
            self._check_clock(require_unexpired=True)
            self._check_news_dispatch()
            from aq_next.providers.configured_model import _role_client_credential_binding_code
            if self._require_model_credential_binding or client.evidence_origin in {
                EvidenceOrigin.USER_CONFIGURED_LOCAL, EvidenceOrigin.USER_CONFIGURED_REMOTE,
            }:
                code = _role_client_credential_binding_code(client)
                if code is not None:
                    return code
            return self._input_count_dispatch_guard(context)
        except (TeamRoleRouterError, BudgetedProviderError) as exc:
            return exc.code
        except Exception:
            return "CAPACITY_INPUT_NOT_AUTHORIZED"

    @staticmethod
    def _messages(messages: Sequence[Mapping[str, Any]]) -> list[dict[str, str]]:
        if not isinstance(messages, Sequence) or isinstance(messages, (str, bytes)) or not messages:
            raise TeamRoleRouterError("REQUEST_MESSAGES_INVALID")
        checked = []
        for row in messages:
            if not isinstance(row, Mapping) or set(row) != {"role", "content"}:
                raise TeamRoleRouterError("REQUEST_MESSAGES_INVALID")
            if row["role"] not in {"system", "user", "assistant"} or not isinstance(row["content"], str) or not row["content"]:
                raise TeamRoleRouterError("REQUEST_MESSAGES_INVALID")
            checked.append({"role": row["role"], "content": row["content"]})
        return checked

    @staticmethod
    def _prepared_matches_route(
        route: Mapping[str, Any], client: BudgetedModelClient, prepared: PreparedModelRequest,
        messages: Sequence[Mapping[str, Any]], response_format: Mapping[str, Any],
    ) -> bool:
        capacity = route["capacity"]
        if (
            prepared.model_id != route["requested_model_id"]
            or prepared.protocol != route["protocol"]
            or prepared.max_input_bytes != capacity["max_input_bytes"]
            or prepared.max_output_tokens != capacity["output_tokens"]
            or prepared.max_response_bytes != capacity["max_response_bytes"]
            or client.max_input_bytes != capacity["max_input_bytes"]
            or client.max_output_tokens != capacity["output_tokens"]
            or client.max_response_bytes != capacity["max_response_bytes"]
        ):
            return False
        try:
            body = json.loads(prepared.wire_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return False
        try:
            if route.get("protocol") in NATIVE_PROTOCOLS:
                expected = build_native_request_body(
                    route["protocol"],
                    model=route["requested_model_id"],
                    messages=list(messages),
                    max_output_tokens=capacity["output_tokens"],
                    options=effective_route_request_options(route),
                    response_format=response_format,
                )
            else:
                expected = expected_role_wire_body(route, list(messages), response_format)
        except (TeamBindingError, KeyError, TypeError, ValueError):
            return False
        return (
            isinstance(body, dict)
            and body == expected
            and hashlib_sha256(prepared.wire_bytes) == prepared.body_digest
            and len(prepared.wire_bytes) <= capacity["max_input_bytes"]
        )

    def complete_role(
        self,
        role_id: str,
        request_id: str,
        messages: list[dict[str, Any]],
        response_format: dict[str, Any],
        *,
        validate_output: Callable[[str], bool] | None = None,
    ):
        """Select a receipt only after its request-specific validator accepts it.

        The production runner supplies a pure validator bound to the role
        input. A known rejection is not a reason to dispatch another route;
        validation infrastructure failure leaves the observed receipt pending.
        """
        if validate_output is not None and not callable(validate_output):
            raise TeamRoleRouterError(ROLE_OUTPUT_VALIDATION_UNAVAILABLE)
        self._assert_binding_durable()
        self._check_clock(require_unexpired=True)
        request_entry = self._load_request(role_id, request_id, messages, response_format)
        request = request_entry["request"]
        if request["status"] == "PREFLIGHT_FAILED":
            if request.get("preflight_error") == "ROLE_PRIMARY_CAPACITY_UNAVAILABLE":
                raise TeamRoleRouterError("ROLE_PRIMARY_CAPACITY_UNQUALIFIED")
            raise TeamRoleRouterError("ROLE_CAPACITY_PREFLIGHT_FAILED")
        if request["status"] != "PREFLIGHTED":
            raise TeamRoleRouterError("ROLE_REQUEST_NOT_PREFLIGHTED")
        if request_entry["result"] is not None:
            return self._replay_terminal_result(request_entry, validate_output)

        self._reconcile_durable_attempts(request_entry, validate_output)
        request_entry = self._load_request(role_id, request_id, messages, response_format)
        if request_entry["result"] is not None:
            return self._replay_terminal_result(request_entry, validate_output)

        routes = self._routes_by_role[role_id]
        preflight_routes = request["preflight"]["routes"]
        if not preflight_routes or preflight_routes[0].get("status") not in {"QUALIFIED", "BOUNDED"}:
            raise TeamRoleRouterError("ROLE_PRIMARY_CAPACITY_UNQUALIFIED")
        attempts_by_index = {row["start"]["route_index"]: row for row in request_entry["attempts"]}
        previous_reason = None
        for index, (route, preflight_row) in enumerate(zip(routes, preflight_routes)):
            existing = attempts_by_index.get(index)
            if existing is not None:
                result = existing["result"]
                if result is None:
                    raise TeamRoleRouterError("REQUEST_IN_PROGRESS")
                if result["status"] == "SUCCEEDED":
                    # A pre-gate attempt can already be immutable, even
                    # though no terminal selection was written yet.
                    if not self._role_output_is_valid(result["response_content"], validate_output):
                        raise TeamRoleRouterError(ROLE_OUTPUT_INVALID)
                    self._write_terminal_success(request, existing["start"], result)
                    request_entry = self._load_request(role_id, request_id, messages, response_format)
                    return self._completion_from_journal(request_entry, replay=True)
                previous_reason = result["error_code"]
                if result["error_code"] in _NO_FALLBACK_ERRORS:
                    self._finish_chain(request, request_entry["attempts"])
                    raise TeamRoleRouterError(result["error_code"])
                continue
            if preflight_row["status"] not in {"QUALIFIED", "BOUNDED"}:
                continue
            if index > 0 and previous_reason is None:
                raise TeamRoleRouterError("ROLE_FALLBACK_WITHOUT_DURABLE_FAILURE")
            route_digest = digest(route)
            client = self._clients[route_digest]
            from aq_next.providers.configured_model import (
                _has_role_client_credential_binding,
                _role_client_credential_binding_code,
            )

            credential_bound = _has_role_client_credential_binding(client)
            credential_required = self._require_model_credential_binding and client.evidence_origin in {
                EvidenceOrigin.USER_CONFIGURED_LOCAL, EvidenceOrigin.USER_CONFIGURED_REMOTE,
            }
            if credential_required or credential_bound:
                credential_code = _role_client_credential_binding_code(client)
                if credential_code is not None:
                    raise TeamRoleRouterError(credential_code)
            service_model = self._service_model(route)
            wait_started = monotonic()
            route_deadline = wait_started + float(route["timeout_seconds"])
            semaphore = self._semaphores[service_model]
            queue_remaining = route_deadline - monotonic()
            if queue_remaining <= 0:
                raise TeamRoleRouterError("REQUEST_TIMEOUT_BUDGET_EXHAUSTED")
            if not semaphore.acquire(timeout=queue_remaining):
                raise TeamRoleRouterError("ROLE_ROUTE_CONCURRENCY_TIMEOUT")
            try:
                if route_deadline - monotonic() <= 0:
                    raise TeamRoleRouterError("REQUEST_TIMEOUT_BUDGET_EXHAUSTED")
                self._check_clock(require_unexpired=True)
                try:
                    client.assert_usage_grant_active()
                except BudgetedProviderError as exc:
                    if exc.code in {"GRANT_REVOKED", "GRANT_BINDING_MISMATCH"}:
                        self._finish_chain(request, request_entry["attempts"])
                    raise TeamRoleRouterError(exc.code) from exc
                normalized_messages = self._messages(messages)
                prepared = client.prepare_request(normalized_messages, response_format=response_format)
                if not self._prepared_matches_route(route, client, prepared, normalized_messages, response_format):
                    raise TeamRoleRouterError("ROLE_REQUEST_BODY_BINDING_MISMATCH")
                if len(prepared.wire_bytes) != preflight_row["input_bytes"]:
                    raise TeamRoleRouterError("ROLE_PREFLIGHT_BODY_CHANGED")
                try:
                    # Re-open the same receipt/artifact proof after queue wait
                    # and immediately before the immutable START/3 boundary.
                    self._check_news_dispatch()
                except TeamRoleRouterError as exc:
                    self._seal_prestart_news_failure(
                        request, role_id, request_id, messages, response_format,
                    )
                    raise exc
                started_reading = self._check_clock(require_unexpired=True)
                attempt_id = f"{request_id}:route:{index}:{route_digest[:16]}"
                start = {
                    "record_schema": _START_SCHEMA,
                    "attempt_id": attempt_id,
                    "request_id": request_id,
                    "run_id": request["run_id"],
                    "task_id": request["task_id"],
                    "binding_hash": request["binding_hash"],
                    "role_id": role_id,
                    "route_index": index,
                    "route_digest": route_digest,
                    "provider_id": route["provider_id"],
                    "requested_model_id": route["requested_model_id"],
                    "created_at": _instant_text(started_reading.lower),
                    "wire_body": json.loads(prepared.wire_bytes.decode("utf-8")),
                    "body_digest": prepared.body_digest,
                    "budget_request_identity_hash": prepared.budget_request_identity_hash,
                }
                if not self._record_store.put_attempt_started_v3_once(start):
                    latest = self._load_request(role_id, request_id, messages, response_format)
                    self._reconcile_durable_attempts(latest, validate_output)
                    raise TeamRoleRouterError("REQUEST_IN_PROGRESS")

                # START is immutable. Recheck the bounded trusted clock and the
                # existing grant immediately before crossing the provider API.
                self._check_clock(require_unexpired=True)
                client.assert_usage_grant_active()
                remaining = route_deadline - monotonic()
                if remaining <= 0:
                    self._persist_pre_dispatch_failure(request, start, previous_reason, "REQUEST_TIMEOUT_BUDGET_EXHAUSTED")
                    raise TeamRoleRouterError("REQUEST_TIMEOUT_BUDGET_EXHAUSTED")

                def trusted_pre_dispatch_guard() -> str | None:
                    if route_deadline - monotonic() <= 0:
                        return "REQUEST_TIMEOUT_BUDGET_EXHAUSTED"
                    try:
                        self._check_clock(require_unexpired=True)
                    except TeamRoleRouterError as exc:
                        return exc.code
                    def personal_check(phase="MODEL_DISPATCH"):
                        return self._check_personal_policy(route, client, role_id, request_id, phase)

                    # The original Model budget owner invokes this guard at
                    # each distinct durable send boundary. Only BOUNDED's
                    # adjacent leading pair may be composed by its task owner.
                    if preflight_row["status"] == "BOUNDED":
                        code = self._check_bounded_model_policy_then_news(
                            route, client, role_id, request_id,
                        )
                        if code is not None:
                            return code
                    else:
                        policy_code = personal_check()
                        if policy_code is not None:
                            return policy_code
                        try:
                            self._check_news_dispatch()
                        except TeamRoleRouterError as exc:
                            return exc.code
                    if credential_required or credential_bound:
                        credential_code = _role_client_credential_binding_code(client)
                        if credential_code is not None:
                            return credential_code
                    owner = self._capacity_registry.capacity_owner
                    if owner is not None:
                        try:
                            if preflight_row["status"] == "BOUNDED":
                                valid = owner.revalidate_bounded_request(
                                    route_digest, prepared.wire_bytes, preflight_row["input_bytes"],
                                )
                                if valid is not True:
                                    return "CAPACITY_BOUNDED_POLICY_REVOKED"
                            elif owner.requires_request_counter(route_digest):
                                context = self._count_request_context(role_id, request_id, route_digest, prepared)
                                if owner.revalidate_request_wire(
                                    route_digest, prepared.wire_bytes, preflight_row["input_tokens"],
                                    request_context=context,
                                    pre_dispatch_guard=lambda: (
                                        personal_check("TOKEN_COUNT")
                                        or self._check_count_dispatch(context, client, route_deadline)
                                        or personal_check("TOKEN_COUNT")
                                    ),
                                ) is not True:
                                    return "CAPACITY_QUALIFICATION_REVOKED"
                            elif owner.revalidate_exact_wire(
                                route_digest, prepared.wire_bytes, preflight_row["input_tokens"],
                            ) is not True:
                                return "CAPACITY_QUALIFICATION_REVOKED"
                        except Exception:
                            return (
                                "CAPACITY_BOUNDED_POLICY_REVOKED"
                                if preflight_row["status"] == "BOUNDED"
                                else "CAPACITY_QUALIFICATION_REVOKED"
                            )
                    elif preflight_row["status"] == "BOUNDED":
                        return "CAPACITY_BOUNDED_POLICY_REVOKED"
                    # Recheck the selected evidence once per send boundary,
                    # after both of the existing model-route checks.
                    return personal_check() or self._check_current_vintage()

                try:
                    if credential_bound:
                        from aq_next.providers.configured_model import _role_client_credential_dispatch_fence

                        credential_fence = _role_client_credential_dispatch_fence(
                            client, deadline_monotonic=route_deadline,
                        )
                    else:
                        from contextlib import nullcontext

                        credential_fence = nullcontext()
                    with credential_fence:
                        # Credential admission may queue behind an in-flight
                        # mutation. Charge that wait to this route's original
                        # deadline before entering the budgeted transport.
                        remaining = route_deadline - monotonic()
                        if remaining <= 0:
                            raise BudgetedProviderError(
                                "REQUEST_TIMEOUT_BUDGET_EXHAUSTED",
                                "request deadline expired while waiting for credential admission",
                            )
                        envelope = client.complete_with_metadata(
                            attempt_id,
                            normalized_messages,
                            response_format=response_format,
                            expected_body_digest=start["body_digest"],
                            timeout_budget_seconds=remaining,
                            pre_dispatch_guard=trusted_pre_dispatch_guard,
                        )
                except UnselectedModelResponse as late:
                    self._handle_late_response(request, start, late)
                    latest = self._load_request(role_id, request_id, messages, response_format)
                    if latest["result"] is not None and latest["result"]["status"] == "SUCCEEDED":
                        return self._replay_terminal_result(latest, validate_output)
                    raise TeamRoleRouterError("LATE_RESPONSE_UNSELECTED")
                except BudgetedProviderError as exc:
                    reservation = client.reservation(attempt_id)
                    if (isinstance(exc, PreDispatchGuardRejected)
                            or exc.code == "REQUEST_TIMEOUT_BUDGET_EXHAUSTED"):
                        if reservation is None:
                            self._persist_pre_dispatch_failure(
                                request, start, previous_reason, exc.code,
                            )
                        elif reservation.status is ReservationStatus.FAILED:
                            attempt_result = self._attempt_result_value(
                                request, start, "FAILED", previous_reason,
                                response_reported_model=None, response_model_source="UNKNOWN",
                                response_model_verified=False, input_tokens=None, output_tokens=0,
                                reserved_cost=_recorded_reserved_cost(reservation.reserved_cost), response_content=None,
                                error_code=reservation.error_code or exc.code,
                                completed_reading=self._recording_clock(),
                            )
                            self._record_store.put_attempt_result(attempt_result)
                        else:
                            # The provider must seal both known-unsent states.
                            # If an unexpected state remains, do not dispatch a
                            # fallback or invent a durable outcome.
                            raise TeamRoleRouterError("ROLE_ATTEMPT_OUTCOME_UNCERTAIN") from None
                        latest = self._load_request(role_id, request_id, messages, response_format)
                        self._finish_chain(request, latest["attempts"])
                        raise TeamRoleRouterError(exc.code) from None
                    if exc.code in {
                        "REQUEST_IN_PROGRESS", "GRANT_REVOKED", "GRANT_BINDING_MISMATCH",
                        "PREPARED_BODY_DIGEST_MISMATCH",
                    }:
                        raise TeamRoleRouterError(exc.code) from exc
                    if reservation is None or reservation.status in {
                        ReservationStatus.RESERVED, ReservationStatus.DISPATCHED,
                    }:
                        raise TeamRoleRouterError("ROLE_ATTEMPT_OUTCOME_UNCERTAIN") from exc
                    result_status = (
                        "INDETERMINATE" if reservation.status is ReservationStatus.INDETERMINATE else "FAILED"
                    )
                    attempt_result = self._attempt_result_value(
                        request, start, result_status, previous_reason,
                        response_reported_model=None, response_model_source="UNKNOWN",
                        response_model_verified=False, input_tokens=None, output_tokens=0,
                        reserved_cost=_recorded_reserved_cost(reservation.reserved_cost), response_content=None,
                        error_code=reservation.error_code or exc.code, completed_reading=self._recording_clock(),
                    )
                    self._record_store.put_attempt_result(attempt_result)
                    previous_reason = attempt_result["error_code"]
                    latest = self._load_request(role_id, request_id, messages, response_format)
                    if exc.code in _NO_FALLBACK_ERRORS:
                        self._finish_chain(request, latest["attempts"])
                        raise TeamRoleRouterError(exc.code) from exc
                    continue
                except Exception as exc:
                    code = getattr(exc, "code", None)
                    if type(code) is str and code.startswith("PAPER_MODEL_CREDENTIAL_BINDING_"):
                        self._persist_pre_dispatch_failure(request, start, previous_reason, code)
                        latest = self._load_request(role_id, request_id, messages, response_format)
                        self._finish_chain(request, latest["attempts"])
                        raise TeamRoleRouterError(code) from None
                    raise TeamRoleRouterError("ROLE_ATTEMPT_OUTCOME_UNCERTAIN") from exc

                if (envelope.body_digest != start["body_digest"]
                        or envelope.receipt.request_id != attempt_id):
                    raise TeamRoleRouterError("ROLE_PROVIDER_RECEIPT_BINDING_MISMATCH")
                actual_tokens = envelope.input_tokens
                bounded_route = preflight_row["status"] == "BOUNDED"
                actual_output_tokens = envelope.receipt.output_tokens
                context_limit = route["capacity"]["context_tokens"]
                actual_capacity_exceeded = (
                    bounded_route and context_limit is not None
                    and actual_tokens is not None
                    and actual_tokens + actual_output_tokens > context_limit
                )
                if actual_capacity_exceeded:
                    attempt_result = self._attempt_result_value(
                        request, start, "FAILED", previous_reason,
                        response_reported_model=None, response_model_source="UNKNOWN",
                        response_model_verified=False, input_tokens=actual_tokens,
                        output_tokens=actual_output_tokens,
                        reserved_cost=_recorded_reserved_cost(envelope.receipt.reserved_cost), response_content=None,
                        error_code="ACTUAL_CONTEXT_CAPACITY_EXCEEDED",
                        completed_reading=self._recording_clock(),
                    )
                    self._record_store.put_attempt_result(attempt_result)
                    latest = self._load_request(role_id, request_id, messages, response_format)
                    self._finish_chain(request, latest["attempts"])
                    raise TeamRoleRouterError("ACTUAL_CONTEXT_CAPACITY_EXCEEDED")
                if not bounded_route and actual_tokens is not None and actual_tokens > preflight_row["input_tokens"]:
                    attempt_result = self._attempt_result_value(
                        request, start, "FAILED", previous_reason,
                        response_reported_model=None, response_model_source="UNKNOWN",
                        response_model_verified=False, input_tokens=None, output_tokens=0,
                        reserved_cost=_recorded_reserved_cost(envelope.receipt.reserved_cost), response_content=None,
                        error_code="ACTUAL_INPUT_TOKENS_EXCEED_PREFLIGHT",
                        completed_reading=self._recording_clock(),
                    )
                    self._record_store.put_attempt_result(attempt_result)
                    latest = self._load_request(role_id, request_id, messages, response_format)
                    self._finish_chain(request, latest["attempts"])
                    raise TeamRoleRouterError("ACTUAL_INPUT_TOKENS_EXCEED_PREFLIGHT")
                valid_output = self._role_output_is_valid(envelope.receipt.content, validate_output)
                result = self._attempt_result_value(
                    request, start, "SUCCEEDED" if valid_output else "FAILED", previous_reason,
                    response_reported_model=envelope.response_reported_model,
                    response_model_source=envelope.response_model_source,
                    response_model_verified=envelope.response_model_verified,
                    input_tokens=envelope.input_tokens, output_tokens=envelope.receipt.output_tokens,
                    reserved_cost=_recorded_reserved_cost(envelope.receipt.reserved_cost),
                    response_content=envelope.receipt.content if valid_output else None,
                    error_code=None if valid_output else ROLE_OUTPUT_INVALID,
                    completed_reading=self._recording_clock(deadline_monotonic=route_deadline),
                )
                self._record_store.put_attempt_result(result)
                if not valid_output:
                    # The raw response remains the original paid BudgetStore
                    # receipt. No invalid content becomes a team selection.
                    latest = self._load_request(role_id, request_id, messages, response_format)
                    self._finish_chain(request, latest["attempts"])
                    raise TeamRoleRouterError(ROLE_OUTPUT_INVALID)
                self._write_terminal_success(request, start, result)
                latest = self._load_request(role_id, request_id, messages, response_format)
                return self._completion_from_journal(latest, replay=False)
            finally:
                semaphore.release()

        latest = self._load_request(role_id, request_id, messages, response_format)
        self._finish_chain(request, latest["attempts"])
        latest = self._load_request(role_id, request_id, messages, response_format)
        if self._on_configured_routes_exhausted is not None and self._all_qualified_routes_failed(latest):
            try:
                self._on_configured_routes_exhausted(role_id, request_id)
            except Exception:
                # Discovery is an optional extension after the original
                # configured chain is durably exhausted. It must not replace
                # or reinterpret that chain's terminal failure.
                pass
        raise TeamRoleRouterError("ROLE_ATTEMPTS_EXHAUSTED")

    @staticmethod
    def _all_qualified_routes_failed(request_entry: Mapping[str, Any]) -> bool:
        request = request_entry.get("request")
        result = request_entry.get("result")
        attempts = request_entry.get("attempts")
        if (
            not isinstance(request, Mapping)
            or not isinstance(result, Mapping)
            or result.get("status") != "FAILED"
            or not isinstance(attempts, (tuple, list))
        ):
            return False
        preflight = request.get("preflight")
        rows = preflight.get("routes") if isinstance(preflight, Mapping) else None
        if not isinstance(rows, (tuple, list)) or not rows:
            return False
        eligible = {
            index for index, row in enumerate(rows)
            if isinstance(row, Mapping) and row.get("status") in {"QUALIFIED", "BOUNDED"}
        }
        if not eligible:
            return False
        durable_failures = {}
        for attempt in attempts:
            if not isinstance(attempt, Mapping):
                return False
            start = attempt.get("start")
            outcome = attempt.get("result")
            if not isinstance(start, Mapping) or not isinstance(outcome, Mapping):
                return False
            index = start.get("route_index")
            if type(index) is not int or index not in eligible or outcome.get("status") != "FAILED":
                return False
            durable_failures[index] = True
        return set(durable_failures) == eligible

    @staticmethod
    def _service_model(route: Mapping[str, Any]) -> tuple[str, str, str, str]:
        return (
            route["provider_id"], route["public_connection_digest"],
            route["protocol"], route["requested_model_id"],
        )

    def _check_clock(
        self, *, require_unexpired: bool, recording_deadline: float | None = None,
    ) -> ClockReading:
        with self._clock_reading_lock:
            reader = self._record_model_response_clock if recording_deadline is not None else None
            if reader is None:
                try:
                    ready = self._clock_ready()
                except Exception as exc:
                    raise TeamRoleRouterError("TRUSTED_CLOCK_NOT_READY") from exc
                if ready is not True:
                    raise TeamRoleRouterError("TRUSTED_CLOCK_NOT_READY")
            try:
                reading = self._clock() if reader is None else reader(recording_deadline)
            except Exception as exc:
                if reader is not None and getattr(exc, "code", None) == "REQUEST_TIMEOUT_BUDGET_EXHAUSTED":
                    raise TeamRoleRouterError("REQUEST_TIMEOUT_BUDGET_EXHAUSTED") from exc
                raise TeamRoleRouterError("TRUSTED_CLOCK_NOT_READY") from exc
            if (not isinstance(reading, ClockReading) or not isinstance(reading.lower, datetime)
                    or not isinstance(reading.upper, datetime) or reading.lower.tzinfo is None
                    or reading.upper.tzinfo is None or not isinstance(reading.origin, str)
                    or not reading.origin.strip()):
                raise TeamRoleRouterError("TRUSTED_CLOCK_READING_INVALID")
            try:
                lower = reading.lower.astimezone(timezone.utc)
                upper = reading.upper.astimezone(timezone.utc)
            except (OverflowError, TypeError, ValueError):
                raise TeamRoleRouterError("TRUSTED_CLOCK_READING_INVALID") from None
            if lower > upper:
                raise TeamRoleRouterError("TRUSTED_CLOCK_READING_INVALID")
            previous = self._last_clock_bounds
            if previous is not None and (lower < previous[0] or upper < previous[1]):
                raise TeamRoleRouterError("TRUSTED_CLOCK_READING_ROLLBACK")
            self._last_clock_bounds = (lower, upper)
        created = datetime.fromisoformat(self._binding["created_at"]).astimezone(timezone.utc)
        expires = datetime.fromisoformat(self._binding["expires_at"]).astimezone(timezone.utc)
        if lower < created:
            raise TeamRoleRouterError("TEAM_BINDING_NOT_YET_VALID")
        if require_unexpired and upper >= expires:
            raise TeamRoleRouterError("TEAM_BINDING_EXPIRED")
        return reading

    def _recording_clock(self, *, deadline_monotonic: float | None = None) -> ClockReading:
        return self._check_clock(require_unexpired=False, recording_deadline=deadline_monotonic)

    def _load_request(
        self, role_id: str, request_id: str, messages: list[dict[str, Any]], response_format: dict[str, Any],
    ) -> dict[str, Any]:
        expected_digest = digest({"messages": messages, "response_format": response_format})
        rows = self._record_store.list_requests(self._binding["run_id"])
        entry = next((row for row in rows if row["request"].get("request_id") == request_id), None)
        if entry is None:
            raise TeamRoleRouterError("TEAM_REQUEST_NOT_DURABLE")
        request = entry["request"]
        if (
            request.get("record_schema") != _REQUEST_SCHEMA
            or request.get("run_id") != self._binding["run_id"]
            or request.get("task_id") != self._binding["task_id"]
            or request.get("binding_hash") != self._binding["binding_hash"]
            or request.get("role_id") != role_id
            or request.get("input_digest") != expected_digest
            or request.get("messages") != messages
            or request.get("response_format") != response_format
        ):
            raise TeamRoleRouterError("TEAM_REQUEST_BINDING_MISMATCH")
        try:
            validate_role_capacity_preflight(
                request["preflight"], binding=self._binding, role_id=role_id,
                request_id=request_id, messages=messages, response_format=response_format,
            )
        except (TeamBindingError, KeyError, TypeError) as exc:
            raise TeamRoleRouterError("ROLE_CAPACITY_PREFLIGHT_INVALID") from exc
        return entry

    @staticmethod
    def _role_output_is_valid(
        content: str, validate_output: Callable[[str], bool] | None,
    ) -> bool:
        if validate_output is None:
            return True
        try:
            accepted = validate_output(content)
        except Exception:
            # A code or exception message from validation is not provider
            # evidence and must not be journaled or open a fallback route.
            raise TeamRoleRouterError(ROLE_OUTPUT_VALIDATION_UNAVAILABLE) from None
        if type(accepted) is not bool:
            raise TeamRoleRouterError(ROLE_OUTPUT_VALIDATION_UNAVAILABLE)
        return accepted

    def _reconcile_durable_attempts(
        self, entry: Mapping[str, Any], validate_output: Callable[[str], bool] | None,
    ) -> None:
        request = entry["request"]
        if entry["result"] is not None:
            return
        for item in entry["attempts"]:
            start = item["start"]
            result = item["result"]
            if result is not None:
                continue
            client = self._clients.get(start["route_digest"])
            if client is None or start.get("record_schema") not in {_START_SCHEMA_V2, _START_SCHEMA}:
                raise TeamRoleRouterError("REQUEST_IN_PROGRESS")
            reservation = client.reservation(start["attempt_id"])
            if reservation is None or reservation.status in {
                ReservationStatus.RESERVED, ReservationStatus.DISPATCHED,
            }:
                raise TeamRoleRouterError("REQUEST_IN_PROGRESS")
            now = self._recording_clock()
            if reservation.status is ReservationStatus.SUCCEEDED:
                # BudgetStore owns this success. Re-read only the cached result;
                # metadata unavailable from its old row remains UNKNOWN.
                body_digest = start.get("body_digest")
                if not isinstance(body_digest, str) or not _SHA256.fullmatch(body_digest):
                    raise TeamRoleRouterError("REQUEST_IN_PROGRESS")
                envelope = client.complete_with_metadata(
                    start["attempt_id"], request["messages"], response_format=request["response_format"],
                    expected_body_digest=body_digest,
                )
                if (not envelope.receipt.cached or envelope.body_digest != body_digest
                        or envelope.receipt.request_id != start["attempt_id"]):
                    raise TeamRoleRouterError("BUDGET_RECEIPT_REPLAY_INVALID")
                valid_output = self._role_output_is_valid(envelope.receipt.content, validate_output)
                value = self._attempt_result_value(
                    request, start, "SUCCEEDED" if valid_output else "FAILED",
                    self._prior_failure_reason(entry, start["route_index"]),
                    response_reported_model=None, response_model_source="UNKNOWN",
                    response_model_verified=False, input_tokens=None,
                    output_tokens=envelope.receipt.output_tokens,
                    reserved_cost=_recorded_reserved_cost(envelope.receipt.reserved_cost),
                    response_content=envelope.receipt.content if valid_output else None,
                    error_code=None if valid_output else ROLE_OUTPUT_INVALID,
                    completed_reading=now,
                )
                self._record_store.put_attempt_result(value)
                if valid_output:
                    self._write_terminal_success(request, start, value)
                return
            if reservation.status in {ReservationStatus.FAILED, ReservationStatus.INDETERMINATE}:
                status = "INDETERMINATE" if reservation.status is ReservationStatus.INDETERMINATE else "FAILED"
                value = self._attempt_result_value(
                    request, start, status, self._prior_failure_reason(entry, start["route_index"]),
                    response_reported_model=None, response_model_source="UNKNOWN",
                    response_model_verified=False, input_tokens=None, output_tokens=0,
                    reserved_cost=_recorded_reserved_cost(reservation.reserved_cost), response_content=None,
                    error_code=reservation.error_code or "ATTEMPT_TERMINAL_UNKNOWN",
                    completed_reading=now,
                )
                self._record_store.put_attempt_result(value)
                if value["error_code"] in {"GRANT_REVOKED", "GRANT_BINDING_MISMATCH"}:
                    return

    @staticmethod
    def _prior_failure_reason(entry: Mapping[str, Any], route_index: int) -> str | None:
        for item in entry["attempts"]:
            if item["start"]["route_index"] == route_index - 1 and item["result"] is not None:
                return item["result"].get("error_code")
        return None

    def _attempt_result_value(
        self,
        request: Mapping[str, Any],
        start: Mapping[str, Any],
        status: str,
        fallback_reason: str | None,
        *,
        response_reported_model: str | None,
        response_model_source: str,
        response_model_verified: bool,
        input_tokens: int | None,
        output_tokens: int,
        reserved_cost: str,
        response_content: str | None,
        error_code: str | None,
        completed_reading: ClockReading,
    ) -> dict[str, Any]:
        return {
            "record_schema": _RESULT_SCHEMA,
            "attempt_id": start["attempt_id"],
            "request_id": request["request_id"],
            "run_id": request["run_id"],
            "task_id": request["task_id"],
            "binding_hash": request["binding_hash"],
            "role_id": request["role_id"],
            "route_index": start["route_index"],
            "route_digest": start["route_digest"],
            "status": status,
            "fallback_reason": fallback_reason,
            "response_reported_model": response_reported_model,
            "response_model_source": response_model_source,
            "response_model_verified": response_model_verified,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "reserved_cost": reserved_cost,
            "response_content": response_content,
            "response_digest": None if response_content is None else digest(response_content),
            "error_code": error_code,
            "completed_at": _instant_text(completed_reading.upper),
        }

    def _write_terminal_success(
        self, request: Mapping[str, Any], start: Mapping[str, Any], result: Mapping[str, Any],
    ) -> None:
        self._record_store.put_request_result({
            "record_schema": _TERMINAL_SCHEMA,
            "request_id": request["request_id"],
            "run_id": request["run_id"],
            "task_id": request["task_id"],
            "binding_hash": request["binding_hash"],
            "role_id": request["role_id"],
            "status": "SUCCEEDED",
            "selected_attempt_id": start["attempt_id"],
            "response_content": result["response_content"],
            "response_digest": result["response_digest"],
            "error_code": None,
            "completed_at": result["completed_at"],
        })

    def _finish_chain(self, request: Mapping[str, Any], attempts: Sequence[Mapping[str, Any]]) -> None:
        if not attempts or any(item["result"] is None for item in attempts):
            return
        results = [item["result"] for item in attempts]
        if any(row["status"] == "SUCCEEDED" for row in results):
            return
        status = "INDETERMINATE" if results[-1]["status"] == "INDETERMINATE" else "FAILED"
        error_code = results[-1]["error_code"] or "ROLE_ATTEMPTS_EXHAUSTED"
        if (error_code == ROLE_OUTPUT_INVALID
                and any(row["status"] == "INDETERMINATE" for row in results)):
            # This mixed chain cannot be closed as FAILED in the existing
            # journal. Preserve both outcomes; the semantic rejection still
            # prevents a new send on recovery, without rewriting unknown facts.
            return
        self._record_store.put_request_result({
            "record_schema": _TERMINAL_SCHEMA,
            "request_id": request["request_id"],
            "run_id": request["run_id"],
            "task_id": request["task_id"],
            "binding_hash": request["binding_hash"],
            "role_id": request["role_id"],
            "status": status,
            "selected_attempt_id": None,
            "response_content": None,
            "response_digest": None,
            "error_code": error_code,
            "completed_at": results[-1]["completed_at"],
        })

    def _replay_terminal_result(
        self, entry: Mapping[str, Any], validate_output: Callable[[str], bool] | None,
    ):
        terminal = entry["result"]
        if terminal["status"] == "SUCCEEDED":
            return self._completion_from_journal(entry, replay=True, validate_output=validate_output)
        if terminal["error_code"] == ROLE_OUTPUT_INVALID:
            raise TeamRoleRouterError(ROLE_OUTPUT_INVALID)
        raise TeamRoleRouterError("ROLE_REQUEST_ALREADY_TERMINAL")

    def _completion_from_journal(
        self, entry: Mapping[str, Any], *, replay: bool,
        validate_output: Callable[[str], bool] | None = None,
    ):
        terminal = entry["result"]
        if terminal is None or terminal["status"] != "SUCCEEDED":
            raise TeamRoleRouterError("TEAM_REQUEST_SUCCESS_MISSING")
        selected = terminal["selected_attempt_id"]
        item = next((row for row in entry["attempts"] if row["start"]["attempt_id"] == selected), None)
        if item is None or item["result"] is None or item["result"]["status"] != "SUCCEEDED":
            raise TeamRoleRouterError("TEAM_REQUEST_SELECTED_ATTEMPT_MISSING")
        start, result = item["start"], item["result"]
        if not self._role_output_is_valid(result["response_content"], validate_output):
            raise TeamRoleRouterError(ROLE_OUTPUT_INVALID)
        client = self._clients.get(start["route_digest"])
        if client is None:
            raise TeamRoleRouterError("TEAM_REQUEST_SELECTED_ROUTE_UNKNOWN")
        raw_reserved_cost = result.get("reserved_cost")
        if raw_reserved_cost is None or raw_reserved_cost == "UNKNOWN":
            reserved_cost = None
        else:
            try:
                reserved_cost = Decimal(raw_reserved_cost)
            except (InvalidOperation, TypeError) as exc:
                raise TeamRoleRouterError("TEAM_REQUEST_SELECTED_COST_INVALID") from exc
        receipt = ModelCompletion(
            selected,
            result["response_content"],
            result["output_tokens"],
            reserved_cost,
            client.evidence_origin,
            client.model_location,
            start["provider_id"],
            start["requested_model_id"],
            replay,
        )
        attempts = tuple(self._team_attempt(row) for row in entry["attempts"] if row["result"] is not None)
        from aq_next.research.team import TeamRoleCompletion

        return TeamRoleCompletion(
            receipt=receipt,
            attempts=attempts,
            selected_attempt_id=selected,
            logical_request_id=entry["request"]["request_id"],
        )

    @staticmethod
    def _team_attempt(item: Mapping[str, Any]):
        from aq_next.research.team import TeamRoleAttempt

        start, result = item["start"], item["result"]
        if result is None:
            raise TeamRoleRouterError("TEAM_ATTEMPT_RESULT_MISSING")
        return TeamRoleAttempt(
            attempt_id=start["attempt_id"],
            route_index=start["route_index"],
            route_digest=start["route_digest"],
            provider_id=start["provider_id"],
            requested_model_id=start["requested_model_id"],
            status=result["status"],
            fallback_reason=result["fallback_reason"],
            response_reported_model=result["response_reported_model"],
            response_model_source=result["response_model_source"],
            response_model_verified=result["response_model_verified"],
            input_tokens=result["input_tokens"],
            output_tokens=result["output_tokens"],
            reserved_cost=result["reserved_cost"],
            response_content=result["response_content"],
            error_code=result["error_code"],
            created_at=start["created_at"],
            completed_at=result["completed_at"],
        )

    def _handle_late_response(
        self, request: Mapping[str, Any], start: Mapping[str, Any], late: UnselectedModelResponse,
    ) -> None:
        client = self._clients[start["route_digest"]]
        reservation = client.reservation(start["attempt_id"])
        if reservation is None or reservation.status not in {
            ReservationStatus.FAILED, ReservationStatus.INDETERMINATE,
        }:
            raise TeamRoleRouterError("LATE_RESPONSE_RESERVATION_STATE_INVALID")
        entry = self._load_request(
            request["role_id"], request["request_id"], request["messages"], request["response_format"],
        )
        matching = next((row for row in entry["attempts"] if row["start"]["attempt_id"] == start["attempt_id"]), None)
        if matching is None:
            raise TeamRoleRouterError("LATE_RESPONSE_START_MISSING")
        if matching["result"] is None:
            status = "INDETERMINATE" if reservation.status is ReservationStatus.INDETERMINATE else "FAILED"
            attempt_result = self._attempt_result_value(
                request, start, status, self._prior_failure_reason(entry, start["route_index"]),
                response_reported_model=None, response_model_source="UNKNOWN",
                response_model_verified=False, input_tokens=None, output_tokens=0,
                reserved_cost=_recorded_reserved_cost(reservation.reserved_cost), response_content=None,
                error_code=reservation.error_code or "ATTEMPT_TERMINAL_SEALED",
                completed_reading=self._recording_clock(),
            )
            self._record_store.put_attempt_result(attempt_result)
            entry = self._load_request(
                request["role_id"], request["request_id"], request["messages"], request["response_format"],
            )
        result = next(row["result"] for row in entry["attempts"]
                      if row["start"]["attempt_id"] == start["attempt_id"])
        if result["status"] not in {"FAILED", "INDETERMINATE"}:
            raise TeamRoleRouterError("LATE_RESPONSE_ATTEMPT_NOT_TERMINAL")
        terminal = entry["result"]
        if terminal is not None and terminal.get("selected_attempt_id") == start["attempt_id"]:
            raise TeamRoleRouterError("LATE_RESPONSE_ATTEMPT_ALREADY_SELECTED")
        envelope = late.envelope
        row = {
            "record_schema": "AQN-TEAM-ROLE-LATE-RESPONSE/1",
            "request_id": request["request_id"],
            "run_id": request["run_id"],
            "task_id": request["task_id"],
            "binding_hash": request["binding_hash"],
            "role_id": request["role_id"],
            "attempt_id": start["attempt_id"],
            "route_index": start["route_index"],
            "route_digest": start["route_digest"],
            "provider_id": start["provider_id"],
            "requested_model_id": start["requested_model_id"],
            "response_content": envelope.receipt.content,
            "response_digest": digest(envelope.receipt.content),
            "response_reported_model": envelope.response_reported_model,
            "response_model_source": envelope.response_model_source,
            "response_model_verified": envelope.response_model_verified,
            "input_tokens": envelope.input_tokens,
            "output_tokens": envelope.receipt.output_tokens,
            "response_bytes": envelope.response_bytes,
            "reason": "TERMINAL_SELECTION_CLOSED" if terminal is not None else "ATTEMPT_TERMINAL_SEALED",
            "observed_at": _instant_text(self._recording_clock().upper),
        }
        row["late_id"] = digest({
            key: value for key, value in row.items() if key not in {"observed_at", "reason"}
        })
        self._record_store.put_late_response(row)

    def _persist_pre_dispatch_failure(
        self, request: Mapping[str, Any], start: Mapping[str, Any], fallback_reason: str | None, code: str,
    ) -> None:
        value = self._attempt_result_value(
            request, start, "FAILED", fallback_reason,
            response_reported_model=None, response_model_source="UNKNOWN", response_model_verified=False,
            input_tokens=None, output_tokens=0, reserved_cost="0", response_content=None,
            error_code=code, completed_reading=self._recording_clock(),
        )
        self._record_store.put_attempt_result(value)

    def _seal_prestart_news_failure(
        self,
        request: Mapping[str, Any],
        role_id: str,
        request_id: str,
        messages: list[dict[str, Any]],
        response_format: dict[str, Any],
    ) -> None:
        """Close a known-unsent role chain when a pre-START guard loses rights."""
        latest = self._load_request(role_id, request_id, messages, response_format)
        if latest["result"] is not None:
            return
        # The journal's terminal FAILED state requires a durable failed
        # attempt.  Before the first START there is no external or budget
        # fact to record, so leave the preflighted request untouched rather
        # than inventing a terminal event or trusted completion timestamp.
        if not latest["attempts"]:
            return
        if any(item["result"] is None for item in latest["attempts"]):
            raise TeamRoleRouterError("REQUEST_IN_PROGRESS")
        completed = self._recording_clock()
        self._record_store.put_request_result({
            "record_schema": _TERMINAL_SCHEMA,
            "request_id": request["request_id"],
            "run_id": request["run_id"],
            "task_id": request["task_id"],
            "binding_hash": request["binding_hash"],
            "role_id": request["role_id"],
            "status": "FAILED",
            "selected_attempt_id": None,
            "response_content": None,
            "response_digest": None,
            "error_code": "NEWS_DISPATCH_NOT_AUTHORIZED",
            "completed_at": _instant_text(completed.upper),
        })


def _instant_text(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat()


def hashlib_sha256(value: bytes) -> str:
    import hashlib

    return hashlib.sha256(value).hexdigest()


__all__ = [
    "CapacityQualification",
    "ROLE_OUTPUT_INVALID",
    "ROLE_OUTPUT_VALIDATION_UNAVAILABLE",
    "TeamRoleRouterError",
    "TrustedCapacityRegistry",
    "TrustedTeamRoleRouter",
]
