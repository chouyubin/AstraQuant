"""User-selected model endpoint capability for the ordinary product path.

This is deliberately a small capability object, not a second gateway.  The
settings store owns the encrypted credential; this object only keeps the
credential in memory long enough for the account-bound budget client and Graph
adapter to use it.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from ipaddress import ip_address
import json
import math
from pathlib import Path
import sys
from threading import RLock
from time import monotonic
from typing import Any, Mapping
from urllib.parse import urlparse
import weakref

from aq_next.contracts import digest
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.openai_compatible import (
    LLMProviderConfig, MANUAL_REASONING_LEVELS, PROBED_REASONING_LEVELS, REASONING_SWITCH_VALUES,
    effective_output_tokens, mimo_token_plan_thinking,
)
from aq_next.providers.native_protocols import (
    NATIVE_PROTOCOLS,
    provider_type_for_protocol,
)
from aq_next.providers.settings import LLMSettingsStore


class ConfiguredModelError(RuntimeError):
    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code


def configured_provider_id(provider_type: object, protocol: object) -> str | None:
    """Return the canonical saved-provider identity for an exact type/protocol pair."""
    provider_ids = {
        "openai-compatible": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "anthropic": "USER_CONFIGURED_ANTHROPIC",
        "google-gemini": "USER_CONFIGURED_GOOGLE_GEMINI",
    }
    if not isinstance(provider_type, str) or not isinstance(protocol, str):
        return None
    if provider_type == "openai-compatible":
        return provider_ids[provider_type] if protocol in {
            "openai-chat-completions", "openai-responses",
        } else None
    if provider_type in {"anthropic", "google-gemini"}:
        return provider_ids[provider_type] if provider_type_for_protocol(protocol) == provider_type else None
    return None


_CREDENTIAL_BINDING_KEY = object()
_ROLE_CLIENT_BINDINGS: weakref.WeakKeyDictionary[Any, "_ModelCredentialBinding"] = weakref.WeakKeyDictionary()
_ROLE_CLIENT_BINDINGS_LOCK = RLock()


class _ModelCredentialBinding:
    """Opaque receipt tying a client to saved credentials and its usage owner."""

    __slots__ = (
        "_lease_ref", "_root_identity", "_usage_lease_ref", "_usage_root_identity",
        "_artifact_digest", "_revision", "_token",
    )

    def __init__(
        self, key, profile_lease, artifact_digest: str, revision: int,
        usage_profile_lease: ProfileLease | None = None,
    ):
        if key is not _CREDENTIAL_BINDING_KEY:
            raise TypeError("model credential bindings are issued by the settings owner")
        if type(profile_lease) is not ProfileLease:
            raise ConfiguredModelError("PAPER_MODEL_CREDENTIAL_BINDING_NOT_QUALIFIED")
        usage_lease = profile_lease if usage_profile_lease is None else usage_profile_lease
        if type(usage_lease) is not ProfileLease:
            raise ConfiguredModelError("PAPER_MODEL_CREDENTIAL_BINDING_NOT_QUALIFIED")
        if type(artifact_digest) is not str or len(artifact_digest) != 64:
            raise ConfiguredModelError("PAPER_MODEL_CREDENTIAL_BINDING_NOT_QUALIFIED")
        if type(revision) is not int or revision < 0:
            raise ConfiguredModelError("PAPER_MODEL_CREDENTIAL_BINDING_NOT_QUALIFIED")
        object.__setattr__(self, "_lease_ref", weakref.ref(profile_lease))
        object.__setattr__(self, "_root_identity", profile_lease._root_identity)
        object.__setattr__(self, "_usage_lease_ref", weakref.ref(usage_lease))
        object.__setattr__(self, "_usage_root_identity", usage_lease._root_identity)
        object.__setattr__(self, "_artifact_digest", artifact_digest)
        object.__setattr__(self, "_revision", revision)
        object.__setattr__(self, "_token", _CREDENTIAL_BINDING_KEY)

    def __setattr__(self, _name, _value):
        raise AttributeError("model credential bindings are immutable")

    def __repr__(self) -> str:
        return "<ModelCredentialBinding>"

    def __copy__(self):
        raise TypeError("model credential bindings cannot be copied")

    def __deepcopy__(self, _memo):
        raise TypeError("model credential bindings cannot be copied")

    def __reduce__(self):
        raise TypeError("model credential bindings cannot be serialized")

    def __reduce_ex__(self, _protocol):
        raise TypeError("model credential bindings cannot be serialized")


def _issue_model_credential_binding(
    profile_lease, artifact_digest: str, revision: int, *,
    usage_profile_lease: ProfileLease | None = None,
):
    return _ModelCredentialBinding(
        _CREDENTIAL_BINDING_KEY, profile_lease, artifact_digest, revision,
        usage_profile_lease,
    )


def _client_binding(client) -> _ModelCredentialBinding | None:
    with _ROLE_CLIENT_BINDINGS_LOCK:
        binding = _ROLE_CLIENT_BINDINGS.get(client)
    return binding if type(binding) is _ModelCredentialBinding else None


def _role_client_credential_binding_code(client, *, profile_lease=None) -> str | None:
    """Recheck source credentials and usage store under their exact Leases.

    The optional compatibility argument may identify either bound owner; both
    owners are always revalidated independently before the client is admitted.
    """
    binding = _client_binding(client)
    if binding is None:
        return "PAPER_MODEL_CREDENTIAL_BINDING_NOT_QUALIFIED"
    lease = binding._lease_ref()
    usage_lease = binding._usage_lease_ref()
    if (
        type(lease) is not ProfileLease
        or type(usage_lease) is not ProfileLease
        or binding._token is not _CREDENTIAL_BINDING_KEY
    ):
        return "PAPER_MODEL_CREDENTIAL_BINDING_REVOKED"
    if (
        profile_lease is not None
        and profile_lease is not lease
        and profile_lease is not usage_lease
    ):
        return "PAPER_MODEL_CREDENTIAL_BINDING_MISMATCH"
    try:
        lease.assert_owner()
        if tuple(lease._root_identity) != tuple(binding._root_identity):
            return "PAPER_MODEL_CREDENTIAL_BINDING_MISMATCH"
        usage_lease.assert_owner()
        if tuple(usage_lease._root_identity) != tuple(binding._usage_root_identity):
            return "PAPER_MODEL_CREDENTIAL_BINDING_MISMATCH"
        store = getattr(client, "budget_store", None)
        if getattr(store, "_profile_lease", None) is not usage_lease:
            return "PAPER_MODEL_CREDENTIAL_BINDING_MISMATCH"
        from aq_next.providers.settings import LLMSettingsStore

        settings = LLMSettingsStore(lease.profile_root, profile_lease=lease)
        artifact_digest, revision = settings._credential_binding_identity()
    except Exception:
        return "PAPER_MODEL_CREDENTIAL_BINDING_NOT_READY"
    if artifact_digest != binding._artifact_digest or revision != binding._revision:
        return "PAPER_MODEL_CREDENTIAL_BINDING_CHANGED"
    return None


def _has_role_client_credential_binding(client) -> bool:
    return _client_binding(client) is not None


@contextmanager
def _role_client_credential_dispatch_fence(client, *, deadline_monotonic=None):
    """Share a bounded dispatch read fence with same-Lease credential owners.

    Concurrent roles may use the same credential together. Credential writes
    wait for current attempts and prevent new attempts from entering; a queued
    route never waits beyond its original monotonic deadline.
    """
    binding = _client_binding(client)
    if binding is None:
        yield
        return
    lease = binding._lease_ref()
    if type(lease) is not ProfileLease:
        raise ConfiguredModelError("PAPER_MODEL_CREDENTIAL_BINDING_REVOKED")
    try:
        from aq_next.providers.settings import LLMSettingsStore
        from aq_next.providers.secret_store import _credential_dispatch_gate

        settings = LLMSettingsStore(lease.profile_root, profile_lease=lease)
        gate = _credential_dispatch_gate(lease)
    except Exception:
        raise ConfiguredModelError("PAPER_MODEL_CREDENTIAL_BINDING_NOT_READY") from None
    if deadline_monotonic is None:
        try:
            timeout = float(getattr(client, "timeout_seconds", 30.0))
        except (TypeError, ValueError, OverflowError):
            timeout = 30.0
        if not math.isfinite(timeout) or timeout <= 0:
            timeout = 30.0
        deadline_monotonic = monotonic() + min(timeout, 420.0)
    if (
        isinstance(deadline_monotonic, bool)
        or not isinstance(deadline_monotonic, (int, float))
        or not math.isfinite(float(deadline_monotonic))
    ):
        raise ConfiguredModelError("PAPER_MODEL_CREDENTIAL_BINDING_NOT_READY")
    try:
        lease_operation = lease.operation()
        lease_operation.__enter__()
    except Exception:
        raise ConfiguredModelError("PAPER_MODEL_CREDENTIAL_BINDING_REVOKED") from None
    try:
        try:
            acquired = gate.acquire_reader(float(deadline_monotonic))
        except Exception:
            raise ConfiguredModelError("PAPER_MODEL_CREDENTIAL_BINDING_NOT_READY") from None
        if not acquired:
            from aq_next.providers.budgeted import PreDispatchGuardRejected

            raise PreDispatchGuardRejected("REQUEST_TIMEOUT_BUDGET_EXHAUSTED")
        try:
            try:
                code = _role_client_credential_binding_code(client, profile_lease=lease)
            except Exception:
                raise ConfiguredModelError("PAPER_MODEL_CREDENTIAL_BINDING_NOT_READY") from None
            if code is not None:
                raise ConfiguredModelError(code)
            # Keep the shared credential reader through the complete provider
            # attempt. Provider/timeout/rate-limit/receipt errors pass through.
            yield
        finally:
            gate.release_reader()
    except BaseException:
        lease_operation.__exit__(*sys.exc_info())
        raise
    else:
        lease_operation.__exit__(None, None, None)


def _local_host(host: str | None) -> bool:
    if not host:
        return False
    value = host.casefold().rstrip(".")
    if value in {"localhost", "localhost.localdomain"} or value.endswith(".local"):
        return True
    try:
        parsed = ip_address(value)
    except ValueError:
        return False
    return bool(parsed.is_private or parsed.is_loopback or parsed.is_link_local)


def validate_user_endpoint(config: LLMProviderConfig) -> None:
    parsed = urlparse(config.base_url.rstrip("/"))
    if parsed.username or parsed.password or parsed.query or parsed.fragment or not parsed.hostname:
        raise ConfiguredModelError("MODEL_ENDPOINT_INVALID")
    if config.deployment == "USER_CONFIGURED_REMOTE":
        if parsed.scheme != "https":
            raise ConfiguredModelError("MODEL_REMOTE_TLS_REQUIRED")
    elif config.deployment == "USER_CONFIGURED_LOCAL":
        if parsed.scheme != "http" or not _local_host(parsed.hostname):
            raise ConfiguredModelError("MODEL_LOCAL_ENDPOINT_NOT_ALLOWED")
    else:
        raise ConfiguredModelError("MODEL_DEPLOYMENT_NOT_ENABLED")


def endpoint_identity(config: LLMProviderConfig) -> str:
    """Return the checked public base URL without a trailing slash."""
    validate_user_endpoint(config)
    raw = config.base_url.strip()
    if raw != config.base_url:
        raise ConfiguredModelError("MODEL_ENDPOINT_INVALID")
    return raw.rstrip("/")


def public_connection_digest(
    *, provider_id: str, endpoint: str, protocol: str, deployment: str, credential_ref: str | None,
) -> str:
    """Hash the public connection identity; never include credential material."""
    if not isinstance(provider_id, str) or not provider_id.strip():
        raise ConfiguredModelError("MODEL_CONNECTION_IDENTITY_INVALID")
    if not isinstance(endpoint, str) or not endpoint or not isinstance(protocol, str) or not protocol:
        raise ConfiguredModelError("MODEL_CONNECTION_IDENTITY_INVALID")
    if not isinstance(deployment, str) or not deployment:
        raise ConfiguredModelError("MODEL_CONNECTION_IDENTITY_INVALID")
    if credential_ref is not None and (not isinstance(credential_ref, str) or not credential_ref.strip()):
        raise ConfiguredModelError("MODEL_CONNECTION_IDENTITY_INVALID")
    return digest({
        "provider_id": provider_id,
        "endpoint_identity": endpoint.rstrip("/"),
        "protocol": protocol,
        "deployment": deployment,
        "credential_ref": credential_ref,
    })


@dataclass(frozen=True)
class ConfiguredModelCapability:
    config: LLMProviderConfig
    api_key: str
    provider_id: str | None = None
    _credential_binding: _ModelCredentialBinding | None = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        if self.provider_id is None:
            object.__setattr__(
                self, "provider_id",
                configured_provider_id(self.config.provider_type, self.config.protocol),
            )

    @property
    def model_location(self) -> str:
        return "REMOTE" if self.config.deployment == "USER_CONFIGURED_REMOTE" else "LOCAL"

    @property
    def model(self) -> str:
        return self.config.deep_model

    @property
    def protocol(self) -> str:
        return self.config.protocol

    def graph_connection(self) -> tuple[str, str, str]:
        validate_user_endpoint(self.config)
        if self.config.deployment == "USER_CONFIGURED_REMOTE" and not self.api_key:
            raise ConfiguredModelError("MODEL_CREDENTIAL_MISSING")
        return self.config.base_url, self.config.deep_model, self.api_key

    def create_usage_client(
        self, *, store, grant_id: str, grant_version: int, account_id: str,
        selected_model: str | None = None, selected_reasoning_effort: str | None = None,
        reported_reasoning_efforts: tuple[str, ...] | list[str] = (),
        manual_reasoning_effort: bool = False,
        temperature: float | None = None,
        request_timeout: float | None = None,
        output_cap: int | None = None,
        use_local_output_floor: bool = False,
    ):
        """Use the existing durable recorder without enforcing historical quotas."""
        from aq_next.providers.budgeted import (
            BudgetedModelClient, EvidenceOrigin, ModelLocation, ModelServiceEvidence,
        )

        validate_user_endpoint(self.config)
        if selected_model is not None and selected_model not in {self.config.quick_model, self.config.deep_model}:
            raise ConfiguredModelError("MODEL_CONFIGURATION_BINDING_MISMATCH")
        if manual_reasoning_effort and (
            selected_model is None
            or self.config.provider_type != "openai-compatible"
            or self.config.protocol not in {"openai-chat-completions", "openai-responses"}
            or selected_reasoning_effort not in MANUAL_REASONING_LEVELS
        ):
            raise ConfiguredModelError("PERSONAL_CHAT_REASONING_UNVERIFIED")
        provider_config = (
            self.config if selected_model is None else replace(self.config, quick_model=selected_model)
        )
        effort = selected_reasoning_effort or self.config.reasoning_effort
        options = None
        if effort:
            if effort not in PROBED_REASONING_LEVELS:
                raise ConfiguredModelError("PERSONAL_CHAT_REASONING_UNVERIFIED")
            if selected_reasoning_effort in REASONING_SWITCH_VALUES:
                if self.config.protocol in NATIVE_PROTOCOLS or (
                    effort not in reported_reasoning_efforts
                    and not mimo_token_plan_thinking(self.config.base_url, self.config.protocol, provider_config.quick_model)
                ):
                    raise ConfiguredModelError("PERSONAL_CHAT_REASONING_UNVERIFIED")
            if self.config.protocol not in NATIVE_PROTOCOLS:
                options = {"reasoning_effort": effort}
            elif selected_reasoning_effort:
                if effort not in reported_reasoning_efforts:
                    raise ConfiguredModelError("PERSONAL_CHAT_REASONING_UNVERIFIED")
                options = {"native_reasoning_effort": effort}
        if temperature is not None:
            options = {**(options or {}), "temperature": temperature}
        output_budget = self.config.max_output_tokens
        if use_local_output_floor:
            output_budget = effective_output_tokens(output_budget, self.config.deployment)
        grant = store.ensure_model_usage_grant(
            grant_id, grant_version, account_id,
            source_config=self.config,
            max_output_tokens=output_budget,
            max_input_bytes=self.config.max_input_bytes,
        )
        location = ModelLocation(self.model_location)
        origin = (EvidenceOrigin.USER_CONFIGURED_REMOTE if location is ModelLocation.REMOTE
                  else EvidenceOrigin.USER_CONFIGURED_LOCAL)
        return BudgetedModelClient(
            store=store, grant_id=grant_id, provider_config=provider_config,
            api_key=self.api_key or None,
            evidence=ModelServiceEvidence(origin, location, self.provider_id),
            request_worst_cost=grant.max_request_cost,
            max_output_tokens=min(output_budget, output_cap or output_budget),
            timeout_seconds=min(self.config.timeout, request_timeout or 60.0, 60.0),
            request_options=options, enforce_budget=False,
            usage_policy_source_config=self.config,
        )

    def create_role_usage_client(
        self,
        route: Mapping[str, Any],
        *,
        store,
        grant_id: str,
        grant_version: int,
        account_id: str,
        enforce_budget: bool = False,
        output_cap: int | None = None,
        usage_profile_lease: ProfileLease | None = None,
        usage_policy_source_config: Mapping[str, Any] | None = None,
    ):
        """Build one route with credential and usage owners bound independently.

        The default keeps the historical same-Lease contract. A distinct usage
        Lease is accepted only when supplied explicitly, matches the exact
        BudgetStore owner, and the capability still carries its issued
        credential-owner binding.
        """
        from aq_next.providers.budgeted import (
            BudgetKind, BudgetedModelClient, EvidenceOrigin, ModelLocation, ModelServiceEvidence,
        )

        validate_user_endpoint(self.config)
        required = {
            "provider_id", "public_connection_digest", "endpoint_identity", "protocol", "deployment",
            "credential_ref", "requested_model_id", "request_options", "capacity", "timeout_seconds",
            "concurrency_limit",
        }
        if not isinstance(route, Mapping) or set(route) != required:
            raise ConfiguredModelError("ROLE_ROUTE_INVALID")
        try:
            route = json.loads(json.dumps(
                dict(route), ensure_ascii=False, sort_keys=True,
                separators=(",", ":"), allow_nan=False,
            ))
        except (TypeError, ValueError) as exc:
            raise ConfiguredModelError("ROLE_ROUTE_INVALID") from exc
        # Keep the exact saved route, including bounded admission, bound to
        # the original grant. Dynamic directory routes use their own factory.
        from aq_next.research.team_binding import TeamBindingError, validate_team_role_route
        if isinstance(route.get("capacity"), Mapping) and "admission_mode" in route["capacity"]:
            try:
                validate_team_role_route(route)
            except TeamBindingError as exc:
                raise ConfiguredModelError("ROLE_ROUTE_INVALID") from exc
        if usage_policy_source_config is not None:
            if not isinstance(usage_policy_source_config, Mapping) or set(usage_policy_source_config) != {
                "team_role_routes",
            }:
                raise ConfiguredModelError("ROLE_ROUTE_BINDING_MISMATCH")
            try:
                usage_policy_source_config = json.loads(json.dumps(
                    dict(usage_policy_source_config), ensure_ascii=False, sort_keys=True,
                    separators=(",", ":"), allow_nan=False,
                ))
            except (TypeError, ValueError) as exc:
                raise ConfiguredModelError("ROLE_ROUTE_BINDING_MISMATCH") from exc
            routes = usage_policy_source_config.get("team_role_routes")
            if not isinstance(routes, list):
                raise ConfiguredModelError("ROLE_ROUTE_BINDING_MISMATCH")
            owner_bound = any(
                isinstance(role, Mapping)
                and (
                    role.get("primary") == route
                    or (
                        isinstance(role.get("fallbacks"), (list, tuple))
                        and any(candidate == route for candidate in role["fallbacks"])
                    )
                )
                for role in routes
            )
            if not owner_bound:
                raise ConfiguredModelError("ROLE_ROUTE_BINDING_MISMATCH")
        endpoint = endpoint_identity(self.config)
        expected_connection = public_connection_digest(
            provider_id=self.provider_id,
            endpoint=endpoint,
            protocol=self.config.protocol,
            deployment=self.config.deployment,
            credential_ref=self.config.api_key_ref,
        )
        if (
            route["provider_id"] != self.provider_id
            or route["public_connection_digest"] != expected_connection
            or route["endpoint_identity"] != endpoint
            or route["protocol"] != self.config.protocol
            or route["deployment"] != self.config.deployment
            or route["credential_ref"] != self.config.api_key_ref
            or route["requested_model_id"] not in {self.config.quick_model, self.config.deep_model}
        ):
            raise ConfiguredModelError("ROLE_ROUTE_BINDING_MISMATCH")
        if self.config.deployment == "USER_CONFIGURED_REMOTE" and not self.api_key:
            raise ConfiguredModelError("MODEL_CREDENTIAL_MISSING")
        binding = self._credential_binding
        credential_lease = None
        bound_usage_lease = None
        if usage_profile_lease is not None and binding is None:
            raise ConfiguredModelError("PAPER_MODEL_CREDENTIAL_BINDING_NOT_QUALIFIED")
        if binding is not None:
            if type(binding) is not _ModelCredentialBinding:
                raise ConfiguredModelError("PAPER_MODEL_CREDENTIAL_BINDING_MISMATCH")
            credential_lease = binding._lease_ref()
            store_lease = getattr(store, "_profile_lease", None)
            if (
                binding._token is not _CREDENTIAL_BINDING_KEY
                or type(credential_lease) is not ProfileLease
                or type(store_lease) is not ProfileLease
                or (usage_profile_lease is None and store_lease is not credential_lease)
                or (
                    usage_profile_lease is not None
                    and (
                        type(usage_profile_lease) is not ProfileLease
                        or store_lease is not usage_profile_lease
                    )
                )
            ):
                raise ConfiguredModelError("PAPER_MODEL_CREDENTIAL_BINDING_MISMATCH")
            bound_usage_lease = store_lease
            try:
                credential_lease.assert_owner()
                bound_usage_lease.assert_owner()
            except Exception as exc:
                raise ConfiguredModelError(
                    "PAPER_MODEL_CREDENTIAL_BINDING_NOT_READY"
                ) from exc
        options = route["request_options"]
        if not isinstance(options, Mapping) or set(options) - {
            "temperature", "top_p", "seed", "frequency_penalty", "presence_penalty", "reasoning_effort",
        }:
            raise ConfiguredModelError("ROLE_ROUTE_OPTIONS_INVALID")
        try:
            normalized_options = json.loads(json.dumps(
                dict(options), ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
            ))
        except (TypeError, ValueError) as exc:
            raise ConfiguredModelError("ROLE_ROUTE_OPTIONS_INVALID") from exc
        if not isinstance(normalized_options, dict):
            raise ConfiguredModelError("ROLE_ROUTE_OPTIONS_INVALID")
        if "reasoning_effort" in normalized_options and normalized_options["reasoning_effort"] not in {
            "minimal", "low", "medium", "high",
        }:
            raise ConfiguredModelError("ROLE_ROUTE_OPTIONS_INVALID")
        capacity = route["capacity"]
        # Extended capacity was checked by the shared route schema above;
        # retain the historical shape contract for unchanged legacy routes.
        if not isinstance(capacity, Mapping) or not {
            "context_tokens", "output_tokens", "max_input_bytes", "max_response_bytes",
            "capacity_basis", "token_count_method",
        } <= set(capacity) or set(capacity) - {
            "context_tokens", "output_tokens", "max_input_bytes", "max_response_bytes",
            "capacity_basis", "token_count_method", "admission_mode",
        }:
            raise ConfiguredModelError("ROLE_ROUTE_CAPACITY_INVALID")
        output_tokens = capacity.get("output_tokens")
        input_bytes = capacity.get("max_input_bytes")
        response_bytes = capacity.get("max_response_bytes")
        if any(type(value) is not int or value < 1 for value in (output_tokens, input_bytes, response_bytes)):
            raise ConfiguredModelError("ROLE_ROUTE_CAPACITY_INVALID")
        if output_cap is not None:
            if type(output_cap) is not int or output_cap < 1:
                raise ConfiguredModelError("ROLE_ROUTE_CAPACITY_INVALID")
            output_tokens = min(output_cap, output_tokens)
        timeout = route["timeout_seconds"]
        if (isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not math.isfinite(float(timeout))
                or timeout <= 0 or timeout > 420):
            raise ConfiguredModelError("ROLE_ROUTE_TIMEOUT_INVALID")
        if type(route["concurrency_limit"]) is not int or route["concurrency_limit"] < 1:
            raise ConfiguredModelError("ROLE_ROUTE_CONCURRENCY_INVALID")

        grant = store.grant(grant_id)
        if (grant.kind is not BudgetKind.MODEL or grant.grant_version != grant_version
                or grant.account_id != account_id):
            raise ConfiguredModelError("ROLE_USAGE_GRANT_BINDING_MISMATCH")
        store.assert_active(grant_id)
        route_config = replace(
            self.config,
            quick_model=route["requested_model_id"],
            max_output_tokens=output_tokens,
            max_input_bytes=input_bytes,
        )
        location = ModelLocation(self.model_location)
        origin = (EvidenceOrigin.USER_CONFIGURED_REMOTE if location is ModelLocation.REMOTE
                  else EvidenceOrigin.USER_CONFIGURED_LOCAL)
        client = BudgetedModelClient(
            store=store,
            grant_id=grant_id,
            provider_config=route_config,
            api_key=self.api_key or None,
            evidence=ModelServiceEvidence(origin, location, self.provider_id),
            request_worst_cost=grant.max_request_cost,
            max_output_tokens=output_tokens,
            timeout_seconds=float(timeout),
            max_response_bytes=response_bytes,
            request_options=normalized_options,
            enforce_budget=enforce_budget,
            usage_policy_source_config=usage_policy_source_config,
        )
        if binding is not None:
            client_binding = _issue_model_credential_binding(
                credential_lease,
                binding._artifact_digest,
                binding._revision,
                usage_profile_lease=bound_usage_lease,
            )
            with _ROLE_CLIENT_BINDINGS_LOCK:
                _ROLE_CLIENT_BINDINGS[client] = client_binding
        return client


def run_configured_inference_test(
    profile: str | Path,
    *,
    profile_lease: ProfileLease,
    config: LLMProviderConfig,
    api_key: str,
    request_id: str,
    model: str,
) -> str:
    """Record explicit settings inference through the same product client.

    Settings tests keep one account and immutable grant across capacity changes,
    preserving usage, request receipts and revocation. Current saved service
    settings provide the per-request input/output limits.
    """
    from dataclasses import replace
    from aq_next.providers.budgeted import BudgetStore

    if not config.enabled:
        raise ConfiguredModelError("MODEL_NOT_ENABLED")
    capability = ConfiguredModelCapability(
        replace(config, quick_model=model), api_key,
    )
    client = capability.create_usage_client(
        store=BudgetStore(
            Path(profile) / "model-budget.sqlite3", profile_lease=profile_lease,
        ),
        grant_id="settings-model@1", grant_version=1,
        account_id="settings-model-account",
    )
    result = client.complete(request_id, [{"role": "user", "content": "Reply with the single word READY."}])
    return result.content


def load_configured_model(
    profile: str | Path,
    *,
    expected_model: str,
    profile_lease: ProfileLease,
) -> ConfiguredModelCapability:
    store = LLMSettingsStore(profile, profile_lease=profile_lease)
    try:
        config, api_key, artifact_digest, revision = store._connection_settings_with_credential_binding()
    except Exception as exc:
        raise ConfiguredModelError("MODEL_SETTINGS_UNAVAILABLE") from exc
    if config.provider_type not in {
        "openai-compatible", "anthropic", "google-gemini",
    }:
        raise ConfiguredModelError("MODEL_PROVIDER_NOT_CONFIGURED")
    validate_user_endpoint(config)
    if expected_model not in {config.quick_model, config.deep_model}:
        raise ConfiguredModelError("MODEL_CONFIGURATION_BINDING_MISMATCH")
    if config.deployment == "USER_CONFIGURED_REMOTE" and not api_key:
        raise ConfiguredModelError("MODEL_CREDENTIAL_MISSING")
    binding = _issue_model_credential_binding(profile_lease, artifact_digest, revision)
    return ConfiguredModelCapability(config=config, api_key=api_key, _credential_binding=binding)


__all__ = [
    "ConfiguredModelCapability",
    "ConfiguredModelError",
    "configured_provider_id",
    "endpoint_identity",
    "load_configured_model",
    "public_connection_digest",
    "run_configured_inference_test",
    "validate_user_endpoint",
]
