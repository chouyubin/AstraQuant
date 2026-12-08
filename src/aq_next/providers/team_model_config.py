"""Versioned, secret-free settings for five role-specific model routes.

This module describes editable settings only. It does not probe providers or
qualify capacity. Runtime bindings are built separately from these values and
the account's existing CONFIG/4 route contract.
"""

from __future__ import annotations

from collections.abc import Mapping
import math
import re
from typing import Any
from urllib.parse import urlsplit

from aq_next.providers.native_protocols import (
    ANTHROPIC_MESSAGES,
    GOOGLE_GEMINI_GENERATE_CONTENT,
)


TEAM_MODEL_CONFIG_SCHEMA = "AQN-TEAM-MODEL-CONFIG/1"
MODEL_ROLE_IDS = (
    "market_analyst",
    "fundamental_analyst",
    "news_announcement_analyst",
    "counter_reviewer",
    "synthesizer",
)
SUPPORTED_PROVIDER_TYPES = frozenset({"openai-compatible", "anthropic", "google-gemini"})
SUPPORTED_PROTOCOLS = frozenset({
    "openai-chat-completions", "openai-responses",
    ANTHROPIC_MESSAGES, GOOGLE_GEMINI_GENERATE_CONTENT,
})
SUPPORTED_DEPLOYMENTS = frozenset({"USER_CONFIGURED_LOCAL", "USER_CONFIGURED_REMOTE"})
MAX_FALLBACKS_PER_ROLE = 8

_ROLE_FIELDS = frozenset({"role_id", "override", "fallbacks"})
_TOP_FIELDS = frozenset({"schema", "roles"})
_ROUTE_FIELDS = frozenset({
    "provider_type", "base_url", "protocol", "deployment", "credential_ref", "model_id",
    "capacity_context_tokens", "capacity_context_source", "capacity_context_source_ref",
    "capacity_context_observed_at", "capacity_context_model_id",
    "manual_price_per_million_usd",
})
_ROUTE_IDENTITY_FIELDS = frozenset({
    "provider_type", "base_url", "protocol", "deployment", "credential_ref", "model_id",
})
_CAPACITY_SOURCES = frozenset({"UNKNOWN", "MANUAL_DECLARED", "PROVIDER_REPORTED"})
_REFERENCE = re.compile(r"^[A-Za-z0-9_.:/@+-]{1,512}$")
_SECRET_DIGEST = re.compile(r"^(?:[0-9a-fA-F]{40,}|sha(?:1|256|384|512)[:=].*)$")
_FALLBACK_POLICY_FIELDS = frozenset({"mode", "allowed_models", "max_price_per_million_usd"})


class TeamModelConfigError(ValueError):
    """Stable validation error for a secret-free team model settings object."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def default_team_model_config() -> dict[str, Any]:
    """Return a fresh all-inherit configuration in the frozen role order."""
    return {
        "schema": TEAM_MODEL_CONFIG_SCHEMA,
        "roles": [
            {"role_id": role_id, "override": None, "fallbacks": []}
            for role_id in MODEL_ROLE_IDS
        ],
    }


def _reference(value: object, label: str) -> str:
    if type(value) is not str:
        raise TeamModelConfigError(f"TEAM_MODEL_{label}_INVALID")
    text = value.strip()
    if (
        not text or len(text) > 512 or not _REFERENCE.fullmatch(text)
        or _SECRET_DIGEST.fullmatch(text)
        or any(ord(char) < 0x20 for char in text)
        or text.casefold().startswith(("sk-", "bearer ", "token "))
    ):
        raise TeamModelConfigError(f"TEAM_MODEL_{label}_INVALID")
    return text


def _price(value: object, label: str) -> int | float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TeamModelConfigError(f"TEAM_MODEL_{label}_INVALID")
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        raise TeamModelConfigError(f"TEAM_MODEL_{label}_INVALID") from None
    if not math.isfinite(number) or number < 0 or number > 1_000_000:
        raise TeamModelConfigError(f"TEAM_MODEL_{label}_INVALID")
    return value


def default_model_fallback_policy() -> dict[str, Any]:
    return {"mode": "AUTO", "allowed_models": [], "max_price_per_million_usd": None}


def normalize_model_fallback_policy(value: object | None) -> dict[str, Any]:
    if value is None:
        return default_model_fallback_policy()
    if type(value) is not dict or set(value) != _FALLBACK_POLICY_FIELDS:
        raise TeamModelConfigError("TEAM_MODEL_FALLBACK_POLICY_FIELDS_INVALID")
    mode = value.get("mode")
    if mode not in {"AUTO", "RESTRICTED"}:
        raise TeamModelConfigError("TEAM_MODEL_FALLBACK_MODE_INVALID")
    models = value.get("allowed_models")
    if type(models) is not list or len(models) > 64:
        raise TeamModelConfigError("TEAM_MODEL_FALLBACK_ALLOWLIST_INVALID")
    normalized_models = [_route_field("model_id", item) for item in models]
    if len(set(normalized_models)) != len(normalized_models):
        raise TeamModelConfigError("TEAM_MODEL_FALLBACK_ALLOWLIST_INVALID")
    return {
        "mode": mode,
        "allowed_models": normalized_models,
        "max_price_per_million_usd": _price(
            value.get("max_price_per_million_usd"), "MAX_FALLBACK_PRICE",
        ),
    }


def _route_field(name: str, value: object) -> str:
    if name == "provider_type":
        if type(value) is not str or value not in SUPPORTED_PROVIDER_TYPES:
            raise TeamModelConfigError("TEAM_MODEL_PROVIDER_UNSUPPORTED")
        return value
    if name == "protocol":
        if type(value) is not str or value not in SUPPORTED_PROTOCOLS:
            raise TeamModelConfigError("TEAM_MODEL_PROTOCOL_UNSUPPORTED")
        return value
    if name == "deployment":
        if type(value) is not str or value not in SUPPORTED_DEPLOYMENTS:
            raise TeamModelConfigError("TEAM_MODEL_DEPLOYMENT_UNSUPPORTED")
        return value
    if name == "credential_ref":
        return _reference(value, "CREDENTIAL_REF")
    if name == "model_id":
        return _reference(value, "MODEL_ID")
    if name == "base_url":
        if type(value) is not str:
            raise TeamModelConfigError("TEAM_MODEL_ENDPOINT_INVALID")
        endpoint = value.strip()
        try:
            parsed = urlsplit(endpoint)
            valid = (
                endpoint == value
                and len(endpoint) <= 2048
                and parsed.scheme in {"http", "https"}
                and bool(parsed.hostname)
                and parsed.username is None
                and parsed.password is None
                and not parsed.query
                and not parsed.fragment
                and not any(ord(char) < 0x20 for char in endpoint)
            )
        except (TypeError, ValueError):
            valid = False
        if not valid:
            raise TeamModelConfigError("TEAM_MODEL_ENDPOINT_INVALID")
        return endpoint
    raise TeamModelConfigError("TEAM_MODEL_ROUTE_FIELD_INVALID")


def _normalize_route(value: object, *, partial: bool) -> dict[str, Any]:
    if type(value) is not dict:
        raise TeamModelConfigError("TEAM_MODEL_ROUTE_INVALID")
    keys = set(value)
    if not keys or keys - _ROUTE_FIELDS or (not partial and not _ROUTE_IDENTITY_FIELDS.issubset(keys)):
        raise TeamModelConfigError("TEAM_MODEL_ROUTE_FIELDS_INVALID")
    normalized: dict[str, Any] = {
        name: _route_field(name, value[name])
        for name in _ROUTE_IDENTITY_FIELDS if name in value
    }
    capacity_fields = {
        "capacity_context_tokens", "capacity_context_source",
        "capacity_context_source_ref", "capacity_context_observed_at",
        "capacity_context_model_id",
    }
    present_capacity = capacity_fields & keys
    if present_capacity:
        source = value.get("capacity_context_source", "MANUAL_DECLARED")
        context = value.get("capacity_context_tokens")
        if source not in _CAPACITY_SOURCES:
            raise TeamModelConfigError("TEAM_MODEL_CAPACITY_SOURCE_INVALID")
        if source == "UNKNOWN":
            if context is not None:
                raise TeamModelConfigError("TEAM_MODEL_CAPACITY_CONTEXT_INVALID")
        elif type(context) is not int or not 1 <= context <= 10_000_000_000:
            raise TeamModelConfigError("TEAM_MODEL_CAPACITY_CONTEXT_INVALID")
        ref = value.get("capacity_context_source_ref")
        if ref is not None:
            ref = _reference(ref, "CAPACITY_SOURCE_REF")
        elif source == "MANUAL_DECLARED":
            ref = "USER_SETTINGS"
        elif source == "PROVIDER_REPORTED":
            raise TeamModelConfigError("TEAM_MODEL_CAPACITY_SOURCE_REF_INVALID")
        observed_at = value.get("capacity_context_observed_at")
        capacity_model_id = value.get("capacity_context_model_id")
        if observed_at is not None:
            if type(observed_at) is not str:
                raise TeamModelConfigError("TEAM_MODEL_CAPACITY_OBSERVED_AT_INVALID")
            try:
                from datetime import datetime
                parsed = datetime.fromisoformat(observed_at)
                if parsed.tzinfo is None or parsed.utcoffset() is None:
                    raise ValueError
                observed_at = parsed.isoformat()
            except (TypeError, ValueError, OverflowError):
                raise TeamModelConfigError("TEAM_MODEL_CAPACITY_OBSERVED_AT_INVALID") from None
        elif source != "UNKNOWN":
            # The source time is supplied by the settings owner when it saves
            # a user edit or applies an observed directory value.
            raise TeamModelConfigError("TEAM_MODEL_CAPACITY_OBSERVED_AT_INVALID")
        if source == "UNKNOWN":
            if any((context is not None, ref is not None, observed_at is not None, capacity_model_id is not None)):
                raise TeamModelConfigError("TEAM_MODEL_CAPACITY_UNKNOWN_METADATA_INVALID")
        else:
            if capacity_model_id is None and normalized.get("model_id") is not None:
                capacity_model_id = normalized["model_id"]
            if capacity_model_id is not None:
                capacity_model_id = _route_field("model_id", capacity_model_id)
        normalized.update({
            "capacity_context_tokens": context,
            "capacity_context_source": source,
            "capacity_context_source_ref": ref,
            "capacity_context_observed_at": observed_at,
            "capacity_context_model_id": capacity_model_id,
        })
    if "manual_price_per_million_usd" in keys:
        normalized["manual_price_per_million_usd"] = _price(
            value.get("manual_price_per_million_usd"), "MANUAL_PRICE",
        )
    return normalized


def normalize_team_model_config(value: object | None) -> dict[str, Any]:
    """Validate exact role order, optional inherited overrides and ordered fallbacks.

    No credential value is accepted. ``credential_ref`` is a public reference
    only; an actual protected credential must be resolved by the existing
    configured-model owner at runtime.
    """
    if value is None:
        return default_team_model_config()
    if (type(value) is not dict
            or frozenset(value) not in {_TOP_FIELDS, _TOP_FIELDS | {"fallback_policy"}}):
        raise TeamModelConfigError("TEAM_MODEL_CONFIG_FIELDS_INVALID")
    if value.get("schema") != TEAM_MODEL_CONFIG_SCHEMA:
        raise TeamModelConfigError("TEAM_MODEL_CONFIG_SCHEMA_UNSUPPORTED")
    roles = value.get("roles")
    if type(roles) is not list or len(roles) != len(MODEL_ROLE_IDS):
        raise TeamModelConfigError("TEAM_MODEL_ROLE_SET_INVALID")
    normalized_roles: list[dict[str, Any]] = []
    for index, role_id in enumerate(MODEL_ROLE_IDS):
        role = roles[index]
        if type(role) is not dict or set(role) != _ROLE_FIELDS or role.get("role_id") != role_id:
            raise TeamModelConfigError("TEAM_MODEL_ROLE_ORDER_INVALID")
        override = role.get("override")
        if override is not None:
            override = _normalize_route(override, partial=True)
        fallbacks = role.get("fallbacks")
        if type(fallbacks) is not list or len(fallbacks) > MAX_FALLBACKS_PER_ROLE:
            raise TeamModelConfigError("TEAM_MODEL_FALLBACKS_INVALID")
        normalized_fallbacks = [
            _normalize_route(route, partial=False) for route in fallbacks
        ]
        normalized_roles.append({
            "role_id": role_id,
            "override": override,
            "fallbacks": normalized_fallbacks,
        })
    result = {"schema": TEAM_MODEL_CONFIG_SCHEMA, "roles": normalized_roles}
    if "fallback_policy" in value:
        result["fallback_policy"] = normalize_model_fallback_policy(value["fallback_policy"])
    return result


def _default_route(global_config: Mapping[str, Any]) -> dict[str, Any]:
    """Use the confirmed global quick model for each role unless overridden."""
    try:
        route = {
            "provider_type": global_config["provider_type"],
            "base_url": global_config["base_url"],
            "protocol": global_config["protocol"],
            "deployment": global_config["deployment"],
            "credential_ref": global_config["api_key_ref"],
            "model_id": global_config["quick_model"],
        }
    except (KeyError, TypeError) as exc:
        raise TeamModelConfigError("TEAM_MODEL_DEFAULT_INCOMPLETE") from exc
    normalized = _normalize_route(route, partial=False)
    source = global_config.get("capacity_context_source", "UNKNOWN")
    context = global_config.get("capacity_context_tokens")
    if source not in _CAPACITY_SOURCES:
        raise TeamModelConfigError("TEAM_MODEL_CAPACITY_SOURCE_INVALID")
    if source == "UNKNOWN":
        if context is not None:
            raise TeamModelConfigError("TEAM_MODEL_CAPACITY_CONTEXT_INVALID")
    elif type(context) is not int or not 1 <= context <= 10_000_000_000:
        raise TeamModelConfigError("TEAM_MODEL_CAPACITY_CONTEXT_INVALID")
    observed_at = global_config.get("capacity_context_observed_at")
    source_ref = global_config.get("capacity_context_source_ref")
    capacity_model_id = global_config.get("capacity_context_model_id")
    if (
        source != "UNKNOWN"
        and capacity_model_id != normalized["model_id"]
    ):
        # A probed or manually declared limit belongs only to the model ID it
        # was captured against. A model edit falls back to bounded-unknown.
        source, context, observed_at, source_ref, capacity_model_id = "UNKNOWN", None, None, None, None
    if source != "UNKNOWN":
        try:
            from datetime import datetime
            parsed = datetime.fromisoformat(observed_at)
            if parsed.tzinfo is None or parsed.utcoffset() is None:
                raise ValueError
            observed_at = parsed.isoformat()
            source_ref = _reference(source_ref, "CAPACITY_SOURCE_REF")
        except (TypeError, ValueError, OverflowError):
            raise TeamModelConfigError("TEAM_MODEL_CAPACITY_OBSERVED_AT_INVALID") from None
    if source != "UNKNOWN":
        normalized.update({
            "capacity_context_tokens": context,
            "capacity_context_source": source,
            "capacity_context_source_ref": source_ref,
            "capacity_context_observed_at": observed_at,
            "capacity_context_model_id": capacity_model_id,
        })
    return normalized


def resolve_team_model_routes(
    global_config: Mapping[str, Any], team_config: object | None,
) -> list[dict[str, Any]]:
    """Apply global defaults and return ordered, complete public routes per role."""
    if not isinstance(global_config, Mapping):
        raise TeamModelConfigError("TEAM_MODEL_DEFAULT_INCOMPLETE")
    normalized = normalize_team_model_config(team_config)
    default = _default_route(global_config)
    result: list[dict[str, Any]] = []
    for role in normalized["roles"]:
        override = role["override"] or {}
        primary = {**default, **override}
        primary = _normalize_route(primary, partial=False)
        if route_identity(primary) != route_identity(default) and not (
            "capacity_context_tokens" in override
            or "capacity_context_source" in override
            or "capacity_context_model_id" in override
        ) and default.get("capacity_context_source", "UNKNOWN") != "UNKNOWN":
            primary.update({
                "capacity_context_tokens": None,
                "capacity_context_source": "UNKNOWN",
                "capacity_context_source_ref": None,
                "capacity_context_observed_at": None,
                "capacity_context_model_id": None,
            })
        if (
            primary.get("capacity_context_source", "UNKNOWN") != "UNKNOWN"
            and primary.get("capacity_context_model_id") != primary.get("model_id")
        ):
            primary.update({
                "capacity_context_tokens": None,
                "capacity_context_source": "UNKNOWN",
                "capacity_context_source_ref": None,
                "capacity_context_observed_at": None,
                "capacity_context_model_id": None,
            })
        fallbacks = [_normalize_route(route, partial=False) for route in role["fallbacks"]]
        for route in fallbacks:
            if (
                route.get("capacity_context_source", "UNKNOWN") != "UNKNOWN"
                and route.get("capacity_context_model_id") != route.get("model_id")
            ):
                route.update({
                    "capacity_context_tokens": None,
                    "capacity_context_source": "UNKNOWN",
                    "capacity_context_source_ref": None,
                    "capacity_context_observed_at": None,
                    "capacity_context_model_id": None,
                })
        # This performs only local URL/deployment checks. It does not contact
        # a provider or assert that the model, credential, or capacity works.
        route_binding_identity(primary)
        for route in fallbacks:
            route_binding_identity(route)
        identities = [route_identity(route) for route in (primary, *fallbacks)]
        if len(set(identities)) != len(identities):
            raise TeamModelConfigError("TEAM_MODEL_ROUTE_DUPLICATE")
        result.append({
            "role_id": role["role_id"],
            "primary": primary,
            "fallbacks": fallbacks,
        })
    return result


def route_identity(route: Mapping[str, Any]) -> tuple[str, ...]:
    """Canonical public route identity, excluding secrets and capability claims."""
    return (
        str(route["provider_type"]),
        str(route["base_url"]).rstrip("/"),
        str(route["protocol"]),
        str(route["deployment"]),
        str(route["credential_ref"]),
        str(route["model_id"]),
    )


def route_binding_identity(route: Mapping[str, Any]) -> dict[str, str]:
    """Translate a configured route into the existing public binding identity."""
    from aq_next.providers.configured_model import (
        configured_provider_id,
        endpoint_identity,
        public_connection_digest,
    )
    from aq_next.providers.openai_compatible import LLMProviderConfig

    try:
        provider_id = configured_provider_id(
            str(route["provider_type"]), str(route["protocol"]),
        )
        if provider_id is None:
            raise TeamModelConfigError("TEAM_MODEL_PROVIDER_PROTOCOL_MISMATCH")
        config = LLMProviderConfig(
            provider_type=str(route["provider_type"]),
            base_url=str(route["base_url"]),
            quick_model=str(route["model_id"]),
            deep_model=str(route["model_id"]),
            protocol=str(route["protocol"]),
            deployment=str(route["deployment"]),
            api_key_ref=str(route["credential_ref"]),
        )
        endpoint = endpoint_identity(config)
        return {
            "provider_id": provider_id,
            "public_connection_digest": public_connection_digest(
                provider_id=provider_id,
                endpoint=endpoint,
                protocol=config.protocol,
                deployment=config.deployment,
                credential_ref=config.api_key_ref,
            ),
            "endpoint_identity": endpoint,
            "protocol": config.protocol,
            "deployment": config.deployment,
            "credential_ref": config.api_key_ref,
            "requested_model_id": config.quick_model,
        }
    except Exception as exc:
        if isinstance(exc, TeamModelConfigError):
            raise
        raise TeamModelConfigError("TEAM_MODEL_ROUTE_NOT_READY") from exc


def team_model_status(
    global_config: Mapping[str, Any] | None,
    team_config: object | None,
) -> list[dict[str, str]]:
    """Report configuration completeness without claiming runtime readiness."""
    try:
        routes = resolve_team_model_routes(global_config or {}, team_config)
    except TeamModelConfigError as exc:
        return [
            {"role_id": role_id, "configuration": "NOT_READY", "readiness": "NOT_READY", "reason": exc.code}
            for role_id in MODEL_ROLE_IDS
        ]
    return [
        {
            "role_id": item["role_id"],
            "configuration": "CONFIGURED",
            "readiness": "NOT_READY",
            "reason": (
                "MODEL_PROVIDER_NOT_ENABLED"
                if not isinstance(global_config, Mapping) or global_config.get("enabled") is not True
                else "CALL_CAPABILITY_NOT_QUALIFIED"
            ),
        }
        for item in routes
    ]


__all__ = [
    "MAX_FALLBACKS_PER_ROLE",
    "MODEL_ROLE_IDS",
    "SUPPORTED_DEPLOYMENTS",
    "SUPPORTED_PROTOCOLS",
    "SUPPORTED_PROVIDER_TYPES",
    "TEAM_MODEL_CONFIG_SCHEMA",
    "TeamModelConfigError",
    "default_model_fallback_policy",
    "default_team_model_config",
    "normalize_model_fallback_policy",
    "normalize_team_model_config",
    "resolve_team_model_routes",
    "route_binding_identity",
    "route_identity",
    "team_model_status",
]
