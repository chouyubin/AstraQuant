"""Public, immutable bindings for the version-2 research team.

The binding deliberately contains only public configuration identities.  It
must never carry credentials or digests of credential material.  Provider
capabilities supplied by a trusted caller are recorded here so a later
recovery can identify the approved route without rereading mutable settings.
"""

from __future__ import annotations

from datetime import datetime
import json
import math
import re
from typing import Any, Mapping
from urllib.parse import urlsplit

from aq_next.contracts import digest
from aq_next.providers.native_protocols import (
    ANTHROPIC_MESSAGES,
    GOOGLE_GEMINI_GENERATE_CONTENT,
    build_native_request_body,
)


_NATIVE_ROUTE_PROVIDER_IDS = {
    ANTHROPIC_MESSAGES: "USER_CONFIGURED_ANTHROPIC",
    GOOGLE_GEMINI_GENERATE_CONTENT: "USER_CONFIGURED_GOOGLE_GEMINI",
}


BINDING_SCHEMA_ID = "AQN-TEAM-RESEARCH-BINDING/2"
BINDING_SCHEMA_ID_V3 = "AQN-TEAM-RESEARCH-BINDING/3"
ROLE_SPEC_VERSION = "research-team-roles@2"
MODEL_ROLE_IDS = (
    "market_analyst",
    "fundamental_analyst",
    "news_announcement_analyst",
    "counter_reviewer",
    "synthesizer",
)
MARKET_PAPER_STRATEGY = "market-paper@1"
MARKET_PAPER_ROLES = ("market_analyst", "counter_reviewer", "synthesizer")
MARKET_PAPER_EVIDENCE_KINDS = frozenset({
    "INSTRUMENT", "RAW_PRICE", "RESEARCH_PRICE", "CALENDAR", "POSITION_STATE",
})
ROLE_DEPENDENCIES = {
    "market_analyst": ("evidence_service",),
    "fundamental_analyst": ("evidence_service",),
    "news_announcement_analyst": ("evidence_service",),
    "counter_reviewer": (
        "market_analyst", "fundamental_analyst", "news_announcement_analyst",
    ),
    "synthesizer": (
        "market_analyst", "fundamental_analyst", "news_announcement_analyst", "counter_reviewer",
    ),
}

_BASE_FIELDS = frozenset({
    "schema_id", "run_id", "task_id", "task_payload_digest", "snapshot_id",
    "snapshot_hash", "evidence_digest", "account_id", "profile_id",
    "account_profile_binding_id", "strategy_version", "preset_id",
    "preset_version", "preset_digest", "preset_qualification", "created_at",
    "expires_at", "role_spec_version", "roles", "usage_grant",
})
_PRESET_ACTIVATION_FIELDS = frozenset({
    "scheduler_task_key", "activation_task_key", "activation_command_key",
    "schedule_id", "manifest_version", "scheduled_for", "activation_generation",
    "configuration_digest", "qualification_report_digest", "request_digest",
})
_BASE_FIELDS_V3 = _BASE_FIELDS | _PRESET_ACTIVATION_FIELDS
_TOP_FIELDS = _BASE_FIELDS | {"binding_hash"}
_TOP_FIELDS_V3 = _BASE_FIELDS_V3 | {"binding_hash"}
_ROLE_FIELDS = frozenset({
    "role_id", "order", "depends_on", "prompt_digest",
    "response_schema_digest", "primary", "fallbacks",
})
_ROUTE_FIELDS = frozenset({
    "provider_id", "public_connection_digest", "endpoint_identity", "protocol",
    "deployment", "credential_ref", "requested_model_id", "request_options",
    "capacity", "timeout_seconds", "concurrency_limit",
})
_OPTIONAL_ROUTE_FIELDS = frozenset({"selection_evidence"})
_CAPACITY_FIELDS = frozenset({
    "context_tokens", "output_tokens", "max_input_bytes", "max_response_bytes",
    "capacity_basis", "token_count_method",
})
_BOUNDED_CAPACITY_FIELDS = frozenset({"admission_mode"})
_BASIS_FIELDS = frozenset({"kind", "source_ref", "observed_at"})
_TOKEN_METHOD_FIELDS = frozenset({"method_id", "source_ref"})
_USAGE_GRANT_FIELDS = frozenset({"grant_id", "version", "account_id"})
_REQUEST_OPTIONS = frozenset({
    "temperature", "top_p", "seed", "frequency_penalty", "presence_penalty",
    "reasoning_effort",
})
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_REFERENCE_RE = re.compile(r"^[A-Za-z0-9_.:/@+-]{1,512}$")
_SECRET_DIGEST_RE = re.compile(r"^(?:[0-9a-fA-F]{40,}|sha(?:1|256|384|512)[:=].*)$")
CAPACITY_PREFLIGHT_SCHEMA_ID = "AQN-TEAM-ROLE-CAPACITY-PREFLIGHT/1"


class TeamBindingError(ValueError):
    """A stable failure for malformed or inconsistent public bindings."""


def _fail(reason: str) -> None:
    raise TeamBindingError(f"TEAM_BINDING_INVALID:{reason}")


def _object(value: Any, expected: frozenset[str], label: str, *, optional: frozenset[str] = frozenset()) -> dict:
    if not isinstance(value, Mapping):
        _fail(f"{label}_TYPE")
    keys = set(value)
    if not expected.issubset(keys) or keys - expected - optional:
        _fail(f"{label}_FIELDS")
    return dict(value)


def _text(value: Any, label: str, *, maximum: int = 512) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > maximum:
        _fail(f"{label}_INVALID")
    if any(ord(char) < 0x20 for char in value):
        _fail(f"{label}_INVALID")
    return value


def _reference(value: Any, label: str, *, optional: bool = False) -> str | None:
    if value is None and optional:
        return None
    text = _text(value, label)
    if not _REFERENCE_RE.fullmatch(text) or _SECRET_DIGEST_RE.fullmatch(text):
        _fail(f"{label}_INVALID")
    return text


def _sha256(value: Any, label: str) -> str:
    if not isinstance(value, str) or not _SHA256_RE.fullmatch(value):
        _fail(f"{label}_INVALID")
    return value


def _positive_int(value: Any, label: str, *, maximum: int) -> int:
    if type(value) is not int or not 1 <= value <= maximum:
        _fail(f"{label}_INVALID")
    return value


def _aware_instant(value: Any, label: str) -> datetime:
    text = _text(value, label, maximum=80)
    try:
        instant = datetime.fromisoformat(text)
    except ValueError:
        _fail(f"{label}_INVALID")
    if instant.tzinfo is None or instant.utcoffset() is None:
        _fail(f"{label}_NAIVE")
    return instant


def _finite_number(value: Any, label: str, minimum: float, maximum: float) -> int | float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        _fail(f"{label}_INVALID")
    number = float(value)
    if not math.isfinite(number) or number < minimum or number > maximum:
        _fail(f"{label}_INVALID")
    return value


def _request_options(value: Any) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        _fail("REQUEST_OPTIONS_TYPE")
    if set(value) - _REQUEST_OPTIONS:
        _fail("REQUEST_OPTIONS_FIELDS")
    normalized: dict[str, Any] = {}
    for key, raw in value.items():
        if key == "reasoning_effort":
            if raw is not None and (not isinstance(raw, str) or raw not in {"minimal", "low", "medium", "high"}):
                _fail("REASONING_EFFORT_INVALID")
            if raw is not None:
                normalized[key] = raw
        elif key == "seed":
            if type(raw) is not int or not 0 <= raw <= 2_147_483_647:
                _fail("SEED_INVALID")
            normalized[key] = raw
        elif key == "temperature":
            normalized[key] = _finite_number(raw, key, 0.0, 2.0)
        elif key == "top_p":
            normalized[key] = _finite_number(raw, key, 0.0, 1.0)
        else:
            normalized[key] = _finite_number(raw, key, -2.0, 2.0)
    return normalized


def _capacity(value: Any) -> dict[str, Any]:
    raw = _object(value, _CAPACITY_FIELDS, "CAPACITY", optional=_BOUNDED_CAPACITY_FIELDS)
    admission_mode = raw.get("admission_mode", "AUDITED")
    if admission_mode not in {"AUDITED", "BOUNDED"}:
        _fail("CAPACITY_ADMISSION_MODE_INVALID")
    basis = _object(raw["capacity_basis"], _BASIS_FIELDS, "CAPACITY_BASIS")
    if (not isinstance(basis["kind"], str)
            or basis["kind"] not in {
                "TRUSTED_CATALOG", "RELIABLE_MANUAL", "MANUAL_DECLARED",
                "PROVIDER_REPORTED", "CONSERVATIVE_UNKNOWN",
            }):
        _fail("CAPACITY_BASIS_KIND_INVALID")
    token_method = _object(raw["token_count_method"], _TOKEN_METHOD_FIELDS, "TOKEN_COUNT_METHOD")
    method_id = _reference(token_method["method_id"], "TOKEN_COUNT_METHOD_ID")
    method_source = _reference(token_method["source_ref"], "TOKEN_COUNT_METHOD_SOURCE")
    source_ref = _reference(basis["source_ref"], "CAPACITY_BASIS_SOURCE")
    observed_at = str(_aware_instant(basis["observed_at"], "CAPACITY_BASIS_OBSERVED_AT").isoformat())
    context_raw = raw["context_tokens"]
    if context_raw is None and admission_mode == "BOUNDED":
        context_tokens = None
        if basis["kind"] != "CONSERVATIVE_UNKNOWN":
            _fail("BOUNDED_CONTEXT_SOURCE_MISSING")
    else:
        context_tokens = _positive_int(context_raw, "CONTEXT_TOKENS", maximum=10_000_000_000)
    output_tokens = _positive_int(
        raw["output_tokens"], "OUTPUT_TOKENS",
        maximum=context_tokens if context_tokens is not None else 10_000_000_000,
    )
    if context_tokens is not None and output_tokens > context_tokens:
        _fail("OUTPUT_EXCEEDS_CONTEXT")
    normalized = {
        "context_tokens": context_tokens,
        "output_tokens": output_tokens,
        "max_input_bytes": _positive_int(raw["max_input_bytes"], "MAX_INPUT_BYTES", maximum=100_000_000),
        "max_response_bytes": _positive_int(raw["max_response_bytes"], "MAX_RESPONSE_BYTES", maximum=100_000_000),
        "capacity_basis": {"kind": basis["kind"], "source_ref": source_ref, "observed_at": observed_at},
        "token_count_method": {"method_id": method_id, "source_ref": method_source},
    }
    if "admission_mode" in raw:
        normalized["admission_mode"] = admission_mode
    return normalized


def _route(value: Any) -> dict[str, Any]:
    raw = _object(value, _ROUTE_FIELDS, "ROLE_ROUTE", optional=_OPTIONAL_ROUTE_FIELDS)
    provider_id = _reference(raw["provider_id"], "PROVIDER_ID")
    connection_digest = _sha256(raw["public_connection_digest"], "PUBLIC_CONNECTION_DIGEST")
    endpoint = _text(raw["endpoint_identity"], "ENDPOINT_IDENTITY", maximum=2048)
    if "?" in endpoint or "#" in endpoint or "\n" in endpoint or "\r" in endpoint:
        _fail("ENDPOINT_IDENTITY_INVALID")
    if "://" in endpoint:
        parsed = urlsplit(endpoint)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username or parsed.password:
            _fail("ENDPOINT_IDENTITY_INVALID")
    protocol = _reference(raw["protocol"], "PROTOCOL")
    expected_native_provider = _NATIVE_ROUTE_PROVIDER_IDS.get(protocol)
    native_protocol_for_provider = {
        provider: native_protocol for native_protocol, provider in _NATIVE_ROUTE_PROVIDER_IDS.items()
    }
    if (
        (expected_native_provider is not None and provider_id != expected_native_provider)
        or (provider_id in native_protocol_for_provider
            and protocol != native_protocol_for_provider[provider_id])
    ):
        _fail("PROVIDER_PROTOCOL_MISMATCH")
    deployment = _reference(raw["deployment"], "DEPLOYMENT")
    credential_ref = _reference(raw["credential_ref"], "CREDENTIAL_REF", optional=True)
    requested_model = _reference(raw["requested_model_id"], "REQUESTED_MODEL_ID")
    timeout = raw["timeout_seconds"]
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not math.isfinite(float(timeout)) or not 0 < timeout <= 600:
        _fail("TIMEOUT_INVALID")
    request_options = _request_options(raw["request_options"])
    capacity = _capacity(raw["capacity"])
    concurrency = _positive_int(raw["concurrency_limit"], "CONCURRENCY_LIMIT", maximum=256)
    normalized = {
        "provider_id": provider_id,
        "public_connection_digest": connection_digest,
        "endpoint_identity": endpoint,
        "protocol": protocol,
        "deployment": deployment,
        "credential_ref": credential_ref,
        "requested_model_id": requested_model,
        "request_options": request_options,
        "capacity": capacity,
        "timeout_seconds": timeout,
        "concurrency_limit": concurrency,
    }
    evidence = raw.get("selection_evidence")
    if evidence is not None:
        fields = {
            "source", "service_digest", "listing_digest", "observed_at",
            "policy_digest", "price_status", "price_per_million_usd",
        }
        if not isinstance(evidence, Mapping) or set(evidence) != fields:
            _fail("MODEL_SELECTION_EVIDENCE_INVALID")
        if evidence.get("source") != "MODEL_DIRECTORY":
            _fail("MODEL_SELECTION_EVIDENCE_INVALID")
        service_digest = _sha256(evidence.get("service_digest"), "MODEL_SELECTION_SERVICE_DIGEST")
        listing_digest = _sha256(evidence.get("listing_digest"), "MODEL_SELECTION_LISTING_DIGEST")
        policy_digest = _sha256(evidence.get("policy_digest"), "MODEL_SELECTION_POLICY_DIGEST")
        observed_at = str(_aware_instant(evidence.get("observed_at"), "MODEL_SELECTION_OBSERVED_AT").isoformat())
        price_status = evidence.get("price_status")
        if price_status not in {"UNKNOWN", "PROVIDER_REPORTED", "MANUAL_ESTIMATE"}:
            _fail("MODEL_SELECTION_PRICE_STATUS_INVALID")
        price = evidence.get("price_per_million_usd")
        if price_status == "UNKNOWN":
            if price is not None:
                _fail("MODEL_SELECTION_PRICE_INVALID")
        elif isinstance(price, bool) or not isinstance(price, (int, float)) or not math.isfinite(float(price)) or price < 0:
            _fail("MODEL_SELECTION_PRICE_INVALID")
        normalized["selection_evidence"] = {
            "source": "MODEL_DIRECTORY",
            "service_digest": service_digest,
            "listing_digest": listing_digest,
            "observed_at": observed_at,
            "policy_digest": policy_digest,
            "price_status": price_status,
            "price_per_million_usd": price,
        }
    return normalized


def validate_team_role_route(value: Mapping[str, Any]) -> dict[str, Any]:
    """Validate one configured route using the original immutable binding schema."""
    return _route(value)


def _role(value: Any, expected_role: str, expected_order: int, strategy_version: str) -> dict[str, Any]:
    raw = _object(value, _ROLE_FIELDS, "ROLE")
    if raw["role_id"] != expected_role or raw["order"] != expected_order:
        _fail("ROLE_ORDER_INVALID")
    if type(raw["order"]) is not int:
        _fail("ROLE_ORDER_INVALID")
    deps = raw["depends_on"]
    expected_dependencies = role_dependencies_for_strategy(strategy_version, expected_role)
    if not isinstance(deps, (tuple, list)) or tuple(deps) != expected_dependencies:
        _fail("ROLE_DEPENDENCIES_INVALID")
    primary = _route(raw["primary"])
    fallbacks_raw = raw["fallbacks"]
    if not isinstance(fallbacks_raw, (tuple, list)) or len(fallbacks_raw) > 8:
        _fail("ROLE_FALLBACKS_INVALID")
    fallbacks = [_route(item) for item in fallbacks_raw]
    identities = [(route["provider_id"], route["public_connection_digest"], route["requested_model_id"])
                  for route in [primary, *fallbacks]]
    if len(set(identities)) != len(identities):
        _fail("ROLE_ROUTE_DUPLICATE")
    return {
        "role_id": expected_role,
        "order": expected_order,
        "depends_on": list(expected_dependencies),
        "prompt_digest": _sha256(raw["prompt_digest"], "PROMPT_DIGEST"),
        "response_schema_digest": _sha256(raw["response_schema_digest"], "RESPONSE_SCHEMA_DIGEST"),
        "primary": primary,
        "fallbacks": fallbacks,
    }


def model_roles_for_strategy(strategy_version: str) -> tuple[str, ...]:
    return MARKET_PAPER_ROLES if strategy_version == MARKET_PAPER_STRATEGY else MODEL_ROLE_IDS


def role_dependencies_for_strategy(strategy_version: str, role_id: str) -> tuple[str, ...]:
    active = (*model_roles_for_strategy(strategy_version), "evidence_service")
    return tuple(role for role in ROLE_DEPENDENCIES[role_id] if role in active)


def _normalise_payload(value: Any, *, allow_hash: bool) -> dict[str, Any]:
    schema_id = value.get("schema_id") if isinstance(value, Mapping) else None
    version_three = schema_id == BINDING_SCHEMA_ID_V3
    if schema_id not in {BINDING_SCHEMA_ID, BINDING_SCHEMA_ID_V3}:
        _fail("SCHEMA_ID_INVALID")
    base_fields = _BASE_FIELDS_V3 if version_three else _BASE_FIELDS
    expected = (base_fields | {"binding_hash"}) if allow_hash else base_fields
    raw = _object(value, expected, "TOP_LEVEL")
    if raw["role_spec_version"] != ROLE_SPEC_VERSION:
        _fail("ROLE_SPEC_VERSION_INVALID")
    normalized: dict[str, Any] = {
        "schema_id": BINDING_SCHEMA_ID_V3 if version_three else BINDING_SCHEMA_ID,
        "run_id": _reference(raw["run_id"], "RUN_ID"),
        "task_id": _reference(raw["task_id"], "TASK_ID"),
        "task_payload_digest": _sha256(raw["task_payload_digest"], "TASK_PAYLOAD_DIGEST"),
        "snapshot_id": _reference(raw["snapshot_id"], "SNAPSHOT_ID"),
        "snapshot_hash": _sha256(raw["snapshot_hash"], "SNAPSHOT_HASH"),
        "evidence_digest": _sha256(raw["evidence_digest"], "EVIDENCE_DIGEST"),
        "account_id": _reference(raw["account_id"], "ACCOUNT_ID"),
        "profile_id": _reference(raw["profile_id"], "PROFILE_ID"),
        "account_profile_binding_id": _reference(raw["account_profile_binding_id"], "ACCOUNT_PROFILE_BINDING_ID"),
        "strategy_version": _reference(raw["strategy_version"], "STRATEGY_VERSION"),
        "preset_id": _reference(raw["preset_id"], "PRESET_ID"),
        "preset_version": _reference(raw["preset_version"], "PRESET_VERSION"),
        "preset_digest": _sha256(raw["preset_digest"], "PRESET_DIGEST"),
        "preset_qualification": raw["preset_qualification"],
        "created_at": _aware_instant(raw["created_at"], "CREATED_AT").isoformat(),
        "expires_at": _aware_instant(raw["expires_at"], "EXPIRES_AT").isoformat(),
        "role_spec_version": ROLE_SPEC_VERSION,
    }
    if version_three:
        generation = raw["activation_generation"]
        manifest_version = raw["manifest_version"]
        if type(generation) is not int or generation < 1:
            _fail("ACTIVATION_GENERATION_INVALID")
        if type(manifest_version) is not int or manifest_version < 1:
            _fail("MANIFEST_VERSION_INVALID")
        scheduler_task_key = _reference(raw["scheduler_task_key"], "SCHEDULER_TASK_KEY")
        if normalized["task_id"] != scheduler_task_key:
            _fail("SCHEDULER_TASK_KEY_MISMATCH")
        normalized.update({
            "scheduler_task_key": scheduler_task_key,
            "activation_task_key": _reference(raw["activation_task_key"], "ACTIVATION_TASK_KEY"),
            "activation_command_key": _reference(raw["activation_command_key"], "ACTIVATION_COMMAND_KEY"),
            "schedule_id": _reference(raw["schedule_id"], "SCHEDULE_ID"),
            "manifest_version": manifest_version,
            "scheduled_for": _aware_instant(raw["scheduled_for"], "SCHEDULED_FOR").isoformat(),
            "activation_generation": generation,
            "configuration_digest": _sha256(raw["configuration_digest"], "CONFIGURATION_DIGEST"),
            "qualification_report_digest": _sha256(
                raw["qualification_report_digest"], "QUALIFICATION_REPORT_DIGEST"
            ),
            "request_digest": _sha256(raw["request_digest"], "REQUEST_DIGEST"),
        })
    if (not isinstance(normalized["preset_qualification"], str)
            or normalized["preset_qualification"] not in {
                "FIXED_CONFIGURATION_REFERENCE", "EXECUTABLE_PRESET_REFERENCE",
            }):
        _fail("PRESET_QUALIFICATION_INVALID")
    if _aware_instant(raw["expires_at"], "EXPIRES_AT") <= _aware_instant(raw["created_at"], "CREATED_AT"):
        _fail("TIME_RANGE_INVALID")
    strategy_version = normalized["strategy_version"]
    model_roles = model_roles_for_strategy(strategy_version)
    if not isinstance(raw["roles"], (tuple, list)) or len(raw["roles"]) != len(model_roles):
        _fail("ROLES_INVALID")
    normalized["roles"] = [
        _role(item, role_id, index, strategy_version)
        for index, (item, role_id) in enumerate(zip(raw["roles"], model_roles), start=1)
    ]
    grant = _object(raw["usage_grant"], _USAGE_GRANT_FIELDS, "USAGE_GRANT")
    grant_version = grant["version"]
    if type(grant_version) is not int or grant_version < 1:
        _fail("USAGE_GRANT_VERSION_INVALID")
    grant_account = _reference(grant["account_id"], "USAGE_GRANT_ACCOUNT_ID")
    if grant_account != normalized["account_id"]:
        _fail("USAGE_GRANT_ACCOUNT_MISMATCH")
    normalized["usage_grant"] = {
        "grant_id": _reference(grant["grant_id"], "USAGE_GRANT_ID"),
        "version": grant_version,
        "account_id": grant_account,
    }
    if allow_hash and "binding_hash" in raw:
        normalized["binding_hash"] = _sha256(raw["binding_hash"], "BINDING_HASH")
    return normalized


def _canonical_payload_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def build_team_binding(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Validate a trusted caller payload and return it with its content hash.

    `payload` has exactly the top-level fields in the schema except
    `binding_hash`. Hashing excludes the computed hash itself.
    """
    normalized = _normalise_payload(payload, allow_hash=False)
    normalized["binding_hash"] = digest(normalized)
    return normalized


def build_activated_team_binding(
    binding: Mapping[str, Any], *, task_id: str, activation: Mapping[str, Any],
) -> dict[str, Any]:
    """Bind the already-validated Scheduler activation before creating consumers."""
    raw = dict(validate_team_binding(binding))
    raw.pop("binding_hash")
    if raw["task_id"] != task_id:
        _fail("SCHEDULER_TASK_KEY_MISMATCH")
    configuration_digest = raw.get("configuration_digest", raw["preset_digest"])
    if activation.get("configuration_digest") != configuration_digest:
        _fail("CONFIGURATION_DIGEST_MISMATCH")
    raw.update({
        "schema_id": BINDING_SCHEMA_ID_V3,
        "preset_id": activation["preset_ref"]["preset_id"],
        "preset_version": str(activation["preset_ref"]["version"]),
        "preset_digest": activation["preset_digest"],
        "preset_qualification": "EXECUTABLE_PRESET_REFERENCE",
        "scheduler_task_key": task_id,
        "activation_task_key": activation["activation_task_key"],
        "activation_command_key": activation["activation_command_key"],
        "schedule_id": activation["schedule_id"],
        "manifest_version": activation["manifest_version"],
        "scheduled_for": activation["scheduled_for"],
        "activation_generation": activation["activation_generation"],
        "configuration_digest": activation["configuration_digest"],
        "qualification_report_digest": activation["qualification_report_digest"],
        "request_digest": activation["request_digest"],
    })
    return build_team_binding(raw)


def validate_team_binding(value: Mapping[str, Any]) -> dict[str, Any]:
    """Validate a persisted binding, including its canonical content hash."""
    if not isinstance(value, Mapping):
        _fail("TOP_LEVEL_TYPE")
    if "binding_hash" not in value:
        _fail("BINDING_HASH_REQUIRED")
    normalized = _normalise_payload(value, allow_hash=True)
    supplied_hash = normalized.pop("binding_hash")
    actual_hash = digest(normalized)
    if supplied_hash != actual_hash:
        _fail("BINDING_HASH_MISMATCH")
    normalized["binding_hash"] = supplied_hash
    return normalized


def team_binding_hash(value: Mapping[str, Any]) -> str:
    """Return the canonical digest, verifying it when the input carries one."""
    if not isinstance(value, Mapping):
        _fail("TOP_LEVEL_TYPE")
    if "binding_hash" in value:
        return validate_team_binding(value)["binding_hash"]
    return build_team_binding(value)["binding_hash"]


def canonical_team_binding_json(value: Mapping[str, Any]) -> str:
    """Serialize a verified binding for immutable store persistence."""
    return _canonical_payload_json(validate_team_binding(value))


def effective_route_request_options(route: Mapping[str, Any]) -> dict[str, Any]:
    """Resolve the exact wire options implied by one frozen public route.

    ``request_options`` remains the user's serialized route configuration.
    Provider-owned options are recomputed from the frozen endpoint and
    protocol, so old binding hashes and route digests remain byte compatible.
    """
    endpoint = route.get("endpoint_identity")
    protocol = route.get("protocol")
    options = route.get("request_options")
    if not isinstance(endpoint, str) or not isinstance(protocol, str) or not isinstance(options, Mapping):
        _fail("ROLE_ROUTE_OPTIONS_INVALID")
    try:
        from aq_next.providers.openai_compatible import effective_request_options

        return effective_request_options(endpoint, protocol, options)
    except (TypeError, ValueError) as exc:
        raise TeamBindingError("TEAM_BINDING_INVALID:ROLE_ROUTE_OPTIONS_INVALID") from exc


def expected_role_wire_body(
    route: Mapping[str, Any],
    messages: Any,
    response_format: Any,
) -> dict[str, Any]:
    """Build the canonical complete wire body for a frozen role route."""
    capacity = route.get("capacity")
    if not isinstance(capacity, Mapping) or not isinstance(messages, list) or not isinstance(response_format, Mapping):
        _fail("ROLE_WIRE_BODY_INPUT_INVALID")
    options = effective_route_request_options(route)
    protocol = route.get("protocol")
    if protocol == "openai-chat-completions":
        return {
            "model": route["requested_model_id"],
            "messages": messages,
            "max_tokens": capacity["output_tokens"],
            **options,
            "response_format": dict(response_format),
        }
    if protocol == "openai-responses":
        if (set(response_format) - {"type", "json_schema"}
                or response_format.get("type") != "json_schema"
                or not isinstance(response_format.get("json_schema"), Mapping)):
            _fail("ROLE_WIRE_BODY_SCHEMA_INVALID")
        schema = response_format["json_schema"]
        if (set(schema) - {"name", "schema", "strict", "description"}
                or not {"name", "schema", "strict"}.issubset(schema)):
            _fail("ROLE_WIRE_BODY_SCHEMA_INVALID")
        return {
            "model": route["requested_model_id"],
            "input": messages,
            "max_output_tokens": capacity["output_tokens"],
            **options,
            "text": {"format": {"type": "json_schema", **dict(schema)}},
        }
    if protocol in _NATIVE_ROUTE_PROVIDER_IDS:
        try:
            return build_native_request_body(
                protocol,
                model=str(route["requested_model_id"]),
                messages=messages,
                max_output_tokens=capacity["output_tokens"],
                options=options,
                response_format=response_format,
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise TeamBindingError("TEAM_BINDING_INVALID:ROLE_WIRE_BODY_SCHEMA_INVALID") from exc
    _fail("ROLE_WIRE_BODY_PROTOCOL_UNSUPPORTED")


def validate_role_capacity_preflight(
    value: Mapping[str, Any],
    *,
    binding: Mapping[str, Any],
    role_id: str,
    request_id: str,
    messages: list[dict[str, Any]],
    response_format: dict[str, Any],
) -> dict[str, Any]:
    """Validate a trusted router's local, per-route capacity decision.

    Token counts must come from each route's bound counter or a reliable upper
    bound. Bytes are independently checked against the byte limit and never
    treated as token counts. Unknown capacity evidence is storable but cannot
    qualify a route for dispatch.
    """
    expected_top = frozenset({"schema_id", "binding_hash", "role_id", "request_id", "input_digest", "routes"})
    raw = _object(value, expected_top, "CAPACITY_PREFLIGHT")
    if raw["schema_id"] != CAPACITY_PREFLIGHT_SCHEMA_ID:
        _fail("CAPACITY_PREFLIGHT_SCHEMA_INVALID")
    checked_binding = validate_team_binding(binding)
    role = next((item for item in checked_binding["roles"] if item["role_id"] == role_id), None)
    if role is None or raw["role_id"] != role_id or raw["request_id"] != request_id:
        _fail("CAPACITY_PREFLIGHT_REQUEST_MISMATCH")
    if raw["binding_hash"] != checked_binding["binding_hash"]:
        _fail("CAPACITY_PREFLIGHT_BINDING_MISMATCH")
    try:
        input_digest = digest({"messages": messages, "response_format": response_format})
        encoded_bytes = len(_canonical_payload_json({"messages": messages, "response_format": response_format}).encode("utf-8"))
    except (TypeError, ValueError) as exc:
        raise TeamBindingError("TEAM_BINDING_INVALID:CAPACITY_PREFLIGHT_INPUT_INVALID") from exc
    if raw["input_digest"] != input_digest:
        _fail("CAPACITY_PREFLIGHT_INPUT_MISMATCH")
    route_values = [role["primary"], *role["fallbacks"]]
    rows = raw["routes"]
    if not isinstance(rows, (tuple, list)) or len(rows) != len(route_values):
        _fail("CAPACITY_PREFLIGHT_ROUTES_INVALID")
    minimum_route_bytes = [encoded_bytes for _route_value in route_values]
    for index, route in enumerate(route_values):
        if route["protocol"] in {ANTHROPIC_MESSAGES, GOOGLE_GEMINI_GENERATE_CONTENT}:
            try:
                expected_wire_body = expected_role_wire_body(route, messages, response_format)
                minimum_route_bytes[index] = len(
                    _canonical_payload_json(expected_wire_body).encode("utf-8")
                )
            except (KeyError, TypeError, ValueError) as exc:
                raise TeamBindingError(
                    "TEAM_BINDING_INVALID:CAPACITY_PREFLIGHT_INPUT_INVALID"
                ) from exc
    route_fields = frozenset({
        "route_index", "route_digest", "status", "reason", "input_bytes", "input_tokens",
        "reserved_output_tokens", "context_tokens", "max_input_bytes", "capacity_basis_kind",
        "token_count_method",
    })
    allowed_reasons = frozenset({
        "CAPACITY_BASIS_UNKNOWN", "INPUT_BYTES_EXCEED_LIMIT", "TOKEN_CONTEXT_EXCEEDED",
        "ROUTE_POLICY_REJECTED",
    })
    normalized_rows: list[dict[str, Any]] = []
    for index, (row_value, route) in enumerate(zip(rows, route_values)):
        row = _object(row_value, route_fields, "CAPACITY_PREFLIGHT_ROUTE")
        if type(row["route_index"]) is not int or row["route_index"] != index:
            _fail("CAPACITY_PREFLIGHT_ROUTE_ORDER_INVALID")
        if row["route_digest"] != digest(route):
            _fail("CAPACITY_PREFLIGHT_ROUTE_BINDING_MISMATCH")
        capacity = route["capacity"]
        bounded = capacity.get("admission_mode") == "BOUNDED"
        allowed_statuses = {"BOUNDED", "REJECTED"} if bounded else {"QUALIFIED", "REJECTED"}
        if not isinstance(row["status"], str) or row["status"] not in allowed_statuses:
            _fail("CAPACITY_PREFLIGHT_STATUS_INVALID")
        if row["status"] in {"QUALIFIED", "BOUNDED"} and row["reason"] is not None:
            _fail("CAPACITY_PREFLIGHT_REASON_INVALID")
        if row["status"] == "REJECTED" and (
            not isinstance(row["reason"], str) or row["reason"] not in allowed_reasons
        ):
            _fail("CAPACITY_PREFLIGHT_REASON_REQUIRED")
        basis_kind = capacity["capacity_basis"]["kind"]
        method = capacity["token_count_method"]
        for field, expected in (
            ("context_tokens", capacity["context_tokens"]),
            ("max_input_bytes", capacity["max_input_bytes"]),
        ):
            if row[field] != expected or (expected is not None and type(row[field]) is not int):
                _fail("CAPACITY_PREFLIGHT_CAPACITY_MISMATCH")
        if row["capacity_basis_kind"] != basis_kind or row["token_count_method"] != method:
            _fail("CAPACITY_PREFLIGHT_BASIS_MISMATCH")
        if type(row["input_bytes"]) is not int or row["input_bytes"] < minimum_route_bytes[index]:
            _fail("CAPACITY_PREFLIGHT_INPUT_BYTES_INVALID")
        if bounded:
            if row["input_tokens"] is not None:
                _fail("CAPACITY_PREFLIGHT_INPUT_TOKENS_INVALID")
        elif type(row["input_tokens"]) is not int or row["input_tokens"] < 0:
            _fail("CAPACITY_PREFLIGHT_INPUT_TOKENS_INVALID")
        if type(row["reserved_output_tokens"]) is not int or row["reserved_output_tokens"] < 1:
            _fail("CAPACITY_PREFLIGHT_OUTPUT_RESERVATION_INVALID")
        if row["reserved_output_tokens"] != capacity["output_tokens"]:
            _fail("CAPACITY_PREFLIGHT_OUTPUT_RESERVATION_MISMATCH")
        reasons: list[str] = []
        if basis_kind == "CONSERVATIVE_UNKNOWN" and not bounded:
            reasons.append("CAPACITY_BASIS_UNKNOWN")
        if row["input_bytes"] > capacity["max_input_bytes"]:
            reasons.append("INPUT_BYTES_EXCEED_LIMIT")
        if (not bounded and row["input_tokens"] + row["reserved_output_tokens"] > capacity["context_tokens"]):
            reasons.append("TOKEN_CONTEXT_EXCEEDED")
        should_admit = not reasons
        expected_admitted_status = "BOUNDED" if bounded else "QUALIFIED"
        if row["status"] == expected_admitted_status and not should_admit:
            _fail("CAPACITY_PREFLIGHT_UNSAFE_QUALIFICATION")
        if row["status"] == "REJECTED" and should_admit:
            # The caller may conservatively reject an otherwise-fitting route,
            # but must provide an explicit stable reason for that decision.
            if row["reason"] != "ROUTE_POLICY_REJECTED":
                _fail("CAPACITY_PREFLIGHT_REASON_MISMATCH")
        elif row["status"] == "REJECTED" and row["reason"] not in reasons:
            _fail("CAPACITY_PREFLIGHT_REASON_MISMATCH")
        normalized_rows.append({
            "route_index": index,
            "route_digest": row["route_digest"],
            "status": row["status"],
            "reason": row["reason"],
            "input_bytes": row["input_bytes"],
            "input_tokens": row["input_tokens"],
            "reserved_output_tokens": row["reserved_output_tokens"],
            "context_tokens": row["context_tokens"],
            "max_input_bytes": row["max_input_bytes"],
            "capacity_basis_kind": basis_kind,
            "token_count_method": dict(method),
        })
    return {
        "schema_id": CAPACITY_PREFLIGHT_SCHEMA_ID,
        "binding_hash": checked_binding["binding_hash"],
        "role_id": role_id,
        "request_id": request_id,
        "input_digest": input_digest,
        "routes": normalized_rows,
    }


__all__ = [
    "BINDING_SCHEMA_ID", "ROLE_SPEC_VERSION", "MODEL_ROLE_IDS", "ROLE_DEPENDENCIES",
    "TeamBindingError", "build_team_binding", "validate_team_binding", "team_binding_hash",
    "canonical_team_binding_json", "CAPACITY_PREFLIGHT_SCHEMA_ID", "validate_role_capacity_preflight",
    "effective_route_request_options", "expected_role_wire_body", "validate_team_role_route",
]
