"""Discover the model ids a configured provider endpoint advertises.

Filling in a model endpoint used to mean guessing a model id, saving it, and
only then being told it was wrong.  This module answers the question directly,
using the values currently in the settings form -- *before* anything is saved,
which is the whole point: a user who has just switched from the offline demo to
an OpenAI-compatible endpoint is exactly the one who needs the id list and has
nothing saved yet.

What this is not
----------------
It is a **read-only probe**, not a second way to configure the provider:

* nothing is persisted, including the API key;
* the key is never included in the returned value;
* the same ``validate_user_endpoint`` rules apply as for real execution, so a
  probe cannot reach a host the execution path refuses -- otherwise it would be
  the shape of an SSRF bypass.

An endpoint that answers 404 on ``/models``, or returns an empty directory, is
reported as ``MODELS_NOT_EXPOSED`` rather than as an error.  That is a
legitimate configuration: the id can still be typed in by hand, and saying so
is more useful than a failure.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
from time import monotonic
from typing import Any, Mapping

from aq_next.providers.configured_model import (
    ConfiguredModelCapability,
    ConfiguredModelError,
    validate_user_endpoint,
)
from aq_next.providers.openai_compatible import (
    ConnectionStatus,
    ModelDirectoryConfig,
    OpenAICompatibleProvider,
    ProviderRequestError,
    provider_connection_identity,
    reasoning_effort_status,
)

# A lookup is a probe: one attempt and a bounded wait.  Retrying a directory
# lookup only makes a wrong address slow to report.
_PROBE_TIMEOUT_SECONDS = 30.0

_NOT_EXPOSED_404 = (
    "端点未提供模型目录（HTTP 404）。请确认 Base URL 与协议版本路径（例如 /v1 或 /v1beta），或直接填写模型 ID。"
)
_NOT_EXPOSED_EMPTY = "端点返回的模型目录为空；请直接填写模型 ID。"


def list_model_directory(
    settings, payload: Mapping[str, Any] | None = None, *, remember_saved_models: bool = False
) -> dict[str, Any]:
    """Return the ids ``settings``' endpoint advertises.

    ``settings`` is an ``LLMSettingsStore``.  ``payload`` carries whatever the
    form currently holds; anything it leaves out falls back to the saved
    configuration.  Raises :class:`ConfiguredModelError` with a stable code for
    anything that is a genuine failure.
    """
    payload = payload if isinstance(payload, Mapping) else {}
    config, stored_key = settings.connection_settings()
    # The interface type is part of the form too.  The saved default is the
    # offline demo, which has no endpoint to ask.
    if (payload.get("provider_type") or config.provider_type) == "offline-demo":
        raise ConfiguredModelError("OFFLINE_DEMO_PROVIDER")

    connection = {
        name: payload[name] if payload.get(name) is not None else getattr(config, name)
        for name in ("provider_type", "base_url", "protocol", "deployment", "timeout")
    }
    merged = ModelDirectoryConfig(
        provider_type=str(connection["provider_type"]),
        base_url=str(connection["base_url"]),
        protocol=str(connection["protocol"]),
        deployment=str(connection["deployment"]),
        compatibility_profile=config.compatibility_profile,
        timeout=min(float(connection["timeout"]), _PROBE_TIMEOUT_SECONDS),
    )
    validate_user_endpoint(merged)

    # A blank form key may reuse the stored secret only for the exact same
    # normalized connection identity.  This prevents an unsaved URL edit from
    # forwarding an existing credential to another server.
    form_key = str(payload.get("api_key") or "")
    key = form_key or (
        stored_key
        if provider_connection_identity(merged) == provider_connection_identity(config)
        else ""
    )
    started = monotonic()
    started_at = datetime.now(timezone.utc)
    try:
        details = OpenAICompatibleProvider(merged, key).list_model_details()
    except ProviderRequestError as exc:
        if exc.status is ConnectionStatus.MODEL_NOT_FOUND:
            return _not_exposed(_NOT_EXPOSED_404)
        raise ConfiguredModelError(str(exc.status)) from exc
    elapsed = int((monotonic() - started) * 1000)

    if not details:
        return _not_exposed(_NOT_EXPOSED_EMPTY)
    if remember_saved_models:
        from aq_next.providers.chat_connection_snapshot import remember_directory_rows

        remember_directory_rows(settings, merged, key, details, started_at)
    models = tuple(item["id"] for item in details)
    return {
        "status": "MODELS_LISTED",
        "models": list(models),
        "model_details": [
            {**item, "reasoning_effort_status": reasoning_effort_status(item)}
            for item in details
        ],
        "count": len(models),
        "latency_ms": elapsed,
    }


def list_configured_route_model_directory(
    capability: ConfiguredModelCapability, *, timeout_seconds: float,
) -> dict[str, Any]:
    """Read models from an already configured route during authorized research.

    The capability is issued by the existing credential owner. The caller
    supplies no endpoint or credential value, and this function returns only
    sanitized model metadata. Discovery uses one bounded, no-retry directory
    session at that exact service identity.
    """
    if (
        type(capability) is not ConfiguredModelCapability
        or isinstance(timeout_seconds, bool)
        or not isinstance(timeout_seconds, (int, float))
    ):
        raise ConfiguredModelError("MODEL_DIRECTORY_ROUTE_INVALID")
    from math import isfinite

    try:
        timeout_value = float(timeout_seconds)
    except (TypeError, ValueError, OverflowError):
        raise ConfiguredModelError("MODEL_DIRECTORY_ROUTE_INVALID") from None
    if not isfinite(timeout_value) or not 0 < timeout_value <= 8.0:
        raise ConfiguredModelError("MODEL_DIRECTORY_ROUTE_INVALID")
    started = monotonic()
    config = replace(
        capability.config,
        max_retries=0,
        timeout=min(float(capability.config.timeout), timeout_value),
    )
    validate_user_endpoint(config)
    try:
        details = OpenAICompatibleProvider(config, capability.api_key).list_model_details()
    except ProviderRequestError as exc:
        if exc.status is ConnectionStatus.MODEL_NOT_FOUND:
            return {"status": "MODELS_NOT_EXPOSED", "models": [], "model_details": []}
        raise ConfiguredModelError(str(exc.status)) from None
    rows: dict[str, dict[str, Any]] = {}
    for item in details:
        if not isinstance(item, Mapping):
            continue
        model_id = item.get("id")
        if (type(model_id) is not str or not model_id.strip() or len(model_id) > 512
                or any(ord(char) < 0x20 for char in model_id)):
            continue
        context = item.get("context_window")
        output = item.get("max_output_tokens")
        context = context if type(context) is int and 1 <= context <= 10_000_000_000 else None
        output = output if type(output) is int and 1 <= output <= 10_000_000_000 else None
        pricing = item.get("pricing")
        if (not isinstance(pricing, Mapping) or pricing.get("currency") != "USD"
                or isinstance(pricing.get("per_million"), bool)
                or not isinstance(pricing.get("per_million"), (int, float))
                or not isfinite(float(pricing["per_million"]))
                or float(pricing["per_million"]) < 0):
            pricing = None
        rows.setdefault(model_id, {
            "id": model_id,
            "context_window": context,
            "max_output_tokens": output,
            "context_source": str(item.get("context_source", "not_advertised"))[:80],
            "pricing": (
                {"currency": "USD", "per_million": float(pricing["per_million"])}
                if pricing is not None else None
            ),
        })
    if not rows:
        return {"status": "MODELS_NOT_EXPOSED", "models": [], "model_details": []}
    models = [rows[key] for key in sorted(rows)]
    return {
        "status": "MODELS_LISTED",
        "models": [item["id"] for item in models],
        "model_details": models,
        "count": len(models),
        "latency_ms": int((monotonic() - started) * 1000),
    }


def _not_exposed(message: str) -> dict[str, Any]:
    return {
        "status": "MODELS_NOT_EXPOSED", "models": [], "model_details": [],
        "count": 0, "message": message,
    }


__all__ = ["list_configured_route_model_directory", "list_model_directory"]
