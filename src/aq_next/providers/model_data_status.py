"""Read-only status summary for local model and data-source snapshots.

This module accepts snapshots that a caller has already read from the existing
Workbench/settings owners. It does not open profile stores, inspect environment
variables, read credentials, probe endpoints, or invoke models.

Configuration presence is reported separately from connection checks,
qualification, and readiness. This summary never qualifies a source or grants
Paper authority.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from enum import StrEnum
from itertools import islice
from typing import Any


MAX_SOURCE_ROWS = 32
_END_OF_SOURCES = object()


class TruncationStatus(StrEnum):
    NOT_TRUNCATED = "NOT_TRUNCATED"
    TRUNCATED = "TRUNCATED"
    UNKNOWN = "UNKNOWN"


_BUILTIN_SOURCE_IDS = frozenset(
    {
        "LOCAL_REPLAY",
        "HITHINK_FINANCE_API",
        "EFINANCE",
        "AKSHARE",
        "YAHOO_FINANCE",
        "IFIND",
        "TUSHARE",
        "BAOSTOCK",
        "CUSTOM_REST",
    }
)
_CONNECTION_MODES = frozenset({"file", "http", "sdk"})
_AUTH_MODES = frozenset(
    {"none", "api_key_header", "bearer", "token", "access_token", "refresh_token", "sdk_env"}
)


def _nonblank_text(value: Any) -> bool:
    return type(value) is str and bool(value.strip())


def _snapshot_status(value: Any, *, sequence: bool = False) -> str:
    if value is None:
        return "NOT_PROVIDED"
    if sequence:
        return (
            "PRESENT"
            if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray))
            else "INVALID"
        )
    return "PRESENT" if isinstance(value, Mapping) else "INVALID"


def _model_summary(model_settings: Any) -> dict[str, Any]:
    snapshot_status = _snapshot_status(model_settings)
    config_status = "UNKNOWN"
    provider_kind = "UNKNOWN"
    enabled = None
    credential_present = None

    if isinstance(model_settings, Mapping):
        provider_type = model_settings.get("provider_type")
        if provider_type == "offline-demo":
            provider_kind = "OFFLINE_DEMO"
            config_status = "NOT_CONFIGURED"
        elif provider_type == "openai-compatible":
            provider_kind = "OPENAI_COMPATIBLE"
            config_status = (
                "CONFIGURED"
                if all(
                    _nonblank_text(model_settings.get(field))
                    for field in ("base_url", "quick_model", "deep_model")
                )
                else "INCOMPLETE"
            )

        enabled_value = model_settings.get("enabled")
        if type(enabled_value) is bool:
            enabled = enabled_value

        credential_value = model_settings.get("api_key_set")
        if type(credential_value) is bool:
            credential_present = credential_value

    return {
        "snapshot_status": snapshot_status,
        "provider_kind": provider_kind,
        "configuration_status": config_status,
        "configured": config_status == "CONFIGURED",
        "enabled": enabled,
        "credential_present": credential_present,
        "connection_status": "NOT_CHECKED",
        "qualification_status": "NOT_ASSESSED",
        "ready": False,
    }


def _safe_provider_kind(source: Mapping[str, Any]) -> str:
    identifier = source.get("provider_id")
    if type(identifier) is not str or not identifier:
        return "UNKNOWN"
    return identifier if identifier in _BUILTIN_SOURCE_IDS else "CUSTOM"


def _credential_presence(source: Mapping[str, Any]) -> bool | None:
    configured = source.get("credential_configured")
    if not isinstance(configured, Mapping):
        return None
    values = tuple(configured.values())
    if any(type(value) is not bool for value in values):
        return None
    return any(values)


def _source_summary(source: Any) -> dict[str, Any]:
    if not isinstance(source, Mapping):
        return {
            "record_status": "UNREADABLE",
            "provider_kind": "UNKNOWN",
            "configuration_status": "UNKNOWN",
            "credential_present": None,
            "connection_status": "NOT_CHECKED",
            "qualification_status": "NOT_ASSESSED",
            "ready": False,
        }

    configuration_error = source.get("configuration_error")
    if configuration_error:
        config_status = "UNAVAILABLE"
    elif (
        type(source.get("connection_mode")) is str
        and source.get("connection_mode") in _CONNECTION_MODES
        and type(source.get("auth_mode")) is str
        and source.get("auth_mode") in _AUTH_MODES
        and _nonblank_text(source.get("base_url"))
    ):
        # DataSourceSettings.list() includes built-in preset defaults. This
        # means connection metadata is present in the snapshot; it does not
        # mean that the user saved it or that any data was retrieved.
        config_status = "PRESENT"
    else:
        config_status = "UNKNOWN"

    return {
        "record_status": "PRESENT",
        "provider_kind": _safe_provider_kind(source),
        "configuration_status": config_status,
        "credential_present": _credential_presence(source),
        "connection_status": "NOT_CHECKED",
        "qualification_status": "NOT_ASSESSED",
        "ready": False,
    }


def build_model_data_status(
    model_settings: Mapping[str, Any] | None,
    data_sources: Sequence[Mapping[str, Any]] | None,
) -> dict[str, Any]:
    """Summarize already-read Workbench model/data snapshots without side effects.

    model_settings follows Workbench.model_settings() and data_sources follows
    Workbench.data_sources() / DataSourceSettings.list(). snapshot_status
    describes only whether a caller supplied a well-shaped snapshot; it does
    not infer file presence. At most MAX_SOURCE_ROWS sources are summarized;
    provider_count and configuration_present_count count only those returned
    rows. truncation_status is the finite TruncationStatus enum. Source
    identifiers outside the built-in catalog are collapsed to CUSTOM so
    arbitrary profile text cannot leak through.
    """
    model = _model_summary(model_settings)
    data_snapshot_status = _snapshot_status(data_sources, sequence=True)
    truncation_status = TruncationStatus.UNKNOWN
    sources: list[dict[str, Any]] = []

    if data_snapshot_status == "PRESENT":
        try:
            iterator = iter(data_sources)
            sample = tuple(islice(iterator, MAX_SOURCE_ROWS))
            has_more = next(iterator, _END_OF_SOURCES) is not _END_OF_SOURCES
        except Exception:
            data_snapshot_status = "INVALID"
        else:
            truncation_status = (
                TruncationStatus.TRUNCATED if has_more
                else TruncationStatus.NOT_TRUNCATED
            )
            sources = [_source_summary(source) for source in sample]

    snapshot_read = data_snapshot_status == "PRESENT"
    configured_count = (
        sum(source["configuration_status"] == "PRESENT" for source in sources)
        if snapshot_read else None
    )
    return {
        "scope": "LOCAL_CONFIGURATION_SNAPSHOT",
        "model": model,
        "data": {
            "snapshot_status": data_snapshot_status,
            "truncation_status": truncation_status.value,
            "provider_count": len(sources) if snapshot_read else None,
            "configuration_present_count": configured_count,
            "sources": sources,
            "qualification_status": "NOT_ASSESSED",
            "ready": False,
        },
    }


__all__ = ["MAX_SOURCE_ROWS", "TruncationStatus", "build_model_data_status"]