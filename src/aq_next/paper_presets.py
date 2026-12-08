"""Typed executable Paper preset orchestration over existing owners.

This module has no persistence, scheduler, qualification, or execution
authority. Versions/events belong to the existing StrategyWorkspace, current
resource admissibility belongs to the CONFIG/6 runtime owner, and activation
belongs to the already-open PaperApplication and its Scheduler.
"""

from __future__ import annotations

from collections.abc import Mapping
import hashlib
import json
from pathlib import Path
import re
import secrets
from threading import RLock
from time import monotonic
from typing import Any

from aq_next.contracts import now_iso
from aq_next.paper_account_config import (
    EXECUTABLE_PRESET_SCHEMA,
    PaperAccountConfigError,
    _body_digest,
    _parse_body,
    derive_executable_preset_configuration,
    executable_preset_digest,
    inspect_account_configuration,
    normalize_executable_preset_changes,
)
from aq_next.paper_application import PaperApplicationError, require_issued_paper_application
from aq_next.paper_runtime_qualification import PaperPresetQualificationReport
from aq_next.paper_runtime_resources import PaperRuntimeResourceError, PaperRuntimeResources
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.strategy_workspace import StrategyWorkspaceStore


_PREVIEW_TTL_SECONDS = 180.0
_MAX_PRESET_RECORD_BYTES = 3 * 1024 * 1024
_PRESET_ID_PREFIX = "PAPER-PRESET-"
_PRESET_UNSIGNED_FIELDS = (
    "schema", "preset_id", "preset_version", "parent", "account_id",
    "strategy_version", "account_configuration",
)
_EDITABLE_CONFIGURATION_FIELDS = (
    "max_position_lots", "max_cash_fraction",
    "minimum_listing_calendar_months", "exclude_symbols",
    "research_universe_max", "research_interval_minutes",
    "market_observation_interval_seconds",
)
_PLAIN_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_SCOPED_SHA256 = re.compile(r"^sha256:[0-9a-f]{64}$")
_ACTIVATION_RECEIPT_FIELDS = frozenset({
    "schema_id", "task_key", "scheduled_for", "schedule_id",
    "manifest_version", "manifest_digest", "activation_generation",
    "preset_ref", "preset_digest", "configuration_digest",
    "qualification_report_digest", "request_digest",
})
_ACTIVATION_RECEIPT_PROJECTION_FIELDS = frozenset({"state", "consumed_task_key"})
_APPROVED_STRATEGY_SWITCH_FIELDS = frozenset({
    "schema_id", "strategy_version", "strategy_digest",
    "expected_ledger_version", "old_order_snapshot_digest",
    "old_order_disposition",
})
_STRATEGY_SWITCH_DISPOSITIONS = (
    "KEEP_OLD_ORDERS", "CANCEL_PENDING_OLD_ORDERS",
)
_STRATEGY_SWITCH_DISPOSITION_OPTIONS = list(_STRATEGY_SWITCH_DISPOSITIONS)
_OPTIMIZATION_CHANGE_FIELDS = frozenset(_EDITABLE_CONFIGURATION_FIELDS)
_OPTIMIZATION_RISK_FIELDS = frozenset({
    "max_position_lots", "max_cash_fraction",
    "minimum_listing_calendar_months",
})


class PaperPresetError(RuntimeError):
    """Stable owner-bound failure for the preset orchestration surface."""

    def __init__(self, code: str, *, details: Mapping[str, Any] | None = None):
        self.code = code
        self.details = dict(details or {})
        super().__init__(code)


def _safe_json(value: object) -> object:
    try:
        encoded = json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False)
        if len(encoded.encode("utf-8")) > _MAX_PRESET_RECORD_BYTES:
            raise ValueError
        return json.loads(encoded)
    except (TypeError, ValueError, OverflowError) as exc:
        raise PaperPresetError("PAPER_PRESET_DTO_INVALID") from exc


def _command_key(value: object) -> str:
    if (
        type(value) is not str or not 1 <= len(value) <= 160
        or value != value.strip() or any(ord(char) < 0x20 for char in value)
    ):
        raise PaperPresetError("PAPER_PRESET_COMMAND_KEY_INVALID")
    return value


def _scoped_digest(value: object) -> str:
    """Adapt CONFIG/runtime's bare digest to the Scheduler's typed SHA form."""
    if type(value) is str and _SCOPED_SHA256.fullmatch(value):
        return value
    if type(value) is str and _PLAIN_SHA256.fullmatch(value):
        return "sha256:" + value
    raise PaperPresetError("PAPER_PRESET_DIGEST_INVALID")


def _canonical_hash(value: object) -> str:
    encoded = json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    return "sha256:" + hashlib.sha256(encoded).hexdigest()


def _activation_request_digest(command_key: str, preview_ref: str) -> str:
    """Fingerprint the external request without retaining its reusable token."""
    preview_fingerprint = "sha256:" + hashlib.sha256(
        preview_ref.encode("utf-8")
    ).hexdigest()
    return _canonical_hash({
        "schema": "AQN-PAPER-PRESET-ACTIVATION-REQUEST/1",
        "command_key": command_key,
        "preview_ref_fingerprint": preview_fingerprint,
    })


def _approved_strategy_switch_request_digest(
    command_key: str, preview_ref: str, old_order_disposition: str,
) -> str:
    """Bind one explicit old-order choice to the reviewed preview reference."""
    if old_order_disposition not in _STRATEGY_SWITCH_DISPOSITIONS:
        raise PaperPresetError("PAPER_STRATEGY_SWITCH_OLD_ORDER_DISPOSITION_INVALID")
    preview_fingerprint = "sha256:" + hashlib.sha256(
        preview_ref.encode("utf-8")
    ).hexdigest()
    return _canonical_hash({
        "schema": "AQN-PAPER-APPROVED-STRATEGY-SWITCH-REQUEST/1",
        "command_key": command_key,
        "preview_ref_fingerprint": preview_fingerprint,
        "old_order_disposition": old_order_disposition,
    })


def _saved_strategy_identity(workspace: object, strategy_version: object) -> dict[str, Any]:
    if type(strategy_version) is not str or not strategy_version or len(strategy_version) > 128:
        raise PaperPresetError("PAPER_STRATEGY_SWITCH_STRATEGY_IDENTITY_INVALID")
    from aq_next.research.limited_analysis import MARKET_ONLY_STRATEGY

    if strategy_version == MARKET_ONLY_STRATEGY:
        raise PaperPresetError("PAPER_PRESET_OBSERVATION_STRATEGY_ONLY")
    from aq_next.research.team_binding import (
        MARKET_PAPER_EVIDENCE_KINDS, MARKET_PAPER_ROLES, MARKET_PAPER_STRATEGY,
    )

    if strategy_version == MARKET_PAPER_STRATEGY:
        identity = {
            "schema_id": "AQN-STRATEGY-WORKSPACE-SAVED-VERSION/1",
            "strategy_version": strategy_version,
            "strategy_id": "market-paper",
            "version": 1,
            "title": "Market Paper",
            "author": "SYSTEM",
            "state": "APPROVED",
        }
        identity["strategy_digest"] = _canonical_hash({
            "strategy_version": strategy_version,
            "roles": MARKET_PAPER_ROLES,
            "evidence_kinds": sorted(MARKET_PAPER_EVIDENCE_KINDS),
            "decision_schema_version": 2,
        }).removeprefix("sha256:")
        return identity
    reader = getattr(workspace, "read_saved_strategy_version", None)
    if not callable(reader):
        raise PaperPresetError("PAPER_STRATEGY_SWITCH_STRATEGY_OWNER_UNAVAILABLE")
    try:
        identity = reader(strategy_version)
    except Exception as exc:
        code = getattr(exc, "code", "PAPER_STRATEGY_SWITCH_STRATEGY_IDENTITY_INVALID")
        raise PaperPresetError(code) from None
    if (
        not isinstance(identity, Mapping)
        or identity.get("schema_id") != "AQN-STRATEGY-WORKSPACE-SAVED-VERSION/1"
        or identity.get("strategy_version") != strategy_version
        or type(identity.get("strategy_digest")) is not str
        or _PLAIN_SHA256.fullmatch(identity["strategy_digest"]) is None
    ):
        raise PaperPresetError("PAPER_STRATEGY_SWITCH_STRATEGY_IDENTITY_INVALID")
    return dict(_safe_json(dict(identity)))


def _strategy_switch_snapshot(application: object, *, account_id: str) -> dict[str, Any]:
    inspect = getattr(application, "inspect_strategy_switch_snapshot", None)
    if not callable(inspect):
        raise PaperPresetError("PAPER_STRATEGY_SWITCH_SNAPSHOT_UNAVAILABLE")
    try:
        snapshot = inspect()
    except Exception as exc:
        code = getattr(exc, "code", "PAPER_STRATEGY_SWITCH_SNAPSHOT_UNAVAILABLE")
        raise PaperPresetError(code) from None
    fields = {
        "schema_id", "account_id", "current_strategy_version", "ledger_version",
        "old_order_snapshot_digest", "old_orders", "positions_digest", "positions",
        "broker_capability", "live_capability",
    }
    if (
        type(snapshot) is not dict or set(snapshot) != fields
        or snapshot.get("schema_id") != "AQN-PAPER-STRATEGY-SWITCH-SNAPSHOT/1"
        or snapshot.get("account_id") != account_id
        or type(snapshot.get("current_strategy_version")) is not str
        or not snapshot["current_strategy_version"]
        or type(snapshot.get("ledger_version")) is not int
        or snapshot["ledger_version"] < 0
        or type(snapshot.get("old_order_snapshot_digest")) is not str
        or _PLAIN_SHA256.fullmatch(snapshot["old_order_snapshot_digest"]) is None
        or type(snapshot.get("positions_digest")) is not str
        or _PLAIN_SHA256.fullmatch(snapshot["positions_digest"]) is None
        or type(snapshot.get("old_orders")) is not list
        or type(snapshot.get("positions")) is not list
        or any(
            type(item) is not dict or set(item) != {"order_id", "order"}
            or type(item.get("order_id")) is not str or not item["order_id"]
            or type(item.get("order")) is not dict
            for item in snapshot["old_orders"]
        )
        or any(type(item) is not dict for item in snapshot["positions"])
        or snapshot.get("broker_capability") is not False
        or snapshot.get("live_capability") is not False
    ):
        raise PaperPresetError("PAPER_STRATEGY_SWITCH_SNAPSHOT_INVALID")
    return dict(_safe_json(snapshot))


def _validated_activation_receipt(
    value: object, *, request_digest: str | None = None,
    include_projection: bool = False,
) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise PaperPresetError("PAPER_PRESET_ACTIVATION_RECEIPT_INVALID")
    raw = dict(_safe_json(dict(value)))
    has_switch = "strategy_switch" in raw
    expected_fields = _ACTIVATION_RECEIPT_FIELDS | (
        {"strategy_switch"} if has_switch else set()
    )
    if (
        not expected_fields <= set(raw)
        or set(raw) - expected_fields - _ACTIVATION_RECEIPT_PROJECTION_FIELDS
        or raw.get("schema_id") != (
            "AQN-PAPER-PRESET-ACTIVATION-RECEIPT/2" if has_switch
            else "AQN-PAPER-PRESET-ACTIVATION-RECEIPT/1"
        )
    ):
        raise PaperPresetError("PAPER_PRESET_ACTIVATION_RECEIPT_INVALID")
    receipt = {key: raw[key] for key in expected_fields}
    if (
        type(receipt.get("task_key")) is not str or not receipt["task_key"]
        or type(receipt.get("scheduled_for")) is not str or not receipt["scheduled_for"]
        or type(receipt.get("schedule_id")) is not str or not receipt["schedule_id"]
        or type(receipt.get("manifest_version")) is not int or receipt["manifest_version"] < 1
        or type(receipt.get("activation_generation")) is not int
        or receipt["activation_generation"] < 1
        or type(receipt.get("preset_ref")) is not dict
        or set(receipt["preset_ref"]) != {"preset_id", "version"}
        or type(receipt["preset_ref"].get("preset_id")) is not str
        or not receipt["preset_ref"]["preset_id"]
        or type(receipt["preset_ref"].get("version")) is not int
        or receipt["preset_ref"]["version"] < 1
        or any(
            type(receipt.get(name)) is not str
            or _SCOPED_SHA256.fullmatch(receipt[name]) is None
            for name in (
                "manifest_digest", "preset_digest", "configuration_digest",
                "qualification_report_digest", "request_digest",
            )
        )
        or (request_digest is not None and receipt.get("request_digest") != request_digest)
    ):
        raise PaperPresetError("PAPER_PRESET_ACTIVATION_RECEIPT_INVALID")
    if has_switch:
        switch = receipt.get("strategy_switch")
        if (
            type(switch) is not dict
            or set(switch) != _APPROVED_STRATEGY_SWITCH_FIELDS
            or switch.get("schema_id") != "AQN-PAPER-APPROVED-STRATEGY-SWITCH/1"
            or type(switch.get("strategy_version")) is not str
            or not switch["strategy_version"]
            or len(switch["strategy_version"]) > 128
            or type(switch.get("expected_ledger_version")) is not int
            or switch["expected_ledger_version"] < 0
            or switch.get("old_order_disposition") not in _STRATEGY_SWITCH_DISPOSITIONS
            or any(
                type(switch.get(name)) is not str
                or _SCOPED_SHA256.fullmatch(switch[name]) is None
                for name in ("strategy_digest", "old_order_snapshot_digest")
            )
        ):
            raise PaperPresetError("PAPER_PRESET_ACTIVATION_RECEIPT_INVALID")
    if "state" in raw and raw["state"] not in {"PENDING", "ACTIVE", "EXPIRED"}:
        raise PaperPresetError("PAPER_PRESET_ACTIVATION_RECEIPT_INVALID")
    if "consumed_task_key" in raw and (
        type(raw["consumed_task_key"]) is not str or not raw["consumed_task_key"]
    ):
        raise PaperPresetError("PAPER_PRESET_ACTIVATION_RECEIPT_INVALID")
    if include_projection:
        for field in _ACTIVATION_RECEIPT_PROJECTION_FIELDS:
            if field in raw:
                receipt[field] = raw[field]
    return receipt


def _activation_authority_receipt(value: Mapping[str, Any]) -> dict[str, Any]:
    fields = set(_ACTIVATION_RECEIPT_FIELDS)
    if "strategy_switch" in value:
        fields.add("strategy_switch")
    return {field: value[field] for field in fields}


def _title(value: object) -> str:
    if (
        type(value) is not str or not 1 <= len(value.strip()) <= 120
        or value != value.strip() or any(ord(char) < 0x20 for char in value)
    ):
        raise PaperPresetError("PAPER_PRESET_TITLE_INVALID")
    return value


def _record_payload(record: Mapping[str, Any]) -> dict[str, Any]:
    payload = {field: record[field] for field in _PRESET_UNSIGNED_FIELDS if field in record}
    if set(payload) != set(_PRESET_UNSIGNED_FIELDS):
        raise PaperPresetError("PAPER_PRESET_RECORD_INVALID")
    return payload


def _validated_record(value: object, *, account_id: str) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise PaperPresetError("PAPER_PRESET_RECORD_INVALID")
    stored = dict(_safe_json(dict(value)))
    if type(stored.get("preset")) is dict:
        # StrategyWorkspace returns an immutable owner projection around the
        # canonical typed body. Keep that projection's metadata, but validate
        # the signed payload with the exact CONFIG owner digest routine.
        record = dict(stored["preset"])
        for field in ("title", "author", "created_at", "version_id", "idempotent"):
            if field in stored:
                record[field] = stored[field]
    else:
        record = stored
    payload = _record_payload(record)
    if (
        payload.get("schema") != EXECUTABLE_PRESET_SCHEMA
        or type(payload.get("preset_id")) is not str
        or not payload["preset_id"]
        or len(payload["preset_id"]) > 52
        or type(payload.get("preset_version")) is not int or payload["preset_version"] < 1
        or payload.get("account_id") != account_id
        or type(payload.get("strategy_version")) is not str or not payload["strategy_version"]
        or record.get("preset_digest") != executable_preset_digest(payload)
    ):
        raise PaperPresetError("PAPER_PRESET_RECORD_INVALID")
    parent = payload.get("parent")
    if parent is not None and (
        type(parent) is not dict
        or set(parent) != {"preset_id", "preset_version", "preset_digest"}
        or type(parent.get("preset_id")) is not str
        or type(parent.get("preset_version")) is not int
        or type(parent.get("preset_digest")) is not str
        or not parent["preset_digest"].startswith("sha256:")
        or parent["preset_version"] != payload["preset_version"] - 1
        or parent["preset_id"] != payload["preset_id"]
    ):
        raise PaperPresetError("PAPER_PRESET_PARENT_INVALID")
    wrapper = payload.get("account_configuration")
    if type(wrapper) is not dict or set(wrapper) != {"schema", "digest", "body"} or type(wrapper.get("body")) is not dict:
        raise PaperPresetError("PAPER_PRESET_CONFIGURATION_INVALID")
    try:
        body = _parse_body((json.dumps(wrapper["body"], ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8"))
    except (PaperAccountConfigError, TypeError, ValueError, OverflowError) as exc:
        code = getattr(exc, "code", "PAPER_PRESET_CONFIGURATION_INVALID")
        raise PaperPresetError(code) from None
    if wrapper.get("schema") != body.get("schema") or wrapper.get("digest") != body.get("digest"):
        raise PaperPresetError("PAPER_PRESET_CONFIGURATION_INVALID")
    return record


def _derive_preset_configuration(
    base: Mapping[str, Any], changes: Mapping[str, Any], *,
    command_key: str, workspace: object,
) -> dict[str, Any]:
    """Derive typed preset changes, including a verified saved strategy target."""
    strategy_version = changes.get("strategy_version")
    editable_changes = {
        field: value for field, value in changes.items()
        if field != "strategy_version"
    }
    derivation_base: Mapping[str, Any] = base
    if strategy_version is not None:
        _saved_strategy_identity(workspace, strategy_version)
        if base.get("strategy_version") != strategy_version:
            revised_base = dict(base)
            revised_base["strategy_version"] = strategy_version
            revised_base["digest"] = _body_digest(revised_base)
            try:
                derivation_base = _parse_body((
                    json.dumps(
                        revised_base, ensure_ascii=True, sort_keys=True,
                        separators=(",", ":"), allow_nan=False,
                    ) + "\n"
                ).encode("utf-8"))
            except (PaperAccountConfigError, TypeError, ValueError, OverflowError) as exc:
                code = getattr(exc, "code", "PAPER_PRESET_CONFIGURATION_INVALID")
                raise PaperPresetError(code) from None
    try:
        return derive_executable_preset_configuration(
            derivation_base, editable_changes, command_key=command_key,
        )
    except PaperAccountConfigError as exc:
        raise PaperPresetError(exc.code) from None


def _build_preset_derivation_context(
    *, workspace: StrategyWorkspaceStore, account_id: str,
    current_configuration: Mapping[str, Any], target: Mapping[str, Any],
) -> dict[str, Any]:
    """Rebuild every immutable preset version from CONFIG and its audit events."""
    list_presets = getattr(workspace, "list_executable_presets", None)
    list_events = getattr(workspace, "list_preset_events", None)
    if not callable(list_presets) or not callable(list_events):
        raise PaperPresetError("PAPER_PRESET_DERIVATION_ARCHIVE_UNAVAILABLE")
    try:
        presets = list_presets(expected_account_id=account_id)
        events = list_events(
            preset_id=target["preset_id"], expected_account_id=account_id,
        )
    except Exception as exc:
        code = getattr(exc, "code", "PAPER_PRESET_DERIVATION_ARCHIVE_UNAVAILABLE")
        raise PaperPresetError(code) from None
    if not isinstance(presets, list) or not isinstance(events, list):
        raise PaperPresetError("PAPER_PRESET_DERIVATION_ARCHIVE_INVALID")

    versions: dict[int, dict[str, Any]] = {}
    for value in presets:
        record = _validated_record(value, account_id=account_id)
        if record["preset_id"] != target["preset_id"]:
            continue
        version = record["preset_version"]
        if version <= target["preset_version"]:
            if version in versions:
                raise PaperPresetError("PAPER_PRESET_DERIVATION_ARCHIVE_INVALID")
            versions[version] = record
    if versions.get(target["preset_version"], {}).get("preset_digest") != target.get("preset_digest"):
        raise PaperPresetError("PAPER_PRESET_DERIVATION_ARCHIVE_INVALID")

    event_by_version: dict[int, Mapping[str, Any]] = {}
    for item in events:
        event = item.get("event") if isinstance(item, Mapping) else None
        if (
            not isinstance(event, Mapping)
            or event.get("event_type") not in {"PRESET_CREATED", "PRESET_COPIED", "PRESET_EDITED"}
            or event.get("preset_id") != target["preset_id"]
        ):
            continue
        version = event.get("preset_version")
        if type(version) is not int or version > target["preset_version"]:
            continue
        if version in event_by_version:
            raise PaperPresetError("PAPER_PRESET_DERIVATION_ARCHIVE_INVALID")
        event_by_version[version] = event

    lineage: list[dict[str, Any]] = []
    prior: dict[str, Any] | None = None
    for version in range(1, target["preset_version"] + 1):
        record = versions.get(version)
        event = event_by_version.get(version)
        if record is None or event is None:
            raise PaperPresetError("PAPER_PRESET_DERIVATION_ARCHIVE_INVALID")
        expected_parent = None if prior is None else {
            "preset_id": prior["preset_id"],
            "preset_version": prior["preset_version"],
            "preset_digest": prior["preset_digest"],
        }
        details = event.get("details")
        changes = details.get("changes") if isinstance(details, Mapping) else None
        if (
            event.get("account_id") != account_id
            or event.get("preset_digest") != record.get("preset_digest")
            or event.get("parent_version") not in (None, version - 2)
            or not isinstance(details, Mapping)
            or set(details) != {"changes", "parent"}
            or details.get("parent") != expected_parent
            or record.get("parent") != expected_parent
            or (prior is not None and (
                (
                    record.get("strategy_version") != prior.get("strategy_version")
                    and type(changes) is dict
                    and changes.get("strategy_version") != record.get("strategy_version")
                )
                or (type(changes) is not dict)
                or record.get("account_id") != prior.get("account_id")
            ))
        ):
            raise PaperPresetError("PAPER_PRESET_DERIVATION_ARCHIVE_INVALID")
        if type(changes) is not dict:
            raise PaperPresetError("PAPER_PRESET_DERIVATION_ARCHIVE_INVALID")
        if (
            "strategy_version" in changes
            and changes["strategy_version"] != record.get("strategy_version")
        ):
            raise PaperPresetError("PAPER_PRESET_DERIVATION_ARCHIVE_INVALID")
        lineage.append({
            "preset": {
                **_record_payload(record),
                "preset_digest": record["preset_digest"],
            },
            "changes": dict(changes),
        })
        prior = record

    body = dict(current_configuration)
    try:
        for item in lineage:
            versioned = item["preset"]
            target_body = versioned["account_configuration"]["body"]
            derived = _derive_preset_configuration(
                body, item["changes"], command_key=target_body.get("command_key"),
                workspace=workspace,
            )
            if derived != target_body:
                raise PaperPresetError("PAPER_PRESET_CONFIGURATION_DERIVATION_MISMATCH")
            body = target_body
    except PaperPresetError:
        raise
    except PaperAccountConfigError as exc:
        raise PaperPresetError(exc.code) from None
    return dict(_safe_json({
        "schema": "AQN-PAPER-PRESET-DERIVATION-CONTEXT/1",
        "base_configuration": dict(current_configuration),
        "lineage": lineage,
    }))


def _present(value: Mapping[str, Any], field: str) -> dict[str, Any]:
    return {"present": field in value, **({"value": value[field]} if field in value else {})}


def _field_diff(before: Mapping[str, Any], after: Mapping[str, Any]) -> dict[str, Any]:
    fields: dict[str, Any] = {}
    for field in _EDITABLE_CONFIGURATION_FIELDS:
        if (field in before) != (field in after) or before.get(field) != after.get(field):
            fields[field] = {"before": _present(before, field), "after": _present(after, field)}
    if before.get("strategy_version") != after.get("strategy_version"):
        fields["strategy_version"] = {
            "before": _present(before, "strategy_version"),
            "after": _present(after, "strategy_version"),
        }
    if before.get("schedule") != after.get("schedule"):
        before_schedule = before.get("schedule")
        after_schedule = after.get("schedule")
        fields["schedule"] = {
            "before": {
                "version": before_schedule.get("version"),
                "run_times": before_schedule.get("run_times"),
            } if type(before_schedule) is dict else {"present": False},
            "after": {
                "version": after_schedule.get("version"),
                "run_times": after_schedule.get("run_times"),
            } if type(after_schedule) is dict else {"present": False},
        }
    return fields


def _public_record(record: Mapping[str, Any]) -> dict[str, Any]:
    wrapper = record["account_configuration"]
    body = wrapper["body"]
    editable = {field: body[field] for field in _EDITABLE_CONFIGURATION_FIELDS if field in body}
    # An omitted legacy field is an effective 12 months; this DTO projection
    # does not rewrite the stored CONFIG body or its digest.
    editable.setdefault("minimum_listing_calendar_months", 12)
    editable["strategy_version"] = record["strategy_version"]
    schedule = body.get("schedule")
    if type(schedule) is dict:
        editable["schedule"] = {"version": schedule.get("version"), "run_times": schedule.get("run_times")}
    return {
        "schema": record["schema"],
        "preset_id": record["preset_id"],
        "preset_version": record["preset_version"],
        "parent": record["parent"],
        "account_id": record["account_id"],
        "strategy_version": record["strategy_version"],
        "preset_digest": record["preset_digest"],
        "configuration_schema": wrapper["schema"],
        "configuration_digest": wrapper["digest"],
        "typed_configuration": editable,
        "title": record.get("title"),
        "state": record.get("state", "DRAFT"),
        "created_at": record.get("created_at"),
        "field_diff": record.get("field_diff", {}),
    }


class PaperPresetService:
    """Orchestrate typed versions, resource-owner previews, and App activation.

    The constructor accepts only the existing factory-issued application and
    its exact StrategyWorkspace store. Profile, account, Lease and resources
    are derived from those owners; no caller-supplied identity can be bound.
    """

    def __init__(self, *, application: object, workspace: object, optimization_candidate_guard=None):
        try:
            app = require_issued_paper_application(application)
        except PaperApplicationError as exc:
            raise PaperPresetError(exc.code) from None
        if type(workspace) is not StrategyWorkspaceStore:
            raise PaperPresetError("PAPER_PRESET_WORKSPACE_OWNER_INVALID")
        lease = getattr(app, "_profile_lease", None)
        resources = getattr(app, "_runtime_qualification_resources", None)
        if (
            type(lease) is not ProfileLease
            or type(resources) is not PaperRuntimeResources
            or workspace._profile_lease is not lease
            or workspace.profile.resolve(strict=True) != app._profile_dir.resolve(strict=True)
            or app._profile_dir.resolve(strict=True) != Path(lease.profile_root).resolve(strict=True)
            or app._spec.account_configuration_schema not in {
                "AQN-PAPER-ACCOUNT-CONFIG/6", "AQN-PAPER-ACCOUNT-CONFIG/7",
            }
        ):
            raise PaperPresetError("PAPER_PRESET_OWNER_BINDING_INVALID")
        try:
            resources.runtime_qualification_binding()
        except Exception as exc:
            code = getattr(exc, "code", "PAPER_PRESET_RUNTIME_OWNER_INVALID")
            raise PaperPresetError(code) from None
        self._application = app
        self._workspace = workspace
        self._profile_lease = lease
        self._resources = resources
        self._profile = app._profile_dir.resolve(strict=True)
        self._account_id = app._spec.account_id
        self._lock = RLock()
        self._previews: dict[str, dict[str, Any]] = {}
        self._activated_commands: dict[str, tuple[str, dict[str, Any]]] = {}
        if optimization_candidate_guard is not None and not callable(optimization_candidate_guard):
            raise PaperPresetError("PAPER_PRESET_OPTIMIZATION_GUARD_INVALID")
        self._optimization_candidate_guard = optimization_candidate_guard

    def _assert_optimization_candidate(self, batch_id, preset_digest):
        if type(batch_id) is not str or not batch_id or len(batch_id) > 160:
            raise PaperPresetError("PAPER_PRESET_OPTIMIZATION_BATCH_INVALID")
        guard = getattr(self, "_optimization_candidate_guard", None)
        if not callable(guard):
            raise PaperPresetError("PAPER_PRESET_OPTIMIZATION_GUARD_UNAVAILABLE")
        try:
            identity = guard(batch_id, preset_digest)
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code) is None:
                code = "PAPER_PRESET_OPTIMIZATION_REVIEW_UNAVAILABLE"
            raise PaperPresetError(code) from None
        if type(identity) is not dict or identity != {
            "account_id": self._account_id, "batch_id": batch_id,
            "preset_digest": preset_digest,
        }:
            raise PaperPresetError("PAPER_PRESET_OPTIMIZATION_BINDING_INVALID")

    def _assert_live_binding(self) -> dict[str, Any]:
        try:
            app = require_issued_paper_application(self._application)
        except PaperApplicationError as exc:
            raise PaperPresetError(exc.code) from None
        if (
            app is not self._application
            or app._profile_lease is not self._profile_lease
            or app._runtime_qualification_resources is not self._resources
            or app._closed or app._closing
            or app._spec.account_id != self._account_id
        ):
            raise PaperPresetError("PAPER_PRESET_OWNER_BINDING_INVALID")
        try:
            with self._profile_lease.operation():
                configured = inspect_account_configuration(self._profile)
            if configured.get("status") != "CONFIGURED" or type(configured.get("configuration")) is not dict:
                raise PaperPresetError("PAPER_PRESET_ACCOUNT_CONFIGURATION_NOT_READY")
            body = configured["configuration"]
            binding = self._resources.runtime_qualification_binding()
            if (
                body.get("account_id") != self._account_id
                or body.get("digest") != app._spec.account_configuration_digest
                or body.get("digest") != app._account_configuration_digest
                or binding.get("account_id") != self._account_id
                or binding.get("configuration_digest") != body.get("digest")
            ):
                raise PaperPresetError("PAPER_PRESET_ACCOUNT_CONFIGURATION_STALE")
            return body
        except PaperPresetError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", "PAPER_PRESET_ACCOUNT_CONFIGURATION_UNAVAILABLE")
            raise PaperPresetError(code) from None

    def inspect_current_strategy_version(self) -> dict[str, Any]:
        current = self._assert_live_binding()
        strategy_version = current["strategy_version"]
        configuration_digest = _scoped_digest(current["digest"])
        active_preset_digest = None
        identity_reader = getattr(
            self._application, "_current_runtime_strategy_identity", None,
        )
        if callable(identity_reader):
            try:
                identity = identity_reader()
            except Exception as exc:
                code = getattr(exc, "code", "PAPER_STRATEGY_SWITCH_SESSION_BINDING_INVALID")
                raise PaperPresetError(code) from None
            if (
                type(identity) is not tuple or len(identity) != 3
                or type(identity[0]) is not str or not identity[0]
                or type(identity[1]) is not str
                or _PLAIN_SHA256.fullmatch(identity[1]) is None
                or not isinstance(identity[2], Mapping)
                or identity[2].get("account_id") != self._account_id
            ):
                raise PaperPresetError("PAPER_STRATEGY_SWITCH_SESSION_BINDING_INVALID")
            strategy_version = identity[0]
            configuration_digest = _scoped_digest(identity[1])
            projection = getattr(self._application, "preset_activation_snapshot", None)
            if callable(projection):
                try:
                    activation = projection()
                except Exception as exc:
                    activation = None
                reference = (
                    activation.get("active_reference")
                    if isinstance(activation, Mapping) else None
                )
                if isinstance(reference, Mapping):
                    reference_configuration = reference.get("configuration_digest")
                    reference_preset = reference.get("preset_digest")
                    if reference_configuration == configuration_digest:
                        try:
                            active_record = self._get_record(
                                reference_preset, include_derivation_context=False,
                            )
                        except PaperPresetError as exc:
                            raise PaperPresetError(
                                "PAPER_STRATEGY_SWITCH_ACTIVE_PRESET_INVALID"
                            ) from exc
                        if (
                            active_record.get("strategy_version") != strategy_version
                            or _scoped_digest(active_record["account_configuration"]["digest"])
                            != configuration_digest
                        ):
                            raise PaperPresetError(
                                "PAPER_STRATEGY_SWITCH_ACTIVE_PRESET_INVALID"
                            )
                        active_preset_digest = active_record["preset_digest"]
            if (
                strategy_version != current["strategy_version"]
                and active_preset_digest is None
            ):
                raise PaperPresetError("PAPER_STRATEGY_SWITCH_ACTIVE_PRESET_UNRESOLVED")
            if (
                configuration_digest != _scoped_digest(current["digest"])
                and active_preset_digest is None
            ):
                raise PaperPresetError("PAPER_STRATEGY_SWITCH_ACTIVE_PRESET_UNRESOLVED")
        return {
            "account_id": self._account_id,
            "strategy_version": strategy_version,
            "configuration_digest": configuration_digest,
            "active_preset_digest": active_preset_digest,
        }

    def _get_record(
        self, preset_digest: str, *, include_derivation_context: bool = True,
    ) -> dict[str, Any]:
        list_method = getattr(self._workspace, "list_executable_presets", None)
        get_method = getattr(self._workspace, "get_executable_preset", None)
        if not callable(list_method) or not callable(get_method):
            raise PaperPresetError("PAPER_PRESET_ARCHIVE_API_UNAVAILABLE")
        requested_digest = _scoped_digest(preset_digest)
        try:
            listed = list_method(expected_account_id=self._account_id)
            matches = [
                item for item in listed
                if isinstance(item, Mapping)
                and _scoped_digest(item.get("preset_digest")) == requested_digest
            ]
            if len(matches) != 1:
                raise PaperPresetError("PAPER_PRESET_NOT_FOUND")
            value = get_method(
                preset_id=matches[0].get("preset_id"),
                expected_account_id=self._account_id,
                preset_version=matches[0].get("preset_version"),
                preset_digest=requested_digest,
            )
        except Exception as exc:
            code = getattr(exc, "code", "PAPER_PRESET_ARCHIVE_UNAVAILABLE")
            raise PaperPresetError(code) from None
        record = _validated_record(value, account_id=self._account_id)
        if include_derivation_context:
            record["_preset_derivation_context"] = self._preset_derivation_context(record)
        return record

    def _preset_derivation_context(self, target: Mapping[str, Any]) -> dict[str, Any]:
        current = self._assert_live_binding()
        return _build_preset_derivation_context(
            workspace=self._workspace,
            account_id=self._account_id,
            current_configuration=current,
            target=target,
        )

    def _attach_field_diff(
        self, record: dict[str, Any], *, current_configuration: Mapping[str, Any],
    ) -> dict[str, Any]:
        parent = record.get("parent")
        if isinstance(parent, Mapping):
            parent_record = self._get_record(
                parent["preset_digest"], include_derivation_context=False,
            )
            base = parent_record["account_configuration"]["body"]
        else:
            base = current_configuration
        record["field_diff"] = _field_diff(
            base, record["account_configuration"]["body"],
        )
        return record

    def _append_event(
        self, record: Mapping[str, Any], *, event_type: str,
        details: Mapping[str, Any], command_key: str,
    ) -> dict[str, Any]:
        method = getattr(self._workspace, "append_preset_event", None)
        if not callable(method):
            raise PaperPresetError("PAPER_PRESET_ARCHIVE_API_UNAVAILABLE")
        event = {
            "event_type": event_type,
            "preset_id": record["preset_id"],
            "preset_version": record["preset_version"],
            "preset_digest": record["preset_digest"],
            "account_id": self._account_id,
            "details": dict(details),
        }
        try:
            result = method(
                command_key=command_key,
                expected_account_id=self._account_id,
                event=dict(_safe_json(event)),
                author="PAPER_PRESET_SERVICE",
            )
        except Exception as exc:
            code = getattr(exc, "code", "PAPER_PRESET_ARCHIVE_UNAVAILABLE")
            raise PaperPresetError(code) from None
        return dict(_safe_json(dict(result))) if isinstance(result, Mapping) else dict(event)

    def _lookup_activation_receipt(self, command_key: str) -> dict[str, Any] | None:
        lookup = getattr(self._application, "preset_activation_receipt", None)
        if not callable(lookup):
            raise PaperPresetError("PAPER_PRESET_RECEIPT_LOOKUP_UNAVAILABLE")
        try:
            value = lookup(command_key)
        except Exception as exc:
            code = getattr(exc, "code", "PAPER_PRESET_RECEIPT_LOOKUP_UNAVAILABLE")
            raise PaperPresetError(code) from None
        if value is None:
            return None
        return _validated_activation_receipt(value, include_projection=True)

    def _archive_activation_receipt(
        self, *, command_key: str, receipt: Mapping[str, Any],
    ) -> dict[str, Any]:
        stable_receipt = _validated_activation_receipt(receipt)
        try:
            record = self._get_record(
                stable_receipt["preset_digest"], include_derivation_context=False,
            )
        except PaperPresetError as exc:
            raise PaperPresetError(
                "PAPER_PRESET_ACTIVATION_ARCHIVE_INCOMPLETE",
                details={"receipt": stable_receipt, "archive_reason": exc.code},
            ) from None
        if (
            stable_receipt["preset_ref"] != {
                "preset_id": record["preset_id"],
                "version": record["preset_version"],
            }
            or stable_receipt["configuration_digest"]
            != _scoped_digest(record["account_configuration"]["digest"])
        ):
            raise PaperPresetError("PAPER_PRESET_ACTIVATION_RECEIPT_INVALID")
        strategy_switch = stable_receipt.get("strategy_switch")
        if strategy_switch is not None:
            try:
                identity = _saved_strategy_identity(
                    self._workspace, strategy_switch["strategy_version"],
                )
            except PaperPresetError:
                raise PaperPresetError("PAPER_PRESET_ACTIVATION_RECEIPT_INVALID") from None
            if (
                strategy_switch["strategy_version"] != record["strategy_version"]
                or strategy_switch["strategy_digest"]
                != "sha256:" + identity["strategy_digest"]
            ):
                raise PaperPresetError("PAPER_PRESET_ACTIVATION_RECEIPT_INVALID")
        details = {
            "owner_id": "PaperApplication/PaperScheduler",
            "receipt_id": _canonical_hash(stable_receipt),
            "effective_task_key": stable_receipt["task_key"],
            "qualification_report_digest": stable_receipt["qualification_report_digest"],
            "activation_generation": stable_receipt["activation_generation"],
            "receipt": stable_receipt,
        }
        event_command = "preset-activation-" + hashlib.sha256(
            command_key.encode("utf-8")
        ).hexdigest()[:40]
        try:
            stored = self._append_event(
                record, event_type="ACTIVATION_RECEIPT", details=details,
                command_key=event_command,
            )
        except PaperPresetError as exc:
            raise PaperPresetError(
                "PAPER_PRESET_ACTIVATION_ARCHIVE_INCOMPLETE",
                details={
                    "receipt": stable_receipt,
                    "request_digest": stable_receipt["request_digest"],
                    "archive_reason": exc.code,
                },
            ) from None
        event = stored.get("event") if isinstance(stored, Mapping) else None
        if isinstance(event, Mapping):
            archived = event.get("details", {}).get("receipt")
            if not isinstance(archived, Mapping) or _validated_activation_receipt(archived) != stable_receipt:
                raise PaperPresetError("PAPER_PRESET_ACTIVATION_ARCHIVE_INCOMPLETE")
        return stable_receipt

    @staticmethod
    def _archive_qualification_report(
        qualification_dto: Mapping[str, Any],
    ) -> dict[str, Any]:
        # Workspace rejects capability-shaped keys. The owner report digest,
        # state, binding, dependencies, and reasons are retained; the two
        # always-false Broker/Live display fields are not part of its evidence.
        return {
            key: value for key, value in qualification_dto.items()
            if key not in {"broker_capability", "live_capability"}
        }

    @staticmethod
    def _activation_receipt_matches_reference(
        receipt: Mapping[str, Any], reference: Mapping[str, Any],
    ) -> bool:
        task_key = reference.get(
            "task_key", reference.get("activation_task_key"),
        )
        return bool(
            receipt.get("task_key") == task_key
            and receipt.get("preset_ref") == reference.get("preset_ref")
            and receipt.get("preset_digest") == reference.get("preset_digest")
            and receipt.get("configuration_digest") == reference.get("configuration_digest")
            and receipt.get("activation_generation") == reference.get("activation_generation")
        )

    def _archived_activation_receipts(
        self, records: list[dict[str, Any]],
    ) -> tuple[list[dict[str, Any]], list[str]]:
        method = getattr(self._workspace, "list_preset_events", None)
        if not callable(method):
            return [], ["PAPER_PRESET_ARCHIVE_API_UNAVAILABLE"]
        receipts: list[dict[str, Any]] = []
        blockers: list[str] = []
        records_by_preset: dict[str, dict[int, dict[str, Any]]] = {}
        for record in records:
            preset_id = record.get("preset_id")
            version = record.get("preset_version")
            if type(preset_id) is not str or type(version) is not int:
                blockers.append("PAPER_PRESET_ARCHIVE_RESULT_INVALID")
                continue
            versions = records_by_preset.setdefault(preset_id, {})
            previous = versions.get(version)
            if previous is not None and previous.get("preset_digest") != record.get("preset_digest"):
                blockers.append("PAPER_PRESET_ACTIVATION_ARCHIVE_INVALID")
                continue
            versions[version] = record

        receipt_identities: set[str] = set()
        for preset_id, versions in records_by_preset.items():
            try:
                events = method(
                    preset_id=preset_id,
                    expected_account_id=self._account_id,
                )
                if not isinstance(events, list):
                    raise PaperPresetError("PAPER_PRESET_ARCHIVE_RESULT_INVALID")
            except Exception as exc:
                blockers.append(getattr(exc, "code", "PAPER_PRESET_ARCHIVE_UNAVAILABLE"))
                continue
            for item in events:
                event = item.get("event") if isinstance(item, Mapping) else None
                if not isinstance(event, Mapping) or event.get("event_type") != "ACTIVATION_RECEIPT":
                    continue
                details = event.get("details")
                value = details.get("receipt") if isinstance(details, Mapping) else None
                if value is None:
                    continue
                try:
                    receipt = _validated_activation_receipt(value)
                    version = event.get("preset_version")
                    record = versions.get(version) if type(version) is int else None
                    if (
                        record is None
                        or event.get("preset_id") != preset_id
                        or event.get("account_id") != self._account_id
                        or event.get("preset_digest") != record["preset_digest"]
                        or receipt["preset_digest"] != record["preset_digest"]
                        or receipt["preset_ref"] != {"preset_id": preset_id, "version": version}
                    ):
                        raise PaperPresetError("PAPER_PRESET_ACTIVATION_ARCHIVE_INVALID")
                    identity = _canonical_hash(receipt)
                    if identity in receipt_identities:
                        continue
                    receipt_identities.add(identity)
                    receipts.append(receipt)
                except Exception as exc:
                    blockers.append(getattr(exc, "code", "PAPER_PRESET_ARCHIVE_UNAVAILABLE"))
        return receipts, list(dict.fromkeys(blockers))

    def _reconcile_activation_projection(
        self, activation: Mapping[str, Any], records: list[dict[str, Any]],
    ) -> tuple[dict[str, Any], list[str]]:
        projection = dict(_safe_json(dict(activation)))
        receipts, blockers = self._archived_activation_receipts(records)
        unresolved: list[dict[str, Any]] = []
        for field in ("active_reference", "pending_reference"):
            reference = projection.get(field)
            if reference is None:
                continue
            if not isinstance(reference, Mapping):
                blockers.append("PAPER_PRESET_SCHEDULER_PROJECTION_INVALID")
                projection[field] = None
                continue
            if any(self._activation_receipt_matches_reference(item, reference) for item in receipts):
                continue
            command_key = next((
                reference.get(key) for key in (
                    "command_key", "activation_command_key", "source_command_key",
                ) if type(reference.get(key)) is str and reference.get(key)
            ), None)
            if command_key is None:
                unresolved.append(dict(reference))
                projection[field] = None
                blockers.append("PAPER_PRESET_ACTIVATION_ARCHIVE_UNRECONCILED")
                continue
            try:
                receipt = self._lookup_activation_receipt(command_key)
                if receipt is None or not self._activation_receipt_matches_reference(receipt, reference):
                    raise PaperPresetError("PAPER_PRESET_ACTIVATION_RECEIPT_REFERENCE_MISMATCH")
                receipt = self._archive_activation_receipt(
                    command_key=command_key, receipt=receipt,
                )
                receipts.append(receipt)
            except PaperPresetError as exc:
                unresolved.append(dict(reference))
                projection[field] = None
                blockers.append(exc.code)
        if unresolved or blockers:
            projection["unreconciled_references"] = unresolved
            projection["reconciliation_state"] = "INCOMPLETE"
        else:
            projection["reconciliation_state"] = "COMPLETE"
        return projection, list(dict.fromkeys(blockers))

    def create(self, request: Mapping[str, Any]) -> dict[str, Any]:
        if not isinstance(request, Mapping):
            raise PaperPresetError("PAPER_PRESET_CREATE_REQUEST_INVALID")
        request = dict(request)
        if set(request) not in (
            {"command_key", "title", "changes"},
            {"command_key", "title", "changes", "parent_preset_digest"},
        ):
            raise PaperPresetError("PAPER_PRESET_CREATE_REQUEST_INVALID")
        command_key = _command_key(request.get("command_key"))
        title = _title(request.get("title"))
        changes = request.get("changes")
        if type(changes) is not dict:
            raise PaperPresetError("PAPER_PRESET_CHANGE_INVALID")
        requested_strategy_version = changes.get("strategy_version")
        if "strategy_version" in changes:
            _saved_strategy_identity(self._workspace, requested_strategy_version)
        current = self._assert_live_binding()
        active_strategy = self.inspect_current_strategy_version()
        parent_record = None
        parent_digest = request.get("parent_preset_digest")
        if parent_digest is None:
            parent_digest = active_strategy.get("active_preset_digest")
        if parent_digest is not None:
            if type(parent_digest) is not str or not parent_digest.startswith("sha256:"):
                raise PaperPresetError("PAPER_PRESET_PARENT_INVALID")
            parent_record = self._get_record(
                parent_digest, include_derivation_context=False,
            )
            base = parent_record["account_configuration"]["body"]
            parent_ref = {
                "preset_id": parent_record["preset_id"],
                "preset_version": parent_record["preset_version"],
                "preset_digest": parent_record["preset_digest"],
            }
            if (
                parent_record["strategy_version"] != active_strategy["strategy_version"]
                and requested_strategy_version != parent_record["strategy_version"]
            ):
                raise PaperPresetError("PAPER_PRESET_PARENT_ACCOUNT_VERSION_MISMATCH")
            if (
                requested_strategy_version is not None
                and parent_record["strategy_version"] not in {
                    active_strategy["strategy_version"], requested_strategy_version,
                }
            ):
                raise PaperPresetError("PAPER_PRESET_PARENT_ACCOUNT_VERSION_MISMATCH")
            preset_id = parent_record["preset_id"]
            preset_version = parent_record["preset_version"] + 1
        else:
            base = current
            parent_ref = None
            preset_id = _PRESET_ID_PREFIX + hashlib.sha256(
                (self._account_id + "\x00" + command_key).encode("utf-8")
            ).hexdigest()[:24]
            preset_version = 1
        if preset_version > 2_147_483_647:
            raise PaperPresetError("PAPER_PRESET_VERSION_EXHAUSTED")
        editable_changes = {
            field: value for field, value in changes.items()
            if field != "strategy_version"
        }
        try:
            changes = normalize_executable_preset_changes(base, editable_changes)
        except PaperAccountConfigError as exc:
            raise PaperPresetError(exc.code) from None
        if requested_strategy_version is not None:
            changes["strategy_version"] = requested_strategy_version
        body = _derive_preset_configuration(
            base, changes, command_key=command_key, workspace=self._workspace,
        )
        unsigned = {
            "schema": EXECUTABLE_PRESET_SCHEMA,
            "preset_id": preset_id,
            "preset_version": preset_version,
            "parent": parent_ref,
            "account_id": self._account_id,
            "strategy_version": body["strategy_version"],
            "account_configuration": {
                "schema": body["schema"],
                "digest": body["digest"],
                "body": body,
            },
        }
        record = {
            **unsigned,
            "preset_digest": executable_preset_digest(unsigned),
            "title": title,
            "state": "DRAFT",
            "created_at": now_iso(),
            "field_diff": _field_diff(base, body),
        }
        _safe_json(record)
        save = getattr(self._workspace, "save_executable_preset", None)
        if not callable(save):
            raise PaperPresetError("PAPER_PRESET_ARCHIVE_API_UNAVAILABLE")
        try:
            immutable = {field: record[field] for field in _PRESET_UNSIGNED_FIELDS}
            immutable["preset_digest"] = record["preset_digest"]
            saved = save(
                command_key=command_key,
                title=title,
                preset=immutable,
                expected_account_id=self._account_id,
                changes=changes,
                author="USER",
            )
        except Exception as exc:
            code = getattr(exc, "code", "PAPER_PRESET_ARCHIVE_UNAVAILABLE")
            raise PaperPresetError(code) from None
        stored = _validated_record(saved if isinstance(saved, Mapping) else record, account_id=self._account_id)
        stored["field_diff"] = _field_diff(base, body)
        return _public_record(stored)

    def create_optimization_candidate(self, request: Mapping[str, Any]) -> dict[str, Any]:
        """Append a draft optimization child through the original preset owner.

        The caller may change the seven typed, executable preset fields. Risk
        values are projected into the CONFIG owner's ``risk_envelope`` change
        shape and normalized by ``normalize_executable_preset_changes`` in
        ``create``. Immutable versioning remains with that owner; this method
        never previews or activates a candidate.
        """
        if (
            not isinstance(request, Mapping)
            or not {"command_key", "title", "changes"} <= set(request)
            or set(request) - {
                "command_key", "title", "changes", "parent_preset_digest",
                "strategy_version",
            }
            or type(request.get("changes")) is not dict
            or (not request["changes"] and "strategy_version" not in request)
            or set(request["changes"]) - _OPTIMIZATION_CHANGE_FIELDS
            or (
                "parent_preset_digest" in request
                and (
                    type(request.get("parent_preset_digest")) is not str
                    or _SCOPED_SHA256.fullmatch(request["parent_preset_digest"]) is None
                )
            )
            or (
                "strategy_version" in request
                and (
                    type(request.get("strategy_version")) is not str
                    or not request["strategy_version"]
                    or len(request["strategy_version"]) > 128
                )
            )
        ):
            raise PaperPresetError("PAPER_PRESET_OPTIMIZATION_CANDIDATE_INVALID")
        normalized_request = dict(request)
        changes = dict(request["changes"])
        target_strategy_version = request.get("strategy_version")
        strategy_identity = None
        if target_strategy_version is not None:
            strategy_identity = _saved_strategy_identity(
                self._workspace, target_strategy_version,
            )
        owner_changes: dict[str, Any] = {}
        risk_changes = {
            field: changes.pop(field)
            for field in tuple(changes)
            if field in _OPTIMIZATION_RISK_FIELDS
        }
        if risk_changes:
            owner_changes["risk_envelope"] = risk_changes
        owner_changes.update(changes)
        if target_strategy_version is not None:
            owner_changes["strategy_version"] = target_strategy_version
        normalized_request["changes"] = owner_changes
        normalized_request.pop("strategy_version", None)
        preset = self.create(normalized_request)
        if strategy_identity is not None:
            preset["strategy_version_digest"] = strategy_identity["strategy_digest"]
        return preset

    def preview_activation(self, request: Mapping[str, Any]) -> dict[str, Any]:
        if not isinstance(request, Mapping) or set(request) not in (
            {"preset_digest"}, {"preset_digest", "optimization_batch_id"},
        ):
            raise PaperPresetError("PAPER_PRESET_PREVIEW_REQUEST_INVALID")
        preset_digest = request.get("preset_digest")
        if type(preset_digest) is not str or not preset_digest.startswith("sha256:"):
            raise PaperPresetError("PAPER_PRESET_DIGEST_INVALID")
        current = self._assert_live_binding()
        record = self._get_record(preset_digest)
        optimization_batch_id = request.get("optimization_batch_id")
        if "optimization_batch_id" in request:
            self._assert_optimization_candidate(optimization_batch_id, preset_digest)
        record = self._attach_field_diff(record, current_configuration=current)
        qualification = None
        activation_target = None
        try:
            qualification = self._resources.inspect_preset_qualification(
                application=self._application,
                profile_lease=self._profile_lease,
                execution_policy=self._application._spec.policy,
                preset_record=record,
            )
            if type(qualification) is not PaperPresetQualificationReport:
                raise PaperPresetError("PAPER_PRESET_QUALIFICATION_REPORT_INVALID")
            qualification_dto = qualification.as_dict()
        except (PaperRuntimeResourceError, PaperPresetError) as exc:
            code = getattr(exc, "code", "PAPER_PRESET_QUALIFICATION_UNAVAILABLE")
            failed_report = getattr(exc, "report", None)
            if type(failed_report) is PaperPresetQualificationReport:
                qualification = failed_report
                qualification_dto = failed_report.as_dict()
            else:
                qualification_dto = {
                    "schema": "AQN-PAPER-PRESET-QUALIFICATION/1",
                    "state": "NOT_READY",
                    "reason_codes": [code],
                    "dependencies": [],
                    "broker_capability": False,
                    "live_capability": False,
                }
        blockers = tuple(qualification_dto.get("reason_codes", ()))
        if qualification is not None and qualification.state != "ADMISSIBLE" and not blockers:
            blockers = ("PAPER_PRESET_QUALIFICATION_NOT_ADMISSIBLE",)
        preview_ref = None
        strategy_identity = None
        switch_snapshot = None
        disposition_options = None
        try:
            active_strategy = self.inspect_current_strategy_version()
        except PaperPresetError as exc:
            blockers = tuple(dict.fromkeys((*blockers, exc.code)))
            active_strategy = None
        strategy_switch_required = (
            active_strategy is not None
            and record["strategy_version"] != active_strategy.get("strategy_version")
        )
        if qualification is not None and qualification.state == "ADMISSIBLE" and not blockers:
            try:
                target_method = getattr(
                    self._application, "inspect_preset_activation_target", None,
                )
                if not callable(target_method):
                    raise PaperPresetError("PAPER_PRESET_ACTIVATION_OWNER_UNAVAILABLE")
                activation_target = dict(_safe_json(dict(target_method())))
                if (
                    type(activation_target.get("expected_head")) is not dict
                    or set(activation_target["expected_head"]) != {"sequence", "digest"}
                    or type(activation_target["expected_head"].get("sequence")) is not int
                    or activation_target["expected_head"]["sequence"] < 0
                    or type(activation_target["expected_head"].get("digest")) is not str
                    or not _SCOPED_SHA256.fullmatch(activation_target["expected_head"]["digest"])
                    or type(activation_target.get("task_key")) is not str
                    or not activation_target["task_key"]
                    or type(activation_target.get("scheduled_for")) is not str
                    or type(activation_target.get("schedule_id")) is not str
                    or not activation_target["schedule_id"]
                    or type(activation_target.get("manifest_version")) is not int
                    or activation_target["manifest_version"] < 1
                    or type(activation_target.get("manifest_digest")) is not str
                    or not _SCOPED_SHA256.fullmatch(activation_target["manifest_digest"])
                ):
                    raise PaperPresetError("PAPER_PRESET_ACTIVATION_TARGET_INVALID")
            except Exception as exc:
                code = getattr(exc, "code", "PAPER_PRESET_ACTIVATION_TARGET_NOT_READY")
                blockers = tuple(dict.fromkeys((*blockers, code)))
        if (
            strategy_switch_required and activation_target is not None and not blockers
            and qualification is not None and qualification.state == "ADMISSIBLE"
        ):
            try:
                strategy_identity = _saved_strategy_identity(
                    self._workspace, record["strategy_version"],
                )
                switch_snapshot = _strategy_switch_snapshot(
                    self._application, account_id=self._account_id,
                )
                if (
                    switch_snapshot["current_strategy_version"]
                    != active_strategy.get("strategy_version")
                    or record["strategy_version"] == switch_snapshot["current_strategy_version"]
                ):
                    raise PaperPresetError("PAPER_STRATEGY_SWITCH_PREVIEW_STALE")
                disposition_options = list(_STRATEGY_SWITCH_DISPOSITION_OPTIONS)
            except PaperPresetError as exc:
                blockers = tuple(dict.fromkeys((*blockers, exc.code)))
                strategy_identity = None
                switch_snapshot = None
                disposition_options = None
        qualification_reasons = tuple(qualification_dto.get("reason_codes", ()))
        qualification_admissible = (
            qualification is not None
            and qualification.state == "ADMISSIBLE"
            and not qualification_reasons
        )
        report_digest = (
            _scoped_digest(qualification.evidence_digest) if qualification is not None
            else _canonical_hash(qualification_dto)
        )
        archived_report = self._archive_qualification_report(qualification_dto)
        qualification_event_type = (
            "QUALIFICATION_RECORDED" if qualification_admissible else "PRESET_NOT_READY"
        )
        qualification_event_details: dict[str, Any] = {
            "owner_id": (
                "PaperRuntimeQualification" if qualification is not None
                else "PaperPresetService"
            ),
            "report_digest": report_digest,
            "reason_codes": list(qualification_reasons),
            "report": archived_report,
        }
        if not qualification_admissible and not qualification_event_details["reason_codes"]:
            qualification_event_details["reason_codes"] = [
                "PAPER_PRESET_QUALIFICATION_NOT_ADMISSIBLE",
            ]
        qualification_event_request = {
            "event_type": qualification_event_type,
            "preset_digest": record["preset_digest"],
            "details": qualification_event_details,
        }
        qualification_event_command = "preset-qualification-" + _canonical_hash(
            qualification_event_request
        )[7:47]
        qualification_archived = False
        try:
            self._append_event(
                record, event_type=qualification_event_type,
                details=qualification_event_details,
                command_key=qualification_event_command,
            )
            qualification_archived = True
        except PaperPresetError as exc:
            blockers = tuple(dict.fromkeys((*blockers, exc.code)))
        if qualification_admissible and not blockers and activation_target is not None and qualification_archived:
            preview_ref = secrets.token_urlsafe(32)
        if preview_ref is not None:
            with self._lock:
                preview_cache = {
                    "record": record,
                    "qualification": qualification,
                    "created_monotonic": monotonic(),
                    "activation_recorded_at": now_iso(),
                    "evidence_digest": qualification.evidence_digest,
                    "activation_target": activation_target,
                }
                if optimization_batch_id is not None:
                    preview_cache["optimization_batch_id"] = optimization_batch_id
                if strategy_switch_required:
                    preview_cache.update({
                        "strategy_identity": strategy_identity,
                        "strategy_switch_snapshot": switch_snapshot,
                        "old_order_disposition_options": disposition_options,
                    })
                self._previews[preview_ref] = preview_cache
        response = {
            "schema": "AQN-PAPER-PRESET-ACTIVATION-PREVIEW/1",
            "state": "PREVIEW_AVAILABLE" if preview_ref is not None else "NOT_READY",
            "preset": _public_record(record),
            "diff": record.get("field_diff", {}),
            "qualification": qualification_dto,
            "blockers": list(dict.fromkeys(blockers)),
            "preview_ref": preview_ref,
            "expires_in_seconds": int(_PREVIEW_TTL_SECONDS) if preview_ref is not None else None,
        }
        if preview_ref is not None and strategy_switch_required:
            response["strategy_switch_snapshot"] = switch_snapshot
            response["old_order_disposition_options"] = disposition_options
        return response

    def activate(self, request: Mapping[str, Any]) -> dict[str, Any]:
        if (
            not isinstance(request, Mapping)
            or set(request) not in (
                {"command_key", "preview_ref"},
                {"command_key", "preview_ref", "old_order_disposition"},
            )
        ):
            raise PaperPresetError("PAPER_PRESET_ACTIVATE_REQUEST_INVALID")
        command_key = _command_key(request.get("command_key"))
        preview_ref = request.get("preview_ref")
        if type(preview_ref) is not str or not 32 <= len(preview_ref) <= 128:
            raise PaperPresetError("PAPER_PRESET_PREVIEW_REF_INVALID")
        has_disposition = "old_order_disposition" in request
        disposition = request.get("old_order_disposition")
        if has_disposition and disposition not in _STRATEGY_SWITCH_DISPOSITIONS:
            raise PaperPresetError("PAPER_STRATEGY_SWITCH_OLD_ORDER_DISPOSITION_INVALID")
        request_digest = (
            _approved_strategy_switch_request_digest(
                command_key, preview_ref, disposition,
            )
            if has_disposition
            else _activation_request_digest(command_key, preview_ref)
        )
        with self._lock:
            cached = self._previews.get(preview_ref)
            replay = self._activated_commands.get(command_key)
        if replay is not None:
            if replay[0] != request_digest:
                raise PaperPresetError("PAPER_PRESET_ACTIVATION_COMMAND_KEY_CONFLICT")
            return dict(replay[1])

        # Scheduler is the activation authority. Look up the command before
        # consulting ephemeral preview state so a cold service can replay or
        # forward-archive an already committed reservation.
        committed = self._lookup_activation_receipt(command_key)
        if committed is not None:
            committed_switch = committed.get("strategy_switch")
            if (
                committed["request_digest"] != request_digest
                or (committed_switch is not None) != has_disposition
                or (
                    has_disposition
                    and committed_switch.get("old_order_disposition") != disposition
                )
            ):
                raise PaperPresetError("PAPER_PRESET_ACTIVATION_COMMAND_KEY_CONFLICT")
            receipt = self._archive_activation_receipt(
                command_key=command_key, receipt=committed,
            )
            response = self._activation_public_result(receipt, committed)
            with self._lock:
                self._activated_commands[command_key] = (request_digest, response)
                self._previews.pop(preview_ref, None)
            return dict(response)

        self._assert_live_binding()
        if (
            cached is None
            or type(cached.get("created_monotonic")) not in {int, float}
            or monotonic() - cached["created_monotonic"] > _PREVIEW_TTL_SECONDS
        ):
            with self._lock:
                self._previews.pop(preview_ref, None)
            raise PaperPresetError("PAPER_PRESET_PREVIEW_REF_EXPIRED")
        is_switch_preview = any(
            key in cached for key in (
                "strategy_identity", "strategy_switch_snapshot",
                "old_order_disposition_options",
            )
        )
        if is_switch_preview:
            if not has_disposition:
                raise PaperPresetError("PAPER_STRATEGY_SWITCH_OLD_ORDER_DISPOSITION_REQUIRED")
            if (
                not isinstance(cached.get("strategy_identity"), Mapping)
                or not isinstance(cached.get("strategy_switch_snapshot"), Mapping)
                or cached.get("old_order_disposition_options")
                != _STRATEGY_SWITCH_DISPOSITION_OPTIONS
                or disposition not in cached["old_order_disposition_options"]
            ):
                raise PaperPresetError("PAPER_STRATEGY_SWITCH_PREVIEW_INVALID")
        elif has_disposition:
            raise PaperPresetError("PAPER_STRATEGY_SWITCH_PREVIEW_INVALID")
        record = self._get_record(cached["record"]["preset_digest"])
        # Only a new activation is checked. Committed receipt replay above
        # remains available even when later reports or owners are unavailable.
        if "optimization_batch_id" in cached:
            self._assert_optimization_candidate(
                cached["optimization_batch_id"], record["preset_digest"],
            )
        qualification = self._resources.inspect_preset_qualification(
            application=self._application,
            profile_lease=self._profile_lease,
            execution_policy=self._application._spec.policy,
            preset_record=record,
        )
        if (
            qualification.state != "ADMISSIBLE"
            or qualification.evidence_digest != cached["evidence_digest"]
            or qualification.preset_digest != record["preset_digest"]
        ):
            try:
                self._append_event(
                    record,
                    event_type="PRESET_NOT_READY",
                    details={
                        "owner_id": "PaperRuntimeQualification",
                        "report_digest": _scoped_digest(qualification.evidence_digest),
                        "reason_codes": list(qualification.reason_codes) or ["PAPER_PRESET_NOT_READY"],
                        "recorded_at": now_iso(),
                    },
                    command_key="preset-stale-" + secrets.token_hex(16),
                )
            except PaperPresetError:
                pass
            with self._lock:
                self._previews.pop(preview_ref, None)
            raise PaperPresetError(
                "PAPER_PRESET_PREVIEW_STALE",
                details={"reason_codes": list(qualification.reason_codes)},
            )
        with self._lock:
            prior = self._activated_commands.get(command_key)
            if prior is not None:
                if prior[0] != request_digest:
                    raise PaperPresetError("PAPER_PRESET_ACTIVATION_COMMAND_KEY_CONFLICT")
                return dict(prior[1])
        target = cached["activation_target"]
        preset_ref = {"preset_id": record["preset_id"], "version": record["preset_version"]}
        try:
            if is_switch_preview:
                reserve_switch = getattr(
                    self._application, "reserve_approved_strategy_switch", None,
                )
                if not callable(reserve_switch):
                    raise PaperPresetError("PAPER_STRATEGY_SWITCH_ACTIVATION_OWNER_UNAVAILABLE")
                reserved = reserve_switch(
                    command_key=command_key,
                    preview_ref=preview_ref,
                    old_order_disposition=disposition,
                )
            else:
                reserve = getattr(self._application, "reserve_preset_activation", None)
                if not callable(reserve):
                    raise PaperPresetError("PAPER_PRESET_ACTIVATION_OWNER_UNAVAILABLE")
                reserved = reserve(
                    command_key=command_key,
                    expected_head=target["expected_head"],
                    expected_task_key=target["task_key"],
                    preset_ref=preset_ref,
                    preset_digest=record["preset_digest"],
                    configuration_digest=_scoped_digest(qualification.configuration_digest),
                    qualification_report_digest=_scoped_digest(qualification.evidence_digest),
                    request_digest=request_digest,
                )
        except Exception as exc:
            code = getattr(exc, "code", "PAPER_PRESET_ACTIVATION_FAILED")
            # A failure can be returned after the Scheduler commit. Resolve
            # that uncertain outcome by the original command key; never send
            # another reservation command.
            try:
                committed = self._lookup_activation_receipt(command_key)
            except PaperPresetError:
                raise PaperPresetError("PAPER_PRESET_ACTIVATION_OUTCOME_UNKNOWN") from None
            if committed is None:
                raise PaperPresetError(code) from None
            if committed["request_digest"] != request_digest:
                raise PaperPresetError("PAPER_PRESET_ACTIVATION_COMMAND_KEY_CONFLICT") from None
            receipt = committed
        else:
            reserved_receipt = _validated_activation_receipt(
                reserved, request_digest=request_digest,
            )
            if (
                reserved_receipt.get("task_key") != target["task_key"]
                or reserved_receipt.get("scheduled_for") != target["scheduled_for"]
                or reserved_receipt.get("schedule_id") != target["schedule_id"]
                or reserved_receipt.get("manifest_version") != target["manifest_version"]
                or reserved_receipt.get("manifest_digest") != target["manifest_digest"]
                or reserved_receipt.get("preset_ref") != preset_ref
                or reserved_receipt.get("preset_digest") != record["preset_digest"]
                or reserved_receipt.get("configuration_digest")
                != _scoped_digest(qualification.configuration_digest)
                or reserved_receipt.get("qualification_report_digest")
                != _scoped_digest(qualification.evidence_digest)
            ):
                raise PaperPresetError("PAPER_PRESET_ACTIVATION_RECEIPT_INVALID")
            committed = self._lookup_activation_receipt(command_key)
            if (
                committed is None
                or _activation_authority_receipt(committed) != reserved_receipt
            ):
                raise PaperPresetError(
                    "PAPER_PRESET_ACTIVATION_RECEIPT_LOOKUP_MISMATCH",
                    details={"request_digest": request_digest},
                )
            receipt = committed
        authority_receipt = _activation_authority_receipt(receipt)
        switch = authority_receipt.get("strategy_switch")
        if (switch is not None) != is_switch_preview:
            raise PaperPresetError("PAPER_PRESET_ACTIVATION_RECEIPT_INVALID")
        if is_switch_preview:
            identity = cached["strategy_identity"]
            snapshot = cached["strategy_switch_snapshot"]
            if (
                not isinstance(switch, Mapping)
                or switch.get("strategy_version") != record["strategy_version"]
                or switch.get("strategy_digest")
                != _scoped_digest(identity.get("strategy_digest"))
                or switch.get("expected_ledger_version") != snapshot.get("ledger_version")
                or switch.get("old_order_snapshot_digest")
                != _scoped_digest(snapshot.get("old_order_snapshot_digest"))
                or switch.get("old_order_disposition") != disposition
            ):
                raise PaperPresetError("PAPER_PRESET_ACTIVATION_RECEIPT_INVALID")
        try:
            stable_receipt = self._archive_activation_receipt(
                command_key=command_key, receipt=receipt,
            )
        except PaperPresetError as exc:
            if exc.code == "PAPER_PRESET_ACTIVATION_ARCHIVE_INCOMPLETE":
                raise
            raise PaperPresetError(
                "PAPER_PRESET_ACTIVATION_ARCHIVE_INCOMPLETE",
                details={
                    "receipt": receipt,
                    "request_digest": request_digest,
                    "archive_reason": exc.code,
                },
            ) from None
        response = self._activation_public_result(stable_receipt, committed)
        with self._lock:
            self._activated_commands[command_key] = (request_digest, response)
            self._previews.pop(preview_ref, None)
        return response

    @staticmethod
    def _activation_public_result(
        receipt: Mapping[str, Any], projection: Mapping[str, Any] | None,
    ) -> dict[str, Any]:
        result = _activation_authority_receipt(receipt)
        if isinstance(projection, Mapping):
            for field in _ACTIVATION_RECEIPT_PROJECTION_FIELDS:
                if field in projection:
                    result[field] = projection[field]
        return result

    def snapshot(self) -> dict[str, Any]:
        blockers: list[str] = []
        current = None
        try:
            current = self._assert_live_binding()
            runtime_report = self._resources.inspect_runtime_qualification(
                profile_lease=self._profile_lease,
                execution_policy=self._application._spec.policy,
            )
            qualification = runtime_report.as_dict()
            blockers.extend(runtime_report.reason_codes)
        except Exception as exc:
            code = getattr(exc, "code", "PAPER_PRESET_SNAPSHOT_UNAVAILABLE")
            blockers.append(code)
            qualification = {
                "schema": "AQN-PAPER-RUNTIME-QUALIFICATION/1",
                "state": "NOT_READY",
                "reason_codes": [code],
                "dependencies": [],
                "broker_capability": False,
                "live_capability": False,
            }
        list_method = getattr(self._workspace, "list_executable_presets", None)
        records: list[dict[str, Any]] = []
        stored_records: list[dict[str, Any]] = []
        if not callable(list_method):
            blockers.append("PAPER_PRESET_ARCHIVE_API_UNAVAILABLE")
        else:
            try:
                listed = list_method(expected_account_id=self._account_id)
                if isinstance(listed, Mapping):
                    listed = listed.get("versions", listed.get("executable_presets", []))
                if not isinstance(listed, list):
                    raise PaperPresetError("PAPER_PRESET_ARCHIVE_RESULT_INVALID")
                stored_records = [
                    _validated_record(item, account_id=self._account_id)
                    for item in listed
                ]
                by_digest = {item["preset_digest"]: item for item in stored_records}
                for item in stored_records:
                    parent = item.get("parent")
                    base_record = by_digest.get(
                        parent.get("preset_digest") if isinstance(parent, Mapping) else None
                    )
                    if base_record is not None:
                        base_body = base_record["account_configuration"]["body"]
                        item["field_diff"] = _field_diff(
                            base_body, item["account_configuration"]["body"],
                        )
                    elif current is not None:
                        item["field_diff"] = _field_diff(
                            current, item["account_configuration"]["body"],
                        )
                    else:
                        item["field_diff"] = {}
                records = [_public_record(item) for item in stored_records]
            except Exception as exc:
                blockers.append(getattr(exc, "code", "PAPER_PRESET_ARCHIVE_UNAVAILABLE"))
        activation_view = None
        projection = getattr(self._application, "preset_activation_snapshot", None)
        if callable(projection):
            try:
                projected = projection()
                if isinstance(projected, Mapping):
                    activation_view, reconcile_blockers = self._reconcile_activation_projection(
                        projected, stored_records,
                    )
                    blockers.extend(reconcile_blockers)
                else:
                    raise PaperPresetError("PAPER_PRESET_SCHEDULER_PROJECTION_INVALID")
            except Exception as exc:
                blockers.append(getattr(exc, "code", "PAPER_PRESET_SCHEDULER_PROJECTION_UNAVAILABLE"))
        else:
            blockers.append("PAPER_PRESET_SCHEDULER_PROJECTION_UNAVAILABLE")
        current_listing_months = None
        if current is not None and isinstance(activation_view, Mapping):
            current_listing_months = current.get(
                "minimum_listing_calendar_months", 12,
            )
            active_reference = activation_view.get("active_reference")
            if isinstance(active_reference, Mapping):
                active_digest = active_reference.get("preset_digest")
                active_record = next((
                    item for item in stored_records
                    if item.get("preset_digest") == active_digest
                ), None)
                if active_record is None:
                    current_listing_months = None
                else:
                    active_body = active_record["account_configuration"]["body"]
                    current_listing_months = active_body.get(
                        "minimum_listing_calendar_months", 12,
                    )
            elif activation_view.get("unreconciled_references"):
                current_listing_months = None
        return {
            "schema": "AQN-PAPER-EXECUTABLE-PRESETS/1",
            "account_id": self._account_id,
            "configuration_digest": current.get("digest") if current else None,
            "minimum_listing_calendar_months": current_listing_months,
            "executable_presets": records,
            "activation": dict(_safe_json(dict(activation_view))) if isinstance(activation_view, Mapping) else None,
            "qualification": qualification,
            "blockers": list(dict.fromkeys(blockers)),
            "free_text_is_draft_only": True,
            "broker_capability": False,
            "live_capability": False,
        }


__all__ = ["PaperPresetError", "PaperPresetService"]
