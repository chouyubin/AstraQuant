"""Immutable D032 exit-version evidence in the original SnapshotStore.

An archived binding proves content integrity only. The actual account owners
must separately re-prove acquisition orders, approved risk, published scope,
Source rights and Ledger/Session registration before using this version.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import hashlib
import re

from aq_next.daily_scope_archive import (
    _canonical_json_bytes, _require_original_store, _strict_json_bytes,
    _validate_account_id, _validate_configuration_digest,
)
from aq_next.execution.daily_held_exit import daily_held_exit_capability
from aq_next.execution.paper_default_policy import (
    PaperDefaultPolicy, paper_default_policy_from_manifest,
)
from aq_next.persistence.ledger import canonical


SCHEMA_ID = "AQN-PAPER-DAILY-HELD-EXIT-BINDING/1"
_ID = re.compile(r"daily-held-exit-binding-([0-9a-f]{64})\Z")
_MAX_BYTES = 4 * 1024 * 1024
_FIELDS = frozenset({
    "schema_id", "account_id", "configuration_digest", "scope_id",
    "origin_order_ids", "policy_manifest", "trading_days",
    "source_authority", "activation_authority", "execution_authority",
})


class DailyScopeExitArchiveError(ValueError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class DailyHeldExitBinding:
    binding_id: str
    account_id: str
    configuration_digest: str
    scope_id: str
    origin_order_ids: tuple[str, ...]
    policy: PaperDefaultPolicy
    calendar_id: str
    trading_days: tuple[str, ...]
    risk_policy_id: str
    risk_policy_digest: str


def _validate_body(body):
    if (type(body) is not dict or set(body) != _FIELDS
            or body["schema_id"] != SCHEMA_ID
            or any(body[key] is not False for key in (
                "source_authority", "activation_authority", "execution_authority",
            ))):
        raise DailyScopeExitArchiveError("DAILY_HELD_EXIT_ARCHIVE_INVALID")
    _validate_account_id(body["account_id"], field_name="account_id")
    _validate_configuration_digest(
        body["configuration_digest"], field_name="configuration_digest",
    )
    origins = body["origin_order_ids"]
    if (type(origins) is not list or not origins or len(origins) > 10000
            or any(type(value) is not str or not value or len(value) > 256
                   or any(character.isspace() or ord(character) < 32
                          for character in value) for value in origins)
            or origins != sorted(set(origins))):
        raise DailyScopeExitArchiveError("DAILY_HELD_EXIT_ARCHIVE_ORIGINS_INVALID")
    days = body["trading_days"]
    if (type(days) is not list or len(days) < 2 or len(days) > 100000
            or any(type(value) is not str for value in days)
            or days != sorted(set(days))):
        raise DailyScopeExitArchiveError("DAILY_HELD_EXIT_ARCHIVE_CALENDAR_INVALID")
    try:
        if any(date.fromisoformat(value).isoformat() != value for value in days):
            raise ValueError()
    except (ValueError, TypeError):
        raise DailyScopeExitArchiveError("DAILY_HELD_EXIT_ARCHIVE_CALENDAR_INVALID") from None
    try:
        manifest = body["policy_manifest"]
        block = daily_held_exit_capability(manifest)
        policy = paper_default_policy_from_manifest(manifest)
        if (type(policy) is not PaperDefaultPolicy
                or canonical(policy.manifest()) != canonical(manifest)):
            raise ValueError()
    except Exception as exc:
        raise DailyScopeExitArchiveError("DAILY_HELD_EXIT_ARCHIVE_POLICY_INVALID") from exc
    if (body["scope_id"] != block["scope_id"]
            or body["configuration_digest"] != block["configuration_id"]
            or hashlib.sha256(canonical(days).encode("utf-8")).hexdigest()
                != block["calendar_digest"]):
        raise DailyScopeExitArchiveError("DAILY_HELD_EXIT_ARCHIVE_BINDING_MISMATCH")
    raw = _canonical_json_bytes(body)
    if len(raw) > _MAX_BYTES:
        raise DailyScopeExitArchiveError("DAILY_HELD_EXIT_ARCHIVE_INVALID")
    binding_id = "daily-held-exit-binding-" + hashlib.sha256(raw).hexdigest()
    return DailyHeldExitBinding(
        binding_id=binding_id, account_id=body["account_id"],
        configuration_digest=body["configuration_digest"], scope_id=body["scope_id"],
        origin_order_ids=tuple(origins), policy=policy,
        calendar_id=block["calendar_id"], trading_days=tuple(days),
        risk_policy_id=block["risk_policy_id"],
        risk_policy_digest=block["risk_policy_digest"],
    )


def _binding_body(
    *, account_id, configuration_digest, scope_id,
    origin_order_ids, execution_policy, trading_days,
):
    if (type(execution_policy) is not PaperDefaultPolicy
            or type(origin_order_ids) is not tuple
            or type(trading_days) is not tuple):
        raise DailyScopeExitArchiveError("DAILY_HELD_EXIT_ARCHIVE_INVALID")
    return {
        "schema_id": SCHEMA_ID, "account_id": account_id,
        "configuration_digest": configuration_digest, "scope_id": scope_id,
        "origin_order_ids": list(origin_order_ids),
        "policy_manifest": _strict_json_bytes(_canonical_json_bytes(execution_policy.manifest())),
        "trading_days": list(trading_days),
        "source_authority": False, "activation_authority": False,
        "execution_authority": False,
    }


def describe_daily_held_exit_binding(**inputs):
    """Compute inert content identity without creating or publishing bytes."""
    return _validate_body(_binding_body(**inputs))


def archive_daily_held_exit_binding(snapshot_store, **inputs):
    """Archive inert version data before the original App attempts a bind."""
    lease = _require_original_store(snapshot_store)
    body = _binding_body(**inputs)
    binding = _validate_body(body)
    raw = _canonical_json_bytes(body)
    with lease.operation():
        reference = snapshot_store.store_disclosure_artifact(raw)
        if reference != "snapshot-content:sha256:" + _ID.fullmatch(binding.binding_id)[1]:
            raise DailyScopeExitArchiveError("DAILY_HELD_EXIT_ARCHIVE_STORE_MISMATCH")
    return binding


def read_daily_held_exit_binding(
    snapshot_store, binding_id, *, expected_account_id, expected_configuration_digest,
):
    """Cold-read this exact immutable identity; never choose a latest version."""
    lease = _require_original_store(snapshot_store)
    match = _ID.fullmatch(binding_id) if type(binding_id) is str else None
    if match is None:
        raise DailyScopeExitArchiveError("DAILY_HELD_EXIT_ARCHIVE_ID_INVALID")
    with lease.operation():
        raw = snapshot_store.load_disclosure_artifact(
            "snapshot-content:sha256:" + match[1], match[1],
        )
        if (type(raw) is not bytes or len(raw) > _MAX_BYTES
                or hashlib.sha256(raw).hexdigest() != match[1]):
            raise DailyScopeExitArchiveError("DAILY_HELD_EXIT_ARCHIVE_CONTENT_MISMATCH")
        body = _strict_json_bytes(raw)
        binding = _validate_body(body)
        if (binding.binding_id != binding_id or _canonical_json_bytes(body) != raw
                or binding.account_id != expected_account_id
                or binding.configuration_digest != expected_configuration_digest):
            raise DailyScopeExitArchiveError("DAILY_HELD_EXIT_ARCHIVE_BINDING_MISMATCH")
    return binding
