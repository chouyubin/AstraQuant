"""Strict declarative data reference for a future Paper daily scope.

This module validates shape and canonical encoding only.  It grants no
source, activation, account, qualification, or order authority.
"""
from __future__ import annotations

from collections.abc import Mapping
import json
import re


SCHEMA_ID = "AQN-PAPER-DAILY-SCOPE-TASK-BINDING/1"
_MAX_BINDING_BYTES = 16 * 1024
_MAX_ID_CHARS = 160
_MAX_JSON_DEPTH = 8
_SHA256_LOWER = re.compile(r"[0-9a-f]{64}")
_SNAPSHOT_REF = re.compile(r"snapshot-content:sha256:[0-9a-f]{64}")
_ENVELOPE_KEYS = frozenset({
    "schema_id",
    "account_id",
    "root_configuration_digest",
    "scope_id",
    "parent_scope_id",
    "parent_policy_id",
    "parent_policy_digest",
    "policy_id",
    "calendar_id",
    "universe_id",
    "source_state_digest",
    "calendar_proposal_ref",
    "universe_proposal_ref",
    "source_authority",
    "activation_authority",
})
_ID_KEYS = frozenset({
    "account_id",
    "scope_id",
    "parent_scope_id",
    "parent_policy_id",
    "policy_id",
    "calendar_id",
    "universe_id",
})
_DIGEST_KEYS = frozenset({
    "root_configuration_digest",
    "parent_policy_digest",
    "source_state_digest",
})
_REF_KEYS = frozenset({
    "calendar_proposal_ref",
    "universe_proposal_ref",
})


class DailyScopeBindingError(ValueError):
    """Stable validation failure for the declarative scope binding."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def _invalid(code: str = "DAILY_SCOPE_BINDING_INVALID") -> DailyScopeBindingError:
    return DailyScopeBindingError(code)


def _valid_id(value: object) -> bool:
    return (
        type(value) is str
        and bool(value)
        and len(value) <= _MAX_ID_CHARS
        and not any(
            char.isspace() or ord(char) < 32 or 127 <= ord(char) <= 159
            for char in value
        )
    )


def _validate_value(value: object) -> None:
    if not isinstance(value, Mapping):
        raise _invalid()
    if set(value) != _ENVELOPE_KEYS or any(type(key) is not str for key in value):
        raise _invalid()
    if value["schema_id"] != SCHEMA_ID:
        raise _invalid()
    for key in _ID_KEYS:
        if not _valid_id(value[key]):
            raise _invalid()
    for key in _DIGEST_KEYS:
        candidate = value[key]
        if type(candidate) is not str or _SHA256_LOWER.fullmatch(candidate) is None:
            raise _invalid()
    for key in _REF_KEYS:
        candidate = value[key]
        if candidate is not None and (
            type(candidate) is not str or _SNAPSHOT_REF.fullmatch(candidate) is None
        ):
            raise _invalid()
    if value["calendar_proposal_ref"] is None and value["universe_proposal_ref"] is None:
        raise _invalid()
    for key in ("source_authority", "activation_authority"):
        if value[key] is not False:
            raise _invalid()


def canonical_daily_scope_task_binding(value: Mapping) -> str:
    """Return the one canonical JSON encoding, or raise a stable error."""
    try:
        _validate_value(value)
        encoded = json.dumps(
            dict(value),
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    except DailyScopeBindingError:
        raise
    except (TypeError, ValueError, UnicodeError) as exc:
        raise _invalid() from exc
    if len(encoded) > _MAX_BINDING_BYTES:
        raise _invalid("DAILY_SCOPE_BINDING_TOO_LARGE")
    return encoded.decode("utf-8")


def _depth_exceeds(text: str) -> bool:
    depth = 0
    in_string = False
    escaped = False
    for char in text:
        if in_string:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                in_string = False
            continue
        if char == '"':
            in_string = True
        elif char in "{[":
            depth += 1
            if depth > _MAX_JSON_DEPTH:
                return True
        elif char in "}]":
            depth -= 1
    return False

def _reject_constant(_value: str) -> object:
    raise _invalid("DAILY_SCOPE_BINDING_MALFORMED")


def _reject_duplicate_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise _invalid("DAILY_SCOPE_BINDING_MALFORMED")
        result[key] = value
    return result


def parse_daily_scope_task_binding(text: str) -> dict:
    """Parse strict canonical binding JSON into a validated dictionary."""
    if type(text) is not str:
        raise _invalid()
    try:
        encoded = text.encode("utf-8")
    except UnicodeError as exc:
        raise _invalid("DAILY_SCOPE_BINDING_MALFORMED") from exc
    if len(encoded) > _MAX_BINDING_BYTES:
        raise _invalid("DAILY_SCOPE_BINDING_TOO_LARGE")
    if _depth_exceeds(text):
        raise _invalid("DAILY_SCOPE_BINDING_MALFORMED")
    try:
        value = json.loads(
            text,
            object_pairs_hook=_reject_duplicate_pairs,
            parse_constant=_reject_constant,
        )
    except DailyScopeBindingError:
        raise
    except (json.JSONDecodeError, RecursionError, TypeError, ValueError) as exc:
        raise _invalid("DAILY_SCOPE_BINDING_MALFORMED") from exc
    if not isinstance(value, dict):
        raise _invalid()
    _validate_value(value)
    canonical = canonical_daily_scope_task_binding(value)
    if text != canonical:
        raise _invalid("DAILY_SCOPE_BINDING_MALFORMED")
    return value