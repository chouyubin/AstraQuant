"""Account-scoped model usage recorder and bounded provider proxy.

Only trusted UI/runtime code constructs grants and clients.  Research callers
receive ``complete(request_id, messages)`` and cannot supply a cheaper cost,
larger token limit, alternate model, endpoint, secret, or retry policy.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, is_dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
from enum import StrEnum
from contextlib import closing, contextmanager, nullcontext
from http.client import HTTPConnection, HTTPSConnection, HTTPException, IncompleteRead
import hashlib
import inspect
import ipaddress
import json
import math
from pathlib import Path
import re
import secrets
import socket
import sqlite3
import sys
import threading
import weakref
from time import monotonic
from typing import Any, Callable, Mapping, Sequence
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from aq_next.providers.openai_compatible import LLMProviderConfig, _endpoint, effective_request_options
from aq_next.providers.native_protocols import (
    ANTHROPIC_MESSAGES,
    GOOGLE_GEMINI_GENERATE_CONTENT,
    NATIVE_PROTOCOLS,
    NativeProtocolError,
    build_native_request_body,
    native_endpoint,
    native_headers,
    parse_native_completion,
    provider_type_for_protocol,
)
from aq_next.persistence.path_guard import (
    assert_owned_directory,
    assert_regular_owned_file,
    assert_sqlite_owned_paths,
)
from aq_next.persistence.profile_lease import (
    ProfileLease,
    ProfileLeaseError,
    ProfileLeaseLifecycleObservation,
    bind_profile_store_target,
    profile_store_sqlite_commit,
    profile_store_sqlite_operation,
)
from aq_next.paper_account_config import (
    AdmissionBlocker,
    Config6OwnerGenerationObservation,
    Config6ProspectiveSubject,
    validate_config6_owner_generation_observation,
    validate_config6_prospective_subject,
)


class BudgetKind(StrEnum):
    MODEL = "MODEL"
    DATA = "DATA"


class ConsumptionPolicy(StrEnum):
    """Project-side consumption policy; independent of provider request type."""

    LIMITED = "LIMITED"
    UNLIMITED = "UNLIMITED"


class EvidenceOrigin(StrEnum):
    TEST_SERVER = "TEST_SERVER"
    PROJECT_CONFIGURED = "PROJECT_CONFIGURED"
    VERIFIED_LOCAL_PROCESS = "VERIFIED_LOCAL_PROCESS"
    DEFERRED_LOCAL_PROCESS = "DEFERRED_LOCAL_PROCESS"
    REMOTE_TEST_SERVICE = "REMOTE_TEST_SERVICE"
    USER_CONFIGURED_LOCAL = "USER_CONFIGURED_LOCAL"
    USER_CONFIGURED_REMOTE = "USER_CONFIGURED_REMOTE"


class ModelLocation(StrEnum):
    LOCAL = "LOCAL"
    REMOTE = "REMOTE"


class ReservationStatus(StrEnum):
    RESERVED = "RESERVED"
    DISPATCHED = "DISPATCHED"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    INDETERMINATE = "INDETERMINATE"


class BudgetRequestType(StrEnum):
    MODEL_COMPLETION = "MODEL_COMPLETION"
    RESPONSES_INPUT_TOKEN_COUNT = "RESPONSES_INPUT_TOKEN_COUNT"
    DATA_PROVIDER_CALL = "DATA_PROVIDER_CALL"


class RequestCancellation:
    """Thread-safe cancellation signal with a stable, non-secret reason."""

    def __init__(self) -> None:
        self._event = threading.Event()
        self._lock = threading.Lock()
        self._code: str | None = None

    def cancel(self, code: str = "REQUEST_CANCELLED") -> None:
        if type(code) is not str or not _PRE_DISPATCH_GUARD_CODE.fullmatch(code):
            code = "REQUEST_CANCELLED"
        with self._lock:
            if self._code is None:
                self._code = code
        self._event.set()

    def is_set(self) -> bool:
        return self._event.is_set()

    @property
    def code(self) -> str | None:
        with self._lock:
            return self._code


MAX_DECIMAL_DIGITS = 38
MAX_DECIMAL_SCALE = 18
MAX_CALLS = 1_000_000
DEFAULT_MAX_INPUT_BYTES = 64_000
# Bounded ceiling for one provider request.  The pinned local CPU model was
# measured at 3.8-6.3 output tok/s, so a 384-token role response legitimately
# needs 61-101 s and a 60 s ceiling made the product path fail on every run
# (observed 2026-09-17).  The ceiling stays finite and fail-closed: exceeding
# it still raises a timeout and no intent is produced.  Non-local callers keep
# their own shorter configured timeouts; the product clamps them explicitly.
MAX_REQUEST_TIMEOUT_SECONDS = 420.0
_EMPTY_RESERVATIONS_HASH = hashlib.sha256(b"[]").hexdigest()
_EMPTY_POLICY_EVENT_HASH = "0" * 64
_GRANT_POLICY_OWNER_ID = "aq_next.providers.budgeted.BudgetStore.register_grant"
_GRANT_POLICY_OWNER_VERSION = 1
_MODEL_USAGE_POLICY_OWNER_ID = "aq_next.providers.configured_model.ConfiguredModelCapability"
_MODEL_USAGE_POLICY_OWNER_VERSION = 1
_LOCAL_MODEL_USAGE_POLICY_OWNER_ID = "aq_next.providers.local_llama.LocalLlamaProcessCapability"
_LOCAL_MODEL_USAGE_POLICY_OWNER_VERSION = 1
_DATA_USAGE_POLICY_OWNER_ID = "aq_next.providers.data.DataUsageCapability"
_DATA_USAGE_POLICY_OWNER_VERSION = 1
_PROFILE_BACKUP_V8_OWNER_SCHEMA = "BudgetStore.semantic-policy-reservations/1"
_PROFILE_BACKUP_V8_REFERENCE_FACTS_SCHEMA = (
    "AQN-BUDGET-PROFILE-BACKUP-REFERENCE-FACTS/1"
)
_PROFILE_BACKUP_V8_OWNER_VERSION = 1
_PROFILE_BACKUP_V8_OWNED_PATH = "model-budget.sqlite3"
_PROFILE_BACKUP_V8_BUDGET_REBIND_FIELD = "budget_policy_events.profile_binding_hash"
_PROFILE_BACKUP_V8_BUDGET_REBIND_OPERATION = "BudgetStore.profile_binding_rebind"
_PROFILE_BACKUP_V8_BUDGET_REBIND_SCHEMA = "AQN-BUDGET-STORE-PROFILE-BINDING-REBIND/1"
_PROFILE_BACKUP_V8_BUDGET_SUCCESSOR_SEAL = object()
_PROFILE_BACKUP_V8_BUDGET_SUCCESSOR_LOCK = threading.RLock()
_PROFILE_BACKUP_V8_BUDGET_SUCCESSOR_ISSUED: dict[
    int, tuple[weakref.ReferenceType, dict[str, object]]
] = {}

_CONFIG6_NAMESPACE_SCHEMA = "AQN-PAPER-CONFIG6-BUDGET-NAMESPACE/1"
_CONFIG6_CANDIDATE_SCHEMA = "AQN-PAPER-CONFIG6-GRANT-CANDIDATE/2"
_CONFIG6_RESULT_SCHEMA = "AQN-PAPER-CONFIG6-GRANT-RESULT/3"
_CONFIG6_CONTINUATION_SCHEMA = "AQN-PAPER-CONFIG6-MODEL-GRANT-OWN-COMMIT/1"
_CONFIG6_BINDINGS_TABLE = "budget_config6_candidate_bindings"
_CONFIG6_OWNER_SCHEMA_V2 = "BudgetStore.semantic-policy-reservations/2"


@dataclass(frozen=True, eq=False)
class BudgetCandidateNamespaceObservation:
    schema: str
    profile_binding_hash: str
    account_id: str
    grant_id: str
    namespace_state: str
    observed_schema_version: int | None
    namespace_generation: str
    state_digest: str
    blockers: tuple[AdmissionBlocker, ...]


@dataclass(frozen=True, eq=False)
class Config6GrantCandidate:
    schema: str
    candidate_id: str
    operation_id: str
    candidate_nonce: str
    prospective_candidate_digest: str
    candidate_digest: str
    account_id: str
    profile_binding_hash: str
    profile_lease: ProfileLeaseLifecycleObservation
    owner_generations: tuple[Config6OwnerGenerationObservation, ...]
    budget_namespace: BudgetCandidateNamespaceObservation
    model_grant_id: str
    model_grant_version: int
    model_account_id: str
    source_config_hash: str
    policy_hash: str
    planned_max_input_bytes: int
    planned_max_output_tokens: int


@dataclass(frozen=True, eq=False)
class Config6GrantEnsureResult:
    schema: str
    status: str
    account_id: str
    grant_id: str
    grant_version: int
    candidate_id: str
    candidate_digest: str
    prospective_candidate_digest: str
    operation_id: str
    source_config_hash: str
    policy_hash: str
    current_policy_event_hash: str
    own_commit_continuation: "Config6BudgetOwnerOwnCommitContinuation | None"


@dataclass(frozen=True, eq=False)
class Config6BudgetOwnerOwnCommitContinuation:
    schema: str
    owner_id: str
    continuation_nonce: str
    owner_instance_nonce: str
    candidate_id: str
    candidate_nonce: str
    operation_id: str
    prospective_candidate_digest: str
    candidate_digest: str
    account_id: str
    grant_id: str
    grant_version: int
    model_account_id: str
    profile_binding_hash: str
    source_config_hash: str
    policy_hash: str
    origin_generation_digest: str
    current_profile_binding_hash: str
    current_policy_event_id: str
    current_policy_event_hash: str
    binding_hash: str
    pre_commit_generation: int
    pre_commit_state_digest: str
    post_commit_generation: int
    post_commit_state_digest: str
    _issuer: object
    _owner_seal: object


def _has_test_budget_currency_tag(currency: str) -> bool:
    """Recognize explicit TEST tokens in a non-cash budget currency."""
    if type(currency) is not str:
        return False
    token: list[str] = []
    for character in currency.upper():
        if character.isalnum():
            token.append(character)
        elif token:
            if "".join(token) == "TEST":
                return True
            token.clear()
    return "".join(token) == "TEST"

_BUDGET_SCHEMA_V1_DDL = """
CREATE TABLE IF NOT EXISTS budget_grants (
    grant_id TEXT PRIMARY KEY,
    grant_version INTEGER NOT NULL,
    account_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    config_json TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    active INTEGER NOT NULL,
    reservation_count INTEGER NOT NULL,
    reserved_total TEXT NOT NULL,
    reservations_hash TEXT NOT NULL,
    state_hash TEXT NOT NULL,
    UNIQUE(account_id, kind)
);
CREATE TABLE IF NOT EXISTS budget_reservations (
    grant_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    reserved_cost TEXT NOT NULL,
    output_token_limit INTEGER NOT NULL,
    status TEXT NOT NULL,
    output TEXT,
    output_tokens INTEGER,
    error_code TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    PRIMARY KEY(grant_id, request_id),
    FOREIGN KEY(grant_id) REFERENCES budget_grants(grant_id)
);
"""

_BUDGET_RESERVATIONS_V2_DDL = """
CREATE TABLE IF NOT EXISTS budget_reservations (
    grant_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    reserved_cost TEXT NOT NULL,
    output_token_limit INTEGER NOT NULL,
    status TEXT NOT NULL,
    output TEXT,
    output_tokens INTEGER,
    error_code TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    request_type TEXT NOT NULL DEFAULT 'MODEL_COMPLETION',
    input_tokens INTEGER,
    PRIMARY KEY(grant_id, request_id),
    FOREIGN KEY(grant_id) REFERENCES budget_grants(grant_id)
);
"""

_BUDGET_GRANTS_V2_DDL = """
CREATE TABLE IF NOT EXISTS budget_grants (
    grant_id TEXT PRIMARY KEY,
    grant_version INTEGER NOT NULL,
    account_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    config_json TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    active INTEGER NOT NULL,
    reservation_count INTEGER NOT NULL,
    reserved_total TEXT NOT NULL,
    reservations_hash TEXT NOT NULL,
    state_hash TEXT NOT NULL,
    consumption_policy TEXT NOT NULL,
    legacy_limit_snapshot_json TEXT,
    UNIQUE(account_id, kind)
);
"""

_BUDGET_RESERVATIONS_V3_DDL = """
CREATE TABLE IF NOT EXISTS budget_reservations (
    grant_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    reserved_cost TEXT,
    output_token_limit INTEGER NOT NULL,
    status TEXT NOT NULL,
    output TEXT,
    output_tokens INTEGER,
    error_code TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    request_type TEXT NOT NULL DEFAULT 'MODEL_COMPLETION',
    input_tokens INTEGER,
    cost_status TEXT NOT NULL DEFAULT 'UNKNOWN',
    actual_cost TEXT,
    actual_cost_currency TEXT,
    PRIMARY KEY(grant_id, request_id),
    FOREIGN KEY(grant_id) REFERENCES budget_grants(grant_id)
);
"""

_BUDGET_RESERVATIONS_V4_DDL = """
CREATE TABLE IF NOT EXISTS budget_reservations (
    grant_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    reserved_cost TEXT,
    output_token_limit INTEGER NOT NULL,
    status TEXT NOT NULL,
    output TEXT,
    output_tokens INTEGER,
    error_code TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    request_type TEXT NOT NULL DEFAULT 'MODEL_COMPLETION',
    input_tokens INTEGER,
    cost_status TEXT NOT NULL DEFAULT 'UNKNOWN',
    actual_cost TEXT,
    actual_cost_currency TEXT,
    input_bytes INTEGER,
    policy_event_hash TEXT,
    historical_hash_version INTEGER NOT NULL DEFAULT 3,
    PRIMARY KEY(grant_id, request_id),
    FOREIGN KEY(grant_id) REFERENCES budget_grants(grant_id)
);
"""

_BUDGET_POLICY_EVENTS_DDL = """
CREATE TABLE IF NOT EXISTS budget_policy_events (
    grant_id TEXT NOT NULL,
    event_seq INTEGER NOT NULL,
    grant_version INTEGER NOT NULL,
    account_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    currency TEXT NOT NULL,
    grant_config_hash TEXT NOT NULL,
    historical_policy TEXT NOT NULL,
    effective_policy TEXT NOT NULL,
    source_config_hash TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    owner_version INTEGER NOT NULL,
    owner_hash TEXT NOT NULL,
    profile_binding_hash TEXT NOT NULL,
    max_input_bytes INTEGER NOT NULL,
    max_output_tokens INTEGER NOT NULL,
    previous_event_hash TEXT NOT NULL,
    event_hash TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY(grant_id, event_seq),
    UNIQUE(grant_id, event_hash),
    FOREIGN KEY(grant_id) REFERENCES budget_grants(grant_id)
);
"""

_BUDGET_OWNER_PATH_REBINDINGS_DDL = """
CREATE TABLE budget_owner_path_rebindings (
    operation_seq INTEGER NOT NULL PRIMARY KEY,
    record_json TEXT NOT NULL,
    record_sha256 TEXT NOT NULL
);
"""
_BUDGET_OWNER_PATH_REBINDINGS_TABLE = "budget_owner_path_rebindings"

_BUDGET_CONFIG6_CANDIDATE_BINDINGS_DDL = """
CREATE TABLE budget_config6_candidate_bindings (
    account_id TEXT NOT NULL,
    grant_id TEXT NOT NULL,
    grant_version INTEGER NOT NULL,
    candidate_id TEXT NOT NULL,
    candidate_digest TEXT NOT NULL,
    prospective_candidate_digest TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    source_config_hash TEXT NOT NULL,
    policy_hash TEXT NOT NULL,
    origin_generation_digest TEXT NOT NULL,
    current_profile_binding_hash TEXT NOT NULL,
    current_policy_event_id TEXT NOT NULL,
    current_policy_event_hash TEXT NOT NULL,
    binding_hash TEXT NOT NULL,
    PRIMARY KEY (account_id, grant_id),
    UNIQUE (operation_id),
    UNIQUE (candidate_id)
);
"""

_BUDGET_SCHEMA_TYPED_DDL = (
    _BUDGET_SCHEMA_V1_DDL.split("CREATE TABLE IF NOT EXISTS budget_reservations", 1)[0]
    + _BUDGET_RESERVATIONS_V2_DDL
)
_BUDGET_SCHEMA_VERSION_2_DDL = (
    _BUDGET_GRANTS_V2_DDL
    + _BUDGET_RESERVATIONS_V3_DDL
)
_BUDGET_SCHEMA_VERSION = 3
_CONFIG6_SQLITE_WRITE_ACTIONS = frozenset(
    getattr(sqlite3, name)
    for name in (
        "SQLITE_INSERT", "SQLITE_UPDATE", "SQLITE_DELETE",
        "SQLITE_CREATE_INDEX", "SQLITE_CREATE_TABLE", "SQLITE_CREATE_TEMP_INDEX",
        "SQLITE_CREATE_TEMP_TABLE", "SQLITE_CREATE_TEMP_TRIGGER", "SQLITE_CREATE_TEMP_VIEW",
        "SQLITE_CREATE_TRIGGER", "SQLITE_CREATE_VIEW", "SQLITE_DROP_INDEX", "SQLITE_DROP_TABLE",
        "SQLITE_DROP_TEMP_INDEX", "SQLITE_DROP_TEMP_TABLE", "SQLITE_DROP_TEMP_TRIGGER",
        "SQLITE_DROP_TEMP_VIEW", "SQLITE_DROP_TRIGGER", "SQLITE_DROP_VIEW", "SQLITE_ALTER_TABLE",
        "SQLITE_REINDEX", "SQLITE_ANALYZE", "SQLITE_ATTACH", "SQLITE_DETACH",
    )
    if hasattr(sqlite3, name)
)



_BUDGET_SCHEMA_DDL = (
    _BUDGET_GRANTS_V2_DDL
    + _BUDGET_RESERVATIONS_V4_DDL
    + _BUDGET_POLICY_EVENTS_DDL
)


def _normalized_schema_sql(sql: str | None) -> str:
    parts = re.split(r"('(?:''|[^'])*')", sql or "")
    compact = "".join(
        part if part.startswith("'") else re.sub(
            r'\breferences\s+"(budget_grants|budget_reservations)"', r"references \1",
            re.sub(r"\s+", " ", part.casefold()),
        )
        for part in parts
    ).strip().rstrip(";")
    compact = re.sub(
        r"^create\s+table\s+if\s+not\s+exists\b",
        "create table",
        compact,
        count=1,
    )
    # SQLite stores renamed table identifiers in double quotes after
    # ``ALTER TABLE ... RENAME TO``. Canonicalize only these two known table
    # names so a migrated v2 ledger reopens under the same exact schema check.
    for table_name in ("budget_grants", "budget_reservations", "budget_policy_events"):
        compact = re.sub(
            rf'^create\s+table\s+"?{re.escape(table_name)}"?(?=\s|\()',
            f"create table {table_name}",
            compact,
            count=1,
        )
    return compact


def _budget_schema_profile(db: sqlite3.Connection) -> int | None:
    """Return the recognized ledger version, or None for an empty database."""
    objects = db.execute(
        "SELECT type,name,sql FROM sqlite_master "
        "WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
    ).fetchall()
    if not objects:
        if db.execute("PRAGMA user_version").fetchone()[0] != 0:
            raise ValueError("BUDGET_SCHEMA_VERSION_INVALID")
        return None
    names = {(row[0], row[1]) for row in objects}
    expected_v2_names = {("table", "budget_grants"), ("table", "budget_reservations")}
    expected_v3_names = expected_v2_names | {("table", "budget_policy_events")}
    expected_v3_rebinding_names = expected_v3_names | {
        ("table", _BUDGET_OWNER_PATH_REBINDINGS_TABLE),
    }
    expected_v4_names = expected_v3_names | {("table", _CONFIG6_BINDINGS_TABLE)}
    expected_v4_rebinding_names = expected_v4_names | {
        ("table", _BUDGET_OWNER_PATH_REBINDINGS_TABLE),
    }
    if names not in (
        expected_v2_names, expected_v3_names, expected_v3_rebinding_names,
        expected_v4_names, expected_v4_rebinding_names,
    ):
        raise ValueError("BUDGET_SCHEMA_OBJECTS_INVALID")
    actual = {row[1]: _normalized_schema_sql(row[2]) for row in objects}

    def expected(ddl: str) -> dict[str, str]:
        result: dict[str, str] = {}
        for statement in ddl.split(";"):
            statement = statement.strip()
            if not statement:
                continue
            match = re.search(
                r"CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z0-9_]+)",
                statement,
                re.I,
            )
            if match is None:
                raise ValueError("BUDGET_SCHEMA_EXPECTATION_INVALID")
            result[match.group(1)] = _normalized_schema_sql(statement)
        return result

    version = db.execute("PRAGMA user_version").fetchone()[0]
    if version == 0 and actual == expected(_BUDGET_SCHEMA_V1_DDL):
        return 0
    if version == 1 and actual == expected(_BUDGET_SCHEMA_TYPED_DDL):
        return 1
    if version == 2 and names == expected_v2_names and actual == expected(_BUDGET_SCHEMA_VERSION_2_DDL):
        return 2
    if version == _BUDGET_SCHEMA_VERSION:
        base_schema = expected(_BUDGET_SCHEMA_DDL)
        if actual == base_schema:
            return _BUDGET_SCHEMA_VERSION
        if names == expected_v3_rebinding_names and actual == {
            **base_schema,
            _BUDGET_OWNER_PATH_REBINDINGS_TABLE: _normalized_schema_sql(
                _BUDGET_OWNER_PATH_REBINDINGS_DDL,
            ),
        }:
            return _BUDGET_SCHEMA_VERSION
    if version == 4:
        base_schema = expected(_BUDGET_SCHEMA_DDL)
        bindings_schema = _normalized_schema_sql(_BUDGET_CONFIG6_CANDIDATE_BINDINGS_DDL)
        expected_v4 = {**base_schema, _CONFIG6_BINDINGS_TABLE: bindings_schema}
        if actual == expected_v4 and names == expected_v4_names:
            return 4
        if names == expected_v4_rebinding_names and actual == {
            **expected_v4,
            _BUDGET_OWNER_PATH_REBINDINGS_TABLE: _normalized_schema_sql(
                _BUDGET_OWNER_PATH_REBINDINGS_DDL,
            ),
        }:
            return 4
    raise ValueError("BUDGET_SCHEMA_VERSION_OR_DDL_INVALID")


class BudgetedProviderError(RuntimeError):
    def __init__(self, code: str, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code


class PreDispatchGuardRejected(BudgetedProviderError):
    """A new metadata call was denied by its trusted pre-dispatch guard."""

    def __init__(self, code: str):
        super().__init__(code, "trusted pre-dispatch guard rejected the request")


_PRE_DISPATCH_GUARD_CODE = re.compile(r"[A-Z][A-Z0-9_]{0,63}\Z")


def _decimal(value: Decimal | str | int, field: str, *, allow_zero: bool = False) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (Decimal, str, int)):
        raise BudgetedProviderError("BUDGET_INVALID", f"{field} must be an exact decimal")
    try:
        parsed = Decimal(str(value))
    except InvalidOperation as exc:
        raise BudgetedProviderError("BUDGET_INVALID", f"{field} must be an exact decimal") from exc
    if not parsed.is_finite() or parsed < 0 or (parsed == 0 and not allow_zero):
        raise BudgetedProviderError("BUDGET_INVALID", f"{field} must be positive")
    sign, digits, exponent = parsed.as_tuple()
    del sign
    trimmed = list(digits)
    while len(trimmed) > 1 and trimmed[-1] == 0:
        trimmed.pop()
        exponent += 1
    scale = max(0, -exponent)
    integer_digits = max(1, len(trimmed) + exponent)
    if len(trimmed) > MAX_DECIMAL_DIGITS or integer_digits > MAX_DECIMAL_DIGITS or scale > MAX_DECIMAL_SCALE:
        raise BudgetedProviderError("BUDGET_INVALID", f"{field} exceeds the exact decimal bounds")
    return Decimal(_canonical_decimal(parsed))


def _canonical_decimal(value: Decimal) -> str:
    if value == 0:
        return "0"
    sign, digits, exponent = value.as_tuple()
    coefficient = list(digits)
    while len(coefficient) > 1 and coefficient[-1] == 0:
        coefficient.pop()
        exponent += 1
    raw = "".join(str(digit) for digit in coefficient)
    if exponent >= 0:
        body = raw + "0" * exponent
    else:
        point = len(raw) + exponent
        body = raw[:point] + "." + raw[point:] if point > 0 else "0." + "0" * (-point) + raw
    return ("-" if sign else "") + body


def _exact_sum(values: Sequence[Decimal]) -> Decimal:
    with localcontext() as arithmetic:
        arithmetic.prec = MAX_DECIMAL_DIGITS + 32
        return sum(values, Decimal("0"))


def _exact_subtract(left: Decimal, right: Decimal) -> Decimal:
    with localcontext() as arithmetic:
        arithmetic.prec = MAX_DECIMAL_DIGITS + 32
        return left - right


def _hash_json(value: Any) -> str:
    raw = json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _config6_domain_hash(domain: str, value: Mapping[str, object]) -> str:
    raw = json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(domain.encode("utf-8") + b"\n" + raw).hexdigest()


def _config6_is_digest(value: object) -> bool:
    return type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def _config6_stable_grant_id(account_id: str) -> str:
    return "paper-model-grant-" + hashlib.sha256(account_id.encode("utf-8")).hexdigest()[:24]


def _config6_blocker_payload(blockers: Sequence[AdmissionBlocker]) -> list[dict[str, str]]:
    return [
        {"owner": blocker.owner, "code": blocker.code}
        for blocker in sorted(blockers, key=lambda item: (item.owner, item.code))
    ]


def _config6_owner_observation_payload(
    value: Config6OwnerGenerationObservation,
) -> dict[str, object]:
    return {
        "schema": value.schema,
        "owner_id": value.owner_id,
        "owner_instance_nonce": value.owner_instance_nonce,
        "observation_generation": value.observation_generation,
        "subject_digest": value.subject_digest,
        "source_state_digest": value.source_state_digest,
        "state": value.state,
        "blockers": _config6_blocker_payload(value.blockers),
    }


def _config6_namespace_payload(
    value: BudgetCandidateNamespaceObservation,
) -> dict[str, object]:
    return {
        "schema": value.schema,
        "profile_binding_hash": value.profile_binding_hash,
        "account_id": value.account_id,
        "grant_id": value.grant_id,
        "namespace_state": value.namespace_state,
        "observed_schema_version": value.observed_schema_version,
        "namespace_generation": value.namespace_generation,
        "state_digest": value.state_digest,
        "blockers": _config6_blocker_payload(value.blockers),
    }


def _source_config_hash(config: Any) -> str:
    """Hash a non-secret owner configuration using one shared canonical form."""
    try:
        canonical_method = getattr(config, "canonical", None)
        if callable(canonical_method):
            canonical = canonical_method()
        elif is_dataclass(config) and not isinstance(config, type):
            canonical = asdict(config)
        elif isinstance(config, Mapping):
            canonical = dict(config)
        else:
            raise TypeError("owner source config must be a dataclass or mapping")
        return _hash_json({"schema": "AQN-SOURCE-CONFIG/1", "config": canonical})
    except (TypeError, ValueError) as exc:
        raise BudgetedProviderError("BUDGET_POLICY_SOURCE_INVALID", "source configuration is not canonicalizable") from exc


def _canonical_model_usage_source_config(config: Any) -> Any:
    """Accept the persisted five-role route set or a standalone MODEL config."""
    if isinstance(config, LLMProviderConfig):
        return config
    if not isinstance(config, Mapping) or set(config) != {"team_role_routes"}:
        raise BudgetedProviderError(
            "BUDGET_POLICY_SOURCE_INVALID", "MODEL policy requires provider config or the persisted team route set",
        )
    routes = config.get("team_role_routes")
    if type(routes) is not list or not routes:
        raise BudgetedProviderError("BUDGET_POLICY_SOURCE_INVALID", "team route set must be a non-empty list")
    route_fields = {
        "provider_id", "public_connection_digest", "endpoint_identity", "protocol", "deployment",
        "credential_ref", "requested_model_id", "request_options", "capacity", "timeout_seconds",
        "concurrency_limit",
    }
    role_ids: set[str] = set()
    expected_role_ids = {
        "market_analyst", "fundamental_analyst", "news_announcement_analyst",
        "counter_reviewer", "synthesizer",
    }
    for role in routes:
        if type(role) is not dict or set(role) != {"role_id", "primary", "fallbacks"}:
            raise BudgetedProviderError("BUDGET_POLICY_SOURCE_INVALID", "team route entry has an invalid shape")
        role_id = role.get("role_id")
        if type(role_id) is not str or not role_id.strip() or role_id in role_ids:
            raise BudgetedProviderError("BUDGET_POLICY_SOURCE_INVALID", "team route identifiers must be unique")
        role_ids.add(role_id)
        candidates = [role.get("primary"), *role.get("fallbacks", ())] if type(role.get("fallbacks")) is list else []
        if not candidates or any(type(route) is not dict or set(route) != route_fields for route in candidates):
            raise BudgetedProviderError("BUDGET_POLICY_SOURCE_INVALID", "team route contract has an invalid shape")
    if role_ids != expected_role_ids:
        raise BudgetedProviderError("BUDGET_POLICY_SOURCE_INVALID", "MODEL policy requires the complete five-role route set")
    try:
        canonical = json.dumps(
            dict(config), ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
        )
        copied = json.loads(canonical)
    except (TypeError, ValueError) as exc:
        raise BudgetedProviderError("BUDGET_POLICY_SOURCE_INVALID", "team route set is not canonical JSON") from exc
    return copied


def _local_model_usage_source_config(capability: Any) -> dict[str, Any]:
    """Return a non-secret identity for one live launcher-issued local model."""
    from aq_next.providers.local_llama import LocalLlamaProcessCapability

    if type(capability) is not LocalLlamaProcessCapability:
        raise BudgetedProviderError(
            "LOCAL_PROCESS_CAPABILITY_REQUIRED",
            "local MODEL usage requires a launcher-issued process capability",
        )
    try:
        record = capability._issuance_record()
        capability.assert_dispatch_binding(capability.binding_id)
        artifacts = record.artifacts
        return {
            "provider_id": capability.provider_id,
            "binding_id": capability.binding_id,
            "base_url": capability.base_url,
            "model_alias": capability.model_alias,
            "context_capacity_tokens": capability.context_capacity_tokens,
            "model_sha256": artifacts.model_sha256,
            "runtime_manifest_sha256": artifacts.runtime_manifest_sha256,
            "executable_sha256": artifacts.executable_sha256,
            "canonical_paths": list(artifacts.canonical_paths),
            "argv_digest": record.argv_digest,
        }
    except BudgetedProviderError:
        raise
    except Exception as exc:
        code = getattr(exc, "code", type(exc).__name__)
        raise BudgetedProviderError(
            f"LOCAL_PROCESS_{code}", "local model capability could not issue its usage identity",
        ) from exc


@dataclass(frozen=True)
class BudgetGrant:
    grant_id: str
    grant_version: int
    account_id: str
    kind: BudgetKind
    currency: str
    total_limit: Decimal | None
    max_request_cost: Decimal | None
    max_calls: int | None
    max_output_tokens: int
    max_input_bytes: int = DEFAULT_MAX_INPUT_BYTES
    consumption_policy: ConsumptionPolicy = ConsumptionPolicy.LIMITED

    def __post_init__(self) -> None:
        for field in ("grant_id", "account_id", "currency"):
            if not isinstance(getattr(self, field), str) or not getattr(self, field).strip():
                raise BudgetedProviderError("BUDGET_INVALID", f"{field} is required")
        if not isinstance(self.grant_version, int) or isinstance(self.grant_version, bool) or self.grant_version < 1:
            raise BudgetedProviderError("BUDGET_INVALID", "grant_version must be a positive integer")
        if not isinstance(self.kind, BudgetKind):
            raise BudgetedProviderError("BUDGET_INVALID", "kind must be MODEL or DATA")
        expected_product_kind = {
            "USER_MODEL_CALL_UNITS": BudgetKind.MODEL,
            "DATA_SOURCE_CALL_UNITS": BudgetKind.DATA,
        }.get(self.currency.strip().upper())
        if expected_product_kind is not None and self.kind is not expected_product_kind:
            raise BudgetedProviderError(
                "BUDGET_KIND_MISMATCH",
                "product usage currency must use its matching MODEL or DATA grant kind",
            )
        if type(self.consumption_policy) is not ConsumptionPolicy:
            raise BudgetedProviderError("BUDGET_INVALID", "consumption_policy must be LIMITED or UNLIMITED")
        if (
            _has_test_budget_currency_tag(self.currency)
            and self.consumption_policy is not ConsumptionPolicy.LIMITED
        ):
            raise BudgetedProviderError(
                "TEST_BUDGET_POLICY_INVALID",
                "dedicated TEST currencies require LIMITED consumption",
            )
        if self.consumption_policy is ConsumptionPolicy.LIMITED:
            if self.total_limit is None or self.max_request_cost is None:
                raise BudgetedProviderError("BUDGET_INVALID", "LIMITED policy requires explicit cost limits")
            total = _decimal(self.total_limit, "total_limit")
            per_request = _decimal(self.max_request_cost, "max_request_cost")
            if per_request > total:
                raise BudgetedProviderError("BUDGET_INVALID", "max_request_cost exceeds total_limit")
            if not isinstance(self.max_calls, int) or isinstance(self.max_calls, bool) or not 1 <= self.max_calls <= MAX_CALLS:
                raise BudgetedProviderError("BUDGET_INVALID", "LIMITED policy requires a positive call limit")
        else:
            if any(value is not None for value in (self.total_limit, self.max_request_cost, self.max_calls)):
                raise BudgetedProviderError("BUDGET_INVALID", "UNLIMITED policy cannot carry numeric consumption limits")
            total = per_request = None
        if not isinstance(self.max_output_tokens, int) or isinstance(self.max_output_tokens, bool) or self.max_output_tokens < 1:
            raise BudgetedProviderError("BUDGET_INVALID", "max_output_tokens must be a positive integer")
        if not isinstance(self.max_input_bytes, int) or isinstance(self.max_input_bytes, bool) or self.max_input_bytes < 1:
            raise BudgetedProviderError("BUDGET_INVALID", "max_input_bytes must be a positive integer")
        object.__setattr__(self, "grant_id", self.grant_id.strip())
        object.__setattr__(self, "account_id", self.account_id.strip())
        object.__setattr__(self, "currency", self.currency.strip().upper())
        object.__setattr__(self, "total_limit", total)
        object.__setattr__(self, "max_request_cost", per_request)

    def canonical(self) -> dict[str, Any]:
        value = asdict(self)
        value["kind"] = self.kind.value
        value["consumption_policy"] = self.consumption_policy.value
        value["total_limit"] = None if self.total_limit is None else _canonical_decimal(self.total_limit)
        value["max_request_cost"] = None if self.max_request_cost is None else _canonical_decimal(self.max_request_cost)
        return value


def _product_usage_owner_id(grant: BudgetGrant) -> str | None:
    if grant.currency == "USER_MODEL_CALL_UNITS":
        return _MODEL_USAGE_POLICY_OWNER_ID
    if grant.currency == "LOCAL_CONTEXT_TOKEN_CAPACITY":
        return _LOCAL_MODEL_USAGE_POLICY_OWNER_ID
    if grant.currency == "DATA_SOURCE_CALL_UNITS":
        return _DATA_USAGE_POLICY_OWNER_ID
    return None


def _generic_effective_policy(grant: BudgetGrant) -> ConsumptionPolicy:
    """A generic grant record cannot issue product-owner UNLIMITED usage."""
    if _product_usage_owner_id(grant) is not None and grant.consumption_policy is ConsumptionPolicy.UNLIMITED:
        return ConsumptionPolicy.LIMITED
    return grant.consumption_policy


@dataclass(frozen=True)
class ModelServiceEvidence:
    origin: EvidenceOrigin
    model_location: ModelLocation
    provider_id: str

    def __post_init__(self) -> None:
        if not isinstance(self.origin, EvidenceOrigin) or not isinstance(self.model_location, ModelLocation):
            raise BudgetedProviderError("CONFIG_INVALID", "evidence markers must use controlled enums")
        if not isinstance(self.provider_id, str) or not self.provider_id.strip():
            raise BudgetedProviderError("CONFIG_INVALID", "provider_id is required")


@dataclass(frozen=True)
class BudgetState:
    grant_id: str
    kind: BudgetKind
    consumption_policy: ConsumptionPolicy | None
    total_limit: Decimal | None
    reserved_cost: Decimal
    remaining_cost: Decimal | None
    used_calls: int
    remaining_calls: int | None
    unknown_cost_calls: int
    active: bool
    historical_consumption_policy: ConsumptionPolicy = ConsumptionPolicy.LIMITED
    effective_policy_hash: str = ""
    effective_policy_owner: str = ""
    max_input_bytes: int = DEFAULT_MAX_INPUT_BYTES
    max_output_tokens: int = 1
    effective_policy_established: bool = True


@dataclass(frozen=True)
class BudgetUsageStatus:
    """Read-only usage counters and current owner identity for one grant."""

    grant_id: str
    grant_version: int
    account_id: str
    kind: BudgetKind
    currency: str
    status: str
    active: bool
    consumption_policy: ConsumptionPolicy
    policy_owner: str
    policy_event_hash: str
    source_config_hash: str
    max_input_bytes: int
    max_output_tokens: int
    used_calls: int
    remaining_calls: int | None
    remaining_cost: Decimal | None
    reserved_calls: int
    dispatched_calls: int
    succeeded_calls: int
    failed_calls: int
    indeterminate_calls: int
    unknown_cost_calls: int
    actual_cost_total: Decimal | None
    actual_cost_currency: str | None

    def as_public_dict(self) -> dict[str, Any]:
        """Return JSON-safe counters without payloads, credentials, or raw config."""
        return {
            "schema": "AQN-BUDGET-DATA-USAGE-STATUS/1",
            "grant_id": self.grant_id,
            "grant_version": self.grant_version,
            "account_id": self.account_id,
            "kind": self.kind.value,
            "currency": self.currency,
            "status": self.status,
            "active": self.active,
            "consumption_policy": self.consumption_policy.value,
            "policy_owner": self.policy_owner,
            "policy_event_hash": self.policy_event_hash,
            "source_config_hash": self.source_config_hash,
            "max_input_bytes": self.max_input_bytes,
            "max_output_tokens": self.max_output_tokens,
            "used_calls": self.used_calls,
            "remaining_calls": self.remaining_calls,
            "remaining_cost": None if self.remaining_cost is None else _canonical_decimal(self.remaining_cost),
            "reserved_calls": self.reserved_calls,
            "dispatched_calls": self.dispatched_calls,
            "succeeded_calls": self.succeeded_calls,
            "failed_calls": self.failed_calls,
            "indeterminate_calls": self.indeterminate_calls,
            "unknown_cost_calls": self.unknown_cost_calls,
            "actual_cost_total": (
                None if self.actual_cost_total is None else _canonical_decimal(self.actual_cost_total)
            ),
            "actual_cost_currency": self.actual_cost_currency,
        }


@dataclass(frozen=True)
class EffectiveBudgetPolicy:
    grant_id: str
    grant_version: int
    account_id: str
    kind: BudgetKind
    currency: str
    source_config_hash: str
    historical_consumption_policy: ConsumptionPolicy
    consumption_policy: ConsumptionPolicy
    owner_id: str
    owner_version: int
    owner_hash: str
    profile_binding_hash: str
    max_input_bytes: int
    max_output_tokens: int
    event_seq: int
    event_hash: str


@dataclass(frozen=True)
class Reservation:
    grant_id: str
    request_id: str
    payload_hash: str
    reserved_cost: Decimal | None
    output_token_limit: int
    status: ReservationStatus
    output: str | None
    output_tokens: int | None
    error_code: str | None
    newly_created: bool = False
    request_type: BudgetRequestType = BudgetRequestType.MODEL_COMPLETION
    input_tokens: int | None = None
    cost_status: str = "UNKNOWN"
    actual_cost: Decimal | None = None
    actual_cost_currency: str | None = None
    input_bytes: int | None = None
    policy_event_hash: str | None = None


@dataclass(frozen=True)
class ModelCompletion:
    request_id: str
    content: str
    output_tokens: int
    reserved_cost: Decimal | None
    evidence_origin: EvidenceOrigin
    model_location: ModelLocation
    provider_id: str
    model: str
    cached: bool

    @property
    def real_ai_verified(self) -> bool:
        # Only the launcher-issued process capability proves the pinned model
        # identity. Configuration and a successful arbitrary response do not.
        return self.evidence_origin is EvidenceOrigin.VERIFIED_LOCAL_PROCESS


@dataclass(frozen=True)
class PreparedModelRequest:
    """Immutable wire request and its existing BudgetStore identity inputs."""

    wire_bytes: bytes
    body_digest: str
    budget_request_identity_hash: str
    model_id: str
    protocol: str
    max_input_bytes: int
    max_output_tokens: int
    max_response_bytes: int
    chat_tools: bool = False


@dataclass(frozen=True)
class ModelCompletionEnvelope:
    """New metadata without changing the legacy ``ModelCompletion`` shape."""

    receipt: ModelCompletion
    response_reported_model: str | None
    response_model_source: str
    response_model_verified: bool
    input_tokens: int | None
    response_bytes: int | None
    body_digest: str


class UnselectedModelResponse(BudgetedProviderError):
    """A valid late body that did not win the durable BudgetStore attempt."""

    def __init__(self, envelope: ModelCompletionEnvelope, reservation_status: ReservationStatus):
        super().__init__("LATE_RESPONSE_UNSELECTED", "provider response arrived after its attempt was sealed")
        self.envelope = envelope
        self.reservation_status = reservation_status


class BudgetStore:
    """SQLite reservation ledger; every mutation obtains an IMMEDIATE lock."""

    @classmethod
    def _new_config6_owner(cls, lease: ProfileLease, target: Path) -> "BudgetStore":
        if cls is not BudgetStore or type(lease) is not ProfileLease:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_OWNER_INVALID", "the exact original BudgetStore and ProfileLease are required",
            )
        owner = cls.__new__(cls)
        object.__setattr__(owner, "_config6_factory_candidate", True)
        owner._profile_lease = lease
        owner._profile_store_target = target
        owner._profile_store_target_seal = target
        owner.path = target
        owner._counter_signal_lock = threading.RLock()
        owner._active_counter_signals = {}
        owner._read_only = False
        owner._config6_owner = owner
        owner._config6_owner_nonce = secrets.token_hex(32)
        owner._config6_owner_seal = object()
        owner._config6_gate = threading.RLock()
        owner._config6_local = threading.local()
        owner._config6_generation = 0
        owner._config6_state_digest = None
        owner._config6_snapshot_valid = True
        owner._config6_observation_issuances = {}
        owner._config6_namespace_issuances = {}
        owner._config6_continuation_issuances = {}
        object.__setattr__(owner, "_config6_factory_candidate", False)
        return owner

    @classmethod
    def acquire_config6_owner(
        cls, path: str | Path, *, profile_lease: ProfileLease,
    ) -> "BudgetStore":
        """Return the original Lease-custodied, target-specific in-memory owner."""
        if cls is not BudgetStore or type(profile_lease) is not ProfileLease:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_OWNER_INVALID", "the exact original BudgetStore and ProfileLease are required",
            )
        try:
            canonical = bind_profile_store_target(profile_lease, path)
            profile_lease.assert_owner()
            owner = profile_lease.get_or_create_budget_store_owner(
                canonical,
                factory=lambda target: cls._new_config6_owner(profile_lease, target),
            )
            if type(owner) is not BudgetStore:
                raise ProfileLeaseError(
                    "PROFILE_BUDGET_OWNER_LOST", "Lease custody returned a non-original BudgetStore",
                )
            owner._assert_config6_owner_for_target(profile_lease, canonical)
            return owner
        except (BudgetedProviderError, ProfileLeaseError):
            raise
        except Exception as exc:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_OWNER_UNAVAILABLE", "BudgetStore owner custody is unavailable",
            ) from exc

    def _attach_config6_owner(self) -> None:
        if type(self) is not BudgetStore:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_OWNER_INVALID", "BudgetStore wrappers require the exact original type",
            )
        if getattr(self, "_config6_factory_candidate", False):
            return
        lease = getattr(self, "_profile_lease", None)
        target = getattr(self, "_profile_store_target", None)
        path = getattr(self, "path", None)
        if type(lease) is not ProfileLease or not isinstance(target, (str, Path)):
            raise ProfileLeaseError(
                "PROFILE_BUDGET_OWNER_LOST", "BudgetStore wrapper has no exact Lease target",
            )
        if not isinstance(path, (str, Path)):
            path = target
        try:
            canonical_target = bind_profile_store_target(lease, target)
            canonical_path = bind_profile_store_target(lease, path)
            if lease._store_path_key(canonical_target) != lease._store_path_key(canonical_path):
                raise ProfileLeaseError(
                    "PROFILE_BUDGET_STORE_PATH_INVALID", "BudgetStore wrapper path differs from its Lease target",
                )
            owner = type(self).acquire_config6_owner(canonical_target, profile_lease=lease)
            object.__setattr__(self, "_config6_owner", owner)
        except (BudgetedProviderError, ProfileLeaseError):
            raise
        except Exception as exc:
            raise ProfileLeaseError(
                "PROFILE_BUDGET_OWNER_LOST", "BudgetStore wrapper could not attach its target owner",
            ) from exc

    def _assert_config6_owner_for_target(
        self, lease: ProfileLease, target: str | Path,
    ) -> None:
        if (
            type(self) is not BudgetStore
            or type(lease) is not ProfileLease
            or getattr(self, "_profile_lease", None) is not lease
            or getattr(self, "_config6_owner", None) is not self
            or type(getattr(self, "_config6_owner_nonce", None)) is not str
            or not _config6_is_digest(getattr(self, "_config6_owner_nonce", None))
            or not getattr(self, "_config6_snapshot_valid", False)
        ):
            raise BudgetedProviderError(
                "PAPER_CONFIG6_OWNER_GENERATION_STALE", "the original BudgetStore owner is unavailable",
            )
        try:
            canonical = bind_profile_store_target(lease, target)
            if lease._store_path_key(lease._budget_store_owner_target(self)) != lease._store_path_key(canonical):
                raise ProfileLeaseError("PROFILE_BUDGET_OWNER_LOST", "BudgetStore owner target changed")
        except Exception as exc:
            raise BudgetedProviderError(
                "PAPER_CONFIG6_OWNER_GENERATION_STALE", "the original BudgetStore target is no longer retained",
            ) from exc

    @classmethod
    @contextmanager
    def _profile_lease_owner_mutation_scope(
        cls, *, lease: ProfileLease, target: str | Path, wrapper: "BudgetStore",
    ):
        """Serialize every shared Lease SQLite operation on its target owner."""
        if cls is not BudgetStore or type(lease) is not ProfileLease or type(wrapper) is not BudgetStore:
            raise ProfileLeaseError(
                "PROFILE_BUDGET_OWNER_SEAM_INVALID", "the original BudgetStore owner seam is required",
            )
        owner = getattr(wrapper, "_config6_owner", None)
        if (
            type(owner) is not BudgetStore
            or getattr(owner, "_config6_owner", None) is not owner
            or getattr(owner, "_profile_lease", None) is not lease
            or type(getattr(owner, "_config6_owner_nonce", None)) is not str
            or not _config6_is_digest(getattr(owner, "_config6_owner_nonce", None))
            or not getattr(owner, "_config6_snapshot_valid", False)
        ):
            raise ProfileLeaseError(
                "PROFILE_BUDGET_OWNER_LOST", "BudgetStore wrapper is not attached to a target owner",
            )
        # The Lease decorator has just canonicalized and checked this target
        # before entering the owner seam, and will check it again on exit. Keep
        # this inner gate to owner/path identity checks so each SQLite call does
        # not reopen and rewalk the same pinned Windows directory chain.
        target_key = lease._store_path_key(target)
        try:
            if wrapper._profile_lease is not lease:
                raise ProfileLeaseError("PROFILE_BUDGET_OWNER_LOST", "wrapper Lease changed")
            if lease._store_path_key(lease._budget_store_owner_target(owner)) != target_key:
                raise ProfileLeaseError("PROFILE_BUDGET_OWNER_LOST", "owner is bound to another target")
            if lease._store_path_key(lease._budget_store_owner_target(wrapper)) != target_key:
                raise ProfileLeaseError("PROFILE_BUDGET_OWNER_LOST", "wrapper is bound to another target")
            for attribute in ("_profile_store_target_seal", "_profile_store_target", "path"):
                if attribute == "_profile_store_target_seal" and not hasattr(wrapper, attribute):
                    continue
                value = getattr(wrapper, attribute, None)
                if not isinstance(value, (str, Path)) or not str(value):
                    raise ProfileLeaseError("PROFILE_BUDGET_OWNER_LOST", "wrapper target is unavailable")
                if lease._store_path_key(value) != target_key:
                    raise ProfileLeaseError("PROFILE_BUDGET_OWNER_LOST", "wrapper target changed")
        except Exception as exc:
            if isinstance(exc, ProfileLeaseError):
                raise
            raise ProfileLeaseError("PROFILE_BUDGET_OWNER_LOST", "BudgetStore target owner is stale") from exc

        local = owner._config6_local
        if getattr(local, "pin_depth", 0):
            raise BudgetedProviderError(
                "PAPER_CONFIG6_OWNER_PIN_MUTATION_DENIED",
                "a legacy BudgetStore operation cannot run inside a CONFIG/6 owner pin",
            )
        owner._config6_gate.acquire()
        depth = getattr(local, "sqlite_scope_depth", 0)
        if depth == 0:
            local.sqlite_mutation_seen = False
            local.sqlite_operation_failed = False
        local.sqlite_scope_depth = depth + 1
        try:
            if depth == 0 and owner._config6_state_digest is None:
                owner._refresh_config6_snapshot()
            yield
        except BaseException:
            local.sqlite_operation_failed = True
            raise
        finally:
            local.sqlite_scope_depth -= 1
            outermost = local.sqlite_scope_depth == 0
            try:
                if outermost and (
                    getattr(local, "sqlite_mutation_seen", False)
                    or getattr(local, "sqlite_operation_failed", False)
                ):
                    local.sqlite_mutation_seen = False
                    local.sqlite_operation_failed = False
                    try:
                        owner._refresh_config6_snapshot()
                    except Exception:
                        owner._config6_snapshot_valid = False
                        owner._config6_observation_issuances.clear()
                        owner._config6_namespace_issuances.clear()
            finally:
                owner._config6_gate.release()

    @classmethod
    @contextmanager
    def _profile_backup_v8_owner_mutation_scope(
        cls, *, lease: ProfileLease, target: Path, owner: "BudgetStore",
    ):
        if cls is not BudgetStore:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_ORIGINAL_OWNER_REQUIRED", "the original BudgetStore type is required",
            )
        with lease.operation():
            with lease.commit_operation():
                with lease.store_path_scope(target):
                    with cls._profile_lease_owner_mutation_scope(
                        lease=lease, target=target, wrapper=owner,
                    ):
                        yield

    def __setattr__(self, name, value):
        namespace = object.__getattribute__(self, "__dict__")
        if namespace.get("_config6_snapshot_cut_read_only_view") and name in {
            "path", "_profile_store_target", "_profile_store_target_seal",
        }:
            raise ProfileLeaseError(
                "PROFILE_SNAPSHOT_CUT_INVALID",
                "a snapshot-cut read-only BudgetStore view has immutable target fields",
            )
        first_target_binding = name == "_profile_store_target" and name not in namespace
        object.__setattr__(self, name, value)
        if first_target_binding:
            lease = getattr(self, "_profile_lease", None)
            if type(lease) is not ProfileLease:
                raise ProfileLeaseError(
                    "PROFILE_LEASE_REQUIRED",
                    "BudgetStore construction requires its exact original ProfileLease",
                )
            # The Lease factory itself owns candidate publication. Register the
            # candidate's weak identity binding, but defer wrapper attachment
            # until the factory callback has returned.
            lease._register_budget_store_owner_target(self, value)

    def __init__(self, path: str | Path, *, profile_lease: ProfileLease):
        self._profile_lease = profile_lease
        self._profile_store_target = bind_profile_store_target(profile_lease, path)
        self._profile_store_target_seal = self._profile_store_target
        self.path = self._profile_store_target
        self._counter_signal_lock = threading.RLock()
        self._active_counter_signals: dict[str, set[RequestCancellation]] = {}
        self._read_only = False
        self._immutable_read_only = False
        assert_owned_directory(self.path.parent, allow_missing=True)
        assert_sqlite_owned_paths(self.path, allow_missing=True)
        self._attach_config6_owner()
        self._initialize()

    @classmethod
    def open_existing_read_only(
        cls, path: str | Path, *, profile_lease: ProfileLease,
        allow_missing: bool = False, immutable: bool = False,
    ) -> "BudgetStore":
        """Bind an existing ledger for reads without schema creation or migration.

        ``allow_missing`` is reserved for the V8 original-owner cut callback,
        which must prove a lazy store is absent without initializing it.
        """
        if type(immutable) is not bool:
            raise BudgetedProviderError(
                "BUDGET_READ_ONLY_CONNECTION_INVALID",
                "immutable SQLite access requires an exact read-only BudgetStore wrapper",
            )
        target = bind_profile_store_target(profile_lease, path)
        present = assert_sqlite_owned_paths(target, allow_missing=True)
        if present is None and not allow_missing:
            raise BudgetedProviderError(
                "BUDGET_STORE_NOT_FOUND", "the existing budget ledger is unavailable",
            )
        store = cls.__new__(cls)
        snapshot_cut_view = (
            type(profile_lease) is ProfileLease
            and getattr(profile_lease, "_active_snapshot_cut", None) is not None
        )
        if snapshot_cut_view:
            # The V8 callback will use the exact active Lease cut and its
            # snapshot_cut_sqlite_connection_scope. Do not register a temporary
            # read-only view or acquire an owner while that cut is frozen.
            object.__setattr__(store, "_config6_snapshot_cut_read_only_view", True)
            object.__setattr__(store, "_profile_lease", profile_lease)
            object.__setattr__(store, "_profile_store_target", target)
            object.__setattr__(store, "_profile_store_target_seal", target)
            object.__setattr__(store, "path", target)
            object.__setattr__(store, "_counter_signal_lock", threading.RLock())
            object.__setattr__(store, "_active_counter_signals", {})
            object.__setattr__(store, "_read_only", True)
            object.__setattr__(store, "_immutable_read_only", immutable)
            return store
        store._profile_lease = profile_lease
        store._profile_store_target = target
        store._profile_store_target_seal = target
        store.path = target
        store._counter_signal_lock = threading.RLock()
        store._active_counter_signals = {}
        store._read_only = True
        store._immutable_read_only = immutable
        store._attach_config6_owner()
        return store

    @staticmethod
    def _profile_backup_v8_root_identity(profile_lease: ProfileLease) -> dict[str, str]:
        try:
            profile_lease.assert_owner()
            device_id, file_id = profile_lease._root_identity
            from aq_next.paper_profile import profile_binding

            binding = profile_binding(profile_lease.profile_root)
        except Exception as exc:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_ROOT_INVALID", "profile root identity is unavailable",
            ) from exc
        if (
            type(device_id) is not int
            or type(file_id) is not int
            or type(binding) is not str
            or not re.fullmatch(r"[0-9a-f]{64}", binding)
        ):
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_ROOT_INVALID", "profile root identity is invalid",
            )
        return {
            "profile_binding_sha256": binding,
            "volume_id": str(device_id),
            "file_id": str(file_id),
        }

    @staticmethod
    def _profile_backup_v8_source_identity(value: Mapping[str, str]) -> dict[str, str]:
        identity = dict(value) if isinstance(value, Mapping) else None
        if (
            type(identity) is not dict
            or set(identity) != {"profile_binding_sha256", "volume_id", "file_id"}
            or type(identity.get("profile_binding_sha256")) is not str
            or not re.fullmatch(r"[0-9a-f]{64}", identity["profile_binding_sha256"])
            or any(
                type(identity.get(name)) is not str or not identity[name]
                for name in ("volume_id", "file_id")
            )
        ):
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_ROOT_INVALID", "source root identity is invalid",
            )
        return identity

    @staticmethod
    def _profile_backup_v8_file_identity(value) -> tuple[int, ...]:
        return (
            int(value.st_dev),
            int(value.st_ino),
            int(value.st_mode),
            int(value.st_size),
            int(value.st_mtime_ns),
            int(value.st_ctime_ns),
            int(value.st_nlink),
            int(getattr(value, "st_file_attributes", 0)),
        )

    @classmethod
    def _profile_backup_v8_store_path_state(cls, path: Path, *, cold: bool):
        """Snapshot main and sidecar identities around immutable owner reads.

        A live cut may observe an initialized main file with no sidecars, or
        with a zero-byte WAL and its optional SHM index. A rollback journal,
        standalone SHM, nonempty WAL, or any sidecar beside an absent main
        file is rejected. Cold reads reject every sidecar regardless of its
        length. Callers compare the complete identities and byte lengths again
        after the immutable read.
        """
        main_file = assert_regular_owned_file(path, allow_missing=True)
        sidecars = {}
        for suffix in ("-journal", "-wal", "-shm"):
            sidecar = assert_regular_owned_file(
                Path(str(path) + suffix), allow_missing=True,
            )
            if sidecar is not None:
                sidecars[suffix] = sidecar
        unsealed = (
            bool(sidecars) if cold else (
                (main_file is None and bool(sidecars))
                or "-journal" in sidecars
                or ("-wal" in sidecars and sidecars["-wal"].st_size != 0)
                or ("-shm" in sidecars and "-wal" not in sidecars)
            )
        )
        if unsealed:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_PARTIAL_STORE",
                "BudgetStore has an unsealed or unsupported SQLite sidecar",
            )
        return main_file, sidecars

    @classmethod
    def _profile_backup_v8_recheck_store_path(
        cls, path: Path, before, *, cold: bool,
    ) -> None:
        after = cls._profile_backup_v8_store_path_state(path, cold=cold)
        before_main, before_sidecars = before
        after_main, after_sidecars = after
        changed = (before_main is None) != (after_main is None)
        if before_main is not None and after_main is not None:
            changed = changed or (
                before_main.st_size != after_main.st_size
                or
                cls._profile_backup_v8_file_identity(before_main)
                != cls._profile_backup_v8_file_identity(after_main)
            )
        changed = changed or set(before_sidecars) != set(after_sidecars)
        for suffix in set(before_sidecars) & set(after_sidecars):
            before_sidecar = before_sidecars[suffix]
            after_sidecar = after_sidecars[suffix]
            changed = changed or (
                before_sidecar.st_size != after_sidecar.st_size
                or cls._profile_backup_v8_file_identity(before_sidecar)
                != cls._profile_backup_v8_file_identity(after_sidecar)
            )
        if changed:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_STORE_CHANGED",
                "BudgetStore path identity changed during owner-row verification",
            )

    @classmethod
    def _profile_backup_v8_cut_owner_facts_from_connection(
        cls,
        connection: sqlite3.Connection,
        *,
        expected_account_id: str,
        source_root_identity: Mapping[str, str],
        profile_lease_generation: int,
        expected_store_binding_hash: str | None = None,
    ) -> tuple[dict[str, object], dict[str, object]]:
        if (
            type(expected_account_id) is not str
            or not expected_account_id
            or expected_account_id.strip() != expected_account_id
            or type(profile_lease_generation) is not int
            or profile_lease_generation < 1
        ):
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_BINDING_INVALID", "owner binding is invalid",
            )
        root_identity = cls._profile_backup_v8_source_identity(source_root_identity)
        try:
            schema_version = _budget_schema_profile(connection)
        except Exception as exc:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_SCHEMA_UNVERIFIED",
                "budget schema is not current and exact",
            ) from exc
        if schema_version not in {_BUDGET_SCHEMA_VERSION, 4}:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_SCHEMA_UNVERIFIED", "budget schema is not current and exact",
            )
        owner_rebinding_history = cls._profile_backup_v8_rebinding_history(connection)

        # The live path is independently known from the exact original store.
        # Cold recomputation has only the immutable owner rows; it binds the
        # same path identity carried by the internally verified policy chain,
        # then recomputes the full semantic head for comparison with the
        # live-admitted row. It never substitutes the staged copy's path.
        if expected_store_binding_hash is None:
            binding_rows = connection.execute(
                "SELECT DISTINCT profile_binding_hash FROM budget_policy_events "
                "ORDER BY profile_binding_hash"
            ).fetchall()
            binding_values = [row[0] for row in binding_rows]
            if (
                len(binding_values) != 1
                or type(binding_values[0]) is not str
                or not re.fullmatch(r"[0-9a-f]{64}", binding_values[0])
            ):
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_POLICY_BINDING_UNVERIFIED",
                    "owner policy binding is missing or inconsistent",
                )
            expected_store_binding_hash = binding_values[0]
        elif (
            type(expected_store_binding_hash) is not str
            or not re.fullmatch(r"[0-9a-f]{64}", expected_store_binding_hash)
        ):
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_POLICY_BINDING_UNVERIFIED",
                "owner policy binding is invalid",
            )

        try:
            validation = _verify_usage_policy_cold_connection(
                connection,
                expected_profile_binding_hash=expected_store_binding_hash,
                allow_deferred_local_model=True,
            )
        except ValueError as exc:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_UNVERIFIED",
                "original BudgetStore semantic validation could not be completed",
            ) from exc
        if validation.get("result") != "PASS":
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_UNVERIFIED",
                "original BudgetStore semantic validation did not pass",
            )

        previous_row_factory = connection.row_factory
        connection.row_factory = sqlite3.Row
        try:
            grant_ids = [
                row["grant_id"]
                for row in connection.execute(
                    "SELECT grant_id FROM budget_grants ORDER BY grant_id"
                )
            ]
            grant_facts: list[dict[str, object]] = []
            for grant_id in grant_ids:
                grant, active, reservations = cls._verify_integrity_schema(
                    connection,
                    grant_id,
                    schema_version=schema_version,
                )
                if grant.account_id != expected_account_id:
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_ACCOUNT_MISMATCH",
                        "BudgetStore contains a grant for another account",
                    )
                grant_row = connection.execute(
                    "SELECT * FROM budget_grants WHERE grant_id=?", (grant_id,),
                ).fetchone()
                policy_events = cls._policy_chain(connection, grant, grant_row)
                grant_fact: dict[str, object] = {
                        "grant_id": grant.grant_id,
                        "grant_version": grant.grant_version,
                        "account_id": grant.account_id,
                        "kind": grant.kind.value,
                        "currency": grant.currency,
                        "active": active,
                        "config_hash": grant_row["config_hash"],
                        "consumption_policy": grant.consumption_policy.value,
                        "legacy_limit_snapshot_json": grant_row["legacy_limit_snapshot_json"],
                        "reservation_count": grant_row["reservation_count"],
                        "reserved_total": grant_row["reserved_total"],
                        "reservations_hash": grant_row["reservations_hash"],
                        "state_hash": grant_row["state_hash"],
                        "reservation_row_hashes": [
                            row["row_hash"] for row in reservations
                        ],
                        "policy_event_hashes": [
                            event["event_hash"] for event in policy_events
                        ],
                    }
                if schema_version == 4:
                    grant_fact["config6_candidate_bindings"] = [
                        dict(row) for row in connection.execute(
                            f"SELECT * FROM {_CONFIG6_BINDINGS_TABLE} WHERE account_id=? AND grant_id=?",
                            (grant.account_id, grant.grant_id),
                        )
                    ]
                grant_facts.append(grant_fact)
        finally:
            connection.row_factory = previous_row_factory

        facts = validation.get("facts")
        if type(facts) is not dict:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_UNVERIFIED",
                "original BudgetStore semantic facts are unavailable",
            )
        owner_head = {
            "owner_id": "BudgetStore",
            "schema_id": _PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": _PROFILE_BACKUP_V8_OWNER_VERSION,
            "account_id": expected_account_id,
            "budget_schema_version": schema_version,
            "policy_schema_id": facts.get("policy_schema_id"),
            "usage_policy": {
                "model_policy": facts.get("model_policy"),
                "data_policy": facts.get("data_policy"),
            },
            "store_profile_binding_sha256": expected_store_binding_hash,
            "grants": grant_facts,
            "source_root_identity": root_identity,
            "profile_lease_generation": profile_lease_generation,
        }
        if owner_rebinding_history:
            owner_head["owner_path_rebindings"] = [
                cls._profile_backup_v8_rebinding_payload(item)
                for item in owner_rebinding_history
            ]
        owner_row = {
            "owner_id": "BudgetStore",
            "schema_id": _PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": _PROFILE_BACKUP_V8_OWNER_VERSION,
            "owned_paths": [_PROFILE_BACKUP_V8_OWNED_PATH],
            "disposition": "INITIALIZED",
            "head_sha256": _hash_json(owner_head),
            "validation_result": "PASS",
        }
        return owner_row, owner_head

    @classmethod
    def _profile_backup_v8_cut_owner_row_from_connection(
        cls,
        connection: sqlite3.Connection,
        *,
        expected_account_id: str,
        source_root_identity: Mapping[str, str],
        profile_lease_generation: int,
        expected_store_binding_hash: str | None = None,
    ) -> dict[str, object]:
        owner_row, _ = cls._profile_backup_v8_cut_owner_facts_from_connection(
            connection,
            expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
            expected_store_binding_hash=expected_store_binding_hash,
        )
        return owner_row

    @staticmethod
    def _profile_backup_v8_reference_facts_payload(
        owner_row: dict[str, object], owner_head: dict[str, object],
    ) -> dict[str, object]:
        if owner_row.get("disposition") != "INITIALIZED":
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_NOT_INITIALIZED",
                "BudgetStore reference facts require an initialized owner",
            )
        grants = owner_head.get("grants")
        if type(grants) is not list or not grants:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_EMPTY",
                "BudgetStore reference facts require at least one verified grant",
            )
        if owner_row.get("head_sha256") != _hash_json(owner_head):
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_HEAD_MISMATCH",
                "BudgetStore owner head does not match its existing owner row",
            )
        return {
            "schema_id": _PROFILE_BACKUP_V8_REFERENCE_FACTS_SCHEMA,
            "owner_row": owner_row,
            "owner_head": owner_head,
        }

    def capture_profile_backup_v8_cut_owner_row(
        self,
        *,
        snapshot_cut: object,
        expected_account_id: str,
    ) -> dict[str, object]:
        """Capture verified BudgetStore semantics within its exact profile cut."""
        if type(self) is not BudgetStore:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_ORIGINAL_OWNER_REQUIRED",
                "the original BudgetStore type is required",
            )
        lease = self._profile_lease
        try:
            lease.assert_snapshot_cut(snapshot_cut)
            expected = lease.assert_store_path(
                Path(lease.profile_root).expanduser().absolute()
                / _PROFILE_BACKUP_V8_OWNED_PATH
            )
            with lease.snapshot_cut_sqlite_connection_scope(
                snapshot_cut, target=expected,
            ):
                path = self._profile_backup_v8_live_target(lease)
                profile_root = Path(lease.profile_root).absolute()
                try:
                    relative = path.relative_to(profile_root).as_posix()
                except ValueError as exc:
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_PATH_INVALID", "BudgetStore is outside its profile",
                    ) from exc
                if relative != _PROFILE_BACKUP_V8_OWNED_PATH:
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_PATH_INVALID", "BudgetStore owns an unexpected path",
                    )
                source_root_identity = self._profile_backup_v8_root_identity(lease)
                file_state = self._profile_backup_v8_store_path_state(path, cold=False)
                try:
                    if file_state[0] is None:
                        row = self._profile_backup_v8_absent_owner_row(
                            expected_account_id=expected_account_id,
                            source_root_identity=source_root_identity,
                            profile_lease_generation=snapshot_cut.generation,
                        )
                    else:
                        with closing(sqlite3.connect(
                            path.as_uri() + "?mode=ro&immutable=1", uri=True,
                            timeout=5, isolation_level=None,
                        )) as connection:
                            connection.row_factory = sqlite3.Row
                            connection.execute("PRAGMA query_only=ON")
                            connection.execute("BEGIN")
                            row = self._profile_backup_v8_cut_owner_row_from_connection(
                                connection,
                                expected_account_id=expected_account_id,
                                source_root_identity=source_root_identity,
                                profile_lease_generation=snapshot_cut.generation,
                                expected_store_binding_hash=self._profile_binding_hash(path),
                            )
                            connection.commit()
                finally:
                    self._profile_backup_v8_recheck_store_path(
                        path, file_state, cold=False,
                    )
                    self._connection_target_snapshot(path)
            lease.assert_snapshot_cut(snapshot_cut)
            return row
        except ProfileLeaseError as exc:
            raise BudgetedProviderError(exc.code, "profile cut is no longer active") from exc
        except BudgetedProviderError:
            raise
        except Exception as exc:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_CUT_FAILED", "BudgetStore cut could not be verified",
            ) from exc

    def capture_profile_backup_v8_reference_facts(
        self,
        *,
        snapshot_cut: object,
        expected_account_id: str,
    ) -> dict[str, object]:
        """Capture original owner-row facts for a nonempty verified BudgetStore."""
        if type(self) is not BudgetStore:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_ORIGINAL_OWNER_REQUIRED",
                "the original BudgetStore type is required",
            )
        lease = self._profile_lease
        try:
            lease.assert_snapshot_cut(snapshot_cut)
            expected = lease.assert_store_path(
                Path(lease.profile_root).expanduser().absolute()
                / _PROFILE_BACKUP_V8_OWNED_PATH
            )
            with lease.snapshot_cut_sqlite_connection_scope(
                snapshot_cut, target=expected,
            ):
                path = self._profile_backup_v8_live_target(lease)
                profile_root = Path(lease.profile_root).absolute()
                try:
                    relative = path.relative_to(profile_root).as_posix()
                except ValueError as exc:
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_PATH_INVALID", "BudgetStore is outside its profile",
                    ) from exc
                if relative != _PROFILE_BACKUP_V8_OWNED_PATH:
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_PATH_INVALID", "BudgetStore owns an unexpected path",
                    )
                source_root_identity = self._profile_backup_v8_root_identity(lease)
                file_state = self._profile_backup_v8_store_path_state(path, cold=False)
                try:
                    if file_state[0] is None:
                        self._profile_backup_v8_absent_owner_row(
                            expected_account_id=expected_account_id,
                            source_root_identity=source_root_identity,
                            profile_lease_generation=snapshot_cut.generation,
                        )
                        raise BudgetedProviderError(
                            "BUDGET_PROFILE_BACKUP_OWNER_NOT_INITIALIZED",
                            "BudgetStore reference facts require an initialized owner",
                        )
                    with closing(sqlite3.connect(
                        path.as_uri() + "?mode=ro&immutable=1", uri=True,
                        timeout=5, isolation_level=None,
                    )) as connection:
                        connection.row_factory = sqlite3.Row
                        connection.execute("PRAGMA query_only=ON")
                        connection.execute("BEGIN")
                        owner_row, owner_head = self._profile_backup_v8_cut_owner_facts_from_connection(
                            connection,
                            expected_account_id=expected_account_id,
                            source_root_identity=source_root_identity,
                            profile_lease_generation=snapshot_cut.generation,
                            expected_store_binding_hash=self._profile_binding_hash(path),
                        )
                        connection.commit()
                finally:
                    self._profile_backup_v8_recheck_store_path(
                        path, file_state, cold=False,
                    )
                    self._connection_target_snapshot(path)
            lease.assert_snapshot_cut(snapshot_cut)
            return self._profile_backup_v8_reference_facts_payload(
                owner_row, owner_head,
            )
        except ProfileLeaseError as exc:
            raise BudgetedProviderError(exc.code, "profile cut is no longer active") from exc
        except BudgetedProviderError:
            raise
        except Exception as exc:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_CUT_FAILED", "BudgetStore cut could not be verified",
            ) from exc

    @classmethod
    def recompute_profile_backup_v8_cut_owner_row(
        cls,
        *,
        cold_owned_path: str | Path,
        expected_account_id: str,
        source_root_identity: Mapping[str, str],
        profile_lease_generation: int,
    ) -> dict[str, object]:
        """Recompute the original BudgetStore owner row from an immutable copy."""
        if cls is not BudgetStore:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_ORIGINAL_OWNER_REQUIRED",
                "the original BudgetStore type is required",
            )
        path = Path(cold_owned_path)
        if path.name != _PROFILE_BACKUP_V8_OWNED_PATH:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_PATH_INVALID", "cold BudgetStore path is invalid",
            )
        try:
            file_state = cls._profile_backup_v8_store_path_state(path, cold=True)
            try:
                if file_state[0] is None:
                    row = cls._profile_backup_v8_absent_owner_row(
                        expected_account_id=expected_account_id,
                        source_root_identity=source_root_identity,
                        profile_lease_generation=profile_lease_generation,
                    )
                else:
                    with closing(sqlite3.connect(
                        path.as_uri() + "?mode=ro&immutable=1", uri=True,
                        timeout=5, isolation_level=None,
                    )) as connection:
                        connection.row_factory = sqlite3.Row
                        connection.execute("PRAGMA query_only=ON")
                        connection.execute("BEGIN")
                        row = cls._profile_backup_v8_cut_owner_row_from_connection(
                            connection,
                            expected_account_id=expected_account_id,
                            source_root_identity=source_root_identity,
                            profile_lease_generation=profile_lease_generation,
                        )
                        connection.commit()
            finally:
                cls._profile_backup_v8_recheck_store_path(path, file_state, cold=True)
            return row
        except BudgetedProviderError:
            raise
        except Exception as exc:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_RECOMPUTE_FAILED",
                "cold BudgetStore owner row could not be recomputed",
            ) from exc

    @classmethod
    def recompute_profile_backup_v8_reference_facts(
        cls,
        *,
        cold_owned_path: str | Path,
        expected_account_id: str,
        source_root_identity: Mapping[str, str],
        profile_lease_generation: int,
    ) -> dict[str, object]:
        """Recompute original owner-row facts from an immutable cold copy."""
        if cls is not BudgetStore:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_ORIGINAL_OWNER_REQUIRED",
                "the original BudgetStore type is required",
            )
        path = Path(cold_owned_path)
        if path.name != _PROFILE_BACKUP_V8_OWNED_PATH:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_PATH_INVALID", "cold BudgetStore path is invalid",
            )
        try:
            file_state = cls._profile_backup_v8_store_path_state(path, cold=True)
            try:
                if file_state[0] is None:
                    cls._profile_backup_v8_absent_owner_row(
                        expected_account_id=expected_account_id,
                        source_root_identity=source_root_identity,
                        profile_lease_generation=profile_lease_generation,
                    )
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_OWNER_NOT_INITIALIZED",
                        "BudgetStore reference facts require an initialized owner",
                    )
                with closing(sqlite3.connect(
                    path.as_uri() + "?mode=ro&immutable=1", uri=True,
                    timeout=5, isolation_level=None,
                )) as connection:
                    connection.row_factory = sqlite3.Row
                    connection.execute("PRAGMA query_only=ON")
                    connection.execute("BEGIN")
                    owner_row, owner_head = cls._profile_backup_v8_cut_owner_facts_from_connection(
                        connection,
                        expected_account_id=expected_account_id,
                        source_root_identity=source_root_identity,
                        profile_lease_generation=profile_lease_generation,
                    )
                    connection.commit()
            finally:
                cls._profile_backup_v8_recheck_store_path(path, file_state, cold=True)
            return cls._profile_backup_v8_reference_facts_payload(
                owner_row, owner_head,
            )
        except BudgetedProviderError:
            raise
        except Exception as exc:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_RECOMPUTE_FAILED",
                "cold BudgetStore owner facts could not be recomputed",
            ) from exc

    @classmethod
    def recompute_profile_backup_v8_owner_semantic_projection(
        cls,
        *,
        cold_owned_path: str | Path,
        expected_account_id: str,
        source_root_identity: Mapping[str, str],
        profile_lease_generation: int,
    ) -> dict[str, object]:
        if cls is not BudgetStore:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_ORIGINAL_OWNER_REQUIRED",
                "the original BudgetStore type is required",
            )
        path = Path(cold_owned_path)
        row = cls.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=path,
            expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
        )
        return cls._profile_backup_v8_semantic_projection_for_path(
            path, row, cold=True,
        )

    @classmethod
    def _profile_backup_v8_semantic_projection_for_path(
        cls, path: Path, owner_row: Mapping[str, object], *, cold: bool,
        profile_lease: ProfileLease | None = None,
        snapshot_cut: object | None = None,
        owner: "BudgetStore | None" = None,
    ) -> dict[str, object]:
        from aq_next.persistence.profile_backup import _v8_sqlite_semantic_payload
        from aq_next.persistence.profile_backup_owner_successor import _owner_row_mapping

        row = _owner_row_mapping(
            owner_row,
            owner_id="BudgetStore",
            owner_path=_PROFILE_BACKUP_V8_OWNED_PATH,
            error_cls=BudgetedProviderError,
        )
        absence = None
        if row["disposition"] == "NOT_INITIALIZED":
            if row["owned_paths"]:
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_SHARED_NAMESPACE_ABSENCE_INVALID",
                    "BudgetStore does not use shared-namespace absence",
                )
            absence = "FILE_ABSENT"
        if absence is not None:
            return {
                "owner_id": "BudgetStore",
                "owner_row": row,
                "disposition": row["disposition"],
                "absence_kind": absence,
                "semantic_payload": {
                    "schema": "AQN-PROFILE-BACKUP-OWNER-ABSENCE-SEMANTIC/1",
                    "owner_id": "BudgetStore",
                    "disposition": row["disposition"],
                    "absence_kind": absence,
                    "owned_path": _PROFILE_BACKUP_V8_OWNED_PATH,
                },
            }

        before = cls._profile_backup_v8_store_path_state(path, cold=cold)
        if before[0] is None:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_PATH_MISSING",
                "initialized BudgetStore disappeared during semantic projection",
            )
        try:
            with cls._profile_backup_v8_connection_scope(
                path, cold=cold, profile_lease=profile_lease,
                snapshot_cut=snapshot_cut,
            ):
                if not cold:
                    if type(owner) is not BudgetStore:
                        raise BudgetedProviderError(
                            "BUDGET_PROFILE_BACKUP_ORIGINAL_OWNER_REQUIRED",
                            "live BudgetStore projection requires its original owner",
                        )
                    owner._connection_target_snapshot(path)
                with closing(sqlite3.connect(
                    path.as_uri() + "?mode=ro&immutable=1", uri=True,
                    timeout=5, isolation_level=None,
                )) as connection:
                    connection.execute("PRAGMA query_only=ON")
                    schema_version = _budget_schema_profile(connection)
                    if schema_version not in {_BUDGET_SCHEMA_VERSION, 4}:
                        raise BudgetedProviderError(
                            "BUDGET_PROFILE_BACKUP_SCHEMA_UNVERIFIED",
                            "BudgetStore schema is not current and exact",
                        )
                    if connection.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
                        raise BudgetedProviderError(
                            "BUDGET_PROFILE_BACKUP_STORE_INTEGRITY_FAILED",
                            "BudgetStore database integrity did not pass",
                        )
                    cls._profile_backup_v8_rebinding_history(connection)
                    if schema_version == 4:
                        cls._verify_config6_bindings(connection)
                        table_names = {
                            "budget_grants", "budget_reservations", "budget_policy_events",
                            _CONFIG6_BINDINGS_TABLE,
                        }
                        if connection.execute(
                            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                            (_BUDGET_OWNER_PATH_REBINDINGS_TABLE,),
                        ).fetchone() is not None:
                            table_names.add(_BUDGET_OWNER_PATH_REBINDINGS_TABLE)
                        payload = _v8_sqlite_semantic_payload(
                            connection,
                            owner_id="BudgetStore",
                            schema_id=_CONFIG6_OWNER_SCHEMA_V2,
                            schema_version=2,
                            table_names=table_names,
                        )
                    else:
                        payload = _v8_sqlite_semantic_payload(
                            connection,
                            owner_id="BudgetStore",
                            schema_id=row["schema_id"],
                            schema_version=row["schema_version"],
                        )
                if not cold:
                    owner._connection_target_snapshot(path)
            cls._profile_backup_v8_recheck_store_path(path, before, cold=cold)
            return {
                "owner_id": "BudgetStore",
                "owner_row": row,
                "disposition": row["disposition"],
                "absence_kind": None,
                "semantic_payload": payload,
            }
        except BudgetedProviderError:
            raise
        except Exception as exc:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_UNVERIFIED",
                "BudgetStore semantic projection could not be read",
            ) from exc

    def capture_profile_backup_v8_owner_semantic_projection(
        self,
        *,
        expected_account_id: str,
        target_snapshot_cut: object,
    ) -> dict[str, object]:
        if type(self) is not BudgetStore:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_ORIGINAL_OWNER_REQUIRED",
                "the original BudgetStore type is required",
            )
        row = self.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=target_snapshot_cut,
            expected_account_id=expected_account_id,
        )
        lease = self._profile_lease
        lease.assert_snapshot_cut(target_snapshot_cut)
        expected = lease.assert_store_path(
            Path(lease.profile_root).expanduser().absolute()
            / _PROFILE_BACKUP_V8_OWNED_PATH
        )
        with lease.snapshot_cut_sqlite_connection_scope(
            target_snapshot_cut, target=expected,
        ):
            path = self._profile_backup_v8_live_target(lease)
            projection = self._profile_backup_v8_semantic_projection_for_path(
                path, row, cold=False, profile_lease=lease,
                snapshot_cut=target_snapshot_cut, owner=self,
            )
            self._connection_target_snapshot(path)
        self._profile_lease.assert_snapshot_cut(target_snapshot_cut)
        return projection

    @classmethod
    def _profile_backup_v8_store_binding_values(
        cls, path: Path, *, cold: bool,
        profile_lease: ProfileLease | None = None,
        snapshot_cut: object | None = None,
        owner: "BudgetStore | None" = None,
    ) -> list[str]:
        if not cold:
            if type(profile_lease) is not ProfileLease:
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_CUT_FAILED",
                    "live BudgetStore binding read requires its original ProfileLease",
                )
            expected = profile_lease.assert_store_path(
                Path(profile_lease.profile_root).expanduser().absolute()
                / _PROFILE_BACKUP_V8_OWNED_PATH
            )
            if profile_lease._store_path_key(path) != profile_lease._store_path_key(expected):
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_PATH_INVALID",
                    "live BudgetStore binding path differs from its Lease target",
                )
        before = cls._profile_backup_v8_store_path_state(path, cold=cold)
        if before[0] is None:
            return []
        try:
            with cls._profile_backup_v8_connection_scope(
                path, cold=cold, profile_lease=profile_lease,
                snapshot_cut=snapshot_cut,
            ):
                if owner is not None:
                    owner._connection_target_snapshot(path)
                with closing(sqlite3.connect(
                    path.as_uri() + "?mode=ro&immutable=1", uri=True,
                    timeout=5, isolation_level=None,
                )) as connection:
                    connection.execute("PRAGMA query_only=ON")
                    if _budget_schema_profile(connection) not in {_BUDGET_SCHEMA_VERSION, 4}:
                        raise BudgetedProviderError(
                            "BUDGET_PROFILE_BACKUP_SCHEMA_UNVERIFIED",
                            "budget schema is not current and exact",
                        )
                    values = [
                        row[0] for row in connection.execute(
                            "SELECT DISTINCT profile_binding_hash FROM budget_policy_events "
                            "ORDER BY profile_binding_hash"
                        )
                    ]
                if owner is not None:
                    owner._connection_target_snapshot(path)
            cls._profile_backup_v8_recheck_store_path(path, before, cold=cold)
            return values
        except BudgetedProviderError:
            raise
        except Exception as exc:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_POLICY_BINDING_UNVERIFIED",
                "BudgetStore profile binding could not be read",
            ) from exc

    @staticmethod
    def _profile_backup_v8_rebinding_seal(fields: Mapping[str, object]) -> str:
        return _hash_json({
            "schema": _PROFILE_BACKUP_V8_BUDGET_REBIND_SCHEMA,
            "owner_id": "BudgetStore",
            **dict(fields),
        })

    @classmethod
    def _profile_backup_v8_make_rebinding(
        cls,
        *,
        source_binding: str,
        target_binding: str,
        source_proof_sha256: str,
        target_lease_generation: int,
    ):
        from aq_next.persistence.profile_backup import OwnerPathRebinding

        fields: dict[str, object] = {
            "field_path": _PROFILE_BACKUP_V8_BUDGET_REBIND_FIELD,
            "relative_path": _PROFILE_BACKUP_V8_OWNED_PATH,
            "source_binding_sha256": source_binding,
            "target_binding_sha256": target_binding,
            "owner_operation_id": _PROFILE_BACKUP_V8_BUDGET_REBIND_OPERATION,
            "owner_operation_schema_id": _PROFILE_BACKUP_V8_BUDGET_REBIND_SCHEMA,
            "source_proof_sha256": source_proof_sha256,
            "target_lease_generation": target_lease_generation,
        }
        return OwnerPathRebinding(
            schema_id=_PROFILE_BACKUP_V8_BUDGET_REBIND_SCHEMA,
            owner_id="BudgetStore",
            field_path=str(fields["field_path"]),
            relative_path=str(fields["relative_path"]),
            source_binding_sha256=source_binding,
            target_binding_sha256=target_binding,
            owner_operation_id=_PROFILE_BACKUP_V8_BUDGET_REBIND_OPERATION,
            owner_operation_schema_id=_PROFILE_BACKUP_V8_BUDGET_REBIND_SCHEMA,
            source_proof_sha256=source_proof_sha256,
            target_lease_generation=target_lease_generation,
            owner_seal=cls._profile_backup_v8_rebinding_seal(fields),
        )

    @classmethod
    def _profile_backup_v8_assert_rebinding_current(
        cls,
        value: object,
        *,
        source_binding: str,
        target_binding: str,
        source_proof_sha256: str,
        target_lease_generation: int,
    ) -> None:
        from aq_next.persistence.profile_backup import OwnerPathRebinding

        expected = cls._profile_backup_v8_make_rebinding(
            source_binding=source_binding,
            target_binding=target_binding,
            source_proof_sha256=source_proof_sha256,
            target_lease_generation=target_lease_generation,
        )
        if type(value) is not OwnerPathRebinding or value != expected:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_REBINDING_INVALID",
                "BudgetStore path rebind evidence is stale or altered",
            )

    @staticmethod
    def _profile_backup_v8_rebinding_payload(value: object) -> dict[str, object]:
        from aq_next.persistence.profile_backup import OwnerPathRebinding

        if type(value) is not OwnerPathRebinding:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_REBINDING_INVALID",
                "BudgetStore path rebind evidence has the wrong type",
            )
        return {
            "schema_id": value.schema_id,
            "owner_id": value.owner_id,
            "field_path": value.field_path,
            "relative_path": value.relative_path,
            "source_binding_sha256": value.source_binding_sha256,
            "target_binding_sha256": value.target_binding_sha256,
            "owner_operation_id": value.owner_operation_id,
            "owner_operation_schema_id": value.owner_operation_schema_id,
            "source_proof_sha256": value.source_proof_sha256,
            "target_lease_generation": value.target_lease_generation,
            "owner_seal": value.owner_seal,
        }

    @classmethod
    def _profile_backup_v8_rebinding_history(
        cls, connection: sqlite3.Connection,
    ) -> tuple[object, ...]:
        from aq_next.persistence.profile_backup import OwnerPathRebinding

        schema_version = _budget_schema_profile(connection)
        if schema_version not in {_BUDGET_SCHEMA_VERSION, 4}:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_SCHEMA_UNVERIFIED",
                "BudgetStore schema is not current and exact",
            )
        table = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
            (_BUDGET_OWNER_PATH_REBINDINGS_TABLE,),
        ).fetchone()
        if table is None:
            return ()
        previous_row_factory = connection.row_factory
        connection.row_factory = sqlite3.Row
        try:
            rows = connection.execute(
                "SELECT operation_seq,record_json,record_sha256 "
                "FROM budget_owner_path_rebindings ORDER BY operation_seq",
            ).fetchall()
            result: list[object] = []
            previous_target: str | None = None
            for expected_seq, row in enumerate(rows, 1):
                raw = row["record_json"]
                if (
                    type(row["operation_seq"]) is not int
                    or row["operation_seq"] != expected_seq
                    or type(raw) is not str
                    or type(row["record_sha256"]) is not str
                    or not re.fullmatch(r"[0-9a-f]{64}", row["record_sha256"])
                    or hashlib.sha256(raw.encode("utf-8")).hexdigest()
                    != row["record_sha256"]
                ):
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_OWNER_REBINDING_HISTORY_INVALID",
                        "BudgetStore path rebind history is altered",
                    )
                try:
                    payload = json.loads(raw)
                    if type(payload) is not dict or set(payload) != {
                        "schema_id", "owner_id", "field_path", "relative_path",
                        "source_binding_sha256", "target_binding_sha256",
                        "owner_operation_id", "owner_operation_schema_id",
                        "source_proof_sha256", "target_lease_generation", "owner_seal",
                    }:
                        raise ValueError("field set")
                    record = OwnerPathRebinding(**payload)
                    canonical = json.dumps(
                        cls._profile_backup_v8_rebinding_payload(record),
                        ensure_ascii=True, sort_keys=True, separators=(",", ":"),
                        allow_nan=False,
                    )
                except Exception as exc:
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_OWNER_REBINDING_HISTORY_INVALID",
                        "BudgetStore path rebind history is malformed",
                    ) from exc
                if (
                    canonical != raw
                    or record.owner_id != "BudgetStore"
                    or record.field_path != _PROFILE_BACKUP_V8_BUDGET_REBIND_FIELD
                    or record.relative_path != _PROFILE_BACKUP_V8_OWNED_PATH
                    or record.owner_operation_id != _PROFILE_BACKUP_V8_BUDGET_REBIND_OPERATION
                    or record.owner_operation_schema_id != _PROFILE_BACKUP_V8_BUDGET_REBIND_SCHEMA
                    or (
                        previous_target is not None
                        and record.source_binding_sha256 != previous_target
                    )
                ):
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_OWNER_REBINDING_HISTORY_INVALID",
                        "BudgetStore path rebind history is not one owner-issued chain",
                    )
                cls._profile_backup_v8_assert_rebinding_current(
                    record,
                    source_binding=record.source_binding_sha256,
                    target_binding=record.target_binding_sha256,
                    source_proof_sha256=record.source_proof_sha256,
                    target_lease_generation=record.target_lease_generation,
                )
                result.append(record)
                previous_target = record.target_binding_sha256
            return tuple(result)
        finally:
            connection.row_factory = previous_row_factory

    @classmethod
    def _profile_backup_v8_rebinding_history_from_path(
        cls, path: Path, *, cold: bool,
        profile_lease: ProfileLease | None = None,
        snapshot_cut: object | None = None,
        owner: "BudgetStore | None" = None,
    ) -> tuple[object, ...]:
        if not cold:
            if type(profile_lease) is not ProfileLease:
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_CUT_FAILED",
                    "live BudgetStore history read requires its original ProfileLease",
                )
            expected = profile_lease.assert_store_path(
                Path(profile_lease.profile_root).expanduser().absolute()
                / _PROFILE_BACKUP_V8_OWNED_PATH
            )
            if profile_lease._store_path_key(path) != profile_lease._store_path_key(expected):
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_PATH_INVALID",
                    "live BudgetStore history path differs from its Lease target",
                )
        before = cls._profile_backup_v8_store_path_state(path, cold=cold)
        if before[0] is None:
            return ()
        try:
            with cls._profile_backup_v8_connection_scope(
                path, cold=cold, profile_lease=profile_lease,
                snapshot_cut=snapshot_cut,
            ):
                if owner is not None:
                    owner._connection_target_snapshot(path)
                with closing(sqlite3.connect(
                    path.as_uri() + "?mode=ro&immutable=1", uri=True,
                    timeout=5, isolation_level=None,
                )) as connection:
                    connection.execute("PRAGMA query_only=ON")
                    history = cls._profile_backup_v8_rebinding_history(connection)
                if owner is not None:
                    owner._connection_target_snapshot(path)
            cls._profile_backup_v8_recheck_store_path(path, before, cold=cold)
            return history
        except BudgetedProviderError:
            raise
        except Exception as exc:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_REBINDING_HISTORY_UNVERIFIED",
                "BudgetStore path rebind history could not be read",
            ) from exc

    @staticmethod
    def _profile_backup_v8_target_lease_generation(
        target_profile_lease: ProfileLease,
    ) -> int:
        if type(target_profile_lease) is not ProfileLease:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_REBIND_CONTEXT_INVALID",
                "BudgetStore rebind requires the original target lease",
            )
        try:
            target_profile_lease.assert_owner()
            with target_profile_lease._operation_changed:
                generation = target_profile_lease._snapshot_generation
                if (
                    type(generation) is not int
                    or generation < 1
                    or target_profile_lease._active_snapshot_cut is not None
                ):
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_REBIND_TARGET_GENERATION_UNAVAILABLE",
                        "BudgetStore rebind requires a prior completed target cut",
                    )
            return generation
        except BudgetedProviderError:
            raise
        except Exception as exc:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_REBIND_TARGET_GENERATION_UNAVAILABLE",
                "BudgetStore target lease generation is unavailable",
            ) from exc

    @classmethod
    def _profile_backup_v8_persist_rebinding(
        cls, connection: sqlite3.Connection, value: object,
    ) -> None:
        from aq_next.persistence.profile_backup import _canonical

        payload = cls._profile_backup_v8_rebinding_payload(value)
        history = cls._profile_backup_v8_rebinding_history(connection)
        if history:
            if history[-1].target_binding_sha256 != value.source_binding_sha256:
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_OWNER_REBINDING_HISTORY_INVALID",
                    "BudgetStore rebind does not continue the persisted binding chain",
                )
        table = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
            (_BUDGET_OWNER_PATH_REBINDINGS_TABLE,),
        ).fetchone()
        if table is None:
            connection.execute(_BUDGET_OWNER_PATH_REBINDINGS_DDL)
        raw = _canonical(payload).decode("utf-8")
        connection.execute(
            "INSERT INTO budget_owner_path_rebindings "
            "(operation_seq,record_json,record_sha256) VALUES (?,?,?)",
            (len(history) + 1, raw, hashlib.sha256(raw.encode("utf-8")).hexdigest()),
        )
        saved = cls._profile_backup_v8_rebinding_history(connection)
        if not saved or saved[-1] != value:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_REBINDING_HISTORY_INVALID",
                "BudgetStore did not persist the owner path rebind record",
            )

    @classmethod
    def _profile_backup_v8_rebind_connection(
        cls,
        connection: sqlite3.Connection,
        *,
        expected_account_id: str,
        source_binding: str,
        target_binding: str,
        owner_rebinding: object,
    ) -> bool:
        payload = cls._profile_backup_v8_rebinding_payload(owner_rebinding)
        if (
            payload["field_path"] != _PROFILE_BACKUP_V8_BUDGET_REBIND_FIELD
            or payload["relative_path"] != _PROFILE_BACKUP_V8_OWNED_PATH
            or payload["source_binding_sha256"] != source_binding
            or payload["target_binding_sha256"] != target_binding
        ):
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_REBINDING_INVALID",
                "BudgetStore rebind record does not describe this operation",
            )
        cls._profile_backup_v8_assert_rebinding_current(
            owner_rebinding,
            source_binding=source_binding,
            target_binding=target_binding,
            source_proof_sha256=str(payload["source_proof_sha256"]),
            target_lease_generation=int(payload["target_lease_generation"]),
        )
        schema_version = _budget_schema_profile(connection)
        if schema_version not in {_BUDGET_SCHEMA_VERSION, 4}:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_SCHEMA_UNVERIFIED",
                "budget schema is not current and exact",
            )
        connection.row_factory = sqlite3.Row
        grant_ids = [
            row[0] for row in connection.execute(
                "SELECT grant_id FROM budget_grants ORDER BY grant_id"
            )
        ]
        if not grant_ids:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_POLICY_BINDING_UNVERIFIED",
                "an initialized BudgetStore must have an owner policy history",
            )
        all_bindings: set[str] = set()
        grant_events: dict[str, list[sqlite3.Row]] = {}
        for grant_id in grant_ids:
            grant, _active, _reservations = cls._verify_integrity_schema(
                connection, grant_id, schema_version=_BUDGET_SCHEMA_VERSION,
            )
            if grant.account_id != expected_account_id:
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_ACCOUNT_MISMATCH",
                    "BudgetStore contains a grant for another account",
                )
            grant_row = connection.execute(
                "SELECT * FROM budget_grants WHERE grant_id=?", (grant_id,),
            ).fetchone()
            events = cls._policy_chain(connection, grant, grant_row)
            grant_events[grant_id] = events
            all_bindings.update(row["profile_binding_hash"] for row in events)
        if all_bindings == {target_binding}:
            history = cls._profile_backup_v8_rebinding_history(connection)
            if not history or history[-1] != owner_rebinding:
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_OWNER_REBINDING_HISTORY_INVALID",
                    "already rebound BudgetStore lacks this persisted operation",
                )
            return False
        if all_bindings != {source_binding} or source_binding == target_binding:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_POLICY_BINDING_UNVERIFIED",
                "BudgetStore policy history is not bound to the signed source path",
            )

        event_hashes: dict[tuple[str, str], str] = {}
        for grant_id, events in grant_events.items():
            previous = _EMPTY_POLICY_EVENT_HASH
            for row in events:
                fields = dict(row)
                old_hash = fields["event_hash"]
                fields["profile_binding_hash"] = target_binding
                fields["previous_event_hash"] = previous
                fields["owner_hash"] = cls._policy_owner_hash(fields)
                fields["event_hash"] = cls._policy_event_hash(fields)
                connection.execute(
                    "UPDATE budget_policy_events SET profile_binding_hash=?,owner_hash=?,"
                    "previous_event_hash=?,event_hash=? WHERE grant_id=? AND event_seq=?",
                    (
                        target_binding, fields["owner_hash"], fields["previous_event_hash"],
                        fields["event_hash"], grant_id, fields["event_seq"],
                    ),
                )
                event_hashes[(grant_id, old_hash)] = fields["event_hash"]
                previous = fields["event_hash"]

            reservations = connection.execute(
                "SELECT * FROM budget_reservations WHERE grant_id=? ORDER BY request_id",
                (grant_id,),
            ).fetchall()
            for row in reservations:
                fields = dict(row)
                prior_event_hash = fields["policy_event_hash"]
                mapped_event_hash = event_hashes.get((grant_id, prior_event_hash))
                if mapped_event_hash is None:
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_RESERVATION_POLICY_UNVERIFIED",
                        "a reservation does not reference its verified policy history",
                    )
                fields["policy_event_hash"] = mapped_event_hash
                fields["row_hash"] = cls._reservation_hash_for_version(fields)
                connection.execute(
                    "UPDATE budget_reservations SET policy_event_hash=?,row_hash=? "
                    "WHERE grant_id=? AND request_id=?",
                    (mapped_event_hash, fields["row_hash"], grant_id, fields["request_id"]),
                )
            cls._refresh_grant_integrity(connection, grant_id)
            if schema_version == 4:
                binding = connection.execute(
                    f"SELECT * FROM {_CONFIG6_BINDINGS_TABLE} WHERE grant_id=?",
                    (grant_id,),
                ).fetchone()
                if binding is not None:
                    current_event = connection.execute(
                        "SELECT * FROM budget_policy_events WHERE grant_id=? ORDER BY event_seq DESC LIMIT 1",
                        (grant_id,),
                    ).fetchone()
                    fields = dict(binding)
                    fields["current_profile_binding_hash"] = target_binding
                    fields["current_policy_event_id"] = "sha256:" + current_event["event_hash"]
                    fields["current_policy_event_hash"] = current_event["event_hash"]
                    fields["binding_hash"] = cls._config6_binding_hash(fields)
                    connection.execute(
                        f"UPDATE {_CONFIG6_BINDINGS_TABLE} SET current_profile_binding_hash=?,"
                        "current_policy_event_id=?,current_policy_event_hash=?,binding_hash=? "
                        "WHERE account_id=? AND grant_id=?",
                        (
                            fields["current_profile_binding_hash"], fields["current_policy_event_id"],
                            fields["current_policy_event_hash"], fields["binding_hash"],
                            fields["account_id"], fields["grant_id"],
                        ),
                    )

        for grant_id in grant_ids:
            grant, _active, _reservations = cls._verify_integrity_schema(
                connection, grant_id, schema_version=_BUDGET_SCHEMA_VERSION,
            )
            grant_row = connection.execute(
                "SELECT * FROM budget_grants WHERE grant_id=?", (grant_id,),
            ).fetchone()
            events = cls._policy_chain(connection, grant, grant_row)
            if any(row["profile_binding_hash"] != target_binding for row in events):
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_POLICY_BINDING_UNVERIFIED",
                    "BudgetStore rebind did not produce one target path binding",
                )
        validation = _verify_usage_policy_cold_connection(
            connection, expected_profile_binding_hash=target_binding,
            allow_deferred_local_model=True,
        )
        if validation.get("result") != "PASS":
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_UNVERIFIED",
                "rebound BudgetStore usage policies did not verify",
            )
        if schema_version == 4:
            cls._verify_config6_bindings(connection)
        cls._profile_backup_v8_persist_rebinding(connection, owner_rebinding)
        return True

    @classmethod
    def _profile_backup_v8_validate_rebound_pair(
        cls,
        *,
        source_path: Path,
        target_path: Path,
        profile_lease: ProfileLease,
        snapshot_cut: object | None = None,
        expected_account_id: str,
        source_binding: str,
        target_binding: str,
        expected_rebinding: object | None = None,
    ) -> None:
        source_state = cls._profile_backup_v8_store_path_state(source_path, cold=True)
        target_state = cls._profile_backup_v8_store_path_state(target_path, cold=False)
        if source_state[0] is None or target_state[0] is None:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_PATH_MISSING",
                "source or target BudgetStore is absent",
            )
        expected_target = profile_lease.assert_store_path(
            Path(profile_lease.profile_root).expanduser().absolute()
            / _PROFILE_BACKUP_V8_OWNED_PATH
        )
        if profile_lease._store_path_key(target_path) != profile_lease._store_path_key(
            expected_target
        ):
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_PATH_INVALID",
                "live BudgetStore comparison path differs from its Lease target",
            )
        target_connection_scope = cls._profile_backup_v8_connection_scope(
            target_path, cold=False, profile_lease=profile_lease,
            snapshot_cut=snapshot_cut,
        )
        target_connection_scope.__enter__()
        source_db = target_db = None
        try:
            source_db = sqlite3.connect(
                source_path.as_uri() + "?mode=ro&immutable=1", uri=True,
                timeout=5, isolation_level=None,
            )
            target_db = sqlite3.connect(
                target_path.as_uri() + "?mode=ro&immutable=1", uri=True,
                timeout=5, isolation_level=None,
            )
            source_db.row_factory = sqlite3.Row
            target_db.row_factory = sqlite3.Row
            source_db.execute("PRAGMA query_only=ON")
            target_db.execute("PRAGMA query_only=ON")
            source_schema_version = _budget_schema_profile(source_db)
            target_schema_version = _budget_schema_profile(target_db)
            if (
                source_schema_version not in {_BUDGET_SCHEMA_VERSION, 4}
                or target_schema_version != source_schema_version
            ):
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_SCHEMA_UNVERIFIED",
                    "source or target budget schema is not current and exact",
                )
            schema_version = source_schema_version
            schema_sql = "SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name,tbl_name"
            source_schema = [
                tuple(row) for row in source_db.execute(schema_sql)
                if row[1] != _BUDGET_OWNER_PATH_REBINDINGS_TABLE
            ]
            target_schema = [
                tuple(row) for row in target_db.execute(schema_sql)
                if row[1] != _BUDGET_OWNER_PATH_REBINDINGS_TABLE
            ]
            if (
                source_schema != target_schema
                or source_db.execute("PRAGMA user_version").fetchone()[0]
                != target_db.execute("PRAGMA user_version").fetchone()[0]
                or source_db.execute("PRAGMA application_id").fetchone()[0]
                != target_db.execute("PRAGMA application_id").fetchone()[0]
            ):
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_SCHEMA_MISMATCH",
                    "BudgetStore schema changed during path rebinding",
                )
            source_rebindings = cls._profile_backup_v8_rebinding_history(source_db)
            target_rebindings = cls._profile_backup_v8_rebinding_history(target_db)
            if expected_rebinding is None:
                if target_rebindings != source_rebindings:
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_OWNER_REBINDING_HISTORY_INVALID",
                        "BudgetStore path rebind history changed without a declared operation",
                    )
            elif (
                not target_rebindings
                or type(expected_rebinding) is not type(target_rebindings[-1])
            ):
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_OWNER_REBINDING_HISTORY_INVALID",
                    "BudgetStore path rebind record is missing",
                )
            elif target_rebindings != (*source_rebindings, expected_rebinding):
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_OWNER_REBINDING_HISTORY_INVALID",
                    "BudgetStore path rebind history differs from the declared operation",
                )

            source_grant_ids = [
                row[0] for row in source_db.execute(
                    "SELECT grant_id FROM budget_grants ORDER BY grant_id"
                )
            ]
            target_grant_ids = [
                row[0] for row in target_db.execute(
                    "SELECT grant_id FROM budget_grants ORDER BY grant_id"
                )
            ]
            if not source_grant_ids or source_grant_ids != target_grant_ids:
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_GRANTS_MISMATCH",
                    "BudgetStore grant inventory changed during path rebinding",
                )

            for grant_id in source_grant_ids:
                source_grant, _active, source_reservations = cls._verify_integrity_schema(
                    source_db, grant_id, schema_version=_BUDGET_SCHEMA_VERSION,
                )
                target_grant, _target_active, _target_reservations = cls._verify_integrity_schema(
                    target_db, grant_id, schema_version=_BUDGET_SCHEMA_VERSION,
                )
                if (
                    source_grant.account_id != expected_account_id
                    or target_grant.account_id != expected_account_id
                ):
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_ACCOUNT_MISMATCH",
                        "BudgetStore contains a grant for another account",
                    )
                source_grant_row = dict(source_db.execute(
                    "SELECT * FROM budget_grants WHERE grant_id=?", (grant_id,),
                ).fetchone())
                target_grant_row = dict(target_db.execute(
                    "SELECT * FROM budget_grants WHERE grant_id=?", (grant_id,),
                ).fetchone())
                source_events = cls._policy_chain(source_db, source_grant, source_grant_row)
                target_events = cls._policy_chain(target_db, target_grant, target_grant_row)
                if (
                    not source_events
                    or any(event["profile_binding_hash"] != source_binding for event in source_events)
                    or any(event["profile_binding_hash"] != target_binding for event in target_events)
                ):
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_POLICY_BINDING_UNVERIFIED",
                        "BudgetStore source or target policy binding is inconsistent",
                    )

                expected_events: list[dict[str, object]] = []
                event_hashes: dict[str, str] = {}
                previous = _EMPTY_POLICY_EVENT_HASH
                for event in source_events:
                    fields = dict(event)
                    prior_hash = fields["event_hash"]
                    fields["profile_binding_hash"] = target_binding
                    fields["previous_event_hash"] = previous
                    fields["owner_hash"] = cls._policy_owner_hash(fields)
                    fields["event_hash"] = cls._policy_event_hash(fields)
                    event_hashes[prior_hash] = fields["event_hash"]
                    previous = fields["event_hash"]
                    expected_events.append(fields)
                actual_events = [dict(row) for row in target_events]
                if actual_events != expected_events:
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_POLICY_MISMATCH",
                        "BudgetStore policy history differs beyond the declared binding rebase",
                    )

                expected_reservations: list[dict[str, object]] = []
                for reservation in source_reservations:
                    fields = dict(reservation)
                    prior_hash = fields["policy_event_hash"]
                    mapped_hash = event_hashes.get(prior_hash)
                    if mapped_hash is None:
                        raise BudgetedProviderError(
                            "BUDGET_PROFILE_BACKUP_RESERVATION_POLICY_UNVERIFIED",
                            "a source reservation does not reference its verified policy history",
                        )
                    fields["policy_event_hash"] = mapped_hash
                    fields["row_hash"] = cls._reservation_hash_for_version(fields)
                    expected_reservations.append(fields)
                actual_reservations = [
                    dict(row) for row in target_db.execute(
                        "SELECT * FROM budget_reservations WHERE grant_id=? ORDER BY request_id",
                        (grant_id,),
                    )
                ]
                if actual_reservations != expected_reservations:
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_RESERVATION_MISMATCH",
                        "BudgetStore reservations differ beyond rehashed policy references",
                    )

                costs = [
                    _decimal(row["reserved_cost"], "reserved_cost")
                    for row in expected_reservations if row["reserved_cost"] is not None
                ]
                total = _exact_sum(costs)
                reservations_hash = cls._reservations_hash(expected_reservations)
                policy_head = expected_events[-1]
                expected_grant_row = dict(source_grant_row)
                expected_grant_row.update({
                    "reservation_count": len(expected_reservations),
                    "reserved_total": _canonical_decimal(total),
                    "reservations_hash": reservations_hash,
                    "state_hash": cls._grant_state_hash(
                        source_grant_row["config_hash"],
                        bool(source_grant_row["active"]),
                        len(expected_reservations),
                        total,
                        reservations_hash,
                        consumption_policy=source_grant_row["consumption_policy"],
                        legacy_limit_snapshot_json=source_grant_row[
                            "legacy_limit_snapshot_json"
                        ],
                        policy_event_count=policy_head["event_seq"],
                        policy_event_hash=policy_head["event_hash"],
                    ),
                })
                if target_grant_row != expected_grant_row:
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_GRANT_MISMATCH",
                        "BudgetStore grant state differs beyond rehashed owner references",
                    )
            if schema_version == 4:
                cls._verify_config6_bindings(source_db)
                cls._verify_config6_bindings(target_db)
                source_bindings = {
                    (row["account_id"], row["grant_id"]): dict(row)
                    for row in source_db.execute(
                        f"SELECT * FROM {_CONFIG6_BINDINGS_TABLE} ORDER BY account_id,grant_id"
                    )
                }
                target_bindings = {
                    (row["account_id"], row["grant_id"]): dict(row)
                    for row in target_db.execute(
                        f"SELECT * FROM {_CONFIG6_BINDINGS_TABLE} ORDER BY account_id,grant_id"
                    )
                }
                if source_bindings.keys() != target_bindings.keys():
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_BINDING_MISMATCH",
                        "BudgetStore candidate binding inventory changed during path rebinding",
                    )
                immutable_fields = (
                    "account_id", "grant_id", "grant_version", "candidate_id", "candidate_digest",
                    "prospective_candidate_digest", "operation_id", "source_config_hash", "policy_hash",
                    "origin_generation_digest",
                )
                for key, source_binding_row in source_bindings.items():
                    target_binding_row = target_bindings[key]
                    if any(
                        source_binding_row[name] != target_binding_row[name]
                        for name in immutable_fields
                    ):
                        raise BudgetedProviderError(
                            "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_BINDING_MISMATCH",
                            "BudgetStore immutable candidate identity changed during path rebinding",
                        )
                    current_event = target_db.execute(
                        "SELECT event_hash,profile_binding_hash FROM budget_policy_events "
                        "WHERE grant_id=? ORDER BY event_seq DESC LIMIT 1",
                        (key[1],),
                    ).fetchone()
                    if (
                        current_event is None
                        or target_binding_row["current_profile_binding_hash"] != target_binding
                        or target_binding_row["current_policy_event_id"] != "sha256:" + current_event["event_hash"]
                        or target_binding_row["current_policy_event_hash"] != current_event["event_hash"]
                        or current_event["profile_binding_hash"] != target_binding
                    ):
                        raise BudgetedProviderError(
                            "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_BINDING_MISMATCH",
                            "BudgetStore candidate binding does not follow the rebound current event",
                        )
        except BudgetedProviderError:
            raise
        except Exception as exc:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_UNVERIFIED",
                "BudgetStore source and target semantics could not be compared",
            ) from exc
        finally:
            if source_db is not None:
                source_db.close()
            if target_db is not None:
                target_db.close()
            target_connection_scope.__exit__(*sys.exc_info())
            cls._profile_backup_v8_recheck_store_path(
                source_path, source_state, cold=True,
            )
            cls._profile_backup_v8_recheck_store_path(
                target_path, target_state, cold=False,
            )

    @classmethod
    def _profile_backup_v8_apply_path_rebind(
        cls,
        *,
        target_profile_lease: ProfileLease,
        target_path: Path,
        expected_account_id: str,
        source_binding: str,
        target_binding: str,
        owner_rebinding: object,
    ) -> None:
        target_profile_lease.assert_store_path(target_path)
        assert_sqlite_owned_paths(target_path, allow_missing=False)
        cls._profile_backup_v8_store_path_state(target_path, cold=False)
        with target_profile_lease.sqlite_connection_scope(target=target_path):
            connection = sqlite3.connect(
                target_path, timeout=10, isolation_level=None,
            )
            try:
                connection.execute("PRAGMA busy_timeout=10000")
                connection.row_factory = sqlite3.Row
                connection.execute("BEGIN IMMEDIATE")
                try:
                    cls._profile_backup_v8_rebind_connection(
                        connection,
                        expected_account_id=expected_account_id,
                        source_binding=source_binding,
                        target_binding=target_binding,
                        owner_rebinding=owner_rebinding,
                    )
                    connection.commit()
                except BaseException:
                    connection.rollback()
                    raise
                checkpoint = connection.execute(
                    "PRAGMA wal_checkpoint(TRUNCATE)"
                ).fetchone()
                if checkpoint is not None and checkpoint[0] != 0:
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_REBIND_CHECKPOINT_BUSY",
                        "BudgetStore rebind left an unsealed WAL",
                    )
            finally:
                connection.close()
        cls._profile_backup_v8_store_path_state(target_path, cold=False)

    @classmethod
    def rebind_profile_backup_v8_owner_path(
        cls,
        *,
        field_path: str,
        authority_verified_cut_evidence,
        authority_verified_owner_row,
        restore_target_grant,
        bundle_dir: str | Path,
        target_profile_lease: ProfileLease,
        authority_fence,
    ):
        """Rebind only BudgetStore's persisted policy path under Authority's preflight fence."""
        if cls is not BudgetStore:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_ORIGINAL_OWNER_REQUIRED",
                "the original BudgetStore type is required",
            )
        if field_path != _PROFILE_BACKUP_V8_BUDGET_REBIND_FIELD:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_REBIND_FIELD_INVALID",
                "BudgetStore does not own the requested persistent field",
            )
        from aq_next.persistence.profile_backup import (
            MANIFEST_SCHEMA_V8,
            ProfileBackupCutEvidence,
        )
        from aq_next.persistence.profile_backup_owner_successor import (
            owner_evidence_payload,
        )
        from aq_next.persistence.profile_cut_authority import (
            ProfileCutAuthorityFence,
            ProfileCutRevalidation,
            ProfileRestoreTargetGrant,
            _assert_profile_cut_authority_fence_current,
            _assert_profile_cut_revalidation_issued,
        )

        if (
            type(authority_verified_cut_evidence) is not ProfileCutRevalidation
            or type(restore_target_grant) is not ProfileRestoreTargetGrant
            or type(target_profile_lease) is not ProfileLease
            or type(authority_fence) is not ProfileCutAuthorityFence
        ):
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_REBIND_CONTEXT_INVALID",
                "BudgetStore rebind requires the exact Authority preflight context",
            )
        try:
            revalidation = _assert_profile_cut_revalidation_issued(
                authority_verified_cut_evidence,
            )
            evidence = revalidation.source_evidence
            receipt = revalidation.receipt
            source_owner_row = owner_evidence_payload(
                authority_verified_owner_row,
                owner_id="BudgetStore",
                error_cls=BudgetedProviderError,
            )
            source_rows = [
                row for row in evidence.owners if row.owner_id == "BudgetStore"
            ]
            target_profile_lease.assert_owner()
            target_root = cls._profile_backup_v8_root_identity(target_profile_lease)
            bundle_root = Path(bundle_dir).expanduser().absolute()
            _assert_profile_cut_authority_fence_current(
                authority_fence._authority,
                authority_fence,
                authority_verified_cut_evidence=revalidation,
                restore_target_grant=restore_target_grant,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=None,
            )
            if (
                type(evidence) is not ProfileBackupCutEvidence
                or evidence.manifest_schema != MANIFEST_SCHEMA_V8
                or len(source_rows) != 1
                or owner_evidence_payload(
                    source_rows[0], owner_id="BudgetStore",
                    error_cls=BudgetedProviderError,
                ) != source_owner_row
                or source_owner_row["disposition"] != "INITIALIZED"
                or source_owner_row["owned_paths"] != [_PROFILE_BACKUP_V8_OWNED_PATH]
                or receipt is not authority_fence.receipt
                or restore_target_grant is not authority_fence.grant
                or target_profile_lease is not authority_fence.target_profile_lease
                or authority_fence.target_snapshot_cut is not None
                or bundle_root != authority_fence.bundle_dir
                or restore_target_grant.scope != "PRODUCTION"
                or restore_target_grant.cut_id != receipt.cut_id
                or restore_target_grant.source_manifest_sha256 != evidence.manifest_sha256
                or restore_target_grant.profile_id != evidence.profile_id
                or restore_target_grant.account_id != evidence.account_id
                or restore_target_grant.source_profile_binding
                != evidence.profile_binding_sha256
                or restore_target_grant.target_profile_binding
                != target_root["profile_binding_sha256"]
                or restore_target_grant.staging_root_device != int(target_root["volume_id"])
                or restore_target_grant.staging_root_file_id != int(target_root["file_id"])
            ):
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_OWNER_REBIND_CONTEXT_INVALID",
                    "BudgetStore rebind context does not match the signed source and target",
                )

            source_path = bundle_root / _PROFILE_BACKUP_V8_OWNED_PATH
            source_row = cls.recompute_profile_backup_v8_cut_owner_row(
                cold_owned_path=source_path,
                expected_account_id=evidence.account_id,
                source_root_identity=asdict(evidence.source_root_identity),
                profile_lease_generation=evidence.lease_cut_generation,
            )
            if source_row != source_owner_row:
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_OWNER_REBIND_SOURCE_MISMATCH",
                    "BudgetStore source bytes do not reproduce the signed V8 row",
                )
            source_bindings = cls._profile_backup_v8_store_binding_values(
                source_path, cold=True,
            )
            if (
                len(source_bindings) != 1
                or not re.fullmatch(r"[0-9a-f]{64}", source_bindings[0])
            ):
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_POLICY_BINDING_UNVERIFIED",
                    "signed BudgetStore source has no unique persisted path binding",
                )
            source_binding = source_bindings[0]
            target_path = target_profile_lease.assert_store_path(
                Path(target_profile_lease.profile_root) / _PROFILE_BACKUP_V8_OWNED_PATH,
            )
            target_owner = cls.acquire_config6_owner(
                target_path, profile_lease=target_profile_lease,
            )
            target_read_owner = cls.open_existing_read_only(
                target_path, profile_lease=target_profile_lease, allow_missing=True,
            )
            target_binding = cls.profile_binding_hash_for_path(target_path)
            if source_binding == target_binding:
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_OWNER_REBIND_NOT_REQUIRED",
                    "BudgetStore source and target path bindings already match",
                )
            if not re.fullmatch(r"[0-9a-f]{64}", target_binding):
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_POLICY_BINDING_UNVERIFIED",
                    "target BudgetStore path binding is invalid",
                )
            source_proof_sha256 = hashlib.sha256(
                json.dumps(
                    source_owner_row, ensure_ascii=True, sort_keys=True,
                    separators=(",", ":"), allow_nan=False,
                ).encode("utf-8")
            ).hexdigest()

            with cls._profile_backup_v8_owner_mutation_scope(
                lease=target_profile_lease, target=target_path, owner=target_owner,
            ):
                _assert_profile_cut_authority_fence_current(
                    authority_fence._authority,
                    authority_fence,
                    authority_verified_cut_evidence=revalidation,
                    restore_target_grant=restore_target_grant,
                    target_profile_lease=target_profile_lease,
                    target_snapshot_cut=None,
                    require_target_commit=True,
                )
                operation_generation = cls._profile_backup_v8_target_lease_generation(
                    target_profile_lease,
                )
                proposed_rebinding = cls._profile_backup_v8_make_rebinding(
                    source_binding=source_binding,
                    target_binding=target_binding,
                    source_proof_sha256=source_proof_sha256,
                    target_lease_generation=operation_generation,
                )
                target_bindings = cls._profile_backup_v8_store_binding_values(
                    target_path, cold=False, profile_lease=target_profile_lease,
                )
                target_history = cls._profile_backup_v8_rebinding_history_from_path(
                    target_path, cold=False, profile_lease=target_profile_lease,
                )
                if target_bindings == [source_binding]:
                    if (
                        target_history
                        and target_history[-1].target_binding_sha256 != source_binding
                    ):
                        raise BudgetedProviderError(
                            "BUDGET_PROFILE_BACKUP_OWNER_REBINDING_HISTORY_INVALID",
                            "target BudgetStore history does not end at the signed source binding",
                        )
                    target_state = cls._profile_backup_v8_store_path_state(
                        target_path, cold=False,
                    )
                    if target_state[0] is None:
                        raise BudgetedProviderError(
                            "BUDGET_PROFILE_BACKUP_OWNER_REBIND_TARGET_MISSING",
                            "target BudgetStore is absent",
                        )
                    with target_profile_lease.sqlite_connection_scope(target=target_path):
                        target_read_owner._connection_target_snapshot(target_path)
                        with closing(sqlite3.connect(
                            target_path.as_uri() + "?mode=ro&immutable=1", uri=True,
                            timeout=5, isolation_level=None,
                        )) as target_db:
                            target_db.row_factory = sqlite3.Row
                            target_db.execute("PRAGMA query_only=ON")
                            target_pre_rebind_row = cls._profile_backup_v8_cut_owner_row_from_connection(
                                target_db,
                                expected_account_id=evidence.account_id,
                                source_root_identity=asdict(evidence.source_root_identity),
                                profile_lease_generation=evidence.lease_cut_generation,
                                expected_store_binding_hash=source_binding,
                            )
                            target_read_owner._connection_target_snapshot(target_path)
                    if target_pre_rebind_row != source_owner_row:
                        raise BudgetedProviderError(
                            "BUDGET_PROFILE_BACKUP_OWNER_REBIND_TARGET_MISMATCH",
                            "target BudgetStore is not the signed source successor",
                        )
                    cls._profile_backup_v8_apply_path_rebind(
                        target_profile_lease=target_profile_lease,
                        target_path=target_path,
                        expected_account_id=evidence.account_id,
                        source_binding=source_binding,
                        target_binding=target_binding,
                        owner_rebinding=proposed_rebinding,
                    )
                    owner_rebinding = proposed_rebinding
                elif target_bindings != [target_binding]:
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_OWNER_REBIND_TARGET_BINDING_INVALID",
                        "target BudgetStore is not source-bound or already rebound",
                    )
                else:
                    if not target_history:
                        raise BudgetedProviderError(
                            "BUDGET_PROFILE_BACKUP_OWNER_REBINDING_HISTORY_INVALID",
                            "already rebound BudgetStore has no durable owner operation record",
                        )
                    owner_rebinding = target_history[-1]
                    cls._profile_backup_v8_assert_rebinding_current(
                        owner_rebinding,
                        source_binding=source_binding,
                        target_binding=target_binding,
                        source_proof_sha256=source_proof_sha256,
                        target_lease_generation=owner_rebinding.target_lease_generation,
                    )
                cls._profile_backup_v8_validate_rebound_pair(
                    source_path=source_path,
                    target_path=target_path,
                    profile_lease=target_profile_lease,
                    expected_account_id=evidence.account_id,
                    source_binding=source_binding,
                    target_binding=target_binding,
                    expected_rebinding=owner_rebinding,
                )
                target_profile_lease.assert_owner()
                _assert_profile_cut_authority_fence_current(
                    authority_fence._authority,
                    authority_fence,
                    authority_verified_cut_evidence=revalidation,
                    restore_target_grant=restore_target_grant,
                    target_profile_lease=target_profile_lease,
                    target_snapshot_cut=None,
                    require_target_commit=True,
                )
            return owner_rebinding
        except BudgetedProviderError:
            raise
        except Exception as exc:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_REBIND_UNVERIFIED",
                "BudgetStore path rebinding failed closed",
            ) from exc

    @classmethod
    def _profile_backup_v8_successor_material(
        cls,
        *,
        authority_verified_cut_evidence,
        authority_verified_owner_row,
        restore_target_grant,
        bundle_dir: str | Path,
        target_profile_lease: ProfileLease,
        target_snapshot_cut: object,
    ) -> dict[str, object]:
        from aq_next.persistence.profile_backup import (
            ProfileBackupOwnerSuccessorCheckpointRow,
            _canonical,
            _sha256_bytes,
        )
        from aq_next.persistence.profile_backup_owner_successor import (
            _source_target_context,
        )

        context = _source_target_context(
            owner_id="BudgetStore",
            owner_path=_PROFILE_BACKUP_V8_OWNED_PATH,
            error_cls=BudgetedProviderError,
            authority_verified_cut_evidence=authority_verified_cut_evidence,
            authority_verified_owner_row=authority_verified_owner_row,
            restore_target_grant=restore_target_grant,
            bundle_dir=bundle_dir,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
        )
        target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
        evidence = context["evidence"]
        source_projection = cls.recompute_profile_backup_v8_owner_semantic_projection(
            cold_owned_path=context["source_path"],
            expected_account_id=evidence.account_id,
            source_root_identity=asdict(evidence.source_root_identity),
            profile_lease_generation=evidence.lease_cut_generation,
        )
        if source_projection["owner_row"] != context["source_owner_row"]:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_SOURCE_MISMATCH",
                "BudgetStore source projection differs from the signed owner row",
            )

        target_root = Path(target_profile_lease.profile_root).absolute()
        target_path = target_profile_lease.assert_store_path(
            target_root / _PROFILE_BACKUP_V8_OWNED_PATH,
        )
        target_store = cls.open_existing_read_only(
            target_path, profile_lease=target_profile_lease, allow_missing=True,
        )
        target_projection = target_store.capture_profile_backup_v8_owner_semantic_projection(
            expected_account_id=evidence.account_id,
            target_snapshot_cut=target_snapshot_cut,
        )
        target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
        if (
            source_projection["disposition"] != target_projection["disposition"]
            or source_projection["absence_kind"] != target_projection["absence_kind"]
        ):
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_DISPOSITION_MISMATCH",
                "BudgetStore source and target dispositions differ",
            )

        path_rebindings: tuple[object, ...] = ()
        comparison_kind = "EXACT_ABSENCE_MATCH"
        if source_projection["absence_kind"] is None:
            source_bindings = cls._profile_backup_v8_store_binding_values(
                context["source_path"], cold=True,
            )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            target_bindings = cls._profile_backup_v8_store_binding_values(
                target_path, cold=False, profile_lease=target_profile_lease,
                snapshot_cut=target_snapshot_cut, owner=target_store,
            )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            target_binding = cls.profile_binding_hash_for_path(target_path)
            if len(source_bindings) != 1 or target_bindings != [target_binding]:
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_POLICY_BINDING_UNVERIFIED",
                    "source and target BudgetStore path bindings are not exact",
                )
            source_binding = source_bindings[0]
            self_binding = source_binding == target_binding
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            expected_rebinding = None
            if not self_binding:
                source_proof_sha256 = _sha256_bytes(
                    _canonical(context["source_owner_row"])
                )
                history = cls._profile_backup_v8_rebinding_history_from_path(
                    target_path, cold=False, profile_lease=target_profile_lease,
                    snapshot_cut=target_snapshot_cut, owner=target_store,
                )
                if not history:
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_OWNER_REBINDING_HISTORY_INVALID",
                        "rebound BudgetStore has no durable owner operation record",
                    )
                rebinding = history[-1]
                cls._profile_backup_v8_assert_rebinding_current(
                    rebinding,
                    source_binding=source_binding,
                    target_binding=target_binding,
                    source_proof_sha256=source_proof_sha256,
                    target_lease_generation=rebinding.target_lease_generation,
                )
                expected_rebinding = rebinding
                path_rebindings = (rebinding,)
                comparison_kind = "OWNER_PATH_REBOUND_EXACT_SEMANTIC_MATCH"
            else:
                if _canonical(source_projection["semantic_payload"]) != _canonical(
                    target_projection["semantic_payload"]
                ):
                    raise BudgetedProviderError(
                        "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_SEMANTIC_MISMATCH",
                        "same-bound BudgetStore semantics differ",
                    )
                comparison_kind = "EXACT_SEMANTIC_MATCH"
            cls._profile_backup_v8_validate_rebound_pair(
                source_path=context["source_path"],
                target_path=target_path,
                profile_lease=target_profile_lease,
                snapshot_cut=target_snapshot_cut,
                expected_account_id=evidence.account_id,
                source_binding=source_binding,
                target_binding=target_binding,
                expected_rebinding=expected_rebinding,
            )
        elif _canonical(source_projection["semantic_payload"]) != _canonical(
            target_projection["semantic_payload"]
        ):
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_ABSENCE_MISMATCH",
                "absent BudgetStore projections differ",
            )
        target_profile_lease.assert_snapshot_cut(target_snapshot_cut)

        source_payload = json.loads(_canonical(source_projection["semantic_payload"]))
        target_payload = json.loads(_canonical(target_projection["semantic_payload"]))
        source_semantic_sha256 = _sha256_bytes(_canonical(source_payload))
        target_semantic_sha256 = _sha256_bytes(_canonical(target_payload))
        checkpoint_row = ProfileBackupOwnerSuccessorCheckpointRow(
            schema_id="AQN-PROFILE-BACKUP-OWNER-SUCCESSOR-CHECKPOINT-ROW/1",
            policy_id="AQN-PROFILE-OWNER-SUCCESSOR/INITIAL-STOPPED-ADOPTION/1",
            owner_id="BudgetStore",
            source_disposition=source_projection["disposition"],
            source_absence_kind=source_projection["absence_kind"],
            target_disposition=target_projection["disposition"],
            target_absence_kind=target_projection["absence_kind"],
            source_semantic_payload=source_payload,
            target_semantic_payload=target_payload,
            source_semantic_sha256=source_semantic_sha256,
            target_semantic_sha256=target_semantic_sha256,
            comparison_kind=comparison_kind,
            source_owner_head_sha256=context["source_owner_row"]["head_sha256"],
            target_owner_head_sha256=target_semantic_sha256,
            path_rebindings=path_rebindings,
        )
        return {
            "context": context,
            "source_projection": source_projection,
            "target_projection": target_projection,
            "source_semantic_payload": source_payload,
            "target_semantic_payload": target_payload,
            "checkpoint_row": checkpoint_row,
            "stable_target_semantic_head": target_semantic_sha256,
            "current_target_proof_head": target_projection["owner_row"]["head_sha256"],
            "target_store": target_store,
        }

    @classmethod
    def verify_profile_backup_v8_owner_successor(
        cls,
        *,
        authority_verified_cut_evidence,
        authority_verified_owner_row,
        restore_target_grant,
        bundle_dir,
        target_profile_lease,
        target_snapshot_cut,
    ):
        if cls is not BudgetStore:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_ORIGINAL_OWNER_REQUIRED",
                "the original BudgetStore type is required",
            )
        from aq_next.persistence.profile_backup import ProfileBackupOwnerSuccessorRow
        from aq_next.persistence.profile_backup_owner_successor import issued_row_snapshot

        material = cls._profile_backup_v8_successor_material(
            authority_verified_cut_evidence=authority_verified_cut_evidence,
            authority_verified_owner_row=authority_verified_owner_row,
            restore_target_grant=restore_target_grant,
            bundle_dir=bundle_dir,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
        )
        context = material["context"]
        grant = restore_target_grant
        receipt = context["receipt"]
        target_root = context["target_root_identity"]
        row = ProfileBackupOwnerSuccessorRow(
            checkpoint_row=material["checkpoint_row"],
            stable_target_semantic_head=material["stable_target_semantic_head"],
            current_target_proof_head=material["current_target_proof_head"],
            target_profile_id=grant.profile_id,
            target_account_id=grant.account_id,
            target_profile_binding=target_root.profile_binding_sha256,
            target_root_identity=target_root,
            source_cut_id=receipt.cut_id,
            source_cut_receipt_sha256=context["receipt_sha256"],
            source_manifest_sha256=context["evidence"].manifest_sha256,
            grant_id=grant.grant_id,
            grant_sha256=context["grant_sha256"],
            stopped_marker_sha256=grant.marker_sha256,
            target_lease_generation=context["target_lease_generation"],
            owner_seal=_PROFILE_BACKUP_V8_BUDGET_SUCCESSOR_SEAL,
            _target_profile_lease=target_profile_lease,
            _target_snapshot_cut=target_snapshot_cut,
        )
        facts = {
            "material": material,
            "authority_verified_cut_evidence": context["revalidation"],
            "restore_target_grant": grant,
            "bundle_dir": context["bundle_root"],
            "target_profile_lease": target_profile_lease,
            "target_snapshot_cut": target_snapshot_cut,
            "issued_row_snapshot": issued_row_snapshot(row),
        }
        with _PROFILE_BACKUP_V8_BUDGET_SUCCESSOR_LOCK:
            for identity, (reference, _facts) in list(
                _PROFILE_BACKUP_V8_BUDGET_SUCCESSOR_ISSUED.items()
            ):
                if reference() is None:
                    _PROFILE_BACKUP_V8_BUDGET_SUCCESSOR_ISSUED.pop(identity, None)
            _PROFILE_BACKUP_V8_BUDGET_SUCCESSOR_ISSUED[id(row)] = (
                weakref.ref(row), facts,
            )
        return row

    @classmethod
    def assert_profile_backup_v8_owner_successor_row_current(
        cls,
        value,
        *,
        authority_verified_cut_evidence,
        restore_target_grant,
        target_profile_lease,
        target_snapshot_cut,
    ) -> None:
        if cls is not BudgetStore:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_ORIGINAL_OWNER_REQUIRED",
                "the original BudgetStore type is required",
            )
        from aq_next.persistence.profile_backup import (
            ProfileBackupOwnerSuccessorRow,
            _canonical,
            _profile_backup_owner_successor_checkpoint_row_payload,
        )
        from aq_next.persistence.profile_backup_owner_successor import (
            _source_target_context,
            issued_row_snapshot,
        )
        from aq_next.persistence.profile_cut_authority import (
            _assert_profile_cut_revalidation_issued,
        )

        try:
            if (
                type(value) is not ProfileBackupOwnerSuccessorRow
                or value.owner_id != "BudgetStore"
                or value.owner_seal is not _PROFILE_BACKUP_V8_BUDGET_SUCCESSOR_SEAL
                or value._target_profile_lease is not target_profile_lease
                or value._target_snapshot_cut is not target_snapshot_cut
            ):
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_STALE",
                    "BudgetStore successor proof is stale or foreign",
                )
            with _PROFILE_BACKUP_V8_BUDGET_SUCCESSOR_LOCK:
                issued = _PROFILE_BACKUP_V8_BUDGET_SUCCESSOR_ISSUED.get(id(value))
            if issued is None or issued[0]() is not value:
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_STALE",
                    "BudgetStore successor proof was not issued by this owner",
                )
            facts = issued[1]
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_STALE",
                    "BudgetStore successor proof was altered after issuance",
                )
            revalidation = _assert_profile_cut_revalidation_issued(
                authority_verified_cut_evidence,
            )
            evidence = revalidation.source_evidence
            if (
                facts["authority_verified_cut_evidence"] is not revalidation
                or facts["restore_target_grant"] is not restore_target_grant
                or facts["target_profile_lease"] is not target_profile_lease
                or facts["target_snapshot_cut"] is not target_snapshot_cut
            ):
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_STALE",
                    "BudgetStore successor bindings changed after issuance",
                )
            source_rows = [
                row for row in evidence.owners if row.owner_id == "BudgetStore"
            ]
            if len(source_rows) != 1:
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_SOURCE_MISMATCH",
                    "signed source cut does not have one BudgetStore owner row",
                )
            fresh = cls._profile_backup_v8_successor_material(
                authority_verified_cut_evidence=revalidation,
                authority_verified_owner_row=source_rows[0],
                restore_target_grant=restore_target_grant,
                bundle_dir=facts["bundle_dir"],
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            if (
                _canonical(_profile_backup_owner_successor_checkpoint_row_payload(
                    value.checkpoint_row,
                ))
                != _canonical(_profile_backup_owner_successor_checkpoint_row_payload(
                    fresh["checkpoint_row"],
                ))
                or value.stable_target_semantic_head
                != fresh["stable_target_semantic_head"]
                or value.current_target_proof_head
                != fresh["current_target_proof_head"]
                or value.target_profile_id != restore_target_grant.profile_id
                or value.target_account_id != restore_target_grant.account_id
                or value.target_profile_binding
                != fresh["context"]["target_root_identity"].profile_binding_sha256
                or value.source_cut_id != fresh["context"]["receipt"].cut_id
                or value.source_cut_receipt_sha256
                != fresh["context"]["receipt_sha256"]
                or value.source_manifest_sha256 != evidence.manifest_sha256
                or value.grant_id != restore_target_grant.grant_id
                or value.grant_sha256 != fresh["context"]["grant_sha256"]
                or value.stopped_marker_sha256 != restore_target_grant.marker_sha256
                or value.target_lease_generation
                != fresh["context"]["target_lease_generation"]
            ):
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_STALE",
                    "BudgetStore successor semantics or bindings changed",
                )
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise BudgetedProviderError(
                    "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_STALE",
                    "BudgetStore successor proof changed during revalidation",
                )
        except BudgetedProviderError:
            raise
        except Exception as exc:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_STALE",
                "BudgetStore successor proof could not be revalidated",
            ) from exc

    @classmethod
    def _profile_backup_v8_absent_owner_row(
        cls,
        *,
        expected_account_id: str,
        source_root_identity: Mapping[str, str],
        profile_lease_generation: int,
    ) -> dict[str, object]:
        if (
            type(expected_account_id) is not str
            or not expected_account_id
            or expected_account_id.strip() != expected_account_id
            or type(profile_lease_generation) is not int
            or profile_lease_generation < 1
        ):
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_BINDING_INVALID", "owner binding is invalid",
            )
        root_identity = cls._profile_backup_v8_source_identity(source_root_identity)
        absence = {
            "owner_id": "BudgetStore",
            "schema_id": _PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "disposition": "NOT_INITIALIZED",
            "absence_kind": "FILE_ABSENT",
            "owned_path": _PROFILE_BACKUP_V8_OWNED_PATH,
            "account_id": expected_account_id,
            "source_root_identity": root_identity,
            "profile_lease_generation": profile_lease_generation,
        }
        absence_raw = json.dumps(
            absence,
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        return {
            "owner_id": "BudgetStore",
            "schema_id": _PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": _PROFILE_BACKUP_V8_OWNER_VERSION,
            "owned_paths": [],
            "disposition": "NOT_INITIALIZED",
            "head_sha256": hashlib.sha256(absence_raw).hexdigest(),
            "validation_result": "PASS",
        }

    def _snapshot_cut_connection_target_snapshot(
        self, expected_path: str | Path | None = None,
    ) -> Path:
        lease = getattr(self, "_profile_lease", None)
        if type(lease) is not ProfileLease or not getattr(self, "_read_only", False):
            raise ProfileLeaseError(
                "PROFILE_SNAPSHOT_CUT_INVALID",
                "snapshot-cut SQLite views require the exact read-only ProfileLease",
            )
        cut = getattr(lease, "_active_snapshot_cut", None)
        try:
            lease.assert_snapshot_cut(cut)
            thread_id = threading.get_ident()
            if lease._sqlite_snapshot_connection_scopes.get(thread_id, 0) <= 0:
                raise ProfileLeaseError(
                    "PROFILE_SNAPSHOT_CUT_INVALID",
                    "snapshot-cut BudgetStore view requires its active SQLite cut scope",
                )
            active_scope, scoped_target = lease._sqlite_connection_scope_state_for_current_thread()
            if not active_scope or scoped_target is None:
                raise ProfileLeaseError(
                    "PROFILE_SQLITE_SCOPE_REQUIRED",
                    "snapshot-cut BudgetStore view requires an exact scoped target",
                )
            canonical = bind_profile_store_target(
                lease, getattr(self, "_profile_store_target", None),
            )
            if lease._store_path_key(scoped_target) != lease._store_path_key(canonical):
                raise ProfileLeaseError(
                    "PROFILE_BUDGET_STORE_PATH_INVALID",
                    "snapshot-cut BudgetStore target differs from its active Lease scope",
                )
            if expected_path is not None:
                expected = bind_profile_store_target(lease, expected_path)
                if lease._store_path_key(expected) != lease._store_path_key(canonical):
                    raise ProfileLeaseError(
                        "PROFILE_BUDGET_STORE_PATH_INVALID",
                        "explicit snapshot-cut target differs from its Lease-bound path",
                    )
            for attribute in ("_profile_store_target_seal", "_profile_store_target", "path"):
                value = getattr(self, attribute, None)
                if not isinstance(value, (str, Path)) or lease._store_path_key(value) != lease._store_path_key(canonical):
                    raise ProfileLeaseError(
                        "PROFILE_BUDGET_STORE_PATH_INVALID",
                        "snapshot-cut BudgetStore view target changed",
                    )
            lease.assert_snapshot_cut(cut)
            return canonical
        except ProfileLeaseError:
            raise
        except Exception as exc:
            raise ProfileLeaseError(
                "PROFILE_SNAPSHOT_CUT_INVALID",
                "snapshot-cut BudgetStore target could not be validated",
            ) from exc

    def _connection_target_snapshot(
        self, expected_path: str | Path | None = None,
    ) -> Path:
        """Validate one active Lease scope against its original owner binding."""
        if getattr(self, "_config6_snapshot_cut_read_only_view", False):
            return self._snapshot_cut_connection_target_snapshot(expected_path)
        lease = getattr(self, "_profile_lease", None)
        if type(lease) is not ProfileLease:
            raise ProfileLeaseError(
                "PROFILE_LEASE_REQUIRED",
                "BudgetStore connection requires the exact original ProfileLease",
            )
        try:
            authoritative = lease._budget_store_owner_target(self)
            authoritative_key = lease._store_path_key(authoritative)
            active_scope, scoped_target = (
                lease._sqlite_connection_scope_state_for_current_thread()
            )
            if not active_scope:
                raise ProfileLeaseError(
                    "PROFILE_SQLITE_SCOPE_REQUIRED",
                    "BudgetStore connections require an active original Lease SQLite scope",
                )
            if scoped_target is not None and (
                lease._store_path_key(scoped_target) != authoritative_key
            ):
                raise ProfileLeaseError(
                    "PROFILE_BUDGET_STORE_PATH_INVALID",
                    "BudgetStore connection target differs from its original Lease binding",
                )
            if expected_path is not None:
                # The enclosing Lease path/SQLite scopes have already admitted
                # this target and retain its directory handles. Compare its
                # spelling without reopening the full Windows ancestry.
                if lease._store_path_key(expected_path) != authoritative_key:
                    raise ProfileLeaseError(
                        "PROFILE_BUDGET_STORE_PATH_INVALID",
                        "explicit BudgetStore target differs from its original Lease binding",
                    )
            canonical_expected = authoritative
            for attribute in (
                "_profile_store_target_seal", "_profile_store_target", "path",
            ):
                if attribute == "_profile_store_target_seal" and not hasattr(self, attribute):
                    continue
                value = getattr(self, attribute, None)
                if not isinstance(value, (str, Path)) or not str(value):
                    raise ProfileLeaseError(
                        "PROFILE_BUDGET_STORE_PATH_INVALID",
                        "BudgetStore connection target or path is missing",
                    )
                if lease._store_path_key(value) != authoritative_key:
                    raise ProfileLeaseError(
                        "PROFILE_BUDGET_STORE_PATH_INVALID",
                        "BudgetStore connection path differs from the admitted target",
                    )
            # Re-read both fields after the owner checks. If either changed
            # while the other fields were checked, fail closed before
            # returning a path snapshot to the caller.
            for attribute in ("_profile_store_target", "path"):
                value = getattr(self, attribute, None)
                if not isinstance(value, (str, Path)) or not str(value):
                    raise ProfileLeaseError(
                        "PROFILE_BUDGET_STORE_PATH_INVALID",
                        "BudgetStore connection target or path changed during validation",
                    )
                if lease._store_path_key(value) != authoritative_key:
                    raise ProfileLeaseError(
                        "PROFILE_BUDGET_STORE_PATH_INVALID",
                        "BudgetStore connection path changed during validation",
                    )
            return canonical_expected
        except ProfileLeaseError:
            raise
        except Exception as exc:
            raise ProfileLeaseError(
                "PROFILE_BUDGET_STORE_PATH_INVALID",
                "BudgetStore connection target is invalid",
            ) from exc

    @staticmethod
    def _profile_backup_v8_connection_scope(
        path: Path,
        *,
        cold: bool,
        profile_lease: ProfileLease | None = None,
        snapshot_cut: object | None = None,
    ):
        if cold:
            return nullcontext()
        if type(profile_lease) is not ProfileLease:
            raise BudgetedProviderError(
                "BUDGET_PROFILE_BACKUP_CUT_FAILED",
                "live BudgetStore SQLite access requires its original ProfileLease",
            )
        if snapshot_cut is not None:
            return profile_lease.snapshot_cut_sqlite_connection_scope(
                snapshot_cut, target=path,
            )
        return profile_lease.sqlite_connection_scope(target=path)

    def _profile_backup_v8_live_target(self, lease: ProfileLease) -> Path:
        expected = lease.assert_store_path(
            Path(lease.profile_root).expanduser().absolute()
            / _PROFILE_BACKUP_V8_OWNED_PATH
        )
        return self._connection_target_snapshot(expected)

    def _connect(self, *, immutable: bool | None = None) -> sqlite3.Connection:
        target = self._connection_target_snapshot()
        read_only = getattr(self, "_read_only", False)
        if immutable is None:
            immutable = getattr(self, "_immutable_read_only", False)
        if type(immutable) is not bool or (immutable and not read_only):
            raise BudgetedProviderError(
                "BUDGET_READ_ONLY_CONNECTION_INVALID",
                "immutable SQLite access requires an exact read-only BudgetStore wrapper",
            )
        assert_owned_directory(target.parent)
        assert_sqlite_owned_paths(target, allow_missing=not read_only)
        owner = getattr(self, "_config6_owner", None)
        owner_local = getattr(owner, "_config6_local", None)
        track_config6 = bool(
            not read_only
            and type(owner) is BudgetStore
            and getattr(owner, "_config6_owner", None) is owner
            and owner_local is not None
            and getattr(owner_local, "sqlite_scope_depth", 0) > 0
        )
        if read_only:
            suffix = "?mode=ro&immutable=1" if immutable else "?mode=ro"
            connection = sqlite3.connect(
                target.as_uri() + suffix, uri=True, timeout=10, isolation_level=None,
            )
        elif track_config6:
            connection = sqlite3.connect(
                target, timeout=10, isolation_level=None,
            )
        else:
            connection = sqlite3.connect(target, timeout=10, isolation_level=None)
        try:
            assert_sqlite_owned_paths(target)
            self._connection_target_snapshot(target)
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA busy_timeout = 10000")
            if read_only:
                connection.execute("PRAGMA query_only = ON")
            if track_config6:
                def track_write(action, _arg1, _arg2, _database, _trigger):
                    pragma_write = (
                        action == getattr(sqlite3, "SQLITE_PRAGMA", -1)
                        and _arg2 is not None
                    )
                    if action in _CONFIG6_SQLITE_WRITE_ACTIONS or pragma_write:
                        owner_local.sqlite_mutation_seen = True
                    return sqlite3.SQLITE_OK

                connection.set_authorizer(track_write)
        except BaseException:
            connection.close()
            raise
        return connection

    @profile_store_sqlite_commit
    def _initialize(self) -> None:
        target = self._connection_target_snapshot()
        target.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                profile = _budget_schema_profile(connection)
                if profile is None:
                    for statement in _BUDGET_SCHEMA_DDL.split(";"):
                        if statement.strip():
                            connection.execute(statement)
                    connection.execute(f"PRAGMA user_version = {_BUDGET_SCHEMA_VERSION}")
                elif profile in {0, 1}:
                    self._verify_all(connection, schema_version=profile)
                    self._migrate_legacy_schema(connection, schema_version=profile)
                    # The legacy conversion produces the exact v2 shape in the
                    # same transaction. Its historical row hashes are carried
                    # into v3 without being rewritten.
                    self._migrate_v2_to_v3(
                        connection, source_schema_version=profile,
                        profile_binding_hash=self._profile_binding_hash(),
                    )
                    connection.execute(f"PRAGMA user_version = {_BUDGET_SCHEMA_VERSION}")
                    self._verify_all(connection, schema_version=_BUDGET_SCHEMA_VERSION)
                elif profile == 2:
                    self._verify_all(connection, schema_version=2)
                    self._migrate_v2_to_v3(
                        connection, source_schema_version=2,
                        profile_binding_hash=self._profile_binding_hash(),
                    )
                    connection.execute(f"PRAGMA user_version = {_BUDGET_SCHEMA_VERSION}")
                    self._verify_all(connection, schema_version=_BUDGET_SCHEMA_VERSION)
                elif profile == _BUDGET_SCHEMA_VERSION:
                    self._verify_all(connection, schema_version=_BUDGET_SCHEMA_VERSION)
                elif profile == 4:
                    self._verify_all(connection, schema_version=4)
                else:
                    raise BudgetedProviderError("BUDGET_SCHEMA_VERSION_UNSUPPORTED", "budget schema version is unsupported")
                connection.commit()
            except BaseException:
                connection.rollback()
                raise
            connection.execute("PRAGMA journal_mode = WAL")

    def _verify_all(self, connection: sqlite3.Connection, *, schema_version: int) -> None:
        if connection.row_factory is not sqlite3.Row:
            connection.row_factory = sqlite3.Row
        grant_ids = [row[0] for row in connection.execute("SELECT grant_id FROM budget_grants ORDER BY grant_id")]
        for grant_id in grant_ids:
            if schema_version in {_BUDGET_SCHEMA_VERSION, 4}:
                self._verify_integrity(connection, grant_id)
            else:
                type(self)._verify_integrity_schema(connection, grant_id, schema_version=schema_version)
        if schema_version == 4:
            type(self)._verify_config6_bindings(connection)

    @staticmethod
    def _config6_binding_hash(fields: Mapping[str, object]) -> str:
        payload = {name: value for name, value in fields.items() if name != "binding_hash"}
        return _config6_domain_hash("AQN-PAPER-CONFIG6-GRANT-BINDING/1", payload)

    @classmethod
    def _refresh_config6_binding_event_link(
        cls, connection: sqlite3.Connection, grant: BudgetGrant, event: Mapping[str, object],
    ) -> None:
        try:
            version_row = connection.execute("PRAGMA user_version").fetchone()
            if version_row is None or int(version_row[0]) != 4:
                return
            if _budget_schema_profile(connection) != 4:
                raise ValueError("CONFIG6 binding linkage requires the exact schema-4 profile")
            current = connection.execute(
                f"SELECT * FROM {_CONFIG6_BINDINGS_TABLE} WHERE account_id=? AND grant_id=?",
                (grant.account_id, grant.grant_id),
            ).fetchone()
            if current is None:
                return
            fields = dict(current)
            fields["current_profile_binding_hash"] = event["profile_binding_hash"]
            fields["current_policy_event_id"] = "sha256:" + str(event["event_hash"])
            fields["current_policy_event_hash"] = event["event_hash"]
            fields["binding_hash"] = cls._config6_binding_hash(fields)
            connection.execute(
                f"UPDATE {_CONFIG6_BINDINGS_TABLE} SET current_profile_binding_hash=?,"
                "current_policy_event_id=?,current_policy_event_hash=?,binding_hash=? "
                "WHERE account_id=? AND grant_id=?",
                (
                    fields["current_profile_binding_hash"], fields["current_policy_event_id"],
                    fields["current_policy_event_hash"], fields["binding_hash"],
                    grant.account_id, grant.grant_id,
                ),
            )
        except sqlite3.Error as exc:
            raise BudgetedProviderError(
                "BUDGET_CONFIG6_BINDING_UPDATE_FAILED", "candidate policy link could not be updated",
            ) from exc

    @classmethod
    def _verify_config6_bindings(cls, connection: sqlite3.Connection) -> None:
        if _budget_schema_profile(connection) != 4:
            raise BudgetedProviderError(
                "BUDGET_CONFIG6_SCHEMA_UNSUPPORTED", "candidate bindings require exact schema 4",
            )
        rows = connection.execute(
            f"SELECT * FROM {_CONFIG6_BINDINGS_TABLE} ORDER BY account_id,grant_id"
        ).fetchall()
        required = {
            "account_id", "grant_id", "grant_version", "candidate_id", "candidate_digest",
            "prospective_candidate_digest", "operation_id", "source_config_hash", "policy_hash",
            "origin_generation_digest", "current_profile_binding_hash", "current_policy_event_id",
            "current_policy_event_hash", "binding_hash",
        }
        for raw in rows:
            fields = dict(raw)
            if set(fields) != required:
                raise BudgetedProviderError(
                    "BUDGET_CONFIG6_BINDING_INVALID", "candidate binding fields are not exact",
                )
            if (
                type(fields["account_id"]) is not str or not fields["account_id"]
                or fields["account_id"].strip() != fields["account_id"]
                or fields["grant_id"] != _config6_stable_grant_id(fields["account_id"])
                or fields["grant_version"] != 1
                or type(fields["grant_version"]) is not int
                or type(fields["candidate_id"]) is not str
                or re.fullmatch(r"[0-9a-f]{32}", fields["candidate_id"]) is None
                or type(fields["operation_id"]) is not str
                or re.fullmatch(r"[0-9a-f]{32}", fields["operation_id"]) is None
                or any(not _config6_is_digest(fields[name]) for name in (
                    "candidate_digest", "prospective_candidate_digest", "source_config_hash",
                    "policy_hash", "origin_generation_digest", "current_profile_binding_hash",
                    "current_policy_event_hash", "binding_hash",
                ))
                or fields["current_policy_event_id"] != "sha256:" + fields["current_policy_event_hash"]
                or cls._config6_binding_hash(fields) != fields["binding_hash"]
            ):
                raise BudgetedProviderError(
                    "BUDGET_CONFIG6_BINDING_INVALID", "candidate binding identity or hash is invalid",
                )
            grant_row = connection.execute(
                "SELECT * FROM budget_grants WHERE grant_id=?", (fields["grant_id"],),
            ).fetchone()
            if (
                grant_row is None
                or grant_row["account_id"] != fields["account_id"]
                or grant_row["grant_version"] != fields["grant_version"]
                or grant_row["kind"] != BudgetKind.MODEL.value
                or grant_row["config_json"] == ""
            ):
                raise BudgetedProviderError(
                    "BUDGET_CONFIG6_BINDING_INVALID", "candidate binding has no matching MODEL grant",
                )
            event = connection.execute(
                "SELECT * FROM budget_policy_events WHERE grant_id=? ORDER BY event_seq DESC LIMIT 1",
                (fields["grant_id"],),
            ).fetchone()
            if (
                event is None
                or event["account_id"] != fields["account_id"]
                or event["kind"] != BudgetKind.MODEL.value
                or event["owner_id"] != _MODEL_USAGE_POLICY_OWNER_ID
                or event["profile_binding_hash"] != fields["current_profile_binding_hash"]
                or event["event_hash"] != fields["current_policy_event_hash"]
                or fields["current_policy_event_id"] != "sha256:" + event["event_hash"]
            ):
                raise BudgetedProviderError(
                    "BUDGET_CONFIG6_BINDING_INVALID", "candidate binding does not reference its current policy event",
                )

    @classmethod
    def _config6_owner_facts_from_connection(
        cls, connection: sqlite3.Connection, *, schema_version: int,
    ) -> dict[str, object]:
        if connection.row_factory is not sqlite3.Row:
            connection.row_factory = sqlite3.Row
        base_version = 3 if schema_version >= 3 else schema_version
        grants: list[dict[str, object]] = []
        if schema_version in {3, 4}:
            grant_ids = [
                row[0] for row in connection.execute(
                    "SELECT grant_id FROM budget_grants ORDER BY grant_id"
                )
            ]
            for grant_id in grant_ids:
                grant, active, reservations = cls._verify_integrity_schema(
                    connection, grant_id, schema_version=base_version,
                )
                grant_row = connection.execute(
                    "SELECT * FROM budget_grants WHERE grant_id=?", (grant_id,),
                ).fetchone()
                events = cls._policy_chain(connection, grant, grant_row)
                grants.append({
                    "grant_id": grant.grant_id,
                    "grant_version": grant.grant_version,
                    "account_id": grant.account_id,
                    "kind": grant.kind.value,
                    "currency": grant.currency,
                    "active": active,
                    "config_hash": grant_row["config_hash"],
                    "reservation_count": grant_row["reservation_count"],
                    "reserved_total": grant_row["reserved_total"],
                    "reservations_hash": grant_row["reservations_hash"],
                    "state_hash": grant_row["state_hash"],
                    "reservation_rows": [
                        {"request_id": row["request_id"], "row_hash": row["row_hash"]}
                        for row in reservations
                    ],
                    "policy_events": [
                        {
                            "event_seq": event["event_seq"],
                            "event_hash": event["event_hash"],
                            "owner_hash": event["owner_hash"],
                            "profile_binding_hash": event["profile_binding_hash"],
                        }
                        for event in events
                    ],
                })
        schema_objects = [
            {"type": row[0], "name": row[1], "table": row[2], "sql_hash": hashlib.sha256(
                (row[3] or "").encode("utf-8")
            ).hexdigest()}
            for row in connection.execute(
                "SELECT type,name,tbl_name,sql FROM sqlite_master "
                "WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name,tbl_name"
            )
        ]
        bindings = []
        if schema_version == 4:
            cls._verify_config6_bindings(connection)
            bindings = [
                dict(row) for row in connection.execute(
                    f"SELECT * FROM {_CONFIG6_BINDINGS_TABLE} ORDER BY account_id,grant_id"
                )
            ]
        rebindings = []
        if any(item["name"] == _BUDGET_OWNER_PATH_REBINDINGS_TABLE for item in schema_objects):
            rebindings = [
                {"operation_seq": row[0], "record_sha256": row[1]}
                for row in connection.execute(
                    f"SELECT operation_seq,record_sha256 FROM {_BUDGET_OWNER_PATH_REBINDINGS_TABLE} "
                    "ORDER BY operation_seq"
                )
            ]
        return {
            "schema_version": schema_version,
            "schema_objects": schema_objects,
            "grants": grants,
            "candidate_bindings": bindings,
            "owner_path_rebindings": rebindings,
        }

    @classmethod
    def _config6_namespace_facts_from_connection(
        cls, connection: sqlite3.Connection, *, account_id: str, grant_id: str,
        schema_version: int,
    ) -> tuple[str, dict[str, object]]:
        if connection.row_factory is not sqlite3.Row:
            connection.row_factory = sqlite3.Row
        grant_rows = [
            dict(row) for row in connection.execute(
                "SELECT grant_id,grant_version,account_id,kind,active,config_hash,state_hash "
                "FROM budget_grants WHERE grant_id=? OR (account_id=? AND kind=?) "
                "ORDER BY grant_id",
                (grant_id, account_id, BudgetKind.MODEL.value),
            )
        ]
        reservations = [
            {"request_id": row[0], "row_hash": row[1], "status": row[2]}
            for row in connection.execute(
                "SELECT request_id,row_hash,status FROM budget_reservations WHERE grant_id=? ORDER BY request_id",
                (grant_id,),
            )
        ]
        events = [
            {"event_seq": row[0], "event_hash": row[1], "owner_id": row[2],
             "profile_binding_hash": row[3]}
            for row in connection.execute(
                "SELECT event_seq,event_hash,owner_id,profile_binding_hash FROM budget_policy_events "
                "WHERE grant_id=? ORDER BY event_seq",
                (grant_id,),
            )
        ]
        bindings: list[dict[str, object]] = []
        if schema_version == 4:
            bindings = [
                dict(row) for row in connection.execute(
                    f"SELECT * FROM {_CONFIG6_BINDINGS_TABLE} "
                    "WHERE account_id=? OR grant_id=? ORDER BY account_id,grant_id",
                    (account_id, grant_id),
                )
            ]
        present = bool(grant_rows or reservations or events or bindings)
        return ("HAS_GRANT" if present else "EXISTING_NO_GRANT"), {
            "grants": grant_rows,
            "reservations": reservations,
            "policy_events": events,
            "candidate_bindings": bindings,
        }

    def _accept_config6_snapshot(self, digest: str) -> None:
        if not _config6_is_digest(digest) or not self._config6_snapshot_valid:
            raise BudgetedProviderError(
                "PAPER_CONFIG6_OWNER_GENERATION_STALE", "BudgetStore owner snapshot is invalid",
            )
        current = self._config6_state_digest
        if current is None:
            self._config6_generation = 1
        elif current != digest:
            self._config6_generation += 1
            self._config6_observation_issuances.clear()
            self._config6_namespace_issuances.clear()
        self._config6_state_digest = digest

    def _config6_live_state_digest(
        self, *, target: Path, schema_version: int, facts: Mapping[str, object],
    ) -> str:
        lease = self._profile_lease
        lease_nonce = getattr(lease, "_lifecycle_nonce", None)
        lifecycle_generation = getattr(lease, "_lifecycle_generation", None)
        if type(lease_nonce) is not str or type(lifecycle_generation) is not int:
            raise BudgetedProviderError(
                "PAPER_CONFIG6_OWNER_GENERATION_STALE", "ProfileLease lifecycle identity is unavailable",
            )
        binding = type(self).profile_binding_hash_for_path(target)
        return _config6_domain_hash("AQN-PAPER-CONFIG6-MODEL-GRANT-OWNER-STATE/1", {
            "lease_instance_nonce": lease_nonce,
            "lifecycle_generation": lifecycle_generation,
            "profile_binding_hash": binding,
            "canonical_target": lease._store_path_key(target),
            "schema_version": schema_version,
            "facts": dict(facts),
        })

    def _refresh_config6_snapshot(self) -> None:
        """Refresh owner-local generation after a complete shared SQLite operation."""
        target = bind_profile_store_target(self._profile_lease, self._profile_store_target)
        before = type(self)._profile_backup_v8_store_path_state(target, cold=False)
        if before[0] is None:
            if before[1]:
                digest = self._config6_live_state_digest(
                    target=target, schema_version=0,
                    facts={"namespace_state": "PARTIAL", "sidecars": sorted(before[1])},
                )
            else:
                digest = self._config6_live_state_digest(
                    target=target, schema_version=0,
                    facts={"namespace_state": "FILE_ABSENT", "grants": [], "candidate_bindings": []},
                )
            self._accept_config6_snapshot(digest)
            return
        try:
            with self._profile_lease.sqlite_connection_scope(target=target):
                connection = sqlite3.connect(
                    target.as_uri() + "?mode=ro&immutable=1", uri=True, timeout=5, isolation_level=None,
                )
                try:
                    connection.execute("PRAGMA query_only=ON")
                    schema_version = _budget_schema_profile(connection)
                    if schema_version not in {3, 4}:
                        facts: dict[str, object] = {
                            "namespace_state": "UNSUPPORTED",
                            "schema_objects": [
                                {"type": row[0], "name": row[1]} for row in connection.execute(
                                    "SELECT type,name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' "
                                    "ORDER BY type,name"
                                )
                            ],
                        }
                        version = 0 if schema_version is None else schema_version
                    else:
                        facts = type(self)._config6_owner_facts_from_connection(
                            connection, schema_version=schema_version,
                        )
                        version = schema_version
                    digest = self._config6_live_state_digest(
                        target=target, schema_version=version, facts=facts,
                    )
                finally:
                    connection.close()
            type(self)._profile_backup_v8_recheck_store_path(target, before, cold=False)
            self._accept_config6_snapshot(digest)
        except Exception:
            raise

    @staticmethod
    def _config6_issue_snapshot(fields: Mapping[str, object]) -> tuple[object, ...]:
        return tuple(fields[name] for name in fields)

    def _config6_remember_issuance(self, collection_name: str, value: object, snapshot: tuple[object, ...]) -> None:
        collection = getattr(self, collection_name)
        identity = id(value)
        owner_ref = weakref.ref(self)

        def discard(reference, *, _identity=identity, _owner_ref=owner_ref, _name=collection_name):
            owner = _owner_ref()
            if owner is None:
                return
            current = getattr(owner, _name, {}).get(_identity)
            if current is not None and current[0] is reference:
                getattr(owner, _name).pop(_identity, None)

        reference = weakref.ref(value, discard)
        collection[identity] = (reference, snapshot)

    @staticmethod
    def _config6_exact_issuance(collection: dict, value: object, snapshot: tuple[object, ...]) -> bool:
        issued = collection.get(id(value))
        issued_snapshot = None if issued is None else issued[1]
        if type(issued_snapshot) is tuple and issued_snapshot and type(issued_snapshot[0]) is tuple:
            issued_snapshot = issued_snapshot[0]
        return bool(
            issued is not None and issued[0]() is value and issued_snapshot == snapshot
        )

    def _config6_read_namespace_snapshot(
        self, *, account_id: str, wrapper: "BudgetStore",
    ) -> tuple[str, int | None, str, str, str, tuple[AdmissionBlocker, ...]]:
        lease = self._profile_lease
        target = bind_profile_store_target(lease, self._profile_store_target)
        binding = type(self).profile_binding_hash_for_path(target)
        grant_id = _config6_stable_grant_id(account_id)
        try:
            before = type(self)._profile_backup_v8_store_path_state(target, cold=False)
        except BudgetedProviderError as exc:
            if exc.code == "BUDGET_PROFILE_BACKUP_PARTIAL_STORE":
                partial_facts = {"namespace_state": "PARTIAL", "account_id": account_id, "grant_id": grant_id}
                full_digest = self._config6_live_state_digest(
                    target=target, schema_version=0, facts=partial_facts,
                )
                namespace_digest = _config6_domain_hash(
                    "AQN-PAPER-CONFIG6-BUDGET-NAMESPACE-STATE/1", {
                        "profile_binding_hash": binding,
                        "canonical_target": lease._store_path_key(target),
                        "account_id": account_id,
                        "grant_id": grant_id,
                        "namespace_state": "PARTIAL",
                    },
                )
                blocker = AdmissionBlocker(owner="MODEL_GRANT", code="PAPER_MODEL_GRANT_NOT_READY")
                return "PARTIAL", None, full_digest, namespace_digest, binding, (blocker,)
            raise
        main_file, sidecars = before
        if main_file is None:
            state = "PARTIAL" if sidecars else "FILE_ABSENT"
            facts = {"namespace_state": state, "account_id": account_id, "grant_id": grant_id,
                     "sidecars": sorted(sidecars)}
            full_digest = self._config6_live_state_digest(target=target, schema_version=0, facts=facts)
            namespace_digest = _config6_domain_hash(
                "AQN-PAPER-CONFIG6-BUDGET-NAMESPACE-STATE/1", {
                    "profile_binding_hash": binding,
                    "canonical_target": lease._store_path_key(target),
                    "account_id": account_id,
                    "grant_id": grant_id,
                    "namespace_state": state,
                    "sidecars": sorted(sidecars),
                },
            )
            blockers = () if state == "FILE_ABSENT" else (
                AdmissionBlocker(owner="MODEL_GRANT", code="PAPER_MODEL_GRANT_NOT_READY"),
            )
            return state, None, full_digest, namespace_digest, binding, blockers
        if main_file.st_size == 0:
            state = "UNSUPPORTED"
            facts = {"namespace_state": state, "account_id": account_id, "grant_id": grant_id,
                     "main_size": 0}
            full_digest = self._config6_live_state_digest(target=target, schema_version=0, facts=facts)
            namespace_digest = _config6_domain_hash(
                "AQN-PAPER-CONFIG6-BUDGET-NAMESPACE-STATE/1", {
                    "profile_binding_hash": binding,
                    "canonical_target": lease._store_path_key(target),
                    "account_id": account_id,
                    "grant_id": grant_id,
                    "namespace_state": state,
                },
            )
            blocker = AdmissionBlocker(owner="MODEL_GRANT", code="PAPER_MODEL_GRANT_NOT_READY")
            return state, None, full_digest, namespace_digest, binding, (blocker,)

        try:
            with lease.sqlite_connection_scope(target=target):
                # The path-state check above admits no WAL content (only a
                # zero-byte WAL with its optional SHM index).  SQLite's
                # ordinary read-only open updates SHM lock metadata even when
                # it executes only SELECTs, which would make the before/after
                # identity check report a false external replacement.  An
                # immutable reader consumes the verified main-file snapshot
                # without touching those volatile sidecars.
                connection = wrapper._connect(immutable=True)
                try:
                    version = _budget_schema_profile(connection)
                    if version not in {3, 4}:
                        state = "UNSUPPORTED"
                        owner_facts = {"namespace_state": state, "schema_version": version}
                        namespace_facts = {"namespace_state": state, "schema_version": version}
                    else:
                        self._verify_all(connection, schema_version=version)
                        owner_facts = type(self)._config6_owner_facts_from_connection(
                            connection, schema_version=version,
                        )
                        state, namespace_facts = type(self)._config6_namespace_facts_from_connection(
                            connection, account_id=account_id, grant_id=grant_id,
                            schema_version=version,
                        )
                    full_digest = self._config6_live_state_digest(
                        target=target, schema_version=0 if version is None else version,
                        facts=owner_facts,
                    )
                    namespace_digest = _config6_domain_hash(
                        "AQN-PAPER-CONFIG6-BUDGET-NAMESPACE-STATE/1", {
                            "profile_binding_hash": binding,
                            "canonical_target": lease._store_path_key(target),
                            "account_id": account_id,
                            "grant_id": grant_id,
                            "namespace_state": state,
                            "observed_schema_version": version,
                            "facts": namespace_facts,
                        },
                    )
                finally:
                    connection.close()
            type(self)._profile_backup_v8_recheck_store_path(target, before, cold=False)
        except BudgetedProviderError as exc:
            if exc.code in {"BUDGET_PROFILE_BACKUP_PARTIAL_STORE", "BUDGET_PROFILE_BACKUP_STORE_CHANGED"}:
                state = "PARTIAL"
            else:
                state = "UNSUPPORTED"
            facts = {"namespace_state": state, "account_id": account_id, "grant_id": grant_id}
            full_digest = self._config6_live_state_digest(target=target, schema_version=0, facts=facts)
            namespace_digest = _config6_domain_hash(
                "AQN-PAPER-CONFIG6-BUDGET-NAMESPACE-STATE/1", {
                    "profile_binding_hash": binding,
                    "canonical_target": lease._store_path_key(target),
                    "account_id": account_id,
                    "grant_id": grant_id,
                    "namespace_state": state,
                    "error_code": exc.code,
                },
            )
            version = None
        except (sqlite3.Error, OSError, ValueError, TypeError) as exc:
            state = "UNAVAILABLE" if isinstance(exc, sqlite3.OperationalError) else "UNSUPPORTED"
            facts = {"namespace_state": state, "account_id": account_id, "grant_id": grant_id}
            full_digest = self._config6_live_state_digest(target=target, schema_version=0, facts=facts)
            namespace_digest = _config6_domain_hash(
                "AQN-PAPER-CONFIG6-BUDGET-NAMESPACE-STATE/1", {
                    "profile_binding_hash": binding,
                    "canonical_target": lease._store_path_key(target),
                    "account_id": account_id,
                    "grant_id": grant_id,
                    "namespace_state": state,
                    "error_type": type(exc).__name__,
                },
            )
            version = None
        blockers = () if state in {"FILE_ABSENT", "EXISTING_NO_GRANT"} else (
            AdmissionBlocker(
                owner="MODEL_GRANT",
                code=(
                    "PAPER_MODEL_GRANT_CANDIDATE_CONFLICT"
                    if state == "HAS_GRANT" else "PAPER_MODEL_GRANT_NOT_READY"
                ),
            ),
        )
        return state, version, full_digest, namespace_digest, binding, blockers

    def _config6_readonly_wrapper(self, target: Path) -> "BudgetStore":
        wrapper = type(self).open_existing_read_only(
            target, profile_lease=self._profile_lease, allow_missing=True,
        )
        if getattr(wrapper, "_config6_owner", None) is not self:
            raise BudgetedProviderError(
                "PAPER_CONFIG6_OWNER_GENERATION_STALE", "read-only wrapper attached to another target owner",
            )
        return wrapper

    def inspect_config6_candidate_namespace(
        self, *, account_id: str,
    ) -> BudgetCandidateNamespaceObservation:
        if type(self) is not BudgetStore or getattr(self, "_config6_owner", None) is not self:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_OWNER_INVALID", "namespace inspection requires the original target owner",
            )
        if type(account_id) is not str or not account_id or account_id.strip() != account_id:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ACCOUNT_INVALID", "account identity is invalid",
            )
        lease = self._profile_lease
        target = bind_profile_store_target(lease, self._profile_store_target)
        with lease.operation():
            with lease.store_path_scope(target):
                lease.assert_owner()
                self._assert_config6_owner_for_target(lease, target)
                wrapper = self._config6_readonly_wrapper(target)
                with self._config6_gate:
                    state, version, full_digest, namespace_digest, binding, blockers = (
                        self._config6_read_namespace_snapshot(account_id=account_id, wrapper=wrapper)
                    )
                    self._accept_config6_snapshot(full_digest)
                    namespace_generation = _config6_domain_hash(
                        "AQN-PAPER-CONFIG6-BUDGET-NAMESPACE-GENERATION/1", {
                            "owner_instance_nonce": self._config6_owner_nonce,
                            "owner_generation": self._config6_generation,
                            "source_state_digest": self._config6_state_digest,
                            "namespace_state_digest": namespace_digest,
                        },
                    )
                    observation = BudgetCandidateNamespaceObservation(
                        schema=_CONFIG6_NAMESPACE_SCHEMA,
                        profile_binding_hash=binding,
                        account_id=account_id,
                        grant_id=_config6_stable_grant_id(account_id),
                        namespace_state=state,
                        observed_schema_version=version,
                        namespace_generation=namespace_generation,
                        state_digest=namespace_digest,
                        blockers=blockers,
                    )
                    payload = _config6_namespace_payload(observation)
                    self._config6_remember_issuance(
                        "_config6_namespace_issuances", observation,
                        (
                            self._config6_issue_snapshot(payload),
                            self._config6_generation,
                            self._config6_state_digest,
                        ),
                    )
                    return observation

    def observe_config6_generation(
        self, *, subject: Config6ProspectiveSubject,
    ) -> Config6OwnerGenerationObservation:
        if type(self) is not BudgetStore or getattr(self, "_config6_owner", None) is not self:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_OWNER_INVALID", "generation observation requires the original target owner",
            )
        try:
            verified_subject = validate_config6_prospective_subject(subject)
        except Exception as exc:
            raise BudgetedProviderError(
                "PAPER_CONFIG6_SUBJECT_INVALID", "prospective subject is not an exact issued subject",
            ) from exc
        lease = self._profile_lease
        target = bind_profile_store_target(lease, self._profile_store_target)
        current_binding = type(self).profile_binding_hash_for_path(target)
        if verified_subject.profile_binding_hash != current_binding:
            raise BudgetedProviderError(
                "PAPER_CONFIG6_SUBJECT_STALE", "prospective subject belongs to another profile binding",
            )
        namespace = self.inspect_config6_candidate_namespace(account_id=verified_subject.account_id)
        with self._config6_gate:
            issued_namespace = self._config6_namespace_issuances.get(id(namespace))
            public_snapshot = self._config6_issue_snapshot(_config6_namespace_payload(namespace))
            if (
                issued_namespace is None
                or issued_namespace[0]() is not namespace
                or type(issued_namespace[1]) is not tuple
                or len(issued_namespace[1]) != 3
                or issued_namespace[1][0] != public_snapshot
            ):
                raise BudgetedProviderError(
                    "PAPER_CONFIG6_OWNER_GENERATION_STALE", "namespace snapshot changed before owner observation",
                )
            snapshot_generation, snapshot_digest = issued_namespace[1][1:]
            blockers = namespace.blockers
            state = "READY" if not blockers and namespace.namespace_state in {
                "FILE_ABSENT", "EXISTING_NO_GRANT",
            } else "NOT_READY"
            observation = Config6OwnerGenerationObservation(
                schema="AQN-PAPER-CONFIG6-OWNER-GENERATION/1",
                owner_id="MODEL_GRANT",
                owner_instance_nonce=self._config6_owner_nonce,
                observation_generation=snapshot_generation,
                subject_digest=verified_subject.prospective_candidate_digest,
                source_state_digest=snapshot_digest,
                state=state,
                blockers=blockers,
            )
            self._config6_remember_issuance(
                "_config6_observation_issuances", observation,
                self._config6_issue_snapshot(_config6_owner_observation_payload(observation)),
            )
            return observation

    def _config6_candidate_payload(
        self, candidate: Config6GrantCandidate,
    ) -> tuple[dict[str, object], str, Config6OwnerGenerationObservation]:
        if type(candidate) is not Config6GrantCandidate or candidate.schema != _CONFIG6_CANDIDATE_SCHEMA:
            raise BudgetedProviderError(
                "PAPER_CONFIG6_CANDIDATE_INVALID", "grant candidate schema is invalid",
            )
        digest_fields = (
            "prospective_candidate_digest", "candidate_digest", "profile_binding_hash",
            "source_config_hash", "policy_hash",
        )
        if any(not _config6_is_digest(getattr(candidate, field, None)) for field in digest_fields):
            raise BudgetedProviderError(
                "PAPER_CONFIG6_CANDIDATE_INVALID", "grant candidate digest fields are invalid",
            )
        if (
            type(candidate.candidate_id) is not str
            or re.fullmatch(r"[0-9a-f]{32}", candidate.candidate_id) is None
            or type(candidate.operation_id) is not str
            or re.fullmatch(r"[0-9a-f]{32}", candidate.operation_id) is None
            or type(candidate.candidate_nonce) is not str
            or re.fullmatch(r"[0-9a-f]{64}", candidate.candidate_nonce) is None
            or type(candidate.account_id) is not str
            or not candidate.account_id
            or candidate.account_id.strip() != candidate.account_id
            or candidate.model_grant_id != _config6_stable_grant_id(candidate.account_id)
            or type(candidate.model_grant_version) is not int
            or candidate.model_grant_version != 1
            or candidate.model_account_id != candidate.account_id
            or type(candidate.planned_max_input_bytes) is not int
            or candidate.planned_max_input_bytes < 1
            or type(candidate.planned_max_output_tokens) is not int
            or candidate.planned_max_output_tokens < 1
            or type(candidate.owner_generations) is not tuple
            or type(candidate.profile_lease) is not ProfileLeaseLifecycleObservation
            or type(candidate.budget_namespace) is not BudgetCandidateNamespaceObservation
        ):
            raise BudgetedProviderError(
                "PAPER_CONFIG6_CANDIDATE_INVALID", "grant candidate identity is invalid",
            )
        lease = self._profile_lease
        lease_observation = candidate.profile_lease
        if (
            lease_observation._issuer is not lease
            or lease_observation._owner_seal is not getattr(lease, "_lifecycle_owner_seal", None)
            or lease_observation.lease_instance_nonce != getattr(lease, "_lifecycle_nonce", None)
            or lease_observation.lifecycle_generation != getattr(lease, "_lifecycle_generation", None)
            or lease_observation.state != "ACTIVE"
            or lease_observation.profile_root != str(lease.profile_root)
        ):
            raise BudgetedProviderError(
                "PAPER_CONFIG6_OWNER_GENERATION_STALE", "candidate belongs to another or stale ProfileLease",
            )
        target = Path(self._profile_store_target)
        if (
            candidate.profile_binding_hash != type(self).profile_binding_hash_for_path(target)
            or candidate.budget_namespace.profile_binding_hash != candidate.profile_binding_hash
            or candidate.budget_namespace.account_id != candidate.account_id
            or candidate.budget_namespace.grant_id != candidate.model_grant_id
        ):
            raise BudgetedProviderError(
                "PAPER_CONFIG6_CANDIDATE_INVALID", "candidate profile or grant namespace differs",
            )
        namespace_payload = _config6_namespace_payload(candidate.budget_namespace)
        namespace_snapshot = self._config6_issue_snapshot(namespace_payload)
        if not self._config6_exact_issuance(
            self._config6_namespace_issuances, candidate.budget_namespace, namespace_snapshot,
        ):
            raise BudgetedProviderError(
                "PAPER_CONFIG6_OWNER_GENERATION_STALE", "candidate namespace was not issued by this owner",
            )
        namespace_issuance = self._config6_namespace_issuances[id(candidate.budget_namespace)][1]
        if (
            type(namespace_issuance) is not tuple
            or len(namespace_issuance) != 3
            or namespace_issuance[0] != namespace_snapshot
        ):
            raise BudgetedProviderError(
                "PAPER_CONFIG6_OWNER_GENERATION_STALE", "candidate namespace issuance was altered",
            )
        try:
            owner_observations = tuple(
                validate_config6_owner_generation_observation(item) for item in candidate.owner_generations
            )
        except Exception as exc:
            raise BudgetedProviderError(
                "PAPER_CONFIG6_CANDIDATE_INVALID", "owner generation observations are invalid",
            ) from exc
        owner_ids = [item.owner_id for item in owner_observations]
        if owner_ids != sorted(owner_ids) or len(owner_ids) != len(set(owner_ids)):
            raise BudgetedProviderError(
                "PAPER_CONFIG6_CANDIDATE_INVALID", "owner generation observations are not uniquely ordered",
            )
        model_observations = [item for item in owner_observations if item.owner_id == "MODEL_GRANT"]
        if len(model_observations) != 1:
            raise BudgetedProviderError(
                "PAPER_CONFIG6_CANDIDATE_INVALID", "candidate must carry one MODEL_GRANT observation",
            )
        model_observation = model_observations[0]
        observation_payload = _config6_owner_observation_payload(model_observation)
        if (
            not self._config6_exact_issuance(
                self._config6_observation_issuances,
                model_observation,
                self._config6_issue_snapshot(observation_payload),
            )
            or model_observation is not next(
                (item for item in candidate.owner_generations if item.owner_id == "MODEL_GRANT"), None,
            )
            or model_observation.owner_instance_nonce != self._config6_owner_nonce
            or model_observation.observation_generation != namespace_issuance[1]
            or model_observation.source_state_digest != namespace_issuance[2]
            or model_observation.subject_digest != candidate.prospective_candidate_digest
            or model_observation.state != "READY"
            or model_observation.blockers
            or any(item.state != "READY" or item.blockers for item in owner_observations)
        ):
            raise BudgetedProviderError(
                "PAPER_CONFIG6_OWNER_GENERATION_STALE", "candidate owner observations are stale or not ready",
            )
        if candidate.profile_binding_hash != candidate.budget_namespace.profile_binding_hash:
            raise BudgetedProviderError(
                "PAPER_CONFIG6_CANDIDATE_INVALID", "candidate profile binding differs from its namespace",
            )
        origin_payload = {
            "prospective_candidate_digest": candidate.prospective_candidate_digest,
            "profile_binding_hash": candidate.profile_binding_hash,
            "lease_instance_nonce": lease_observation.lease_instance_nonce,
            "lifecycle_generation": lease_observation.lifecycle_generation,
            "owner_generations": [
                _config6_owner_observation_payload(item) for item in owner_observations
            ],
            "budget_namespace": namespace_payload,
        }
        origin_generation_digest = _config6_domain_hash(
            "AQN-PAPER-CONFIG6-ORIGIN-GENERATIONS/1", origin_payload,
        )
        payload = {
            "schema": candidate.schema,
            "candidate_id": candidate.candidate_id,
            "operation_id": candidate.operation_id,
            "candidate_nonce": candidate.candidate_nonce,
            "prospective_candidate_digest": candidate.prospective_candidate_digest,
            "account_id": candidate.account_id,
            "profile_binding_hash": candidate.profile_binding_hash,
            "lease_instance_nonce": lease_observation.lease_instance_nonce,
            "lifecycle_generation": lease_observation.lifecycle_generation,
            "owner_generations": [
                _config6_owner_observation_payload(item) for item in owner_observations
            ],
            "budget_namespace": namespace_payload,
            "model_grant_id": candidate.model_grant_id,
            "model_grant_version": candidate.model_grant_version,
            "model_account_id": candidate.model_account_id,
            "source_config_hash": candidate.source_config_hash,
            "policy_hash": candidate.policy_hash,
            "planned_max_input_bytes": candidate.planned_max_input_bytes,
            "planned_max_output_tokens": candidate.planned_max_output_tokens,
        }
        expected_digest = _config6_domain_hash("AQN-PAPER-CONFIG6-CANDIDATE/2", payload)
        if candidate.candidate_digest != expected_digest:
            raise BudgetedProviderError(
                "PAPER_CONFIG6_CANDIDATE_INVALID", "candidate digest does not match its exact payload",
            )
        return payload, origin_generation_digest, model_observation

    @contextmanager
    def pin_config6_generation(
        self, observed: Config6OwnerGenerationObservation, *,
        own_commit_continuation: Config6BudgetOwnerOwnCommitContinuation | None = None,
    ):
        if type(self) is not BudgetStore or getattr(self, "_config6_owner", None) is not self:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_OWNER_INVALID", "generation pin requires the original target owner",
            )
        try:
            verified = validate_config6_owner_generation_observation(
                observed, expected_owner="MODEL_GRANT",
            )
        except Exception as exc:
            raise BudgetedProviderError(
                "PAPER_CONFIG6_OWNER_GENERATION_STALE", "generation observation is invalid",
            ) from exc
        lease = self._profile_lease
        target = bind_profile_store_target(lease, self._profile_store_target)
        with lease.store_path_scope(target):
            lease.assert_owner()
            self._assert_config6_owner_for_target(lease, target)
            local = self._config6_local
            if getattr(local, "pin_depth", 0):
                raise BudgetedProviderError(
                    "PAPER_CONFIG6_OWNER_PIN_NESTED", "nested MODEL_GRANT pins are not supported",
                )
            self._config6_gate.acquire()
            try:
                expected_snapshot = self._config6_issue_snapshot(
                    _config6_owner_observation_payload(verified),
                )
                if (
                    not self._config6_exact_issuance(
                        self._config6_observation_issuances, verified, expected_snapshot,
                    )
                    or verified.owner_instance_nonce != self._config6_owner_nonce
                    or verified.subject_digest is None
                    or verified.state != "READY"
                    or verified.blockers
                    or not self._config6_snapshot_valid
                ):
                    raise BudgetedProviderError(
                        "PAPER_CONFIG6_OWNER_GENERATION_STALE", "MODEL_GRANT observation was not issued by this owner",
                    )
                if own_commit_continuation is None:
                    if (
                        verified.observation_generation != self._config6_generation
                        or verified.source_state_digest != self._config6_state_digest
                    ):
                        raise BudgetedProviderError(
                            "PAPER_CONFIG6_OWNER_GENERATION_STALE", "MODEL_GRANT state changed after derive",
                        )
                else:
                    if type(own_commit_continuation) is not Config6BudgetOwnerOwnCommitContinuation:
                        raise BudgetedProviderError(
                            "PAPER_CONFIG6_OWNER_GENERATION_STALE", "own-commit continuation type is invalid",
                        )
                    continuation = own_commit_continuation
                    continuation_values = tuple(
                        getattr(continuation, name) for name in (
                            "schema", "owner_id", "continuation_nonce", "owner_instance_nonce",
                            "candidate_id", "candidate_nonce", "operation_id", "prospective_candidate_digest",
                            "candidate_digest", "account_id", "grant_id", "grant_version", "model_account_id",
                            "profile_binding_hash", "source_config_hash", "policy_hash", "origin_generation_digest",
                            "current_profile_binding_hash", "current_policy_event_id", "current_policy_event_hash",
                            "binding_hash", "pre_commit_generation", "pre_commit_state_digest",
                            "post_commit_generation", "post_commit_state_digest",
                        )
                    )
                    if (
                        continuation._issuer is not self
                        or continuation._owner_seal is not self._config6_owner_seal
                        or continuation.schema != _CONFIG6_CONTINUATION_SCHEMA
                        or continuation.owner_id != "MODEL_GRANT"
                        or not self._config6_exact_issuance(
                            self._config6_continuation_issuances, continuation, continuation_values,
                        )
                        or continuation.owner_instance_nonce != self._config6_owner_nonce
                        or continuation.pre_commit_generation != verified.observation_generation
                        or continuation.pre_commit_state_digest != verified.source_state_digest
                        or continuation.prospective_candidate_digest != verified.subject_digest
                        or self._config6_generation != continuation.post_commit_generation
                        or self._config6_state_digest != continuation.post_commit_state_digest
                    ):
                        raise BudgetedProviderError(
                            "PAPER_CONFIG6_OWNER_GENERATION_STALE", "own-commit continuation is stale or foreign",
                        )
                local.pin_depth = 1
                local.pin_observation = verified
                local.pin_continuation = own_commit_continuation
                try:
                    yield
                finally:
                    local.pin_depth = 0
                    local.pin_observation = None
                    local.pin_continuation = None
            finally:
                self._config6_gate.release()

    @staticmethod
    def _config6_windows_file_identity(handle) -> tuple[int, bytes]:
        if sys.platform != "win32":
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ABSENT_BRIDGE_UNSUPPORTED",
                "CREATE_NEW identity fencing is available only on Windows",
            )
        import ctypes
        from ctypes import wintypes

        class FILE_ID_128(ctypes.Structure):
            _fields_ = [("Identifier", ctypes.c_ubyte * 16)]

        class FILE_ID_INFO(ctypes.Structure):
            _fields_ = [("VolumeSerialNumber", ctypes.c_ulonglong), ("FileId", FILE_ID_128)]

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        get_info = kernel32.GetFileInformationByHandleEx
        get_info.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD]
        get_info.restype = wintypes.BOOL
        value = FILE_ID_INFO()
        if not get_info(handle, 18, ctypes.byref(value), ctypes.sizeof(value)):
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ABSENT_BRIDGE_UNAVAILABLE",
                "Windows file identity could not be read",
            )
        return int(value.VolumeSerialNumber), bytes(value.FileId.Identifier)

    @staticmethod
    def _config6_windows_close_handle(handle) -> None:
        if handle is None or sys.platform != "win32":
            return
        import ctypes
        from ctypes import wintypes

        close_handle = ctypes.WinDLL("kernel32", use_last_error=True).CloseHandle
        close_handle.argtypes = [wintypes.HANDLE]
        close_handle.restype = wintypes.BOOL
        close_handle(handle)

    @classmethod
    def _config6_windows_open_path_identity(cls, path: Path) -> tuple[int, bytes]:
        if sys.platform != "win32":
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ABSENT_BRIDGE_UNSUPPORTED",
                "CREATE_NEW identity fencing is available only on Windows",
            )
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        create_file = kernel32.CreateFileW
        create_file.argtypes = [
            wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, ctypes.c_void_p,
            wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE,
        ]
        create_file.restype = wintypes.HANDLE
        close_handle = kernel32.CloseHandle
        close_handle.argtypes = [wintypes.HANDLE]
        close_handle.restype = wintypes.BOOL
        handle = create_file(
            str(path), 0x80000000, 0x00000003, None, 3,
            0x00000080 | 0x00200000, None,
        )
        invalid = ctypes.c_void_p(-1).value
        if handle == invalid:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ABSENT_BRIDGE_PATH_CHANGED",
                "BudgetStore path identity could not be reopened",
            )
        try:
            return cls._config6_windows_file_identity(handle)
        finally:
            close_handle(handle)

    @staticmethod
    def _config6_sidecar_paths(path: Path) -> tuple[Path, ...]:
        prefix = path.name + "-"
        try:
            return tuple(sorted(
                (
                    entry for entry in path.parent.iterdir()
                    if entry.name.casefold().startswith(prefix.casefold())
                ),
                key=lambda entry: entry.name.casefold(),
            ))
        except OSError as exc:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ABSENT_BRIDGE_UNAVAILABLE",
                "SQLite sidecar namespace could not be inspected",
            ) from exc

    @staticmethod
    def _config6_assert_supported_durable_volume(path: Path) -> None:
        if sys.platform != "win32":
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ABSENT_BRIDGE_UNSUPPORTED",
                "durable FILE_ABSENT creation is supported only on local Windows NTFS",
            )
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        volume_root = ctypes.create_unicode_buffer(1024)
        get_volume_path = kernel32.GetVolumePathNameW
        get_volume_path.argtypes = [wintypes.LPCWSTR, wintypes.LPWSTR, wintypes.DWORD]
        get_volume_path.restype = wintypes.BOOL
        if not get_volume_path(str(path.absolute()), volume_root, len(volume_root)):
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ABSENT_BRIDGE_UNSUPPORTED",
                "the BudgetStore volume could not be identified",
            )
        get_drive_type = kernel32.GetDriveTypeW
        get_drive_type.argtypes = [wintypes.LPCWSTR]
        get_drive_type.restype = wintypes.UINT
        filesystem = ctypes.create_unicode_buffer(64)
        get_volume_info = kernel32.GetVolumeInformationW
        get_volume_info.argtypes = [
            wintypes.LPCWSTR, wintypes.LPWSTR, wintypes.DWORD,
            ctypes.POINTER(wintypes.DWORD), ctypes.POINTER(wintypes.DWORD),
            ctypes.POINTER(wintypes.DWORD), wintypes.LPWSTR, wintypes.DWORD,
        ]
        get_volume_info.restype = wintypes.BOOL
        if (
            get_drive_type(volume_root.value) != 3
            or not get_volume_info(
                volume_root.value, None, 0, None, None, None, filesystem, len(filesystem),
            )
            or filesystem.value.upper() != "NTFS"
        ):
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ABSENT_BRIDGE_UNSUPPORTED",
                "durable FILE_ABSENT creation requires a local fixed NTFS volume",
            )

    @classmethod
    def _config6_create_new_file_handle(cls, path: Path) -> tuple[object, tuple[int, bytes]]:
        if sys.platform != "win32":
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ABSENT_BRIDGE_UNSUPPORTED",
                "CREATE_NEW identity fencing is available only on Windows",
            )
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        create_file = kernel32.CreateFileW
        create_file.argtypes = [
            wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, ctypes.c_void_p,
            wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE,
        ]
        create_file.restype = wintypes.HANDLE
        close_handle = kernel32.CloseHandle
        close_handle.argtypes = [wintypes.HANDLE]
        close_handle.restype = wintypes.BOOL
        last_error = ctypes.get_last_error
        assert_owned_directory(path.parent)
        assert_sqlite_owned_paths(path, allow_missing=True)
        cls._config6_assert_supported_durable_volume(path)
        if cls._config6_sidecar_paths(path):
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_NAMESPACE_PARTIAL", "a BudgetStore sidecar already exists",
            )
        handle = create_file(
            str(path), 0x80000000 | 0x40000000, 0x00000001 | 0x00000002,
            None, 1, 0x00000080 | 0x00200000, None,
        )
        invalid = ctypes.c_void_p(-1).value
        if handle == invalid:
            code = last_error()
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ABSENT_CREATE_NEW_FAILED",
                f"Windows CREATE_NEW could not acquire the absent BudgetStore path ({code})",
            )
        try:
            assert_regular_owned_file(path, allow_missing=False)
            identity = cls._config6_windows_file_identity(handle)
            if cls._config6_windows_open_path_identity(path) != identity:
                raise BudgetedProviderError(
                    "PAPER_MODEL_GRANT_ABSENT_BRIDGE_PATH_CHANGED",
                    "CREATE_NEW path identity changed before SQLite open",
                )
            return handle, identity
        except BaseException:
            close_handle(handle)
            raise

    @classmethod
    def _config6_recheck_created_identity(
        cls, path: Path, handle, expected_identity: tuple[int, bytes], *, phase: str,
        expected_journal_identity: tuple[int, bytes] | None = None,
    ) -> tuple[int, bytes] | None:
        assert_owned_directory(path.parent)
        assert_regular_owned_file(path, allow_missing=False)
        assert_sqlite_owned_paths(path, allow_missing=False)
        if cls._config6_windows_file_identity(handle) != expected_identity:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ABSENT_BRIDGE_PATH_CHANGED", "retained CREATE_NEW handle changed identity",
            )
        if cls._config6_windows_open_path_identity(path) != expected_identity:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ABSENT_BRIDGE_PATH_CHANGED", "BudgetStore path no longer names the created file",
            )
        sidecars = cls._config6_sidecar_paths(path)
        expected_journal = Path(str(path) + "-journal")
        no_sidecar_phases = {"before_sqlite_open", "before_begin", "after_commit"}
        if phase not in no_sidecar_phases | {
            "after_begin", "before_first_ddl", "before_first_dml", "before_commit",
        }:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ABSENT_BRIDGE_UNAVAILABLE", "unknown SQLite identity-check phase",
            )
        if phase in no_sidecar_phases:
            if sidecars:
                raise BudgetedProviderError(
                    "PAPER_MODEL_GRANT_ABSENT_BRIDGE_RACE",
                    "SQLite sidecar exists outside the allowed rollback-journal interval",
                )
            return None

        if (
            len(sidecars) != 1
            or sidecars[0].name.casefold() != expected_journal.name.casefold()
        ):
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ABSENT_BRIDGE_RACE",
                "only the expected rollback journal is permitted during the transaction",
            )
        journal_path = sidecars[0]
        try:
            assert_regular_owned_file(journal_path, allow_missing=False)
            journal_identity = cls._config6_windows_open_path_identity(journal_path)
            assert_regular_owned_file(journal_path, allow_missing=False)
            if cls._config6_windows_open_path_identity(journal_path) != journal_identity:
                raise BudgetedProviderError(
                    "PAPER_MODEL_GRANT_ABSENT_BRIDGE_RACE", "rollback journal identity changed while sampled",
                )
        except BudgetedProviderError as exc:
            if exc.code == "PAPER_MODEL_GRANT_ABSENT_BRIDGE_RACE":
                raise
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ABSENT_BRIDGE_RACE", "rollback journal identity is unavailable",
            ) from exc
        except (OSError, ValueError) as exc:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ABSENT_BRIDGE_RACE", "rollback journal is not a regular owned file",
            ) from exc

        if phase == "after_begin":
            if expected_journal_identity is not None:
                raise BudgetedProviderError(
                    "PAPER_MODEL_GRANT_ABSENT_BRIDGE_UNAVAILABLE", "journal identity was already sampled",
                )
            return journal_identity
        if expected_journal_identity is None or journal_identity != expected_journal_identity:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ABSENT_BRIDGE_RACE", "rollback journal identity changed during transaction",
            )
        return journal_identity

    @classmethod
    def _config6_continuation_fields(
        cls, continuation: Config6BudgetOwnerOwnCommitContinuation,
    ) -> tuple[object, ...]:
        return tuple(getattr(continuation, name) for name in (
            "schema", "owner_id", "continuation_nonce", "owner_instance_nonce", "candidate_id",
            "candidate_nonce", "operation_id", "prospective_candidate_digest", "candidate_digest",
            "account_id", "grant_id", "grant_version", "model_account_id", "profile_binding_hash",
            "source_config_hash", "policy_hash", "origin_generation_digest", "current_profile_binding_hash",
            "current_policy_event_id", "current_policy_event_hash", "binding_hash", "pre_commit_generation",
            "pre_commit_state_digest", "post_commit_generation", "post_commit_state_digest",
        ))

    def _config6_result(
        self, candidate: Config6GrantCandidate, *, status: str,
        event_hash: str, continuation: Config6BudgetOwnerOwnCommitContinuation | None,
    ) -> Config6GrantEnsureResult:
        return Config6GrantEnsureResult(
            schema=_CONFIG6_RESULT_SCHEMA,
            status=status,
            account_id=candidate.account_id,
            grant_id=candidate.model_grant_id,
            grant_version=candidate.model_grant_version,
            candidate_id=candidate.candidate_id,
            candidate_digest=candidate.candidate_digest,
            prospective_candidate_digest=candidate.prospective_candidate_digest,
            operation_id=candidate.operation_id,
            source_config_hash=candidate.source_config_hash,
            policy_hash=candidate.policy_hash,
            current_policy_event_hash=event_hash,
            own_commit_continuation=continuation,
        )

    def ensure_config6_model_usage_grant(
        self, *, candidate: Config6GrantCandidate,
        expected_namespace: BudgetCandidateNamespaceObservation,
        own_commit_continuation: Config6BudgetOwnerOwnCommitContinuation | None = None,
    ) -> Config6GrantEnsureResult:
        if type(self) is not BudgetStore or getattr(self, "_config6_owner", None) is not self:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_OWNER_INVALID", "grant ensure requires the original target owner",
            )
        local = self._config6_local
        pinned_observation = getattr(local, "pin_observation", None)
        pinned_continuation = getattr(local, "pin_continuation", None)
        if (
            getattr(local, "pin_depth", 0) != 1
            or type(pinned_observation) is not Config6OwnerGenerationObservation
            or pinned_continuation is not own_commit_continuation
            or expected_namespace is not getattr(candidate, "budget_namespace", None)
        ):
            raise BudgetedProviderError(
                "PAPER_CONFIG6_OWNER_PIN_REQUIRED", "grant ensure requires its exact live MODEL_GRANT pin",
            )
        payload, origin_generation_digest, model_observation = self._config6_candidate_payload(candidate)
        del payload
        if model_observation is not pinned_observation:
            raise BudgetedProviderError(
                "PAPER_CONFIG6_OWNER_GENERATION_STALE", "candidate differs from the pinned MODEL_GRANT observation",
            )
        if expected_namespace.namespace_state not in {"FILE_ABSENT", "EXISTING_NO_GRANT"}:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_CANDIDATE_CONFLICT", "candidate namespace is not empty",
            )
        lease = self._profile_lease
        target = Path(self._profile_store_target)
        if (
            expected_namespace.profile_binding_hash != candidate.profile_binding_hash
            or expected_namespace.account_id != candidate.account_id
            or expected_namespace.grant_id != candidate.model_grant_id
            or not self._config6_snapshot_valid
        ):
            raise BudgetedProviderError(
                "PAPER_CONFIG6_OWNER_GENERATION_STALE", "candidate namespace no longer matches this owner",
            )
        continuation = own_commit_continuation
        if continuation is None:
            if (
                self._config6_generation != model_observation.observation_generation
                or self._config6_state_digest != model_observation.source_state_digest
            ):
                raise BudgetedProviderError(
                    "PAPER_CONFIG6_OWNER_GENERATION_STALE", "BudgetStore changed after candidate observation",
                )
        else:
            if (
                continuation._issuer is not self
                or continuation._owner_seal is not self._config6_owner_seal
                or continuation.candidate_id != candidate.candidate_id
                or continuation.candidate_nonce != candidate.candidate_nonce
                or continuation.operation_id != candidate.operation_id
                or continuation.prospective_candidate_digest != candidate.prospective_candidate_digest
                or continuation.candidate_digest != candidate.candidate_digest
                or continuation.account_id != candidate.account_id
                or continuation.grant_id != candidate.model_grant_id
                or continuation.grant_version != candidate.model_grant_version
                or continuation.model_account_id != candidate.model_account_id
                or continuation.profile_binding_hash != candidate.profile_binding_hash
                or continuation.source_config_hash != candidate.source_config_hash
                or continuation.policy_hash != candidate.policy_hash
                or continuation.origin_generation_digest != origin_generation_digest
                or self._config6_generation != continuation.post_commit_generation
                or self._config6_state_digest != continuation.post_commit_state_digest
            ):
                raise BudgetedProviderError(
                    "PAPER_CONFIG6_OWNER_GENERATION_STALE", "own-commit continuation differs from this candidate",
                )

        before = type(self)._profile_backup_v8_store_path_state(target, cold=False)
        if expected_namespace.namespace_state == "FILE_ABSENT":
            if before[0] is None and not before[1]:
                absent_handle, absent_identity = type(self)._config6_create_new_file_handle(target)
            elif (
                before[0] is not None
                and before[0].st_size > 0
                and continuation is not None
            ):
                # A sealed own-commit continuation may retry the exact stable
                # binding after this same owner created the formerly absent
                # namespace. The transaction below proves that binding before
                # comparing the now-stale FILE_ABSENT namespace snapshot.
                absent_handle, absent_identity = None, None
            else:
                raise BudgetedProviderError(
                    "PAPER_MODEL_GRANT_CANDIDATE_STALE", "FILE_ABSENT namespace changed before confirmation",
                )
        else:
            # _profile_backup_v8_store_path_state already rejects every
            # unsealed sidecar combination; a zero-byte WAL is safe here and
            # is common for an initialized WAL-mode BudgetStore.
            if before[0] is None:
                raise BudgetedProviderError(
                    "PAPER_MODEL_GRANT_CANDIDATE_STALE", "existing namespace changed before confirmation",
                )
            absent_handle, absent_identity = None, None

        connection = None
        transaction_open = False
        committed = False
        journal_identity: tuple[int, bytes] | None = None
        continuation_result = None
        try:
            with lease.sqlite_connection_scope(target=target):
                try:
                    if absent_handle is not None:
                        type(self)._config6_recheck_created_identity(
                            target, absent_handle, absent_identity, phase="before_sqlite_open",
                        )
                    connection = sqlite3.connect(
                        target.as_uri() + "?mode=rw", uri=True, timeout=10, isolation_level=None,
                    )
                    connection.row_factory = sqlite3.Row
                    connection.execute("PRAGMA busy_timeout=10000")
                    if absent_handle is not None:
                        type(self)._config6_recheck_created_identity(
                            target, absent_handle, absent_identity, phase="before_begin",
                        )
                        journal_mode = connection.execute("PRAGMA journal_mode=DELETE").fetchone()
                        if journal_mode is None or str(journal_mode[0]).lower() != "delete":
                            raise BudgetedProviderError(
                                "PAPER_MODEL_GRANT_ABSENT_BRIDGE_UNAVAILABLE",
                                "FILE_ABSENT creation requires SQLite's durable DELETE rollback journal",
                            )
                        connection.execute("PRAGMA synchronous=FULL")
                        synchronous = connection.execute("PRAGMA synchronous").fetchone()
                        if synchronous is None or int(synchronous[0]) != 2:
                            raise BudgetedProviderError(
                                "PAPER_MODEL_GRANT_ABSENT_BRIDGE_UNAVAILABLE",
                                "FILE_ABSENT creation requires FULL synchronous durability",
                            )
                        type(self)._config6_recheck_created_identity(
                            target, absent_handle, absent_identity, phase="before_begin",
                        )
                    connection.execute("BEGIN IMMEDIATE")
                    transaction_open = True
                    if absent_handle is not None:
                        journal_identity = type(self)._config6_recheck_created_identity(
                            target, absent_handle, absent_identity, phase="after_begin",
                        )
                    try:
                        schema_version = _budget_schema_profile(connection)
                    except ValueError as exc:
                        raise BudgetedProviderError(
                            "PAPER_MODEL_GRANT_NAMESPACE_UNSUPPORTED",
                            "BudgetStore schema changed after candidate observation",
                        ) from exc
                    if absent_handle is not None:
                        if schema_version is not None:
                            raise BudgetedProviderError(
                                "PAPER_MODEL_GRANT_CANDIDATE_STALE", "newly created BudgetStore is not empty",
                            )
                    elif schema_version not in {3, 4}:
                        raise BudgetedProviderError(
                            "PAPER_MODEL_GRANT_NAMESPACE_UNSUPPORTED", "BudgetStore schema is not CONFIG/6 compatible",
                        )

                    if schema_version == 4:
                        self._verify_all(connection, schema_version=4)
                        binding_row = connection.execute(
                            f"SELECT * FROM {_CONFIG6_BINDINGS_TABLE} WHERE account_id=? AND grant_id=?",
                            (candidate.account_id, candidate.model_grant_id),
                        ).fetchone()
                        collision = connection.execute(
                            f"SELECT * FROM {_CONFIG6_BINDINGS_TABLE} WHERE operation_id=? OR candidate_id=?",
                            (candidate.operation_id, candidate.candidate_id),
                        ).fetchone()
                    else:
                        binding_row = None
                        collision = None

                    if binding_row is None and collision is not None:
                        raise BudgetedProviderError(
                            "PAPER_MODEL_GRANT_CANDIDATE_CONFLICT", "candidate ID is bound to another account namespace",
                        )
                    if binding_row is not None:
                        binding = dict(binding_row)
                        immutable = {
                            "account_id": candidate.account_id,
                            "grant_id": candidate.model_grant_id,
                            "grant_version": candidate.model_grant_version,
                            "candidate_id": candidate.candidate_id,
                            "candidate_digest": candidate.candidate_digest,
                            "prospective_candidate_digest": candidate.prospective_candidate_digest,
                            "operation_id": candidate.operation_id,
                            "source_config_hash": candidate.source_config_hash,
                            "policy_hash": candidate.policy_hash,
                            "origin_generation_digest": origin_generation_digest,
                        }
                        if any(binding.get(key) != value for key, value in immutable.items()):
                            raise BudgetedProviderError(
                                "PAPER_MODEL_GRANT_CANDIDATE_CONFLICT", "stable grant namespace belongs to another candidate",
                            )
                        self._verify_config6_bindings(connection)
                        self._verify_integrity(connection, candidate.model_grant_id)
                        latest = connection.execute(
                            "SELECT * FROM budget_policy_events WHERE grant_id=? ORDER BY event_seq DESC LIMIT 1",
                            (candidate.model_grant_id,),
                        ).fetchone()
                        actual_facts = type(self)._config6_owner_facts_from_connection(
                            connection, schema_version=4,
                        )
                        actual_digest = self._config6_live_state_digest(
                            target=target, schema_version=4, facts=actual_facts,
                        )
                        if (
                            latest is None
                            or binding["current_profile_binding_hash"] != candidate.profile_binding_hash
                            or binding["current_policy_event_hash"] != latest["event_hash"]
                            or binding["current_policy_event_id"] != "sha256:" + latest["event_hash"]
                            or actual_digest != self._config6_state_digest
                        ):
                            raise BudgetedProviderError(
                                "PAPER_CONFIG6_OWNER_GENERATION_STALE", "durable candidate binding is stale",
                            )
                        if continuation is not None and any(
                            binding.get(name) != getattr(continuation, name)
                            for name in (
                                "current_profile_binding_hash", "current_policy_event_id",
                                "current_policy_event_hash", "binding_hash",
                            )
                        ):
                            raise BudgetedProviderError(
                                "PAPER_CONFIG6_OWNER_GENERATION_STALE", "durable binding differs from own-commit continuation",
                            )
                        connection.rollback()
                        transaction_open = False
                        result = self._config6_result(
                            candidate, status="EXACT_REPLAY", event_hash=latest["event_hash"],
                            continuation=None,
                        )
                    else:
                        if continuation is not None:
                            raise BudgetedProviderError(
                                "PAPER_CONFIG6_OWNER_GENERATION_STALE", "own-commit candidate binding is missing",
                            )
                        if schema_version in {3, 4}:
                            self._verify_all(connection, schema_version=schema_version)
                            owner_facts = type(self)._config6_owner_facts_from_connection(
                                connection, schema_version=schema_version,
                            )
                            live_state_digest = self._config6_live_state_digest(
                                target=target, schema_version=schema_version, facts=owner_facts,
                            )
                            namespace_state, namespace_facts = type(self)._config6_namespace_facts_from_connection(
                                connection, account_id=candidate.account_id,
                                grant_id=candidate.model_grant_id, schema_version=schema_version,
                            )
                            namespace_digest = _config6_domain_hash(
                                "AQN-PAPER-CONFIG6-BUDGET-NAMESPACE-STATE/1", {
                                    "profile_binding_hash": candidate.profile_binding_hash,
                                    "canonical_target": lease._store_path_key(target),
                                    "account_id": candidate.account_id,
                                    "grant_id": candidate.model_grant_id,
                                    "namespace_state": namespace_state,
                                    "observed_schema_version": schema_version,
                                    "facts": namespace_facts,
                                },
                            )
                            if (
                                namespace_state != "EXISTING_NO_GRANT"
                                or namespace_digest != expected_namespace.state_digest
                                or live_state_digest != self._config6_state_digest
                            ):
                                raise BudgetedProviderError(
                                    "PAPER_MODEL_GRANT_CANDIDATE_STALE", "existing namespace changed after derive",
                                )
                        elif absent_handle is None or expected_namespace.namespace_state != "FILE_ABSENT":
                            raise BudgetedProviderError(
                                "PAPER_MODEL_GRANT_CANDIDATE_STALE", "empty BudgetStore is not bound to this candidate",
                            )

                        if schema_version in {3, 4}:
                            existing_model = connection.execute(
                                "SELECT grant_id FROM budget_grants WHERE account_id=? AND kind=?",
                                (candidate.account_id, BudgetKind.MODEL.value),
                            ).fetchone()
                            target_rows = connection.execute(
                                "SELECT grant_id FROM budget_grants WHERE grant_id=?",
                                (candidate.model_grant_id,),
                            ).fetchone()
                            orphan_rows = connection.execute(
                                "SELECT EXISTS(SELECT 1 FROM budget_reservations WHERE grant_id=?),"
                                "EXISTS(SELECT 1 FROM budget_policy_events WHERE grant_id=?)",
                                (candidate.model_grant_id, candidate.model_grant_id),
                            ).fetchone()
                            if existing_model or target_rows or orphan_rows[0] or orphan_rows[1]:
                                raise BudgetedProviderError(
                                    "PAPER_MODEL_GRANT_CANDIDATE_CONFLICT", "target account already has MODEL grant state",
                                )
                        if absent_handle is not None:
                            journal_identity = type(self)._config6_recheck_created_identity(
                                target, absent_handle, absent_identity, phase="before_first_ddl",
                                expected_journal_identity=journal_identity,
                            )
                        if schema_version == 3:
                            for statement in _BUDGET_CONFIG6_CANDIDATE_BINDINGS_DDL.split(";"):
                                if statement.strip():
                                    connection.execute(statement)
                            connection.execute("PRAGMA user_version=4")
                            schema_version = 4
                        elif schema_version is None:
                            for statement in _BUDGET_SCHEMA_DDL.split(";"):
                                if statement.strip():
                                    connection.execute(statement)
                            for statement in _BUDGET_CONFIG6_CANDIDATE_BINDINGS_DDL.split(";"):
                                if statement.strip():
                                    connection.execute(statement)
                            connection.execute("PRAGMA user_version=4")
                            schema_version = 4
                        if _budget_schema_profile(connection) != 4:
                            raise BudgetedProviderError(
                                "BUDGET_CONFIG6_SCHEMA_INVALID", "schema 4 failed its exact verifier",
                            )
                        if absent_handle is not None:
                            journal_identity = type(self)._config6_recheck_created_identity(
                                target, absent_handle, absent_identity, phase="before_first_dml",
                                expected_journal_identity=journal_identity,
                            )

                        grant = BudgetGrant(
                            candidate.model_grant_id, candidate.model_grant_version,
                            candidate.account_id, BudgetKind.MODEL, "USER_MODEL_CALL_UNITS",
                            None, None, None, candidate.planned_max_output_tokens,
                            candidate.planned_max_input_bytes, ConsumptionPolicy.UNLIMITED,
                        )
                        canonical = json.dumps(
                            grant.canonical(), ensure_ascii=True, sort_keys=True, separators=(",", ":"),
                        )
                        grant_config_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
                        connection.execute(
                            "INSERT INTO budget_grants "
                            "(grant_id,grant_version,account_id,kind,config_json,config_hash,active,reservation_count,"
                            "reserved_total,reservations_hash,state_hash,consumption_policy,legacy_limit_snapshot_json) "
                            "VALUES (?,?,?,?,?,?,1,0,'0',?,?,?,NULL)",
                            (
                                grant.grant_id, grant.grant_version, grant.account_id, grant.kind.value,
                                canonical, grant_config_hash, _EMPTY_RESERVATIONS_HASH, "0" * 64,
                                grant.consumption_policy.value,
                            ),
                        )
                        self._append_policy_event(
                            connection, grant, grant_config_hash=grant_config_hash,
                            source_config_hash=grant_config_hash,
                            effective_policy=_generic_effective_policy(grant),
                            owner_id=_GRANT_POLICY_OWNER_ID,
                            owner_version=_GRANT_POLICY_OWNER_VERSION,
                            profile_binding_hash=candidate.profile_binding_hash,
                            max_input_bytes=candidate.planned_max_input_bytes,
                            max_output_tokens=candidate.planned_max_output_tokens,
                        )
                        event = self._append_policy_event(
                            connection, grant, grant_config_hash=grant_config_hash,
                            source_config_hash=candidate.source_config_hash,
                            effective_policy=ConsumptionPolicy.UNLIMITED,
                            owner_id=_MODEL_USAGE_POLICY_OWNER_ID,
                            owner_version=_MODEL_USAGE_POLICY_OWNER_VERSION,
                            profile_binding_hash=candidate.profile_binding_hash,
                            max_input_bytes=candidate.planned_max_input_bytes,
                            max_output_tokens=candidate.planned_max_output_tokens,
                        )
                        self._refresh_grant_integrity(connection, candidate.model_grant_id)
                        binding_fields: dict[str, object] = {
                            "account_id": candidate.account_id,
                            "grant_id": candidate.model_grant_id,
                            "grant_version": candidate.model_grant_version,
                            "candidate_id": candidate.candidate_id,
                            "candidate_digest": candidate.candidate_digest,
                            "prospective_candidate_digest": candidate.prospective_candidate_digest,
                            "operation_id": candidate.operation_id,
                            "source_config_hash": candidate.source_config_hash,
                            "policy_hash": candidate.policy_hash,
                            "origin_generation_digest": origin_generation_digest,
                            "current_profile_binding_hash": candidate.profile_binding_hash,
                            "current_policy_event_id": "sha256:" + event["event_hash"],
                            "current_policy_event_hash": event["event_hash"],
                        }
                        binding_fields["binding_hash"] = self._config6_binding_hash(binding_fields)
                        columns = tuple(binding_fields)
                        connection.execute(
                            f"INSERT INTO {_CONFIG6_BINDINGS_TABLE} ({','.join(columns)}) "
                            f"VALUES ({','.join('?' for _ in columns)})",
                            tuple(binding_fields[name] for name in columns),
                        )
                        self._verify_all(connection, schema_version=4)
                        if absent_handle is not None:
                            journal_identity = type(self)._config6_recheck_created_identity(
                                target, absent_handle, absent_identity, phase="before_commit",
                                expected_journal_identity=journal_identity,
                            )
                        connection.commit()
                        transaction_open = False
                        committed = True
                        if absent_handle is not None:
                            if connection.in_transaction:
                                raise BudgetedProviderError(
                                    "BUDGET_CONFIG6_COMMIT_VERIFY_UNCERTAIN",
                                    "SQLite reported a successful COMMIT while the transaction remained open",
                                )
                            type(self)._config6_recheck_created_identity(
                                target, absent_handle, absent_identity, phase="after_commit",
                            )
                            if _budget_schema_profile(connection) != 4:
                                raise BudgetedProviderError(
                                    "BUDGET_CONFIG6_COMMIT_VERIFY_UNCERTAIN",
                                    "committed BudgetStore schema differs from CONFIG/6 schema 4",
                                )
                            self._verify_all(connection, schema_version=4)
                            durable_binding_row = connection.execute(
                                f"SELECT * FROM {_CONFIG6_BINDINGS_TABLE} WHERE account_id=? AND grant_id=?",
                                (candidate.account_id, candidate.model_grant_id),
                            ).fetchone()
                            durable_grant_row = connection.execute(
                                "SELECT * FROM budget_grants WHERE grant_id=?", (candidate.model_grant_id,),
                            ).fetchone()
                            durable_event_row = connection.execute(
                                "SELECT * FROM budget_policy_events WHERE grant_id=? "
                                "ORDER BY event_seq DESC LIMIT 1", (candidate.model_grant_id,),
                            ).fetchone()
                            if (
                                durable_binding_row is None
                                or dict(durable_binding_row) != binding_fields
                                or durable_grant_row is None
                                or durable_grant_row["grant_version"] != candidate.model_grant_version
                                or durable_grant_row["account_id"] != candidate.account_id
                                or durable_grant_row["kind"] != BudgetKind.MODEL.value
                                or durable_grant_row["config_hash"] != grant_config_hash
                                or durable_event_row is None
                                or durable_event_row["event_hash"] != event["event_hash"]
                                or durable_event_row["owner_id"] != _MODEL_USAGE_POLICY_OWNER_ID
                                or durable_event_row["profile_binding_hash"] != candidate.profile_binding_hash
                                or binding_fields["current_policy_event_id"] != "sha256:" + durable_event_row["event_hash"]
                            ):
                                raise BudgetedProviderError(
                                    "BUDGET_CONFIG6_COMMIT_VERIFY_UNCERTAIN",
                                    "committed grant, policy event, or candidate binding differs from this attempt",
                                )
                        post_facts = type(self)._config6_owner_facts_from_connection(
                            connection, schema_version=4,
                        )
                        post_digest = self._config6_live_state_digest(
                            target=target, schema_version=4, facts=post_facts,
                        )
                        previous_generation = self._config6_generation
                        self._accept_config6_snapshot(post_digest)
                        if self._config6_generation != previous_generation + 1:
                            self._config6_snapshot_valid = False
                            raise BudgetedProviderError(
                                "PAPER_CONFIG6_OWNER_GENERATION_STALE", "owner generation did not advance exactly once",
                            )
                        # The commit invalidates ordinary pre-commit issuances.
                        # Reissue only the exact candidate's namespace and
                        # MODEL_GRANT observation so its sealed own-commit
                        # continuation can authorize a no-write stable replay.
                        namespace_snapshot = self._config6_issue_snapshot(
                            _config6_namespace_payload(candidate.budget_namespace),
                        )
                        self._config6_remember_issuance(
                            "_config6_namespace_issuances", candidate.budget_namespace,
                            (
                                namespace_snapshot,
                                model_observation.observation_generation,
                                model_observation.source_state_digest,
                            ),
                        )
                        observation_snapshot = self._config6_issue_snapshot(
                            _config6_owner_observation_payload(model_observation),
                        )
                        self._config6_remember_issuance(
                            "_config6_observation_issuances", model_observation,
                            observation_snapshot,
                        )
                        continuation_result = Config6BudgetOwnerOwnCommitContinuation(
                            schema=_CONFIG6_CONTINUATION_SCHEMA,
                            owner_id="MODEL_GRANT",
                            continuation_nonce=secrets.token_hex(32),
                            owner_instance_nonce=self._config6_owner_nonce,
                            candidate_id=candidate.candidate_id,
                            candidate_nonce=candidate.candidate_nonce,
                            operation_id=candidate.operation_id,
                            prospective_candidate_digest=candidate.prospective_candidate_digest,
                            candidate_digest=candidate.candidate_digest,
                            account_id=candidate.account_id,
                            grant_id=candidate.model_grant_id,
                            grant_version=candidate.model_grant_version,
                            model_account_id=candidate.model_account_id,
                            profile_binding_hash=candidate.profile_binding_hash,
                            source_config_hash=candidate.source_config_hash,
                            policy_hash=candidate.policy_hash,
                            origin_generation_digest=origin_generation_digest,
                            current_profile_binding_hash=binding_fields["current_profile_binding_hash"],
                            current_policy_event_id=binding_fields["current_policy_event_id"],
                            current_policy_event_hash=binding_fields["current_policy_event_hash"],
                            binding_hash=binding_fields["binding_hash"],
                            pre_commit_generation=model_observation.observation_generation,
                            pre_commit_state_digest=model_observation.source_state_digest,
                            post_commit_generation=self._config6_generation,
                            post_commit_state_digest=self._config6_state_digest,
                            _issuer=self,
                            _owner_seal=self._config6_owner_seal,
                        )
                        self._config6_remember_issuance(
                            "_config6_continuation_issuances", continuation_result,
                            type(self)._config6_continuation_fields(continuation_result),
                        )
                        result = self._config6_result(
                            candidate, status="CREATED", event_hash=event["event_hash"],
                            continuation=continuation_result,
                        )
                except BaseException as exc:
                    if connection is not None and transaction_open:
                        try:
                            connection.rollback()
                        except sqlite3.Error:
                            pass
                        transaction_open = False
                    if committed:
                        self._config6_snapshot_valid = False
                        self._config6_continuation_issuances.clear()
                        self._config6_observation_issuances.clear()
                        raise BudgetedProviderError(
                            "BUDGET_CONFIG6_COMMIT_VERIFY_UNCERTAIN",
                            "committed BudgetStore state could not be verified",
                        ) from exc
                    raise
                finally:
                    if connection is not None:
                        connection.close()
                        connection = None
                    if absent_handle is not None:
                        type(self)._config6_windows_close_handle(absent_handle)
                        absent_handle = None
            return result
        except BaseException:
            if absent_handle is not None:
                type(self)._config6_windows_close_handle(absent_handle)
                absent_handle = None
            if not committed and expected_namespace.namespace_state == "FILE_ABSENT":
                try:
                    self._refresh_config6_snapshot()
                except Exception:
                    self._config6_snapshot_valid = False
                    self._config6_observation_issuances.clear()
                    self._config6_namespace_issuances.clear()
            raise

    @classmethod
    def _copy_legacy_reservation(
        cls, connection: sqlite3.Connection, old_row: Mapping[str, Any], values: Mapping[str, Any],
    ) -> None:
        """Copy one verified legacy row; kept as a narrow migration fault-injection seam."""
        connection.execute(
            "INSERT INTO budget_reservations__aqn_v2_upgrade "
            "(grant_id,request_id,payload_hash,reserved_cost,output_token_limit,status,output,output_tokens,"
            "error_code,created_at,updated_at,row_hash,request_type,input_tokens,cost_status,actual_cost,"
            "actual_cost_currency) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                values["grant_id"], values["request_id"], values["payload_hash"], values["reserved_cost"],
                values["output_token_limit"], values["status"], values["output"], values["output_tokens"],
                values["error_code"], values["created_at"], values["updated_at"], old_row["row_hash"],
                values["request_type"], values["input_tokens"], values["cost_status"],
                values["actual_cost"], values["actual_cost_currency"],
            ),
        )

    @classmethod
    def _migrate_legacy_schema(cls, connection: sqlite3.Connection, *, schema_version: int) -> None:
        old_grants = connection.execute("SELECT * FROM budget_grants ORDER BY grant_id").fetchall()
        old_rows = connection.execute("SELECT * FROM budget_reservations ORDER BY grant_id,request_id").fetchall()
        grant_ddl = _BUDGET_GRANTS_V2_DDL.replace(
            "CREATE TABLE IF NOT EXISTS budget_grants",
            "CREATE TABLE budget_grants__aqn_v2_upgrade",
            1,
        )
        reservation_ddl = _BUDGET_RESERVATIONS_V3_DDL.replace(
            "CREATE TABLE IF NOT EXISTS budget_reservations",
            "CREATE TABLE budget_reservations__aqn_v2_upgrade",
            1,
        )
        connection.execute(grant_ddl)
        connection.execute(reservation_ddl)
        for old in old_grants:
            raw = json.loads(old["config_json"])
            historical_grant = cls._grant_from_raw(raw, default_policy=ConsumptionPolicy.LIMITED)
            if _has_test_budget_currency_tag(historical_grant.currency):
                historical_grant = BudgetGrant(
                    historical_grant.grant_id, historical_grant.grant_version,
                    historical_grant.account_id, historical_grant.kind, historical_grant.currency,
                    historical_grant.total_limit, historical_grant.max_request_cost,
                    historical_grant.max_calls, historical_grant.max_output_tokens,
                    historical_grant.max_input_bytes, ConsumptionPolicy.LIMITED,
                )
            consumption_policy = historical_grant.consumption_policy
            snapshot = cls._policy_snapshot_json(
                historical_grant, schema_version=schema_version,
                source_config_hash=old["config_hash"],
            )
            connection.execute(
                "INSERT INTO budget_grants__aqn_v2_upgrade "
                "(grant_id,grant_version,account_id,kind,config_json,config_hash,active,reservation_count,"
                "reserved_total,reservations_hash,state_hash,consumption_policy,legacy_limit_snapshot_json) "
                "VALUES (?,?,?,?,?,?,?,0,'0',?,?,?,?)",
                (
                    historical_grant.grant_id, historical_grant.grant_version,
                    historical_grant.account_id, historical_grant.kind.value,
                    old["config_json"], old["config_hash"], old["active"],
                    _EMPTY_RESERVATIONS_HASH, "0" * 64,
                    consumption_policy.value, snapshot,
                ),
            )
        for row in old_rows:
            values = {
                key: row[key]
                for key in (
                    "grant_id", "request_id", "payload_hash", "reserved_cost", "output_token_limit",
                    "status", "output", "output_tokens", "error_code", "created_at", "updated_at",
                )
            }
            if schema_version >= 1:
                values["request_type"] = row["request_type"]
                values["input_tokens"] = row["input_tokens"]
            else:
                values["request_type"] = BudgetRequestType.MODEL_COMPLETION.value
                values["input_tokens"] = None
            values["cost_status"] = "UNKNOWN"
            values["actual_cost"] = None
            values["actual_cost_currency"] = None
            cls._copy_legacy_reservation(connection, row, values)
        connection.execute("DROP TABLE budget_reservations")
        connection.execute("DROP TABLE budget_grants")
        connection.execute("ALTER TABLE budget_grants__aqn_v2_upgrade RENAME TO budget_grants")
        connection.execute("ALTER TABLE budget_reservations__aqn_v2_upgrade RENAME TO budget_reservations")

    def _profile_binding_hash(self, path: str | Path | None = None) -> str:
        try:
            target = self._connection_target_snapshot(path)
        except ProfileLeaseError as exc:
            if exc.code != "PROFILE_SQLITE_SCOPE_REQUIRED":
                raise
            lease = getattr(self, "_profile_lease", None)
            if type(lease) is not ProfileLease:
                raise
            lease.assert_owner()
            target = bind_profile_store_target(
                lease, getattr(self, "_profile_store_target", None),
            )
            owner_target = bind_profile_store_target(
                lease, lease._budget_store_owner_target(self),
            )
            target_key = lease._store_path_key(target)
            if lease._store_path_key(owner_target) != target_key:
                raise ProfileLeaseError(
                    "PROFILE_BUDGET_STORE_PATH_INVALID",
                    "profile binding target differs from its original Lease owner",
                )
            for attribute in ("_profile_store_target_seal", "path"):
                value = getattr(self, attribute, None)
                if not isinstance(value, (str, Path)) or lease._store_path_key(
                    bind_profile_store_target(lease, value)
                ) != target_key:
                    raise ProfileLeaseError(
                        "PROFILE_BUDGET_STORE_PATH_INVALID",
                        "profile binding wrapper target differs from its original Lease owner",
                    )
            if path is not None and lease._store_path_key(
                bind_profile_store_target(lease, path)
            ) != target_key:
                raise ProfileLeaseError(
                    "PROFILE_BUDGET_STORE_PATH_INVALID",
                    "explicit profile binding target differs from its original Lease owner",
                )
        return self.profile_binding_hash_for_path(target)

    @staticmethod
    def profile_binding_hash_for_path(path: str | Path) -> str:
        absolute = str(Path(path).resolve(strict=False))
        return _hash_json({"budget_store_path": absolute})

    @staticmethod
    def source_config_hash(config: Any) -> str:
        return _source_config_hash(config)

    @classmethod
    def _migrate_v2_to_v3(
        cls, connection: sqlite3.Connection, *, source_schema_version: int,
        profile_binding_hash: str | None = None,
    ) -> None:
        # The caller uses this bound store's profile hash. Keeping this
        # parameter optional lets migration tests supply a deterministic hash.
        if profile_binding_hash is None:
            raise BudgetedProviderError("BUDGET_PROFILE_BINDING_REQUIRED", "profile binding is required for policy migration")
        for statement in (_BUDGET_POLICY_EVENTS_DDL,):
            connection.execute(statement)
        columns = {row[1] for row in connection.execute("PRAGMA table_info(budget_reservations)")}
        if "input_bytes" not in columns:
            connection.execute("ALTER TABLE budget_reservations ADD COLUMN input_bytes INTEGER")
        if "policy_event_hash" not in columns:
            connection.execute("ALTER TABLE budget_reservations ADD COLUMN policy_event_hash TEXT")
        if "historical_hash_version" not in columns:
            connection.execute(
                "ALTER TABLE budget_reservations ADD COLUMN historical_hash_version INTEGER NOT NULL DEFAULT 3"
            )
        connection.execute(
            "UPDATE budget_reservations SET historical_hash_version=?",
            (source_schema_version,),
        )
        grant_rows = connection.execute("SELECT * FROM budget_grants ORDER BY grant_id").fetchall()
        for row in grant_rows:
            grant = cls._grant_from_raw(
                json.loads(row["config_json"]),
                default_policy=ConsumptionPolicy(row["consumption_policy"]),
            )
            cls._append_policy_event(
                connection, grant, grant_config_hash=row["config_hash"],
                source_config_hash=row["config_hash"],
                effective_policy=_generic_effective_policy(grant),
                owner_id=_GRANT_POLICY_OWNER_ID,
                owner_version=_GRANT_POLICY_OWNER_VERSION,
                profile_binding_hash=profile_binding_hash,
                max_input_bytes=grant.max_input_bytes,
                max_output_tokens=grant.max_output_tokens,
            )
            cls._refresh_grant_integrity(connection, grant.grant_id)

    @staticmethod
    def _grant_from_raw(
        raw: Mapping[str, Any], *, default_policy: ConsumptionPolicy = ConsumptionPolicy.LIMITED,
    ) -> BudgetGrant:
        return BudgetGrant(
            raw["grant_id"], raw["grant_version"], raw["account_id"], BudgetKind(raw["kind"]),
            raw["currency"],
            None if raw.get("total_limit") is None else Decimal(raw["total_limit"]),
            None if raw.get("max_request_cost") is None else Decimal(raw["max_request_cost"]),
            raw.get("max_calls"), raw["max_output_tokens"], raw["max_input_bytes"],
            ConsumptionPolicy(raw.get("consumption_policy", default_policy.value)),
        )

    @staticmethod
    def _policy_snapshot_json(
        grant: BudgetGrant, *, schema_version: int, source_config_hash: str | None = None,
    ) -> str:
        """Serialize prior policy facts without copying grant/account identifiers."""
        snapshot = {
            "schema_version": schema_version,
            "kind": grant.kind.value,
            "currency": grant.currency,
            "consumption_policy": grant.consumption_policy.value,
            "total_limit": None if grant.total_limit is None else _canonical_decimal(grant.total_limit),
            "max_request_cost": (
                None if grant.max_request_cost is None else _canonical_decimal(grant.max_request_cost)
            ),
            "max_calls": grant.max_calls,
            "max_output_tokens": grant.max_output_tokens,
            "max_input_bytes": grant.max_input_bytes,
        }
        if source_config_hash is not None:
            snapshot["source_config_hash"] = source_config_hash
        return json.dumps(snapshot, ensure_ascii=True, sort_keys=True, separators=(",", ":"))

    @staticmethod
    def _policy_owner_hash(fields: Mapping[str, Any]) -> str:
        owner_fields = {
            key: fields[key] for key in (
                "grant_id", "grant_version", "account_id", "kind", "currency",
                "grant_config_hash", "historical_policy", "effective_policy",
                "source_config_hash", "owner_id", "owner_version",
                "profile_binding_hash", "max_input_bytes", "max_output_tokens",
            )
        }
        return _hash_json({"schema": "AQN-BUDGET-POLICY-OWNER/1", **owner_fields})

    @staticmethod
    def _policy_event_hash(fields: Mapping[str, Any]) -> str:
        event_fields = {
            key: fields[key] for key in (
                "grant_id", "event_seq", "grant_version", "account_id", "kind", "currency",
                "grant_config_hash", "historical_policy", "effective_policy", "source_config_hash",
                "owner_id", "owner_version", "owner_hash", "profile_binding_hash",
                "max_input_bytes", "max_output_tokens", "previous_event_hash", "created_at",
            )
        }
        return _hash_json({"schema": "AQN-BUDGET-EFFECTIVE-POLICY/1", **event_fields})

    @classmethod
    def _append_policy_event(
        cls, connection: sqlite3.Connection, grant: BudgetGrant, *,
        grant_config_hash: str, source_config_hash: str,
        effective_policy: ConsumptionPolicy, owner_id: str, owner_version: int,
        profile_binding_hash: str, max_input_bytes: int, max_output_tokens: int,
    ) -> sqlite3.Row:
        for value, field in (
            (grant_config_hash, "grant_config_hash"),
            (source_config_hash, "source_config_hash"),
            (profile_binding_hash, "profile_binding_hash"),
        ):
            if type(value) is not str or not re.fullmatch(r"[0-9a-f]{64}", value):
                raise BudgetedProviderError("BUDGET_POLICY_HASH_INVALID", f"{field} must be a lowercase SHA-256")
        if type(effective_policy) is not ConsumptionPolicy:
            raise BudgetedProviderError("BUDGET_POLICY_INVALID", "effective policy must be an owned enum")
        if _has_test_budget_currency_tag(grant.currency) and effective_policy is not ConsumptionPolicy.LIMITED:
            raise BudgetedProviderError("TEST_BUDGET_POLICY_INVALID", "TEST currencies require LIMITED effective policy")
        if type(max_input_bytes) is not int or max_input_bytes < 1:
            raise BudgetedProviderError("BUDGET_POLICY_CAPACITY_INVALID", "input capacity must be positive")
        if type(max_output_tokens) is not int or max_output_tokens < 1:
            raise BudgetedProviderError("BUDGET_POLICY_CAPACITY_INVALID", "output capacity must be positive")
        if type(owner_version) is not int or owner_version < 1 or not isinstance(owner_id, str) or not owner_id:
            raise BudgetedProviderError("BUDGET_POLICY_OWNER_INVALID", "policy owner identity is invalid")
        if owner_id == _GRANT_POLICY_OWNER_ID:
            if (
                owner_version != _GRANT_POLICY_OWNER_VERSION
                or effective_policy is not _generic_effective_policy(grant)
                or source_config_hash != grant_config_hash
                or max_input_bytes != grant.max_input_bytes
                or max_output_tokens != grant.max_output_tokens
            ):
                raise BudgetedProviderError("BUDGET_POLICY_OWNER_INVALID", "grant policy event must mirror its canonical grant")
        elif owner_id == _MODEL_USAGE_POLICY_OWNER_ID:
            if (
                owner_version != _MODEL_USAGE_POLICY_OWNER_VERSION
                or grant.kind is not BudgetKind.MODEL
                or grant.currency != "USER_MODEL_CALL_UNITS"
                or effective_policy is not ConsumptionPolicy.UNLIMITED
            ):
                raise BudgetedProviderError("BUDGET_POLICY_OWNER_INVALID", "MODEL usage owner is bound to the product MODEL grant")
        elif owner_id == _LOCAL_MODEL_USAGE_POLICY_OWNER_ID:
            if (
                owner_version != _LOCAL_MODEL_USAGE_POLICY_OWNER_VERSION
                or grant.kind is not BudgetKind.MODEL
                or grant.currency != "LOCAL_CONTEXT_TOKEN_CAPACITY"
                or effective_policy is not ConsumptionPolicy.UNLIMITED
            ):
                raise BudgetedProviderError(
                    "BUDGET_POLICY_OWNER_INVALID", "local MODEL usage owner is bound to the verified process grant",
                )
        elif owner_id == _DATA_USAGE_POLICY_OWNER_ID:
            if (
                owner_version != _DATA_USAGE_POLICY_OWNER_VERSION
                or grant.kind is not BudgetKind.DATA
                or grant.currency != "DATA_SOURCE_CALL_UNITS"
                or effective_policy is not ConsumptionPolicy.UNLIMITED
            ):
                raise BudgetedProviderError("BUDGET_POLICY_OWNER_INVALID", "DATA usage owner is bound to the product DATA grant")
        else:
            raise BudgetedProviderError("BUDGET_POLICY_OWNER_INVALID", "unrecognized effective policy owner")

        prior = connection.execute(
            "SELECT * FROM budget_policy_events WHERE grant_id=? ORDER BY event_seq DESC LIMIT 1",
            (grant.grant_id,),
        ).fetchone()
        if prior is not None and (
            prior["grant_version"] != grant.grant_version
            or prior["account_id"] != grant.account_id
            or prior["kind"] != grant.kind.value
            or prior["currency"] != grant.currency
            or prior["grant_config_hash"] != grant_config_hash
            or prior["profile_binding_hash"] != profile_binding_hash
        ):
            raise BudgetedProviderError("BUDGET_POLICY_BINDING_MISMATCH", "existing policy history has a different binding")
        if prior is not None and all((
            prior["effective_policy"] == effective_policy.value,
            prior["source_config_hash"] == source_config_hash,
            prior["owner_id"] == owner_id,
            prior["owner_version"] == owner_version,
            prior["max_input_bytes"] == max_input_bytes,
            prior["max_output_tokens"] == max_output_tokens,
        )):
            cls._refresh_config6_binding_event_link(connection, grant, prior)
            return prior

        event_seq = 1 if prior is None else prior["event_seq"] + 1
        previous_event_hash = _EMPTY_POLICY_EVENT_HASH if prior is None else prior["event_hash"]
        fields: dict[str, Any] = {
            "grant_id": grant.grant_id,
            "event_seq": event_seq,
            "grant_version": grant.grant_version,
            "account_id": grant.account_id,
            "kind": grant.kind.value,
            "currency": grant.currency,
            "grant_config_hash": grant_config_hash,
            "historical_policy": grant.consumption_policy.value,
            "effective_policy": effective_policy.value,
            "source_config_hash": source_config_hash,
            "owner_id": owner_id,
            "owner_version": owner_version,
            "profile_binding_hash": profile_binding_hash,
            "max_input_bytes": max_input_bytes,
            "max_output_tokens": max_output_tokens,
            "previous_event_hash": previous_event_hash,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        fields["owner_hash"] = cls._policy_owner_hash(fields)
        fields["event_hash"] = cls._policy_event_hash(fields)
        columns = tuple(fields)
        placeholders = ",".join("?" for _ in columns)
        connection.execute(
            f"INSERT INTO budget_policy_events ({','.join(columns)}) VALUES ({placeholders})",
            tuple(fields[column] for column in columns),
        )
        event = connection.execute(
            "SELECT * FROM budget_policy_events WHERE grant_id=? AND event_seq=?",
            (grant.grant_id, event_seq),
        ).fetchone()
        cls._refresh_config6_binding_event_link(connection, grant, event)
        return event

    @classmethod
    def _policy_chain(
        cls, connection: sqlite3.Connection, grant: BudgetGrant, grant_row: Mapping[str, Any],
    ) -> list[sqlite3.Row]:
        events = connection.execute(
            "SELECT * FROM budget_policy_events WHERE grant_id=? ORDER BY event_seq",
            (grant.grant_id,),
        ).fetchall()
        if not events:
            raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "grant has no effective policy event")
        previous = _EMPTY_POLICY_EVENT_HASH
        profile_binding_hash: str | None = None
        for expected_seq, row in enumerate(events, 1):
            fields = dict(row)
            if profile_binding_hash is None:
                profile_binding_hash = row["profile_binding_hash"]
            owner_binding_valid = (
                row["owner_id"] == _GRANT_POLICY_OWNER_ID
                and row["owner_version"] == _GRANT_POLICY_OWNER_VERSION
                and expected_seq == 1
                and row["effective_policy"] == _generic_effective_policy(grant).value
                and row["source_config_hash"] == grant_row["config_hash"]
                and row["max_input_bytes"] == grant.max_input_bytes
                and row["max_output_tokens"] == grant.max_output_tokens
            ) or (
                row["owner_id"] == _MODEL_USAGE_POLICY_OWNER_ID
                and row["owner_version"] == _MODEL_USAGE_POLICY_OWNER_VERSION
                and expected_seq > 1
                and grant.kind is BudgetKind.MODEL
                and grant.currency == "USER_MODEL_CALL_UNITS"
                and row["effective_policy"] == ConsumptionPolicy.UNLIMITED.value
            ) or (
                row["owner_id"] == _LOCAL_MODEL_USAGE_POLICY_OWNER_ID
                and row["owner_version"] == _LOCAL_MODEL_USAGE_POLICY_OWNER_VERSION
                and expected_seq > 1
                and grant.kind is BudgetKind.MODEL
                and grant.currency == "LOCAL_CONTEXT_TOKEN_CAPACITY"
                and row["effective_policy"] == ConsumptionPolicy.UNLIMITED.value
            ) or (
                row["owner_id"] == _DATA_USAGE_POLICY_OWNER_ID
                and row["owner_version"] == _DATA_USAGE_POLICY_OWNER_VERSION
                and expected_seq > 1
                and grant.kind is BudgetKind.DATA
                and grant.currency == "DATA_SOURCE_CALL_UNITS"
                and row["effective_policy"] == ConsumptionPolicy.UNLIMITED.value
            )
            if (
                row["event_seq"] != expected_seq
                or row["previous_event_hash"] != previous
                or row["grant_id"] != grant.grant_id
                or row["grant_version"] != grant.grant_version
                or row["account_id"] != grant.account_id
                or row["kind"] != grant.kind.value
                or row["currency"] != grant.currency
                or row["grant_config_hash"] != grant_row["config_hash"]
                or row["historical_policy"] != grant.consumption_policy.value
                or row["effective_policy"] not in {p.value for p in ConsumptionPolicy}
                or row["owner_id"] not in {
                    _GRANT_POLICY_OWNER_ID, _MODEL_USAGE_POLICY_OWNER_ID,
                    _LOCAL_MODEL_USAGE_POLICY_OWNER_ID, _DATA_USAGE_POLICY_OWNER_ID,
                }
                or type(row["owner_version"]) is not int or row["owner_version"] < 1
                or type(row["max_input_bytes"]) is not int or row["max_input_bytes"] < 1
                or type(row["max_output_tokens"]) is not int or row["max_output_tokens"] < 1
                or type(row["profile_binding_hash"]) is not str
                or not re.fullmatch(r"[0-9a-f]{64}", row["profile_binding_hash"])
                or row["profile_binding_hash"] != profile_binding_hash
                or type(row["source_config_hash"]) is not str
                or not re.fullmatch(r"[0-9a-f]{64}", row["source_config_hash"])
                or not owner_binding_valid
                or type(row["owner_hash"]) is not str
                or row["owner_hash"] != cls._policy_owner_hash(fields)
                or type(row["event_hash"]) is not str
                or row["event_hash"] != cls._policy_event_hash(fields)
                or _has_test_budget_currency_tag(grant.currency)
                and row["effective_policy"] != ConsumptionPolicy.LIMITED.value
            ):
                raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "effective policy event integrity check failed")
            previous = row["event_hash"]
        return events

    @staticmethod
    def _effective_policy_from_row(row: Mapping[str, Any]) -> EffectiveBudgetPolicy:
        return EffectiveBudgetPolicy(
            row["grant_id"], row["grant_version"], row["account_id"],
            BudgetKind(row["kind"]), row["currency"], row["source_config_hash"],
            ConsumptionPolicy(row["historical_policy"]), ConsumptionPolicy(row["effective_policy"]),
            row["owner_id"], row["owner_version"], row["owner_hash"],
            row["profile_binding_hash"], row["max_input_bytes"], row["max_output_tokens"],
            row["event_seq"], row["event_hash"],
        )

    @staticmethod
    def _grant_state_hash(
        config_hash: str, active: bool, reservation_count: int, reserved_total: Decimal,
        reservations_hash: str, *, consumption_policy: str | None = None,
        legacy_limit_snapshot_json: str | None = None,
        policy_event_count: int | None = None,
        policy_event_hash: str | None = None,
    ) -> str:
        value = {
            "config_hash": config_hash,
            "active": active,
            "reservation_count": reservation_count,
            "reserved_total": _canonical_decimal(reserved_total),
            "reservations_hash": reservations_hash,
        }
        if consumption_policy is not None:
            value["consumption_policy"] = consumption_policy
            value["legacy_limit_snapshot_json"] = legacy_limit_snapshot_json
        if policy_event_count is not None or policy_event_hash is not None:
            if (
                type(policy_event_count) is not int or policy_event_count < 1
                or type(policy_event_hash) is not str
                or not re.fullmatch(r"[0-9a-f]{64}", policy_event_hash)
            ):
                raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "effective policy head is invalid")
            value["policy_event_count"] = policy_event_count
            value["policy_event_hash"] = policy_event_hash
        return _hash_json(value)

    @staticmethod
    def _reservation_hash_v1(row: Mapping[str, Any]) -> str:
        return _hash_json({key: row[key] for key in (
            "grant_id", "request_id", "payload_hash", "reserved_cost", "output_token_limit", "status",
            "output", "output_tokens", "error_code", "created_at", "updated_at",
        )})

    @staticmethod
    def _reservation_hash_v2(row: Mapping[str, Any]) -> str:
        return _hash_json({key: row[key] for key in (
            "grant_id", "request_id", "payload_hash", "reserved_cost", "output_token_limit", "status",
            "output", "output_tokens", "error_code", "created_at", "updated_at", "request_type", "input_tokens",
        )})

    @staticmethod
    def _reservation_hash_v2_schema(row: Mapping[str, Any]) -> str:
        return _hash_json({key: row[key] for key in (
            "grant_id", "request_id", "payload_hash", "reserved_cost", "output_token_limit", "status",
            "output", "output_tokens", "error_code", "created_at", "updated_at", "request_type", "input_tokens",
            "cost_status", "actual_cost", "actual_cost_currency",
        )})

    @staticmethod
    def _reservation_hash(row: Mapping[str, Any]) -> str:
        return _hash_json({key: row[key] for key in (
            "grant_id", "request_id", "payload_hash", "reserved_cost", "output_token_limit", "status",
            "output", "output_tokens", "error_code", "created_at", "updated_at", "request_type", "input_tokens",
            "cost_status", "actual_cost", "actual_cost_currency", "input_bytes", "policy_event_hash",
            "historical_hash_version",
        )})

    @classmethod
    def _reservation_hash_for_version(cls, row: Mapping[str, Any]) -> str:
        version = row["historical_hash_version"]
        if type(version) is not int:
            raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "reservation hash version is invalid")
        if version == 0:
            return cls._reservation_hash_v1(row)
        if version == 1:
            return cls._reservation_hash_v2(row)
        if version == 2:
            return cls._reservation_hash_v2_schema(row)
        if version == 3:
            return cls._reservation_hash(row)
        raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "reservation hash version is unsupported")

    @staticmethod
    def _reservations_hash(rows: Sequence[Mapping[str, Any]]) -> str:
        return _hash_json([row["row_hash"] for row in sorted(rows, key=lambda item: item["request_id"])])

    def _verify_integrity(
        self, connection: sqlite3.Connection, grant_id: str,
    ) -> tuple[BudgetGrant, bool, list[sqlite3.Row]]:
        verified = type(self)._verify_integrity_schema(
            connection, grant_id, schema_version=_BUDGET_SCHEMA_VERSION,
        )
        policy_rows = type(self)._policy_chain(
            connection, verified[0], connection.execute(
                "SELECT * FROM budget_grants WHERE grant_id=?", (grant_id,),
            ).fetchone(),
        )
        if policy_rows[-1]["profile_binding_hash"] != self._profile_binding_hash():
            raise BudgetedProviderError(
                "BUDGET_POLICY_BINDING_MISMATCH", "effective policy belongs to another BudgetStore profile",
            )
        return verified

    @classmethod
    def _effective_policy_in_transaction(
        cls, connection: sqlite3.Connection, grant: BudgetGrant,
    ) -> EffectiveBudgetPolicy:
        grant_row = connection.execute(
            "SELECT * FROM budget_grants WHERE grant_id=?", (grant.grant_id,),
        ).fetchone()
        if grant_row is None:
            raise BudgetedProviderError("GRANT_NOT_FOUND", "budget grant is not registered")
        events = cls._policy_chain(connection, grant, grant_row)
        return cls._effective_policy_from_row(events[-1])

    @profile_store_sqlite_operation
    def effective_policy(self, grant_id: str) -> EffectiveBudgetPolicy:
        with closing(self._connect()) as connection:
            connection.execute("BEGIN")
            grant, _active, _rows = self._verify_integrity(connection, grant_id)
            effective = self._effective_policy_in_transaction(connection, grant)
            connection.commit()
            return effective

    @profile_store_sqlite_operation
    def assert_effective_policy(self, grant_id: str, expected_hash: str) -> EffectiveBudgetPolicy:
        if type(expected_hash) is not str or not re.fullmatch(r"[0-9a-f]{64}", expected_hash):
            raise BudgetedProviderError("BUDGET_POLICY_HASH_INVALID", "expected policy hash is invalid")
        effective = self.effective_policy(grant_id)
        if effective.event_hash != expected_hash:
            raise BudgetedProviderError("BUDGET_POLICY_STALE", "effective usage policy changed")
        return effective

    @classmethod
    def _verify_integrity_schema(
        cls, connection: sqlite3.Connection, grant_id: str, *, schema_version: int,
    ) -> tuple[BudgetGrant, bool, list[sqlite3.Row]]:
        row = connection.execute("SELECT * FROM budget_grants WHERE grant_id = ?", (grant_id,)).fetchone()
        if row is None:
            raise BudgetedProviderError("GRANT_NOT_FOUND", "budget grant is not registered")
        try:
            raw = json.loads(row["config_json"])
            grant = cls._grant_from_raw(
                raw,
                default_policy=(
                    ConsumptionPolicy(row["consumption_policy"])
                    if schema_version >= 2 else ConsumptionPolicy.LIMITED
                ),
            )
            canonical_value = grant.canonical()
            if "consumption_policy" not in raw:
                canonical_value.pop("consumption_policy", None)
            canonical = json.dumps(canonical_value, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
            config_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            scalar_match = (
                row["grant_id"] == grant.grant_id
                and row["grant_version"] == grant.grant_version
                and row["account_id"] == grant.account_id
                and row["kind"] == grant.kind.value
            )
            if canonical != row["config_json"] or config_hash != row["config_hash"] or not scalar_match:
                raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "grant configuration integrity check failed")
            if schema_version >= _BUDGET_SCHEMA_VERSION and (
                row["consumption_policy"] != grant.consumption_policy.value
            ):
                raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "grant consumption policy is inconsistent")
            if row["active"] not in (0, 1):
                raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "grant active state is invalid")
            reservation_rows = connection.execute(
                "SELECT * FROM budget_reservations WHERE grant_id = ? ORDER BY request_id", (grant_id,)
            ).fetchall()
            policy_rows: list[sqlite3.Row] = []
            policy_by_hash: dict[str, sqlite3.Row] = {}
            if schema_version >= _BUDGET_SCHEMA_VERSION:
                policy_rows = cls._policy_chain(connection, grant, row)
                policy_by_hash = {policy_row["event_hash"]: policy_row for policy_row in policy_rows}
            costs: list[Decimal] = []
            for reservation_row in reservation_rows:
                reservation_map = dict(reservation_row)
                if schema_version < _BUDGET_SCHEMA_VERSION:
                    hash_version = schema_version
                    reservation_map["historical_hash_version"] = hash_version
                else:
                    hash_version = reservation_row["historical_hash_version"]
                    if type(hash_version) is not int or hash_version not in {0, 1, 2, 3}:
                        raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "reservation hash version is invalid")
                row_hash = cls._reservation_hash_for_version(reservation_map)
                if reservation_row["row_hash"] != row_hash:
                    raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "reservation row integrity check failed")
                raw_cost = reservation_row["reserved_cost"]
                cost = None if raw_cost is None else _decimal(raw_cost, "reserved_cost")
                if cost is not None and raw_cost != _canonical_decimal(cost):
                    raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "reservation cost is not canonical")
                if schema_version < _BUDGET_SCHEMA_VERSION and cost is None:
                    raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "legacy reservation cost is missing")
                effective_policy = grant.consumption_policy
                policy_event_hash = None
                input_bytes = None
                if schema_version >= _BUDGET_SCHEMA_VERSION:
                    if reservation_row["historical_hash_version"] != hash_version:
                        raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "reservation hash version is inconsistent")
                    policy_event_hash = reservation_row["policy_event_hash"]
                    input_bytes = reservation_row["input_bytes"]
                    if hash_version == 3 and policy_event_hash is None:
                        raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "current reservation is not bound to a policy event")
                    if hash_version < 3 and (policy_event_hash is not None or input_bytes is not None):
                        raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "legacy reservation carries unauthenticated policy fields")
                    if policy_event_hash is not None:
                        event = policy_by_hash.get(policy_event_hash)
                        if event is None:
                            raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "reservation policy event is missing")
                        effective_policy = ConsumptionPolicy(event["effective_policy"])
                        if (
                            type(input_bytes) is not int or input_bytes < 0
                            or input_bytes > event["max_input_bytes"]
                            or reservation_row["output_token_limit"] > event["max_output_tokens"]
                        ):
                            raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "reservation exceeds its bound policy capacity")
                    elif input_bytes is not None:
                        raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "unbound reservation carries input byte count")
                if effective_policy is ConsumptionPolicy.LIMITED and cost is None:
                    raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "limited reservation cost is missing")
                status = ReservationStatus(reservation_row["status"])
                output_token_limit = reservation_row["output_token_limit"]
                if type(output_token_limit) is not int or output_token_limit < 0:
                    raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "reservation token limit is invalid")
                request_type = BudgetRequestType.MODEL_COMPLETION
                if schema_version >= 1:
                    try:
                        request_type = BudgetRequestType(reservation_row["request_type"])
                    except (TypeError, ValueError):
                        raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "reservation request type is invalid") from None
                if request_type is BudgetRequestType.MODEL_COMPLETION and output_token_limit < 1:
                    raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "completion output capacity is invalid")
                if request_type is BudgetRequestType.RESPONSES_INPUT_TOKEN_COUNT and (
                    grant.kind is not BudgetKind.MODEL or output_token_limit != 0
                ):
                    raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "input count request capacity is invalid")
                if request_type is BudgetRequestType.DATA_PROVIDER_CALL and (
                    grant.kind is not BudgetKind.DATA or output_token_limit != 0
                ):
                    raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "DATA provider call capacity is invalid")
                if request_type is BudgetRequestType.DATA_PROVIDER_CALL:
                    event = policy_by_hash.get(policy_event_hash or "")
                    if (
                        event is None
                        or event["owner_id"] != _DATA_USAGE_POLICY_OWNER_ID
                        or event["effective_policy"] != ConsumptionPolicy.UNLIMITED.value
                    ):
                        raise BudgetedProviderError(
                            "BUDGET_INTEGRITY_ERROR", "DATA provider call is not bound to an owner-issued UNLIMITED event",
                        )
                input_tokens = None if schema_version == 0 else reservation_row["input_tokens"]
                cost_status = "UNKNOWN" if schema_version < 2 else reservation_row["cost_status"]
                actual_cost_raw = None if schema_version < 2 else reservation_row["actual_cost"]
                actual_currency = None if schema_version < 2 else reservation_row["actual_cost_currency"]
                if cost_status not in {"UNKNOWN", "REPORTED"}:
                    raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "reservation cost status is invalid")
                if actual_cost_raw is None:
                    if cost_status != "UNKNOWN" or actual_currency is not None:
                        raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "unknown fee must not carry an amount")
                else:
                    actual_cost = _decimal(actual_cost_raw, "actual_cost", allow_zero=True)
                    if (
                        cost_status != "REPORTED"
                        or actual_cost_raw != _canonical_decimal(actual_cost)
                        or type(actual_currency) is not str
                        or not re.fullmatch(r"[A-Z][A-Z0-9_]{1,31}", actual_currency)
                    ):
                        raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "reported fee is inconsistent")
                if status in {ReservationStatus.RESERVED, ReservationStatus.DISPATCHED}:
                    valid_terminal = (
                        reservation_row["output"] is None
                        and reservation_row["output_tokens"] is None
                        and reservation_row["error_code"] is None
                        and input_tokens is None
                    )
                elif status is ReservationStatus.SUCCEEDED:
                    if request_type is BudgetRequestType.MODEL_COMPLETION:
                        valid_terminal = (
                            isinstance(reservation_row["output"], str)
                            and bool(reservation_row["output"].strip())
                            and type(reservation_row["output_tokens"]) is int
                            and 0 <= reservation_row["output_tokens"] <= output_token_limit
                            and (input_tokens is None
                                 or hash_version > 0 and type(input_tokens) is int and input_tokens >= 0)
                            and reservation_row["error_code"] is None
                        )
                    elif request_type is BudgetRequestType.DATA_PROVIDER_CALL:
                        valid_terminal = (
                            reservation_row["output"] is None
                            and reservation_row["output_tokens"] is None
                            and input_tokens is None
                            and reservation_row["error_code"] is None
                        )
                    else:
                        valid_terminal = (
                            reservation_row["output"] is None
                            and reservation_row["output_tokens"] is None
                            and type(input_tokens) is int
                            and input_tokens >= 0
                            and reservation_row["error_code"] is None
                        )
                else:
                    valid_terminal = (
                        reservation_row["output"] is None
                        and reservation_row["output_tokens"] is None
                        and input_tokens is None
                        and isinstance(reservation_row["error_code"], str)
                        and bool(reservation_row["error_code"])
                    )
                if not valid_terminal:
                    raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "reservation terminal state is inconsistent")
                if cost is not None:
                    costs.append(cost)
            reserved_total = _exact_sum(costs)
            reservations_hash = cls._reservations_hash(reservation_rows)
            if schema_version >= _BUDGET_SCHEMA_VERSION:
                expected_state = cls._grant_state_hash(
                    row["config_hash"], bool(row["active"]), len(reservation_rows), reserved_total,
                    reservations_hash, consumption_policy=row["consumption_policy"],
                    legacy_limit_snapshot_json=row["legacy_limit_snapshot_json"],
                    policy_event_count=len(policy_rows), policy_event_hash=policy_rows[-1]["event_hash"],
                )
            else:
                expected_state = cls._grant_state_hash(
                    row["config_hash"], bool(row["active"]), len(reservation_rows), reserved_total,
                    reservations_hash,
                )
            if (
                row["reservation_count"] != len(reservation_rows)
                or row["reserved_total"] != _canonical_decimal(reserved_total)
                or row["reservations_hash"] != reservations_hash
                or row["state_hash"] != expected_state
            ):
                raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "reservation ledger integrity check failed")
            return grant, bool(row["active"]), reservation_rows
        except BudgetedProviderError as exc:
            if exc.code == "BUDGET_INTEGRITY_ERROR":
                raise
            raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "stored budget data is malformed") from exc
        except (KeyError, TypeError, ValueError, InvalidOperation, json.JSONDecodeError) as exc:
            raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "stored budget data is malformed") from exc

    @classmethod
    def _refresh_grant_integrity(cls, connection: sqlite3.Connection, grant_id: str) -> None:
        grant_row = connection.execute(
            "SELECT config_hash,active,consumption_policy,legacy_limit_snapshot_json "
            "FROM budget_grants WHERE grant_id = ?", (grant_id,),
        ).fetchone()
        rows = connection.execute(
            "SELECT * FROM budget_reservations WHERE grant_id = ? ORDER BY request_id", (grant_id,)
        ).fetchall()
        costs = [
            _decimal(row["reserved_cost"], "reserved_cost")
            for row in rows if row["reserved_cost"] is not None
        ]
        total = _exact_sum(costs)
        reservations_hash = cls._reservations_hash(rows)
        policy_head = connection.execute(
            "SELECT event_seq,event_hash FROM budget_policy_events WHERE grant_id=? ORDER BY event_seq DESC LIMIT 1",
            (grant_id,),
        ).fetchone()
        if policy_head is None:
            raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "grant has no effective policy event")
        state_hash = cls._grant_state_hash(
            grant_row["config_hash"], bool(grant_row["active"]), len(rows), total, reservations_hash,
            consumption_policy=grant_row["consumption_policy"],
            legacy_limit_snapshot_json=grant_row["legacy_limit_snapshot_json"],
            policy_event_count=policy_head["event_seq"], policy_event_hash=policy_head["event_hash"],
        )
        connection.execute(
            "UPDATE budget_grants SET reservation_count=?, reserved_total=?, reservations_hash=?, state_hash=? WHERE grant_id=?",
            (len(rows), _canonical_decimal(total), reservations_hash, state_hash, grant_id),
        )

    @profile_store_sqlite_commit
    def register_grant(self, grant: BudgetGrant) -> None:
        canonical = json.dumps(grant.canonical(), ensure_ascii=True, sort_keys=True, separators=(",", ":"))
        config_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            existing = connection.execute(
                "SELECT grant_id FROM budget_grants WHERE grant_id = ?", (grant.grant_id,)
            ).fetchone()
            if existing is not None:
                existing_grant, _active, _rows = self._verify_integrity(connection, grant.grant_id)
                if existing_grant.canonical() != grant.canonical():
                    connection.rollback()
                    raise BudgetedProviderError("GRANT_CONFLICT", "grant_id is already registered with different limits")
                connection.commit()
                return
            occupied = connection.execute(
                "SELECT grant_id FROM budget_grants WHERE account_id = ? AND kind = ?",
                (grant.account_id, grant.kind.value),
            ).fetchone()
            if occupied is not None:
                self._verify_integrity(connection, occupied["grant_id"])
                connection.rollback()
                raise BudgetedProviderError("ACCOUNT_BUDGET_EXISTS", "account already has a budget for this kind")
            state_hash = self._grant_state_hash(
                config_hash, True, 0, Decimal("0"), _EMPTY_RESERVATIONS_HASH,
                consumption_policy=grant.consumption_policy.value,
            )
            connection.execute(
                "INSERT INTO budget_grants "
                "(grant_id, grant_version, account_id, kind, config_json, config_hash, active, reservation_count, "
                "reserved_total, reservations_hash, state_hash, consumption_policy, legacy_limit_snapshot_json) "
                "VALUES (?, ?, ?, ?, ?, ?, 1, 0, '0', ?, ?, ?, NULL)",
                (
                    grant.grant_id, grant.grant_version, grant.account_id, grant.kind.value, canonical,
                    config_hash, _EMPTY_RESERVATIONS_HASH, state_hash, grant.consumption_policy.value,
                ),
            )
            self._append_policy_event(
                connection, grant, grant_config_hash=config_hash,
                source_config_hash=config_hash,
                effective_policy=_generic_effective_policy(grant),
                owner_id=_GRANT_POLICY_OWNER_ID,
                owner_version=_GRANT_POLICY_OWNER_VERSION,
                profile_binding_hash=self._profile_binding_hash(),
                max_input_bytes=grant.max_input_bytes,
                max_output_tokens=grant.max_output_tokens,
            )
            self._refresh_grant_integrity(connection, grant.grant_id)
            connection.commit()

    @profile_store_sqlite_operation
    def grant(self, grant_id: str) -> BudgetGrant:
        with closing(self._connect()) as connection:
            connection.execute("BEGIN")
            grant, _active, _rows = self._verify_integrity(connection, grant_id)
            connection.commit()
            return grant

    @profile_store_sqlite_operation
    def can_issue_for_candidate(
        self, candidate: object, *, subject: Config6ProspectiveSubject | None = None,
        source_config: object | None = None, capacity_admission: object | None = None,
    ) -> dict[str, Any]:
        """Read-only CONFIG/6 MODEL-grant admission against this original owner.

        ``candidate`` is the complete prospective candidate DTO. Its
        ``planned_model_grant`` projection has exactly ``grant_id``,
        ``grant_version``, ``account_id``, ``max_output_tokens``,
        ``max_input_bytes``, and ``source_config``. ``source_config`` is the
        original complete five-role MODEL route set accepted by
        ``ensure_model_usage_grant``.

        The existing schema persists grant identity and source/policy events,
        but it does not persist the prospective candidate digest or a
        candidate-scoped owner/revocation generation. Consequently this method
        can detect an incompatible existing MODEL orphan, but cannot safely
        admit an absent grant or claim that a same-source orphan belongs to the
        exact same prospective candidate. Those cases remain NOT_READY until
        the original BudgetStore policy-event owner gains that durable fact.
        This method never initializes, migrates, writes, or appends a grant.
        """
        from aq_next.paper_account_config import (
            CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
            Config6ProspectiveCandidateV2,
            PaperAccountConfigError,
            validate_config6_candidate_admission,
            validate_config6_prospective_candidate,
            validate_config6_prospective_candidate_v2,
            validate_config6_prospective_subject,
        )
        from aq_next.paper_profile import profile_binding

        candidate_schema = (
            candidate.get("schema") if isinstance(candidate, Mapping)
            else getattr(candidate, "schema", None)
        )
        if candidate_schema == "AQN-PAPER-CONFIG6-PROSPECTIVE-CANDIDATE/2":
            return self._can_issue_for_candidate_v2(
                candidate,
                subject=subject,
                source_config=source_config,
                capacity_admission=capacity_admission,
            )

        try:
            verified = validate_config6_prospective_candidate(candidate)
        except PaperAccountConfigError as exc:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_CANDIDATE_INVALID",
                "prospective candidate DTO is invalid",
            ) from exc
        planned = verified["planned_model_grant"]
        expected_fields = {
            "grant_id", "grant_version", "account_id", "max_output_tokens",
            "max_input_bytes", "source_config",
        }
        if (
            type(planned) is not dict or set(planned) != expected_fields
            or planned.get("account_id") != verified["account_id"]
            or type(planned.get("grant_id")) is not str or not planned["grant_id"]
            or type(planned.get("grant_version")) is not int or planned["grant_version"] < 1
            or type(planned.get("max_output_tokens")) is not int or planned["max_output_tokens"] < 1
            or type(planned.get("max_input_bytes")) is not int or planned["max_input_bytes"] < 1
        ):
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_CANDIDATE_INVALID",
                "planned MODEL grant identity is invalid",
            )
        try:
            source_config = _canonical_model_usage_source_config(planned["source_config"])
            source_config_hash = _source_config_hash(source_config)
            requested = BudgetGrant(
                planned["grant_id"], planned["grant_version"], planned["account_id"],
                BudgetKind.MODEL, "USER_MODEL_CALL_UNITS", None, None, None,
                planned["max_output_tokens"], planned["max_input_bytes"],
                ConsumptionPolicy.UNLIMITED,
            )
        except BudgetedProviderError as exc:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_CANDIDATE_INVALID",
                "planned MODEL grant source or identity is invalid",
            ) from exc
        except (TypeError, ValueError) as exc:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_CANDIDATE_INVALID",
                "planned MODEL grant source or identity is invalid",
            ) from exc

        def not_ready(code: str) -> dict[str, Any]:
            result = {
                "schema": CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
                "owner": "MODEL_GRANT",
                "state": "NOT_READY",
                "prospective_candidate_digest": verified["prospective_candidate_digest"],
                "owner_generation": None,
                "revocation_generation": None,
                "code": code,
                "source_projection": None,
            }
            return validate_config6_candidate_admission(
                result,
                expected_candidate_digest=verified["prospective_candidate_digest"],
                expected_owner="MODEL_GRANT",
            )

        try:
            connection_target = self._connection_target_snapshot()
            read_store = type(self).open_existing_read_only(
                connection_target, profile_lease=self._profile_lease,
            )
        except BudgetedProviderError as exc:
            if exc.code == "BUDGET_STORE_NOT_FOUND":
                return not_ready("PAPER_MODEL_GRANT_NOT_READY")
            raise

        with closing(read_store._connect()) as connection:
            connection.execute("BEGIN")
            try:
                if verified["profile_binding"] != profile_binding(
                    read_store._profile_lease.profile_root,
                ):
                    return not_ready("PAPER_MODEL_GRANT_NOT_READY")
                schema_version = _budget_schema_profile(connection)
                if schema_version not in {_BUDGET_SCHEMA_VERSION, 4}:
                    return not_ready("PAPER_MODEL_GRANT_NOT_READY")
                occupied = connection.execute(
                    "SELECT grant_id FROM budget_grants WHERE account_id=? AND kind=?",
                    (requested.account_id, BudgetKind.MODEL.value),
                ).fetchone()
                if occupied is None:
                    # The current owner has no durable candidate-scoped
                    # admission generation for an absent planned grant.
                    return not_ready("PAPER_MODEL_GRANT_NOT_READY")
                occupied_id = occupied["grant_id"]
                if occupied_id != requested.grant_id:
                    existing, _active, _reservations = read_store._verify_integrity(
                        connection, occupied_id,
                    )
                    grant_row = connection.execute(
                        "SELECT * FROM budget_grants WHERE grant_id=?", (occupied_id,),
                    ).fetchone()
                    events = type(self)._policy_chain(connection, existing, grant_row)
                    current = events[-1]
                    if current["owner_id"] == _MODEL_USAGE_POLICY_OWNER_ID:
                        return not_ready("PAPER_MODEL_GRANT_CANDIDATE_CONFLICT")
                    return not_ready("PAPER_MODEL_GRANT_NOT_READY")

                existing, active, _reservations = read_store._verify_integrity(
                    connection, requested.grant_id,
                )
                if not active:
                    return not_ready("PAPER_MODEL_GRANT_NOT_READY")
                grant_row = connection.execute(
                    "SELECT * FROM budget_grants WHERE grant_id=?",
                    (requested.grant_id,),
                ).fetchone()
                events = type(self)._policy_chain(connection, existing, grant_row)
                current = events[-1]
                identity_fields = (
                    "grant_id", "grant_version", "account_id", "kind", "currency",
                )
                if any(
                    getattr(existing, field) != getattr(requested, field)
                    for field in identity_fields
                ):
                    return not_ready("PAPER_MODEL_GRANT_CANDIDATE_CONFLICT")
                if current["owner_id"] != _MODEL_USAGE_POLICY_OWNER_ID:
                    return not_ready("PAPER_MODEL_GRANT_NOT_READY")
                if (
                    current["source_config_hash"] != source_config_hash
                    or current["effective_policy"] != ConsumptionPolicy.UNLIMITED.value
                    or current["max_output_tokens"] != planned["max_output_tokens"]
                    or current["max_input_bytes"] != planned["max_input_bytes"]
                ):
                    return not_ready("PAPER_MODEL_GRANT_CANDIDATE_CONFLICT")
                # No field in the accepted v3 policy chain binds this event to
                # the candidate digest. Equal source/policy tuples therefore
                # cannot prove exact candidate retry idempotency.
                return not_ready("PAPER_MODEL_GRANT_CANDIDATE_BINDING_UNAVAILABLE")
            finally:
                connection.rollback()

    def _can_issue_for_candidate_v2(
        self, candidate: object, *, subject: Config6ProspectiveSubject | None,
        source_config: object | None, capacity_admission: object | None,
    ) -> dict[str, Any]:
        """Read-only grant admission for one exact original V2 subject."""
        from aq_next.contracts import digest
        from aq_next.paper_account_config import (
            CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
            Config6ProspectiveCandidateV2,
            PaperAccountConfigError,
            validate_config6_candidate_admission,
            validate_config6_prospective_candidate_v2,
            validate_config6_prospective_subject,
        )

        try:
            verified = validate_config6_prospective_candidate_v2(candidate)
            verified_subject = validate_config6_prospective_subject(subject)
            capacity = validate_config6_candidate_admission(
                capacity_admission,
                expected_candidate_digest=verified.prospective_candidate_digest,
                expected_owner="TEAM_CAPACITY",
            )
            canonical_source = _canonical_model_usage_source_config(source_config)
        except Exception as exc:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_CANDIDATE_INVALID",
                "exact V2 candidate, subject, and capacity source are required",
            ) from exc
        if (
            type(candidate) is not Config6ProspectiveCandidateV2
            or verified_subject.account_id != verified.account_id
            or verified_subject.initial_cash_minor != verified.initial_cash_minor
            or verified_subject.profile_binding_hash != verified.profile_binding_hash
            or verified_subject.prospective_candidate_digest != verified.prospective_candidate_digest
        ):
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_CANDIDATE_INVALID",
                "candidate differs from its exact issued subject",
            )
        capacity_projection = capacity.get("source_projection")
        expected_route_digest = digest({
            "schema": "AQN-PAPER-CONFIG6-CAPACITY-ROUTE-PROJECTION/1",
            "prospective_candidate_digest": verified.prospective_candidate_digest,
            "routes": canonical_source["team_role_routes"],
        })
        if (
            capacity.get("state") != "ADMISSIBLE"
            or type(capacity_projection) is not dict
            or capacity_projection.get("schema")
                != "AQN-PAPER-CONFIG6-CAPACITY-ROUTE-PROJECTION/1"
            or capacity_projection.get("route_set_digest") != expected_route_digest
            or capacity_projection.get("source_config") != canonical_source
            or type(capacity_projection.get("route_count")) is not int
            or capacity_projection["route_count"] < 5
        ):
            return validate_config6_candidate_admission({
                "schema": CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
                "owner": "MODEL_GRANT",
                "state": "NOT_READY",
                "prospective_candidate_digest": verified.prospective_candidate_digest,
                "owner_generation": None,
                "revocation_generation": None,
                "code": "PAPER_MODEL_GRANT_NOT_READY",
                "source_projection": None,
            }, expected_candidate_digest=verified.prospective_candidate_digest,
               expected_owner="MODEL_GRANT")

        routes = [
            route for role in canonical_source["team_role_routes"]
            for route in (role["primary"], *role["fallbacks"])
        ]
        scope = verified.selected_source_route_scope_projection
        if not any(
            route.get("provider_id") == scope["provider_id"]
            and route.get("requested_model_id") == scope["requested_model_id"]
            and route.get("endpoint_identity") == scope["route_scope"]["endpoint_identity"]
            for route in routes
        ):
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_CANDIDATE_INVALID",
                "route set does not contain the selected saved model route",
            )
        lease = self._profile_lease
        target = bind_profile_store_target(lease, self._profile_store_target)
        lifecycle = lease.observe_lifecycle()
        binding = type(self).profile_binding_hash_for_path(target)
        planned = verified.planned_grant_identity
        if (
            lifecycle.state != "ACTIVE"
            or verified.profile_binding_hash != binding
            or verified_subject.profile_binding_hash != binding
            or verified.profile_lease_instance_nonce != lifecycle.lease_instance_nonce
            or verified.profile_lease_lifecycle_generation != lifecycle.lifecycle_generation
            or planned["account_id"] != verified.account_id
            or planned["model_account_id"] != verified.account_id
            or planned["model_grant_id"] != _config6_stable_grant_id(verified.account_id)
            or planned["model_grant_version"] != 1
        ):
            raise BudgetedProviderError(
                "PAPER_CONFIG6_OWNER_GENERATION_STALE",
                "candidate profile, Lease, or grant binding is stale",
            )

        namespace = self.inspect_config6_candidate_namespace(account_id=verified.account_id)
        observation = self.observe_config6_generation(subject=verified_subject)
        blockers = list(namespace.blockers) + list(observation.blockers)
        namespace_ready = namespace.namespace_state in {"FILE_ABSENT", "EXISTING_NO_GRANT"}
        if observation.state != "READY" or not namespace_ready or blockers:
            result = {
                "schema": CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
                "owner": "MODEL_GRANT",
                "state": "NOT_READY",
                "prospective_candidate_digest": verified.prospective_candidate_digest,
                "owner_generation": None,
                "revocation_generation": None,
                "code": next((item.code for item in blockers), "PAPER_MODEL_GRANT_NOT_READY"),
                "source_projection": None,
            }
        else:
            result = {
                "schema": CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
                "owner": "MODEL_GRANT",
                "state": "ADMISSIBLE",
                "prospective_candidate_digest": verified.prospective_candidate_digest,
                "owner_generation": observation.observation_generation,
                "revocation_generation": 0,
                "code": None,
                "source_projection": {
                    "namespace_state": namespace.namespace_state,
                    "namespace_generation": namespace.namespace_generation,
                    "namespace_state_digest": namespace.state_digest,
                },
            }
        try:
            return validate_config6_candidate_admission(
                result,
                expected_candidate_digest=verified.prospective_candidate_digest,
                expected_owner="MODEL_GRANT",
            )
        except PaperAccountConfigError as exc:
            raise BudgetedProviderError(
                "PAPER_MODEL_GRANT_ADMISSION_INVALID",
                "original BudgetStore did not produce a valid V2 admission",
            ) from exc

    @profile_store_sqlite_commit
    def ensure_model_usage_grant(
        self, grant_id: str, grant_version: int, account_id: str, *,
        source_config: LLMProviderConfig | Mapping[str, Any], max_output_tokens: int, max_input_bytes: int,
    ) -> BudgetGrant:
        """Issue a MODEL owner policy while preserving the historical grant row.

        Team-model issuance hashes the complete five-role route set; clients
        still prove that their exact route is a member of that bound set.
        """
        source_config = _canonical_model_usage_source_config(source_config)
        source_config_hash = _source_config_hash(source_config)
        requested = BudgetGrant(
            grant_id, grant_version, account_id, BudgetKind.MODEL,
            "USER_MODEL_CALL_UNITS", None, None, None,
            max_output_tokens, max_input_bytes, ConsumptionPolicy.UNLIMITED,
        )
        canonical = json.dumps(requested.canonical(), ensure_ascii=True, sort_keys=True, separators=(",", ":"))
        requested_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT grant_id FROM budget_grants WHERE grant_id=?", (grant_id,),
            ).fetchone()
            if row is None:
                occupied = connection.execute(
                    "SELECT grant_id FROM budget_grants WHERE account_id=? AND kind=?",
                    (account_id, BudgetKind.MODEL.value),
                ).fetchone()
                if occupied is not None:
                    self._verify_integrity(connection, occupied["grant_id"])
                    connection.rollback()
                    raise BudgetedProviderError("ACCOUNT_BUDGET_EXISTS", "account already has a budget for this kind")
                connection.execute(
                    "INSERT INTO budget_grants "
                    "(grant_id,grant_version,account_id,kind,config_json,config_hash,active,reservation_count,"
                    "reserved_total,reservations_hash,state_hash,consumption_policy,legacy_limit_snapshot_json) "
                    "VALUES (?,?,?,?,?,?,1,0,'0',?,?,?,NULL)",
                    (
                        requested.grant_id, requested.grant_version, requested.account_id,
                        requested.kind.value, canonical, requested_hash, _EMPTY_RESERVATIONS_HASH,
                        "0" * 64, requested.consumption_policy.value,
                    ),
                )
                historical = requested
                grant_config_hash = requested_hash
                active = True
                self._append_policy_event(
                    connection, historical, grant_config_hash=grant_config_hash,
                    source_config_hash=grant_config_hash,
                    effective_policy=_generic_effective_policy(historical),
                    owner_id=_GRANT_POLICY_OWNER_ID, owner_version=_GRANT_POLICY_OWNER_VERSION,
                    profile_binding_hash=self._profile_binding_hash(),
                    max_input_bytes=historical.max_input_bytes,
                    max_output_tokens=historical.max_output_tokens,
                )
            else:
                historical, active, _rows = self._verify_integrity(connection, grant_id)
                identity_fields = ("grant_id", "grant_version", "account_id", "kind", "currency")
                if any(getattr(historical, name) != getattr(requested, name) for name in identity_fields):
                    connection.rollback()
                    raise BudgetedProviderError("GRANT_CONFLICT", "model usage grant identity differs")
                grant_config_hash = connection.execute(
                    "SELECT config_hash FROM budget_grants WHERE grant_id=?", (grant_id,),
                ).fetchone()["config_hash"]
            if not active:
                connection.commit()
                return historical
            self._append_policy_event(
                connection, historical, grant_config_hash=grant_config_hash,
                source_config_hash=source_config_hash,
                effective_policy=ConsumptionPolicy.UNLIMITED,
                owner_id=_MODEL_USAGE_POLICY_OWNER_ID,
                owner_version=_MODEL_USAGE_POLICY_OWNER_VERSION,
                profile_binding_hash=self._profile_binding_hash(),
                max_input_bytes=max_input_bytes,
                max_output_tokens=max_output_tokens,
            )
            self._refresh_grant_integrity(connection, grant_id)
            connection.commit()
            return historical

    @profile_store_sqlite_commit
    def ensure_local_model_usage_grant(
        self, grant_id: str, grant_version: int, account_id: str, *,
        capability: Any, max_output_tokens: int, max_input_bytes: int,
    ) -> BudgetGrant:
        """Issue unlimited cumulative usage for one verified local process.

        The local context window is bound to the launcher capability and still
        checked on every request. Historical call and cost limits remain in
        the immutable grant record but do not cap cumulative MODEL usage.
        """
        source_config = _local_model_usage_source_config(capability)
        source_config_hash = _source_config_hash(source_config)
        if type(max_output_tokens) is not int or max_output_tokens < 1:
            raise BudgetedProviderError("BUDGET_POLICY_CAPACITY_INVALID", "output capacity must be positive")
        if type(max_input_bytes) is not int or max_input_bytes < 1:
            raise BudgetedProviderError("BUDGET_POLICY_CAPACITY_INVALID", "input capacity must be positive")
        if max_output_tokens > capability.context_capacity_tokens:
            raise BudgetedProviderError("BUDGET_POLICY_CAPACITY_INVALID", "output capacity exceeds the local context")
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            historical, active, _rows = self._verify_integrity(connection, grant_id)
            if (
                historical.grant_version != grant_version
                or historical.account_id != account_id
                or historical.kind is not BudgetKind.MODEL
                or historical.currency != "LOCAL_CONTEXT_TOKEN_CAPACITY"
            ):
                connection.rollback()
                raise BudgetedProviderError("GRANT_CONFLICT", "local MODEL usage grant identity differs")
            if not active:
                connection.rollback()
                raise BudgetedProviderError("GRANT_REVOKED", "budget grant is revoked")
            if max_output_tokens > historical.max_output_tokens or max_input_bytes > historical.max_input_bytes:
                connection.rollback()
                raise BudgetedProviderError(
                    "BUDGET_POLICY_CAPACITY_INVALID", "local policy cannot exceed the immutable grant capacity",
                )
            grant_row = connection.execute(
                "SELECT config_hash FROM budget_grants WHERE grant_id=?", (grant_id,),
            ).fetchone()
            profile_binding_hash = self._profile_binding_hash()
            current = self._effective_policy_in_transaction(connection, historical)
            if (
                current.owner_id == _LOCAL_MODEL_USAGE_POLICY_OWNER_ID
                and current.source_config_hash == source_config_hash
                and current.profile_binding_hash == profile_binding_hash
                and current.max_output_tokens == max_output_tokens
                and current.max_input_bytes == max_input_bytes
                and current.consumption_policy is ConsumptionPolicy.UNLIMITED
            ):
                connection.commit()
                return historical
            self._append_policy_event(
                connection, historical, grant_config_hash=grant_row["config_hash"],
                source_config_hash=source_config_hash,
                effective_policy=ConsumptionPolicy.UNLIMITED,
                owner_id=_LOCAL_MODEL_USAGE_POLICY_OWNER_ID,
                owner_version=_LOCAL_MODEL_USAGE_POLICY_OWNER_VERSION,
                profile_binding_hash=profile_binding_hash,
                max_input_bytes=max_input_bytes,
                max_output_tokens=max_output_tokens,
            )
            self._refresh_grant_integrity(connection, grant_id)
            connection.commit()
            return historical

    @profile_store_sqlite_commit
    def ensure_data_usage_grant(
        self, grant_id: str, grant_version: int, account_id: str, *,
        source_config: Any, max_input_bytes: int = DEFAULT_MAX_INPUT_BYTES,
    ) -> BudgetGrant:
        """Issue an explicit DATA usage policy without rewriting grant history."""
        source_config_hash = _source_config_hash(source_config)
        requested = BudgetGrant(
            grant_id, grant_version, account_id, BudgetKind.DATA,
            "DATA_SOURCE_CALL_UNITS", None, None, None,
            1, max_input_bytes, ConsumptionPolicy.UNLIMITED,
        )
        canonical = json.dumps(requested.canonical(), ensure_ascii=True, sort_keys=True, separators=(",", ":"))
        requested_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT grant_id FROM budget_grants WHERE grant_id=?", (grant_id,),
            ).fetchone()
            if row is None:
                occupied = connection.execute(
                    "SELECT grant_id FROM budget_grants WHERE account_id=? AND kind=?",
                    (account_id, BudgetKind.DATA.value),
                ).fetchone()
                if occupied is not None:
                    self._verify_integrity(connection, occupied["grant_id"])
                    connection.rollback()
                    raise BudgetedProviderError("ACCOUNT_BUDGET_EXISTS", "account already has a budget for this kind")
                connection.execute(
                    "INSERT INTO budget_grants "
                    "(grant_id,grant_version,account_id,kind,config_json,config_hash,active,reservation_count,"
                    "reserved_total,reservations_hash,state_hash,consumption_policy,legacy_limit_snapshot_json) "
                    "VALUES (?,?,?,?,?,?,1,0,'0',?,?,?,NULL)",
                    (
                        requested.grant_id, requested.grant_version, requested.account_id,
                        requested.kind.value, canonical, requested_hash, _EMPTY_RESERVATIONS_HASH,
                        "0" * 64, requested.consumption_policy.value,
                    ),
                )
                historical, active, grant_config_hash = requested, True, requested_hash
                self._append_policy_event(
                    connection, historical, grant_config_hash=grant_config_hash,
                    source_config_hash=grant_config_hash,
                    effective_policy=_generic_effective_policy(historical),
                    owner_id=_GRANT_POLICY_OWNER_ID, owner_version=_GRANT_POLICY_OWNER_VERSION,
                    profile_binding_hash=self._profile_binding_hash(),
                    max_input_bytes=historical.max_input_bytes,
                    max_output_tokens=historical.max_output_tokens,
                )
            else:
                historical, active, _rows = self._verify_integrity(connection, grant_id)
                identity_fields = ("grant_id", "grant_version", "account_id", "kind", "currency")
                if any(getattr(historical, name) != getattr(requested, name) for name in identity_fields):
                    connection.rollback()
                    raise BudgetedProviderError("GRANT_CONFLICT", "data usage grant identity differs")
                grant_config_hash = connection.execute(
                    "SELECT config_hash FROM budget_grants WHERE grant_id=?", (grant_id,),
                ).fetchone()["config_hash"]
            if not active:
                connection.commit()
                return historical
            self._append_policy_event(
                connection, historical, grant_config_hash=grant_config_hash,
                source_config_hash=source_config_hash,
                effective_policy=ConsumptionPolicy.UNLIMITED,
                owner_id=_DATA_USAGE_POLICY_OWNER_ID,
                owner_version=_DATA_USAGE_POLICY_OWNER_VERSION,
                profile_binding_hash=self._profile_binding_hash(),
                max_input_bytes=max_input_bytes,
                max_output_tokens=1,
            )
            self._refresh_grant_integrity(connection, grant_id)
            connection.commit()
            return historical

    @profile_store_sqlite_commit
    def revoke_grant(self, grant_id: str) -> None:
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            grant, active, _rows = self._verify_integrity(connection, grant_id)
            del grant
            if active:
                connection.execute("UPDATE budget_grants SET active=0 WHERE grant_id=?", (grant_id,))
                self._refresh_grant_integrity(connection, grant_id)
            connection.commit()
        with self._counter_signal_lock:
            signals = tuple(self._active_counter_signals.pop(grant_id, set()))
        for signal in signals:
            signal.cancel("GRANT_REVOKED")

    def _register_counter_signal(self, grant_id: str, signal: RequestCancellation) -> None:
        with self._counter_signal_lock:
            self._active_counter_signals.setdefault(grant_id, set()).add(signal)

    def _unregister_counter_signal(self, grant_id: str, signal: RequestCancellation) -> None:
        with self._counter_signal_lock:
            active = self._active_counter_signals.get(grant_id)
            if active is None:
                return
            active.discard(signal)
            if not active:
                self._active_counter_signals.pop(grant_id, None)

    @profile_store_sqlite_operation
    def assert_active(self, grant_id: str) -> None:
        with closing(self._connect()) as connection:
            connection.execute("BEGIN")
            _grant, active, _rows = self._verify_integrity(connection, grant_id)
            if not active:
                connection.rollback()
                raise BudgetedProviderError("GRANT_REVOKED", "budget grant is revoked")
            connection.commit()

    @profile_store_sqlite_operation
    def _assert_bound_usage_grant(
        self, grant_id: str, grant_version: int, account_id: str, kind: BudgetKind,
        expected_policy_hash: str,
    ) -> None:
        # Each dispatch boundary gets a fresh snapshot. Verify the ledger and
        # policy chain before checking the client's identity, revocation and
        # expected policy, in the same order as the separate read APIs.
        with closing(self._connect()) as connection:
            connection.execute("BEGIN")
            grant, active, _rows = self._verify_integrity(connection, grant_id)
            if (grant.grant_version != grant_version or grant.account_id != account_id
                    or grant.kind is not kind):
                raise BudgetedProviderError("GRANT_BINDING_MISMATCH", "the captured usage grant changed")
            if not active:
                raise BudgetedProviderError("GRANT_REVOKED", "budget grant is revoked")
            if type(expected_policy_hash) is not str or not re.fullmatch(r"[0-9a-f]{64}", expected_policy_hash):
                raise BudgetedProviderError("BUDGET_POLICY_HASH_INVALID", "expected policy hash is invalid")
            effective = self._effective_policy_in_transaction(connection, grant)
            if effective.event_hash != expected_policy_hash:
                raise BudgetedProviderError("BUDGET_POLICY_STALE", "effective usage policy changed")
            connection.commit()

    @staticmethod
    def _reservation(row: sqlite3.Row, *, newly_created: bool = False) -> Reservation:
        return Reservation(
            row["grant_id"], row["request_id"], row["payload_hash"],
            None if row["reserved_cost"] is None else Decimal(row["reserved_cost"]),
            row["output_token_limit"], ReservationStatus(row["status"]), row["output"],
            row["output_tokens"], row["error_code"], newly_created,
            BudgetRequestType(row["request_type"]), row["input_tokens"],
            row["cost_status"],
            None if row["actual_cost"] is None else Decimal(row["actual_cost"]),
            row["actual_cost_currency"],
            row["input_bytes"], row["policy_event_hash"],
        )

    @profile_store_sqlite_commit
    def reserve(
        self,
        grant_id: str,
        request_id: str,
        payload_hash: str,
        worst_case_cost: Decimal | str | int | None,
        output_token_limit: int,
        *,
        enforce_budget: bool = True,
        output_token_capacity: int | None = None,
        _configured_usage_capacity: bool = False,
        request_type: BudgetRequestType = BudgetRequestType.MODEL_COMPLETION,
        input_bytes: int | None = None,
        expected_policy_hash: str | None = None,
        _dispatch_before_external_call: bool = False,
    ) -> Reservation:
        if type(enforce_budget) is not bool:
            raise BudgetedProviderError("CONFIG_INVALID", "enforce_budget must be boolean")
        if type(_configured_usage_capacity) is not bool:
            raise BudgetedProviderError("CONFIG_INVALID", "configured usage capacity must be boolean")
        if type(_dispatch_before_external_call) is not bool:
            raise BudgetedProviderError("CONFIG_INVALID", "ordered external-call dispatch must be boolean")
        if type(request_type) is not BudgetRequestType:
            raise BudgetedProviderError("REQUEST_TYPE_INVALID", "request type must be an owned enum")
        if request_type is BudgetRequestType.DATA_PROVIDER_CALL and not _dispatch_before_external_call:
            raise BudgetedProviderError(
                "DATA_USAGE_OWNER_REQUIRED", "DATA provider calls require the typed source-owner API",
            )
        if _dispatch_before_external_call and request_type is not BudgetRequestType.DATA_PROVIDER_CALL:
            raise BudgetedProviderError(
                "REQUEST_TYPE_INVALID", "ordered provider dispatch is limited to DATA provider calls",
            )
        if output_token_capacity is not None and (
            type(output_token_capacity) is not int or output_token_capacity < 1
        ):
            raise BudgetedProviderError("CONFIG_INVALID", "service output capacity must be positive")
        if input_bytes is not None and (type(input_bytes) is not int or input_bytes < 0):
            raise BudgetedProviderError("INPUT_BYTES_LIMIT", "input byte count must be a non-negative integer")
        if expected_policy_hash is not None and (
            type(expected_policy_hash) is not str or not re.fullmatch(r"[0-9a-f]{64}", expected_policy_hash)
        ):
            raise BudgetedProviderError("BUDGET_POLICY_HASH_INVALID", "expected policy hash is invalid")
        cost = None if worst_case_cost is None else _decimal(worst_case_cost, "worst_case_cost")
        if not isinstance(request_id, str) or not request_id.strip() or not isinstance(payload_hash, str) or not payload_hash.strip():
            raise BudgetedProviderError("REQUEST_INVALID", "request_id and payload_hash are required")
        if not isinstance(output_token_limit, int) or isinstance(output_token_limit, bool):
            raise BudgetedProviderError("OUTPUT_TOKEN_LIMIT", "requested output token limit must be an integer")
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            grant, active, prior = self._verify_integrity(connection, grant_id)
            policy = self._effective_policy_in_transaction(connection, grant)
            product_usage_owner = _product_usage_owner_id(grant)
            if (
                product_usage_owner is not None
                and grant.consumption_policy is ConsumptionPolicy.UNLIMITED
                and policy.owner_id != product_usage_owner
            ):
                connection.rollback()
                raise BudgetedProviderError(
                    "BUDGET_POLICY_OWNER_REQUIRED",
                    "product usage requires a current source-owner policy event",
                )
            if policy.owner_id in {
                _MODEL_USAGE_POLICY_OWNER_ID, _LOCAL_MODEL_USAGE_POLICY_OWNER_ID,
                _DATA_USAGE_POLICY_OWNER_ID,
            }:
                if policy.profile_binding_hash != self._profile_binding_hash():
                    connection.rollback()
                    raise BudgetedProviderError(
                        "BUDGET_POLICY_PROFILE_MISMATCH",
                        "product usage policy belongs to a different profile identity",
                    )
                if expected_policy_hash is None:
                    connection.rollback()
                    raise BudgetedProviderError("BUDGET_POLICY_HASH_REQUIRED", "owner-issued policy hash is required")
                if input_bytes is None:
                    connection.rollback()
                    raise BudgetedProviderError("INPUT_BYTES_REQUIRED", "owner-issued usage requires the prepared input byte count")
            if expected_policy_hash is not None and expected_policy_hash != policy.event_hash:
                connection.rollback()
                raise BudgetedProviderError("BUDGET_POLICY_STALE", "effective usage policy changed")
            if not enforce_budget and grant.kind is not BudgetKind.MODEL:
                connection.rollback()
                raise BudgetedProviderError("BUDGET_KIND_MISMATCH", "usage-only compatibility mode is limited to MODEL")
            if not enforce_budget and _has_test_budget_currency_tag(grant.currency):
                connection.rollback()
                raise BudgetedProviderError(
                    "TEST_BUDGET_ENFORCEMENT_REQUIRED",
                    "dedicated TEST quotas cannot use usage-only mode",
                )
            if output_token_capacity is not None and grant.kind is not BudgetKind.MODEL:
                connection.rollback()
                raise BudgetedProviderError("BUDGET_KIND_MISMATCH", "output capacity is limited to MODEL")
            if _configured_usage_capacity and (
                grant.kind is not BudgetKind.MODEL
                or grant.currency != "USER_MODEL_CALL_UNITS"
                or policy.owner_id != _MODEL_USAGE_POLICY_OWNER_ID
            ):
                connection.rollback()
                raise BudgetedProviderError(
                    "MODEL_CAPACITY_OVERRIDE_FORBIDDEN",
                    "configured service capacity requires a current MODEL policy event",
                )
            if not active:
                connection.rollback()
                raise BudgetedProviderError("GRANT_REVOKED", "budget grant is revoked")
            bound_input_bytes = 0 if input_bytes is None else input_bytes
            if bound_input_bytes > policy.max_input_bytes:
                connection.rollback()
                raise BudgetedProviderError("INPUT_BYTES_LIMIT", "request payload exceeded the current policy byte limit")
            capacity = policy.max_output_tokens
            if output_token_capacity is not None:
                capacity = min(capacity, output_token_capacity)
            if output_token_capacity is not None and grant.kind is not BudgetKind.MODEL:
                connection.rollback()
                raise BudgetedProviderError("BUDGET_KIND_MISMATCH", "output capacity is limited to MODEL")
            if request_type is BudgetRequestType.MODEL_COMPLETION:
                if output_token_limit < 1 or output_token_limit > capacity:
                    connection.rollback()
                    raise BudgetedProviderError("OUTPUT_TOKEN_LIMIT", "requested output token limit exceeds the current policy")
            elif request_type is BudgetRequestType.DATA_PROVIDER_CALL:
                if (
                    grant.kind is not BudgetKind.DATA
                    or policy.owner_id != _DATA_USAGE_POLICY_OWNER_ID
                    or output_token_limit != 0
                ):
                    connection.rollback()
                    raise BudgetedProviderError(
                        "REQUEST_TYPE_INVALID", "DATA provider calls require an owned DATA grant and no output allowance",
                    )
            elif grant.kind is not BudgetKind.MODEL or output_token_limit != 0:
                connection.rollback()
                raise BudgetedProviderError("REQUEST_TYPE_INVALID", "input-token counts require a MODEL grant and no generated output allowance")
            existing = connection.execute(
                "SELECT * FROM budget_reservations WHERE grant_id = ? AND request_id = ?",
                (grant_id, request_id),
            ).fetchone()
            if existing is not None:
                reservation = self._reservation(existing)
                if (
                    reservation.payload_hash != payload_hash
                    or reservation.request_type is not request_type
                    or reservation.output_token_limit != output_token_limit
                    or reservation.policy_event_hash != policy.event_hash
                    or reservation.input_bytes != bound_input_bytes
                ):
                    connection.rollback()
                    raise BudgetedProviderError("IDEMPOTENCY_CONFLICT", "request_id was already used for different content or request type")
                if request_type is BudgetRequestType.DATA_PROVIDER_CALL:
                    connection.rollback()
                    raise BudgetedProviderError(
                        "DATA_REQUEST_REPLAY", "an existing DATA reservation cannot dispatch another provider call",
                    )
                connection.commit()
                return reservation
            if policy.consumption_policy is ConsumptionPolicy.LIMITED and cost is None:
                connection.rollback()
                raise BudgetedProviderError(
                    "COST_UNKNOWN",
                    "limited grants require a known request cost to preserve ledger integrity",
                )
            if (
                policy.consumption_policy is ConsumptionPolicy.LIMITED
                and cost is not None and cost > grant.max_request_cost
            ):
                connection.rollback()
                raise BudgetedProviderError("REQUEST_COST_LIMIT", "worst-case cost exceeds the per-request limit")
            reserved = _exact_sum([
                _decimal(row["reserved_cost"], "reserved_cost")
                for row in prior if row["reserved_cost"] is not None
            ])
            if policy.consumption_policy is ConsumptionPolicy.LIMITED and len(prior) >= grant.max_calls:
                connection.rollback()
                raise BudgetedProviderError("CALL_LIMIT_EXHAUSTED", "model call limit is exhausted")
            if (
                policy.consumption_policy is ConsumptionPolicy.LIMITED
                and _exact_sum((reserved, cost)) > grant.total_limit
            ):
                connection.rollback()
                raise BudgetedProviderError("BUDGET_EXHAUSTED", "model cost budget is exhausted")
            now = datetime.now(timezone.utc).isoformat()
            values = {
                "grant_id": grant_id,
                "request_id": request_id,
                "payload_hash": payload_hash,
                "reserved_cost": (
                    _canonical_decimal(cost)
                    if policy.consumption_policy is ConsumptionPolicy.LIMITED and cost is not None
                    else None
                ),
                "output_token_limit": output_token_limit,
                "status": (
                    ReservationStatus.DISPATCHED.value
                    if _dispatch_before_external_call else ReservationStatus.RESERVED.value
                ),
                "output": None,
                "output_tokens": None,
                "error_code": None,
                "created_at": now,
                "updated_at": now,
                "request_type": request_type.value,
                "input_tokens": None,
                "cost_status": "UNKNOWN",
                "actual_cost": None,
                "actual_cost_currency": None,
                "input_bytes": bound_input_bytes,
                "policy_event_hash": policy.event_hash,
                "historical_hash_version": 3,
            }
            row_hash = self._reservation_hash_for_version(values)
            connection.execute(
                "INSERT INTO budget_reservations "
                "(grant_id, request_id, payload_hash, reserved_cost, output_token_limit, status, output, output_tokens, error_code, created_at, updated_at, row_hash, request_type, input_tokens, cost_status, actual_cost, actual_cost_currency, input_bytes, policy_event_hash, historical_hash_version) "
                "VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, NULL, ?, ?, ?, ?, NULL, 'UNKNOWN', NULL, NULL, ?, ?, 3)",
                (
                    grant_id, request_id, payload_hash, values["reserved_cost"], output_token_limit,
                    values["status"], now, now, row_hash, request_type.value,
                    bound_input_bytes, policy.event_hash,
                ),
            )
            self._refresh_grant_integrity(connection, grant_id)
            row = connection.execute(
                "SELECT * FROM budget_reservations WHERE grant_id = ? AND request_id = ?", (grant_id, request_id)
            ).fetchone()
            connection.commit()
            return self._reservation(row, newly_created=True)

    @profile_store_sqlite_commit
    def reserve_data_provider_call(
        self,
        grant_id: str,
        grant_version: int,
        account_id: str,
        request_id: str,
        *,
        request_identity: Mapping[str, Any],
        expected_policy_hash: str,
        max_input_bytes: int = DEFAULT_MAX_INPUT_BYTES,
    ) -> Reservation:
        """Record one preflighted provider fetch before external source I/O.

        The source/rights owner must call this only after it admits the exact
        provider, current entitlement, and request. The canonical request is
        hashed and byte-counted but never stored in the usage ledger.
        """
        if type(expected_policy_hash) is not str or not re.fullmatch(r"[0-9a-f]{64}", expected_policy_hash):
            raise BudgetedProviderError("BUDGET_POLICY_HASH_REQUIRED", "current DATA policy hash is required")
        if not isinstance(request_identity, Mapping) or not request_identity:
            raise BudgetedProviderError("REQUEST_INVALID", "DATA request identity must be a non-empty mapping")
        try:
            canonical_identity = json.dumps(
                dict(request_identity), ensure_ascii=False, sort_keys=True,
                separators=(",", ":"), allow_nan=False,
            )
        except (TypeError, ValueError) as exc:
            raise BudgetedProviderError("REQUEST_INVALID", "DATA request identity is not canonical JSON") from exc
        payload_bytes = canonical_identity.encode("utf-8")
        policy = self.effective_policy(grant_id)
        if (
            policy.kind is not BudgetKind.DATA
            or policy.owner_id != _DATA_USAGE_POLICY_OWNER_ID
            or policy.consumption_policy is not ConsumptionPolicy.UNLIMITED
            or policy.grant_version != grant_version
            or policy.account_id != account_id
        ):
            raise BudgetedProviderError(
                "BUDGET_POLICY_OWNER_REQUIRED", "DATA provider calls require the current bound source-owner policy",
            )
        if policy.event_hash != expected_policy_hash:
            raise BudgetedProviderError("BUDGET_POLICY_STALE", "DATA usage policy changed after source preflight")
        if type(max_input_bytes) is not int or max_input_bytes != policy.max_input_bytes:
            raise BudgetedProviderError("BUDGET_POLICY_STALE", "DATA request capacity changed after source preflight")
        return self.reserve(
            grant_id,
            request_id,
            hashlib.sha256(payload_bytes).hexdigest(),
            None,
            0,
            request_type=BudgetRequestType.DATA_PROVIDER_CALL,
            input_bytes=len(payload_bytes),
            expected_policy_hash=expected_policy_hash,
            _dispatch_before_external_call=True,
        )

    @profile_store_sqlite_commit
    def finish_success(
        self, grant_id: str, request_id: str, content: str, output_tokens: int,
        *, input_tokens: int | None = None,
    ) -> Reservation:
        return self._finish(
            grant_id, request_id, ReservationStatus.SUCCEEDED, content, output_tokens, None,
            input_tokens=input_tokens, expected_type=BudgetRequestType.MODEL_COMPLETION,
        )

    @profile_store_sqlite_commit
    def finish_input_token_count_success(
        self, grant_id: str, request_id: str, input_tokens: int,
    ) -> Reservation:
        return self._finish(
            grant_id, request_id, ReservationStatus.SUCCEEDED, None, None, None,
            input_tokens=input_tokens, expected_type=BudgetRequestType.RESPONSES_INPUT_TOKEN_COUNT,
        )

    @profile_store_sqlite_commit
    def finish_data_call_success(self, grant_id: str, request_id: str) -> Reservation:
        """Settle a successful source fetch without retaining provider output."""
        return self._finish(
            grant_id, request_id, ReservationStatus.SUCCEEDED, None, None, None,
            input_tokens=None, expected_type=BudgetRequestType.DATA_PROVIDER_CALL,
        )

    @profile_store_sqlite_commit
    def finish_failure(self, grant_id: str, request_id: str, code: str, *, indeterminate: bool) -> Reservation:
        status = ReservationStatus.INDETERMINATE if indeterminate else ReservationStatus.FAILED
        return self._finish(grant_id, request_id, status, None, None, code, input_tokens=None)

    @profile_store_sqlite_commit
    def mark_dispatched(self, grant_id: str, request_id: str) -> Reservation:
        """Establish an ordered send point while the grant is still active."""
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            grant, active, _rows = self._verify_integrity(connection, grant_id)
            if not active:
                connection.rollback()
                raise BudgetedProviderError("GRANT_REVOKED", "budget grant is revoked")
            current = connection.execute(
                "SELECT * FROM budget_reservations WHERE grant_id=? AND request_id=?", (grant_id, request_id)
            ).fetchone()
            if current is None:
                connection.rollback()
                raise BudgetedProviderError("RESERVATION_NOT_FOUND", "request has no reservation")
            if current["status"] is not None and current["status"] != ReservationStatus.RESERVED.value:
                connection.commit()
                return self._reservation(current)
            updated_at = datetime.now(timezone.utc).isoformat()
            values = dict(current)
            policy = self._effective_policy_in_transaction(connection, grant)
            if current["policy_event_hash"] != policy.event_hash:
                values.update(
                    status=ReservationStatus.FAILED.value,
                    error_code="BUDGET_POLICY_STALE",
                    updated_at=updated_at,
                )
                row_hash = self._reservation_hash_for_version(values)
                connection.execute(
                    "UPDATE budget_reservations SET status=?, error_code=?, updated_at=?, row_hash=? "
                    "WHERE grant_id=? AND request_id=?",
                    (ReservationStatus.FAILED.value, "BUDGET_POLICY_STALE", updated_at, row_hash, grant_id, request_id),
                )
                self._refresh_grant_integrity(connection, grant_id)
                failed = connection.execute(
                    "SELECT * FROM budget_reservations WHERE grant_id=? AND request_id=?", (grant_id, request_id),
                ).fetchone()
                connection.commit()
                return self._reservation(failed)
            values.update(status=ReservationStatus.DISPATCHED.value, updated_at=updated_at)
            row_hash = self._reservation_hash_for_version(values)
            connection.execute(
                "UPDATE budget_reservations SET status=?, updated_at=?, row_hash=? WHERE grant_id=? AND request_id=?",
                (ReservationStatus.DISPATCHED.value, updated_at, row_hash, grant_id, request_id),
            )
            self._refresh_grant_integrity(connection, grant_id)
            updated = connection.execute(
                "SELECT * FROM budget_reservations WHERE grant_id=? AND request_id=?", (grant_id, request_id)
            ).fetchone()
            connection.commit()
            return self._reservation(updated)

    @profile_store_sqlite_commit
    def fail_reserved(self, grant_id: str, request_id: str, code: str) -> Reservation:
        """Seal a known pre-dispatch failure while retaining its reservation."""
        if not isinstance(code, str) or not code:
            raise BudgetedProviderError("RESPONSE_INVALID", "failed reservation requires an error code")
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            _grant, _active, _rows = self._verify_integrity(connection, grant_id)
            current = connection.execute(
                "SELECT * FROM budget_reservations WHERE grant_id=? AND request_id=?", (grant_id, request_id)
            ).fetchone()
            if current is None:
                connection.rollback()
                raise BudgetedProviderError("RESERVATION_NOT_FOUND", "request has no reservation")
            if current["status"] != ReservationStatus.RESERVED.value:
                connection.commit()
                return self._reservation(current)
            updated_at = datetime.now(timezone.utc).isoformat()
            values = dict(current)
            values.update(
                status=ReservationStatus.FAILED.value,
                output=None,
                output_tokens=None,
                input_tokens=None,
                error_code=code,
                updated_at=updated_at,
            )
            values["row_hash"] = self._reservation_hash_for_version(values)
            connection.execute(
                "UPDATE budget_reservations SET status=?, output=NULL, output_tokens=NULL, input_tokens=NULL, error_code=?, updated_at=?, row_hash=? "
                "WHERE grant_id=? AND request_id=?",
                (ReservationStatus.FAILED.value, code, updated_at, values["row_hash"], grant_id, request_id),
            )
            self._refresh_grant_integrity(connection, grant_id)
            connection.commit()
            return self._reservation(values)

    @profile_store_sqlite_commit
    def seal_incomplete_reservations(self, grant_id: str) -> tuple[Reservation, ...]:
        """Fail closed incomplete work without refunding or retrying it.

        This explicit fencing operation does not prove that an older process is
        dead.  A caller that already committed ``DISPATCHED`` may still be in
        flight, so its result is classified as unknown and its full worst-case
        reservation remains charged.  A ``RESERVED`` row has not crossed the
        ordered dispatch point and is sealed as a pre-dispatch interruption.
        """
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            _grant, _active, rows = self._verify_integrity(connection, grant_id)
            incomplete = [
                row for row in rows
                if row["status"] in {ReservationStatus.RESERVED.value, ReservationStatus.DISPATCHED.value}
            ]
            if not incomplete:
                connection.commit()
                return ()
            updated_at = datetime.now(timezone.utc).isoformat()
            sealed_values = []
            for row in incomplete:
                status, error_code = (
                    (ReservationStatus.FAILED, "INTERRUPTED_BEFORE_DISPATCH")
                    if row["status"] == ReservationStatus.RESERVED.value
                    else (ReservationStatus.INDETERMINATE, "DISPATCH_RESULT_UNKNOWN_AFTER_RESTART")
                )
                values = dict(row)
                values.update(
                    status=status.value,
                    output=None,
                    output_tokens=None,
                    input_tokens=None,
                    error_code=error_code,
                    updated_at=updated_at,
                )
                values["row_hash"] = self._reservation_hash_for_version(values)
                connection.execute(
                    "UPDATE budget_reservations SET status=?, output=NULL, output_tokens=NULL, input_tokens=NULL, error_code=?, "
                    "updated_at=?, row_hash=? WHERE grant_id=? AND request_id=?",
                    (
                        status.value,
                        error_code,
                        updated_at,
                        values["row_hash"],
                        grant_id,
                        row["request_id"],
                    ),
                )
                sealed_values.append(values)
            self._refresh_grant_integrity(connection, grant_id)
            connection.commit()
            return tuple(
                self._reservation(row)
                for row in sorted(sealed_values, key=lambda value: value["request_id"])
            )

    @profile_store_sqlite_commit
    def _finish(
        self, grant_id: str, request_id: str, status: ReservationStatus,
        output: str | None, output_tokens: int | None, error_code: str | None,
        *, input_tokens: int | None, expected_type: BudgetRequestType | None = None,
    ) -> Reservation:
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            _grant, active, _rows = self._verify_integrity(connection, grant_id)
            current = connection.execute(
                "SELECT * FROM budget_reservations WHERE grant_id = ? AND request_id = ?", (grant_id, request_id)
            ).fetchone()
            if current is None:
                connection.rollback()
                raise BudgetedProviderError("RESERVATION_NOT_FOUND", "request has no reservation")
            if not active and current["status"] != ReservationStatus.DISPATCHED.value:
                connection.rollback()
                raise BudgetedProviderError("GRANT_REVOKED", "budget grant is revoked")
            try:
                current_type = BudgetRequestType(current["request_type"])
            except (TypeError, ValueError):
                connection.rollback()
                raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "reservation request type is invalid") from None
            if expected_type is not None and current_type is not expected_type:
                connection.rollback()
                raise BudgetedProviderError("RESERVATION_TYPE_MISMATCH", "settlement does not match the reserved request type")
            if current["status"] == ReservationStatus.RESERVED.value:
                connection.rollback()
                raise BudgetedProviderError("RESERVATION_NOT_DISPATCHED", "completion has no ordered dispatch point")
            if current["status"] != ReservationStatus.DISPATCHED.value:
                connection.commit()
                return self._reservation(current)
            if status is ReservationStatus.SUCCEEDED:
                if current_type is BudgetRequestType.MODEL_COMPLETION:
                    if current["historical_hash_version"] == 0:
                        input_tokens = None
                    if (not isinstance(output, str) or not output.strip()
                            or input_tokens is not None and (type(input_tokens) is not int
                                                             or not 0 <= input_tokens < 2**63)):
                        connection.rollback()
                        raise BudgetedProviderError("RESPONSE_INVALID", "successful completion requires text and optional non-negative input tokens")
                    if not isinstance(output_tokens, int) or isinstance(output_tokens, bool) or not 0 <= output_tokens <= current["output_token_limit"]:
                        connection.rollback()
                        raise BudgetedProviderError("OUTPUT_TOKEN_LIMIT_EXCEEDED", "successful completion has invalid output tokens")
                elif current_type is BudgetRequestType.RESPONSES_INPUT_TOKEN_COUNT:
                    if (
                        output is not None or output_tokens is not None or type(input_tokens) is not int
                        or input_tokens < 0 or current["output_token_limit"] != 0
                    ):
                        connection.rollback()
                        raise BudgetedProviderError("INPUT_TOKEN_COUNT_INVALID", "successful count settlement requires a non-negative count and no generated output")
                elif current_type is BudgetRequestType.DATA_PROVIDER_CALL:
                    if output is not None or output_tokens is not None or input_tokens is not None:
                        connection.rollback()
                        raise BudgetedProviderError(
                            "DATA_SETTLEMENT_INVALID", "DATA success records cannot retain source payload or token output",
                        )
                if error_code is not None:
                    connection.rollback()
                    raise BudgetedProviderError("RESPONSE_INVALID", "successful reservation cannot carry an error")
            elif not isinstance(error_code, str) or not error_code:
                connection.rollback()
                raise BudgetedProviderError("RESPONSE_INVALID", "failed completion requires an error code")
            updated_at = datetime.now(timezone.utc).isoformat()
            values = dict(current)
            values.update(
                status=status.value, output=output, output_tokens=output_tokens,
                input_tokens=input_tokens, error_code=error_code, updated_at=updated_at,
            )
            row_hash = self._reservation_hash_for_version(values)
            connection.execute(
                "UPDATE budget_reservations SET status=?, output=?, output_tokens=?, input_tokens=?, error_code=?, updated_at=? "
                ", row_hash=? WHERE grant_id=? AND request_id=?",
                (status.value, output, output_tokens, input_tokens, error_code, updated_at, row_hash, grant_id, request_id),
            )
            self._refresh_grant_integrity(connection, grant_id)
            updated = connection.execute(
                "SELECT * FROM budget_reservations WHERE grant_id = ? AND request_id = ?", (grant_id, request_id)
            ).fetchone()
            connection.commit()
            return self._reservation(updated)

    @profile_store_sqlite_operation
    def state(self, grant_id: str) -> BudgetState:
        with closing(self._connect()) as connection:
            connection.execute("BEGIN")
            grant, active, rows = self._verify_integrity(connection, grant_id)
            policy = self._effective_policy_in_transaction(connection, grant)
            owner_required = _product_usage_owner_id(grant)
            established = (
                owner_required is None
                or (
                    policy.owner_id == owner_required
                    and policy.profile_binding_hash == self._profile_binding_hash()
                )
                or grant.consumption_policy is ConsumptionPolicy.LIMITED
            )
            reserved = _exact_sum([
                _decimal(row["reserved_cost"], "reserved_cost")
                for row in rows if row["reserved_cost"] is not None
            ])
            unlimited = established and policy.consumption_policy is ConsumptionPolicy.UNLIMITED
            state = BudgetState(
                grant_id=grant_id,
                kind=grant.kind,
                consumption_policy=policy.consumption_policy if established else None,
                total_limit=None if unlimited or not established else grant.total_limit,
                reserved_cost=reserved,
                remaining_cost=(
                    None if unlimited or not established or grant.total_limit is None
                    else max(Decimal("0"), _exact_subtract(grant.total_limit, reserved))
                ),
                used_calls=len(rows),
                remaining_calls=(
                    None if unlimited or not established or grant.max_calls is None
                    else max(0, grant.max_calls - len(rows))
                ),
                unknown_cost_calls=sum(1 for row in rows if row["actual_cost"] is None),
                active=active,
                historical_consumption_policy=grant.consumption_policy,
                effective_policy_hash=policy.event_hash,
                effective_policy_owner=policy.owner_id,
                max_input_bytes=policy.max_input_bytes,
                max_output_tokens=policy.max_output_tokens,
                effective_policy_established=established,
            )
            connection.commit()
            return state

    @profile_store_sqlite_operation
    def read_data_usage_status(
        self, grant_id: str, *, grant_version: int, account_id: str,
        expected_policy_hash: str | None = None,
        expected_source_config_hash: str | None = None,
    ) -> BudgetUsageStatus:
        """Read verified DATA usage without issuing policy or invoking a source."""
        if type(grant_version) is not int or grant_version < 1 or type(account_id) is not str or not account_id:
            raise BudgetedProviderError("GRANT_BINDING_MISMATCH", "DATA grant identity is invalid")
        for value, code in (
            (expected_policy_hash, "BUDGET_POLICY_HASH_INVALID"),
            (expected_source_config_hash, "BUDGET_POLICY_HASH_INVALID"),
        ):
            if value is not None and (type(value) is not str or not re.fullmatch(r"[0-9a-f]{64}", value)):
                raise BudgetedProviderError(code, "DATA usage binding hash is invalid")
        with closing(self._connect()) as connection:
            connection.execute("BEGIN")
            grant, active, rows = self._verify_integrity(connection, grant_id)
            policy = self._effective_policy_in_transaction(connection, grant)
            if (
                grant.kind is not BudgetKind.DATA
                or grant.currency != "DATA_SOURCE_CALL_UNITS"
                or grant.grant_version != grant_version
                or grant.account_id != account_id
            ):
                connection.rollback()
                raise BudgetedProviderError("GRANT_BINDING_MISMATCH", "DATA usage grant identity changed")
            if (
                policy.owner_id != _DATA_USAGE_POLICY_OWNER_ID
                or policy.consumption_policy is not ConsumptionPolicy.UNLIMITED
                or policy.profile_binding_hash != self._profile_binding_hash()
            ):
                connection.rollback()
                raise BudgetedProviderError("BUDGET_POLICY_OWNER_REQUIRED", "DATA usage has no current owner policy")
            if (
                expected_policy_hash is not None and policy.event_hash != expected_policy_hash
                or expected_source_config_hash is not None and policy.source_config_hash != expected_source_config_hash
            ):
                connection.rollback()
                raise BudgetedProviderError("BUDGET_POLICY_STALE", "DATA usage owner binding changed")
            statuses = {status.value: 0 for status in ReservationStatus}
            for row in rows:
                statuses[row["status"]] += 1
            known_costs = [
                _decimal(row["actual_cost"], "actual_cost")
                for row in rows if row["actual_cost"] is not None
            ]
            currencies = {row["actual_cost_currency"] for row in rows if row["actual_cost"] is not None}
            if len(currencies) > 1:
                connection.rollback()
                raise BudgetedProviderError("BUDGET_INTEGRITY_ERROR", "DATA usage has mixed actual-cost currencies")
            snapshot = BudgetUsageStatus(
                grant.grant_id, grant.grant_version, grant.account_id, grant.kind, grant.currency,
                "REVOKED" if not active else "TRACKING", active, policy.consumption_policy,
                policy.owner_id, policy.event_hash, policy.source_config_hash,
                policy.max_input_bytes, policy.max_output_tokens,
                len(rows), None, None, statuses[ReservationStatus.RESERVED.value],
                statuses[ReservationStatus.DISPATCHED.value], statuses[ReservationStatus.SUCCEEDED.value],
                statuses[ReservationStatus.FAILED.value], statuses[ReservationStatus.INDETERMINATE.value],
                sum(1 for row in rows if row["actual_cost"] is None),
                _exact_sum(known_costs) if known_costs else None,
                next(iter(currencies)) if currencies else None,
            )
            connection.commit()
            return snapshot

    @profile_store_sqlite_operation
    def reservation(self, grant_id: str, request_id: str) -> Reservation:
        with closing(self._connect()) as connection:
            connection.execute("BEGIN")
            _grant, _active, _rows = self._verify_integrity(connection, grant_id)
            row = connection.execute(
                "SELECT * FROM budget_reservations WHERE grant_id = ? AND request_id = ?",
                (grant_id, request_id),
            ).fetchone()
            if row is None:
                connection.rollback()
                raise BudgetedProviderError("RESERVATION_NOT_FOUND", "request has no reservation")
            reservation = self._reservation(row)
            connection.commit()
            return reservation

    @profile_store_sqlite_operation
    def has_recorded_request_prefix(self, grant_id: str, prefix: str, *, successful: bool | None = None) -> bool:
        """Read verified history without exposing outputs or creating a request."""
        if not isinstance(prefix, str) or not prefix:
            raise BudgetedProviderError("REQUEST_INVALID", "request prefix is required")
        if successful is not None and type(successful) is not bool:
            raise BudgetedProviderError("REQUEST_INVALID", "success filter must be boolean")
        with closing(self._connect()) as connection:
            connection.execute("BEGIN")
            _grant, _active, rows = self._verify_integrity(connection, grant_id)
            found = any(row["request_id"].startswith(prefix) and
                        (successful is None or (row["status"] == ReservationStatus.SUCCEEDED.value) == successful)
                        for row in rows)
            connection.commit()
            return found


class _RejectRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ANN001
        return None


class _RequestCancelled(OSError):
    pass


_DIRECT_DNS_RESOLVER_LIMIT = 4
_DIRECT_DNS_RESOLVER_SLOTS = threading.BoundedSemaphore(_DIRECT_DNS_RESOLVER_LIMIT)


def _cancel_signal_is_set(signal: Any) -> bool:
    if signal is None:
        return False
    try:
        checker = getattr(signal, "is_set", None)
        if callable(checker):
            return checker() is True
        if callable(signal):
            return signal() is True
    except Exception:
        return True
    return True


def _cancel_signal_code(signal: Any, default: str = "REQUEST_CANCELLED") -> str:
    code = getattr(signal, "code", None)
    return code if type(code) is str and _PRE_DISPATCH_GUARD_CODE.fullmatch(code) else default


def _default_opener(request: Request, *, timeout: float, cancel_signal: Any = None):
    """Open one direct HTTP(S) request under a total transport deadline.

    urllib's default proxy bypass and socket timeout are both unsuitable here:
    environment proxies can observe loopback secrets, while a peer can keep an
    idle timeout alive by dripping response headers. DNS runs in a bounded set
    of daemon workers; only the waiting caller may open a connection. The
    watchdog closes the active TCP/TLS socket when the total deadline expires.
    """
    parsed = urlparse(request.full_url)
    connection_type = HTTPSConnection if parsed.scheme == "https" else HTTPConnection
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    connection = connection_type(parsed.hostname, port, timeout=timeout)
    deadline = monotonic() + timeout
    expired = threading.Event()
    cancelled = threading.Event()
    stopped = threading.Event()
    socket_lock = threading.RLock()
    resolver_slots = _DIRECT_DNS_RESOLVER_SLOTS
    active_response: list[Any] = []

    def ensure_transport_active() -> None:
        if cancelled.is_set() or _cancel_signal_is_set(cancel_signal):
            cancelled.set()
            raise _RequestCancelled("provider request was cancelled")
        if expired.is_set() or monotonic() >= deadline:
            expired.set()
            raise TimeoutError("provider transport deadline exceeded")

    def abort(reason: str) -> None:
        with socket_lock:
            if stopped.is_set():
                return
            if reason == "TIMEOUT":
                expired.set()
            else:
                cancelled.set()
            sockets = [connection.sock]
        if active_response:
            try:
                sockets.append(active_response[0].fp.raw._sock)
            except (AttributeError, OSError):
                pass
        for sock in dict.fromkeys(item for item in sockets if item is not None):
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass
        connection.close()

    timer = threading.Timer(timeout, abort, args=("TIMEOUT",))
    timer.daemon = True
    timer.start()
    watcher = None
    if cancel_signal is not None:
        def watch_cancel() -> None:
            while not stopped.wait(0.025):
                if _cancel_signal_is_set(cancel_signal):
                    abort("CANCELLED")
                    return

        watcher = threading.Thread(target=watch_cancel, name="aqn-counter-cancel-watch", daemon=True)
        watcher.start()

    def resolve_addresses() -> list[tuple[Any, ...]]:
        while True:
            ensure_transport_active()
            remaining = deadline - monotonic()
            if remaining <= 0:
                expired.set()
                raise TimeoutError("provider transport deadline exceeded")
            if resolver_slots.acquire(timeout=min(remaining, 0.025)):
                break

        try:
            ensure_transport_active()
        except BaseException:
            resolver_slots.release()
            raise

        completed = threading.Event()
        result: list[Any] = []

        def resolve() -> None:
            try:
                result.append(socket.getaddrinfo(
                    parsed.hostname,
                    port,
                    type=socket.SOCK_STREAM,
                    proto=socket.IPPROTO_TCP,
                ))
            except BaseException as exc:
                result.append(exc)
            finally:
                resolver_slots.release()
                completed.set()

        resolver = threading.Thread(
            target=resolve,
            name="aqn-direct-dns-resolver",
            daemon=True,
        )
        try:
            resolver.start()
        except BaseException:
            resolver_slots.release()
            raise

        while not completed.is_set():
            ensure_transport_active()
            remaining = deadline - monotonic()
            if remaining <= 0:
                expired.set()
                raise TimeoutError("provider transport deadline exceeded")
            completed.wait(min(remaining, 0.025))
        ensure_transport_active()
        value = result[0]
        if isinstance(value, BaseException):
            raise value
        if not value:
            raise socket.gaierror("DNS resolver returned no stream addresses")
        return value

    def connect_resolved() -> None:
        if connection.sock is not None:
            return
        addresses = resolve_addresses()
        connected_socket = None
        last_error: OSError | None = None
        for family, socktype, proto, _canonname, sockaddr in addresses:
            ensure_transport_active()
            candidate = None
            try:
                candidate = socket.socket(family, socktype, proto)
                with socket_lock:
                    ensure_transport_active()
                    remaining = deadline - monotonic()
                    if remaining <= 0:
                        expired.set()
                        raise TimeoutError("provider transport deadline exceeded")
                    candidate.settimeout(remaining)
                    if connection.source_address:
                        candidate.bind(connection.source_address)
                    # Publish before connect so the deadline/cancel watchdog can
                    # close a socket while connect() is in progress.
                    connection.sock = candidate
                candidate.connect(sockaddr)
                ensure_transport_active()
                connected_socket = candidate
                break
            except OSError as exc:
                if candidate is not None:
                    with socket_lock:
                        if connection.sock is candidate:
                            connection.sock = None
                    candidate.close()
                last_error = exc
                ensure_transport_active()
        if connected_socket is None:
            if last_error is not None:
                raise last_error
            raise socket.gaierror("DNS resolver returned no usable stream address")

        if isinstance(connection, HTTPSConnection):
            wrapped_socket = None
            try:
                wrapped_socket = connection._context.wrap_socket(
                    connected_socket,
                    server_hostname=connection._tunnel_host or connection.host,
                    do_handshake_on_connect=False,
                )
                with socket_lock:
                    ensure_transport_active()
                    wrapped_socket.settimeout(max(0.001, deadline - monotonic()))
                    # wrap_socket transfers the fd out of connected_socket.
                    # Publish the TLS socket before a potentially blocking
                    # handshake so cancellation can still close the real fd.
                    connection.sock = wrapped_socket
                wrapped_socket.do_handshake()
                ensure_transport_active()
            except BaseException:
                if wrapped_socket is not None:
                    wrapped_socket.close()
                connected_socket.close()
                raise
        ensure_transport_active()

    connection.connect = connect_resolved
    original_send = connection.send

    def guarded_send(data: Any) -> None:
        ensure_transport_active()
        if connection.sock is None:
            connection.connect()
        ensure_transport_active()
        original_send(data)

    connection.send = guarded_send

    target = parsed.path or "/"
    if parsed.query:
        target += "?" + parsed.query
    headers = dict(request.header_items())
    try:
        ensure_transport_active()
        connection.request(request.get_method(), target, body=request.data, headers=headers)
        response = connection.getresponse()
        active_response.append(response)
        wrapped = _DirectDeadlineResponse(
            response, connection, timer, expired, cancelled, stopped, deadline, request.full_url,
        )
        if 300 <= response.status:
            raise HTTPError(request.full_url, response.status, response.reason, response.headers, wrapped)
        return wrapped
    except HTTPError:
        raise
    except HTTPException as exc:
        timer.cancel()
        stopped.set()
        connection.close()
        if cancelled.is_set():
            raise _RequestCancelled("provider request was cancelled") from exc
        if expired.is_set():
            raise TimeoutError("provider transport deadline exceeded") from exc
        raise URLError(exc) from exc
    except BaseException as exc:
        timer.cancel()
        stopped.set()
        connection.close()
        if cancelled.is_set():
            raise _RequestCancelled("provider request was cancelled") from exc
        if expired.is_set():
            raise TimeoutError("provider transport deadline exceeded") from exc
        raise


class _DirectDeadlineResponse:
    def __init__(
        self,
        response: Any,
        connection: Any,
        timer: Any,
        expired: threading.Event,
        cancelled: threading.Event,
        stopped: threading.Event,
        deadline: float,
        url: str,
    ):
        self._response = response
        self._connection = connection
        self._timer = timer
        self._expired = expired
        self._cancelled = cancelled
        self._stopped = stopped
        self._deadline = deadline
        self._url = url
        self.headers = response.headers
        self.status = getattr(response, "status", None)

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        self.close()
        return False

    def geturl(self) -> str:
        return self._url

    def read1(self, size: int = -1) -> bytes:
        remaining = self._deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError("provider transport deadline exceeded")
        try:
            response_socket = self._response.fp.raw._sock
            response_socket.settimeout(remaining)
        except (AttributeError, OSError):
            # The watchdog remains authoritative when a response wrapper does
            # not expose its socket.  CPython's HTTPResponse does expose it.
            pass
        try:
            value = self._response.read1(size)
        except BaseException as exc:
            if self._cancelled.is_set():
                raise _RequestCancelled("provider request was cancelled") from exc
            if self._expired.is_set():
                raise TimeoutError("provider transport deadline exceeded") from exc
            raise
        if self._cancelled.is_set():
            raise _RequestCancelled("provider request was cancelled")
        if self._expired.is_set():
            raise TimeoutError("provider transport deadline exceeded")
        return value

    def close(self) -> None:
        self._stopped.set()
        self._timer.cancel()
        try:
            self._response.close()
        finally:
            self._connection.close()


class _IncompleteResponseError(OSError):
    pass


def _read_bounded_response(response: Any, max_bytes: int, deadline: float) -> bytes:
    """Read one response under a wall-clock deadline and prove framing completion."""
    if hasattr(response, "read1"):
        blocks: list[bytes] = []
        total = 0
        while True:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError("response deadline exceeded")
            block = response.read1(min(64 * 1024, max_bytes + 1 - total))
            if not block:
                break
            blocks.append(block)
            total += len(block)
            if total > max_bytes:
                break
        raw = b"".join(blocks)
    else:
        raw = response.read(max_bytes + 1)
        if monotonic() > deadline:
            raise TimeoutError("response deadline exceeded")
    headers = getattr(response, "headers", None)
    if headers is not None and hasattr(headers, "get_all"):
        content_lengths = headers.get_all("Content-Length") or []
        transfer_encodings = headers.get_all("Transfer-Encoding") or []
        if len(content_lengths) > 1:
            raise _IncompleteResponseError("response has multiple Content-Length fields")
        if content_lengths and transfer_encodings:
            raise _IncompleteResponseError("response framing has both Content-Length and Transfer-Encoding")
        if transfer_encodings and (
            len(transfer_encodings) != 1 or transfer_encodings[0].strip().casefold() != "chunked"
        ):
            raise _IncompleteResponseError("response Transfer-Encoding is unsupported or ambiguous")
    content_length = headers.get("Content-Length") if headers is not None else None
    if content_length is not None:
        try:
            expected = int(content_length)
        except (TypeError, ValueError) as exc:
            raise _IncompleteResponseError("response Content-Length is invalid") from exc
        if expected < 0 or (len(raw) <= max_bytes and len(raw) != expected):
            raise _IncompleteResponseError("response body is not complete")
    return raw


def _json_no_duplicate_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _responses_text_format(value: Mapping[str, Any]) -> dict[str, Any]:
    """Convert only the team's supported Chat JSON-schema shape for Responses."""
    if set(value) != {"type", "json_schema"} or value.get("type") != "json_schema":
        raise BudgetedProviderError(
            "RESPONSE_FORMAT_CONVERSION_UNSUPPORTED",
            "Responses route requires the supported Chat JSON-schema response format",
        )
    nested = value.get("json_schema")
    if not isinstance(nested, Mapping) or set(nested) not in (
        {"name", "schema", "strict"}, {"name", "schema", "strict", "description"},
    ):
        raise BudgetedProviderError(
            "RESPONSE_FORMAT_CONVERSION_UNSUPPORTED",
            "Responses route received an unsupported JSON-schema structure",
        )
    name = nested.get("name")
    strict = nested.get("strict")
    if (not isinstance(name, str) or not name or len(name) > 64
            or any(char not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for char in name)
            or type(strict) is not bool or not isinstance(nested.get("schema"), Mapping)):
        raise BudgetedProviderError(
            "RESPONSE_FORMAT_CONVERSION_UNSUPPORTED",
            "Responses JSON-schema metadata is invalid",
        )
    converted = {"type": "json_schema", "name": name, "schema": dict(nested["schema"]), "strict": strict}
    if "description" in nested:
        description = nested["description"]
        if not isinstance(description, str) or len(description) > 4096:
            raise BudgetedProviderError(
                "RESPONSE_FORMAT_CONVERSION_UNSUPPORTED",
                "Responses JSON-schema description is invalid",
            )
        converted["description"] = description
    return converted


def _validate_base_url(value: str) -> str:
    normalized = value.strip().rstrip("/") + "/"
    parsed = urlparse(normalized)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise BudgetedProviderError("ENDPOINT_INVALID", "base_url must be an HTTP(S) URL")
    if parsed.username is not None or parsed.password is not None:
        raise BudgetedProviderError("ENDPOINT_INVALID", "base_url must not contain user information")
    if parsed.query or parsed.fragment:
        raise BudgetedProviderError("ENDPOINT_INVALID", "base_url must not contain query or fragment data")
    return normalized


def _is_private_host(hostname: str | None) -> bool:
    if not hostname:
        return False
    normalized = hostname.strip().lower().rstrip(".")
    if normalized in {"localhost", "localhost.localdomain"} or normalized.endswith(".local"):
        return True
    try:
        address = ipaddress.ip_address(normalized)
    except ValueError:
        return False
    return bool(address.is_private or address.is_loopback or address.is_link_local)


def _chat_endpoint(base_url: str) -> str:
    return _endpoint(base_url, "chat/completions")


def _responses_endpoint(base_url: str) -> str:
    return _endpoint(base_url, "responses")


class BudgetedModelClient:
    """A narrow model capability with fixed cost, token and network bounds."""

    def __init__(
        self,
        *,
        store: BudgetStore,
        grant_id: str,
        provider_config: LLMProviderConfig,
        api_key: str | None,
        evidence: ModelServiceEvidence,
        request_worst_cost: Decimal | str | int | None,
        max_output_tokens: int,
        timeout_seconds: float = 30.0,
        opener: Callable[..., Any] | None = None,
        max_response_bytes: int = 2_000_000,
        local_process_capability: object | None = None,
        request_options: Mapping[str, Any] | None = None,
        enforce_budget: bool = True,
        usage_policy_source_config: Any | None = None,
    ):
        if type(enforce_budget) is not bool:
            raise BudgetedProviderError("CONFIG_INVALID", "enforce_budget must be boolean")
        self._enforce_budget = enforce_budget
        expected_provider = provider_type_for_protocol(provider_config.protocol)
        if expected_provider is not None:
            if provider_config.provider_type != expected_provider:
                raise BudgetedProviderError("CONFIG_INVALID", "provider type does not match the native protocol")
        elif provider_config.provider_type != "openai-compatible":
            raise BudgetedProviderError("CONFIG_INVALID", "budgeted client requires a supported provider configuration")
        try:
            parsed_timeout = float(timeout_seconds)
        except (TypeError, ValueError, OverflowError):
            parsed_timeout = math.nan
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(parsed_timeout)
            or parsed_timeout <= 0
            or parsed_timeout > MAX_REQUEST_TIMEOUT_SECONDS
        ):
            raise BudgetedProviderError(
                "CONFIG_INVALID",
                f"timeout_seconds must be within (0, {MAX_REQUEST_TIMEOUT_SECONDS:g}]",
            )
        if not isinstance(max_output_tokens, int) or isinstance(max_output_tokens, bool) or max_output_tokens < 1:
            raise BudgetedProviderError("CONFIG_INVALID", "max_output_tokens must be a positive integer")
        if (
            not isinstance(max_response_bytes, int)
            or isinstance(max_response_bytes, bool)
            or max_response_bytes < 1
        ):
            raise BudgetedProviderError("CONFIG_INVALID", "max_response_bytes must be a positive integer")
        if opener is not None and evidence.origin is not EvidenceOrigin.TEST_SERVER:
            raise BudgetedProviderError("CONFIG_INVALID", "custom opener is limited to TEST_SERVER evidence")
        grant = store.grant(grant_id)
        effective_policy = store.effective_policy(grant_id)
        store.assert_active(grant_id)
        if grant.kind is not BudgetKind.MODEL:
            raise BudgetedProviderError("BUDGET_KIND_MISMATCH", "model client requires a MODEL budget")
        if (
            not enforce_budget
            and _has_test_budget_currency_tag(grant.currency)
        ):
            raise BudgetedProviderError(
                "TEST_BUDGET_ENFORCEMENT_REQUIRED",
                "dedicated TEST quotas cannot use usage-only mode",
            )
        base_url = _validate_base_url(provider_config.base_url)
        parsed_endpoint = urlparse(base_url)
        is_loopback = parsed_endpoint.hostname in {"localhost", "127.0.0.1", "::1"}
        if evidence.origin is EvidenceOrigin.PROJECT_CONFIGURED:
            raise BudgetedProviderError("MODEL_COST_EVIDENCE_REQUIRED", "PROJECT_CONFIGURED has no trusted local-service or real-cost evidence")
        if evidence.model_location is ModelLocation.REMOTE:
            if evidence.origin not in {EvidenceOrigin.REMOTE_TEST_SERVICE, EvidenceOrigin.USER_CONFIGURED_REMOTE}:
                raise BudgetedProviderError(
                    "REMOTE_COST_EVIDENCE_REQUIRED",
                    "remote model calls require explicit remote evidence",
                )
            if opener is not None:
                raise BudgetedProviderError(
                    "CONFIG_INVALID",
                    "remote-test transport cannot use a test opener",
                )
            if parsed_endpoint.scheme != "https":
                raise BudgetedProviderError(
                    "REMOTE_ENDPOINT_NOT_ALLOWED",
                    "user-configured remote transport requires HTTPS",
                )
            if (
                evidence.origin is EvidenceOrigin.REMOTE_TEST_SERVICE
                and parsed_endpoint.hostname != "kekeshop.top"
            ):
                raise BudgetedProviderError(
                    "REMOTE_ENDPOINT_NOT_ALLOWED",
                    "the dedicated remote test preset is pinned to kekeshop.top",
                )
            if not isinstance(api_key, str) or not api_key:
                raise BudgetedProviderError("REMOTE_CREDENTIAL_MISSING", "remote-test credential is not configured")
            if evidence.origin is EvidenceOrigin.REMOTE_TEST_SERVICE and grant.currency != "REMOTE_TEST_BUDGET_UNITS":
                raise BudgetedProviderError(
                    "REMOTE_BUDGET_UNIT_REQUIRED",
                    "remote-test calls require the dedicated non-cash budget unit",
                )
        elif request_options is not None and evidence.origin not in {
            EvidenceOrigin.USER_CONFIGURED_LOCAL, EvidenceOrigin.USER_CONFIGURED_REMOTE,
        }:
            raise BudgetedProviderError("CONFIG_INVALID", "request options are limited to an explicit model capability")
        if evidence.origin is EvidenceOrigin.TEST_SERVER and opener is None and not is_loopback:
            raise BudgetedProviderError("ENDPOINT_NOT_CONTROLLED", "TEST_SERVER without an injected opener must use a loopback endpoint")
        local_binding_id: str | None = None
        local_context_capacity: int | None = None
        if evidence.origin is EvidenceOrigin.VERIFIED_LOCAL_PROCESS:
            from aq_next.providers.local_llama import (
                LOCAL_CONTEXT_TOKEN_CAPACITY,
                MAX_LOCAL_OUTPUT_TOKENS,
                LocalLlamaError,
                validate_local_process_capability,
            )

            if parsed_endpoint.hostname != "127.0.0.1" or parsed_endpoint.scheme != "http":
                raise BudgetedProviderError("ENDPOINT_NOT_CONTROLLED", "verified local process must use fixed IPv4 loopback HTTP")
            uses_existing_role_usage_policy = (
                grant.currency == "USER_MODEL_CALL_UNITS"
                and usage_policy_source_config is not None
                and enforce_budget is True
            )
            if grant.currency != LOCAL_CONTEXT_TOKEN_CAPACITY and not uses_existing_role_usage_policy:
                raise BudgetedProviderError(
                    "LOCAL_MODEL_BUDGET_UNIT_REQUIRED",
                    "verified local model requires its original local or role-usage MODEL grant",
                )
            if max_output_tokens > MAX_LOCAL_OUTPUT_TOKENS:
                raise BudgetedProviderError("OUTPUT_TOKEN_LIMIT", "verified local model output is capped at 512 tokens")
            try:
                local_binding_id, local_context_capacity = validate_local_process_capability(
                    local_process_capability,
                    base_url=base_url,
                    model=provider_config.quick_model.strip(),
                    api_key=api_key or "",
                    provider_id=evidence.provider_id,
                )
            except LocalLlamaError as exc:
                raise BudgetedProviderError(exc.code, "verified local process capability validation failed") from exc
            local_cost = None if request_worst_cost is None else _decimal(request_worst_cost, "request_worst_cost")
            if (not uses_existing_role_usage_policy
                    and local_cost != Decimal(local_context_capacity)):
                raise BudgetedProviderError(
                    "LOCAL_CONTEXT_COST_MISMATCH",
                    "verified local requests must reserve their full pinned context-token capacity",
                )
            if uses_existing_role_usage_policy:
                policy_source = usage_policy_source_config
                if (type(policy_source) is not dict
                        or set(policy_source) != {"team_role_routes"}
                        or type(policy_source.get("team_role_routes")) is not list):
                    raise BudgetedProviderError(
                        "MODEL_POLICY_OWNER_REQUIRED",
                        "verified local requests require the original role-route policy",
                    )
                try:
                    source_hash = _source_config_hash(policy_source)
                except (TypeError, ValueError):
                    raise BudgetedProviderError(
                        "MODEL_POLICY_OWNER_REQUIRED",
                        "verified local role-route policy is invalid",
                    ) from None
                if (
                    effective_policy.owner_id != _MODEL_USAGE_POLICY_OWNER_ID
                    or effective_policy.consumption_policy is not ConsumptionPolicy.UNLIMITED
                    or effective_policy.source_config_hash != source_hash
                    or effective_policy.profile_binding_hash != store._profile_binding_hash()
                ):
                    raise BudgetedProviderError(
                        "MODEL_POLICY_OWNER_REQUIRED",
                        "verified local process does not match the existing role-usage policy",
                    )
        elif local_process_capability is not None:
            raise BudgetedProviderError("CONFIG_INVALID", "local process capability is limited to VERIFIED_LOCAL_PROCESS evidence")
        elif evidence.origin is EvidenceOrigin.DEFERRED_LOCAL_PROCESS:
            if parsed_endpoint.scheme != "http" or not is_loopback:
                raise BudgetedProviderError(
                    "ENDPOINT_NOT_CONTROLLED",
                    "deferred local model must use a loopback endpoint",
                )
            if grant.currency != "LOCAL_CONTEXT_TOKEN_CAPACITY":
                raise BudgetedProviderError(
                    "LOCAL_MODEL_BUDGET_UNIT_REQUIRED",
                    "deferred local model budget must use the local context-token unit",
                )
        elif evidence.origin is EvidenceOrigin.USER_CONFIGURED_LOCAL:
            if parsed_endpoint.scheme != "http" or not is_loopback and not _is_private_host(parsed_endpoint.hostname):
                raise BudgetedProviderError(
                    "ENDPOINT_NOT_ALLOWED",
                    "user-configured local model must use an explicit local or private-network HTTP endpoint",
                )
        elif evidence.origin is EvidenceOrigin.USER_CONFIGURED_REMOTE:
            if parsed_endpoint.scheme != "https":
                raise BudgetedProviderError("REMOTE_ENDPOINT_NOT_ALLOWED", "user-configured remote model requires HTTPS")
        if (evidence.origin is EvidenceOrigin.VERIFIED_LOCAL_PROCESS
                and grant.currency == LOCAL_CONTEXT_TOKEN_CAPACITY):
            try:
                store.ensure_local_model_usage_grant(
                    grant_id, grant.grant_version, grant.account_id,
                    capability=local_process_capability,
                    max_output_tokens=min(
                        grant.max_output_tokens, local_context_capacity or grant.max_output_tokens,
                        MAX_LOCAL_OUTPUT_TOKENS,
                    ),
                    max_input_bytes=grant.max_input_bytes,
                )
                effective_policy = store.effective_policy(grant_id)
            except BudgetedProviderError:
                raise
            except Exception as exc:
                code = getattr(exc, "code", type(exc).__name__)
                raise BudgetedProviderError(
                    f"LOCAL_MODEL_USAGE_POLICY_{code}", "local MODEL usage policy could not be revalidated",
                ) from exc
        self._store = store
        self._grant_id = grant_id
        self._grant_account_id = grant.account_id
        self._grant_kind = grant.kind
        if provider_config.protocol not in {"openai-chat-completions", "openai-responses", *NATIVE_PROTOCOLS}:
            raise BudgetedProviderError("PROTOCOL_UNSUPPORTED", "unsupported model protocol")
        self._protocol = provider_config.protocol
        self._base_url_identity = base_url.rstrip("/")
        self._deployment = provider_config.deployment
        self._credential_ref = provider_config.api_key_ref
        self._model = provider_config.quick_model.strip()
        if not self._model:
            raise BudgetedProviderError("CONFIG_INVALID", "a fixed model is required")
        try:
            if self._protocol in NATIVE_PROTOCOLS:
                self._endpoint = native_endpoint(
                    base_url, self._protocol,
                    "messages" if self._protocol == ANTHROPIC_MESSAGES else "generateContent",
                    model=self._model,
                )
            else:
                self._endpoint = (
                    _chat_endpoint(base_url)
                    if self._protocol == "openai-chat-completions"
                    else _responses_endpoint(base_url)
                )
        except ValueError as exc:
            raise BudgetedProviderError("ENDPOINT_INVALID", "provider endpoint is invalid") from exc
        self._api_key = api_key or ""
        self._evidence = evidence
        self._request_worst_cost = None if request_worst_cost is None else _decimal(request_worst_cost, "request_worst_cost")
        self._max_output_tokens = max_output_tokens
        self._timeout_seconds = float(timeout_seconds)
        self._opener = opener or _default_opener
        self._max_response_bytes = max_response_bytes
        verified_local_role_usage = (
            evidence.origin is EvidenceOrigin.VERIFIED_LOCAL_PROCESS
            and grant.currency == "USER_MODEL_CALL_UNITS"
            and usage_policy_source_config is not None
        )
        configured_capacity = evidence.origin in {
            EvidenceOrigin.USER_CONFIGURED_LOCAL, EvidenceOrigin.USER_CONFIGURED_REMOTE,
        } or verified_local_role_usage
        configured_product_usage = (
            configured_capacity
            and grant.kind is BudgetKind.MODEL
            and grant.currency == "USER_MODEL_CALL_UNITS"
        )
        if configured_product_usage:
            policy_source_config = (
                provider_config if usage_policy_source_config is None else usage_policy_source_config
            )
            if (
                effective_policy.owner_id != _MODEL_USAGE_POLICY_OWNER_ID
                or effective_policy.consumption_policy is not ConsumptionPolicy.UNLIMITED
                or effective_policy.source_config_hash != _source_config_hash(policy_source_config)
                or effective_policy.profile_binding_hash != store._profile_binding_hash()
            ):
                raise BudgetedProviderError(
                    "MODEL_POLICY_OWNER_REQUIRED",
                    "configured MODEL client does not match the current owner-issued policy",
                )
        if max_output_tokens > effective_policy.max_output_tokens:
            raise BudgetedProviderError("OUTPUT_TOKEN_LIMIT", "client output limit exceeds the current effective policy")
        if configured_capacity:
            self._max_input_bytes = min(provider_config.max_input_bytes, effective_policy.max_input_bytes)
        else:
            self._max_input_bytes = effective_policy.max_input_bytes
        self._configured_product_usage = configured_product_usage
        self._usage_output_capacity = effective_policy.max_output_tokens
        self._effective_policy_hash = effective_policy.event_hash
        self._effective_policy_owner = effective_policy.owner_id
        self._effective_policy = effective_policy
        self._grant_version = grant.grant_version
        self._grant_config_hash = _hash_json(grant.canonical())
        self._local_process_capability = local_process_capability
        self._local_binding_id = local_binding_id
        if request_options is None:
            self._request_options = (
                {"reasoning_effort": provider_config.reasoning_effort}
                if provider_config.reasoning_effort else {}
            )
        else:
            if not isinstance(request_options, Mapping):
                raise BudgetedProviderError("CONFIG_INVALID", "request_options must be a mapping")
            try:
                canonical_options = json.dumps(
                    dict(request_options), ensure_ascii=False, sort_keys=True,
                    separators=(",", ":"), allow_nan=False,
                )
                normalized_options = json.loads(canonical_options)
            except (TypeError, ValueError) as exc:
                raise BudgetedProviderError("CONFIG_INVALID", "request_options must be finite JSON") from exc
            if not isinstance(normalized_options, dict):
                raise BudgetedProviderError("CONFIG_INVALID", "request_options must encode an object")
            self._request_options = normalized_options

    @property
    def model_id(self) -> str:
        return self._model

    @property
    def protocol(self) -> str:
        return self._protocol

    @property
    def provider_id(self) -> str:
        return self._evidence.provider_id

    @property
    def model_location(self) -> ModelLocation:
        return self._evidence.model_location

    @property
    def evidence_origin(self) -> EvidenceOrigin:
        return self._evidence.origin

    @property
    def endpoint_identity(self) -> str:
        return self._base_url_identity

    @property
    def deployment(self) -> str:
        return self._deployment

    @property
    def credential_ref(self) -> str:
        return self._credential_ref

    @property
    def request_options(self) -> Mapping[str, Any]:
        return json.loads(json.dumps(self._request_options, ensure_ascii=False, sort_keys=True))

    @property
    def timeout_seconds(self) -> float:
        return self._timeout_seconds

    @property
    def max_input_bytes(self) -> int:
        return self._max_input_bytes

    @property
    def max_output_tokens(self) -> int:
        return self._max_output_tokens

    @property
    def max_response_bytes(self) -> int:
        return self._max_response_bytes

    @property
    def usage_grant_identity(self) -> tuple[str, int, str, BudgetKind]:
        return self._grant_id, self._grant_version, self._grant_account_id, self._grant_kind

    @property
    def budget_store(self) -> BudgetStore:
        return self._store

    def assert_usage_grant_active(self) -> None:
        """Recheck the captured same-account MODEL grant before a route attempt."""
        self._store._assert_bound_usage_grant(
            self._grant_id, self._grant_version, self._grant_account_id,
            self._grant_kind, self._effective_policy_hash,
        )

    def reservation(self, request_id: str) -> Reservation | None:
        """Read one verified durable attempt, returning ``None`` if it was never reserved."""
        try:
            return self._store.reservation(self._grant_id, request_id)
        except BudgetedProviderError as exc:
            if exc.code == "RESERVATION_NOT_FOUND":
                return None
            raise

    def budget_status(self) -> dict[str, Any]:
        """Read verified usage and the client policy without spending a call."""
        grant = self._store.grant(self._grant_id)
        state = self._store.state(self._grant_id)
        cost = self._request_worst_cost
        common = {
            "historical_consumption_policy": state.historical_consumption_policy.value,
            "effective_policy_hash": state.effective_policy_hash,
            "effective_policy_owner": state.effective_policy_owner,
            "effective_policy_established": state.effective_policy_established,
            "max_input_bytes": state.max_input_bytes,
            "max_output_tokens": state.max_output_tokens,
        }
        if not state.effective_policy_established:
            return {
                "status": "REVOKED" if not state.active else "OWNER_REQUIRED",
                "limit_policy": "UNESTABLISHED",
                "consumption_policy": None,
                "active": state.active,
                "used_calls": state.used_calls,
                "remaining_calls": None,
                "available_request_count": 0,
                "total_units": None,
                "reserved_units": None,
                "known_reserved_units": _canonical_decimal(state.reserved_cost),
                "remaining_units": None,
                "request_reservation_units": None if cost is None else _canonical_decimal(cost),
                "unknown_cost_calls": state.unknown_cost_calls,
                "actual_cost_total": None,
                "fee_status": "UNKNOWN",
                "unit": grant.currency,
                "execution_authority": False,
                **common,
            }
        if state.consumption_policy is ConsumptionPolicy.UNLIMITED:
            return {
                "status": "TRACKING" if state.active else "REVOKED",
                "limit_policy": ConsumptionPolicy.UNLIMITED.value,
                "consumption_policy": state.consumption_policy.value,
                "active": state.active,
                "used_calls": state.used_calls,
                "remaining_calls": None,
                "available_request_count": None if state.active else 0,
                "total_units": None,
                "reserved_units": None,
                "known_reserved_units": _canonical_decimal(state.reserved_cost),
                "remaining_units": None,
                "request_reservation_units": None,
                "unknown_cost_calls": state.unknown_cost_calls,
                "actual_cost_total": None,
                "fee_status": "UNKNOWN",
                "unit": grant.currency,
                "execution_authority": False,
                **common,
            }
        available = None
        if cost is not None:
            if cost > grant.max_request_cost:
                available = 0
            else:
                # Integer ratios avoid ambient Decimal precision rounding a
                # just-insufficient balance into one more affordable request.
                left_n, left_d = state.remaining_cost.as_integer_ratio()
                cost_n, cost_d = cost.as_integer_ratio()
                available = min(state.remaining_calls, (left_n * cost_d) // (left_d * cost_n))
            available = max(0, available) if state.active else 0
        status = ("REVOKED" if not state.active else "UNKNOWN" if available is None
                  else "EXHAUSTED" if available == 0 else "AVAILABLE")
        return {
            "status": status,
            "limit_policy": ConsumptionPolicy.LIMITED.value,
            "consumption_policy": ConsumptionPolicy.LIMITED.value,
            "active": state.active,
            "used_calls": state.used_calls,
            "remaining_calls": state.remaining_calls,
            "available_request_count": available,
            "total_units": _canonical_decimal(state.total_limit),
            "reserved_units": _canonical_decimal(state.reserved_cost),
            "remaining_units": _canonical_decimal(state.remaining_cost),
            "request_reservation_units": None if cost is None else _canonical_decimal(cost),
            "unknown_cost_calls": state.unknown_cost_calls,
            "actual_cost_total": None,
            "fee_status": "UNKNOWN",
            "unit": grant.currency,
            "execution_authority": False,
            **common,
        }

    @staticmethod
    def _messages(messages: Sequence[Mapping[str, str]]) -> list[dict[str, str]]:
        if not isinstance(messages, Sequence) or isinstance(messages, (str, bytes)) or not messages:
            raise BudgetedProviderError("REQUEST_INVALID", "messages must be a non-empty sequence")
        normalized: list[dict[str, str]] = []
        for item in messages:
            if not isinstance(item, Mapping):
                raise BudgetedProviderError("REQUEST_INVALID", "each message must be a mapping")
            role = item.get("role")
            content = item.get("content")
            if role not in {"system", "user", "assistant"} or not isinstance(content, str) or not content:
                raise BudgetedProviderError("REQUEST_INVALID", "message role or content is invalid")
            normalized.append({"role": role, "content": content})
        return normalized

    def complete(
        self,
        request_id: str,
        messages: Sequence[Mapping[str, str]],
        *,
        response_format: Mapping[str, Any] | None = None,
    ) -> ModelCompletion:
        if self._evidence.origin is EvidenceOrigin.DEFERRED_LOCAL_PROCESS:
            raise BudgetedProviderError(
                "LOCAL_MODEL_NOT_STARTED",
                "the product has not issued a verified local-process capability",
            )
        prepared = self._prepare_request(messages, response_format=response_format, responses_schema_mode=False)
        result = self._execute_prepared(request_id, prepared, preserve_late_response=False)
        return result.receipt

    def prepare_request(
        self,
        messages: Sequence[Mapping[str, str]],
        *,
        response_format: Mapping[str, Any] | None = None,
        chat_tools: Sequence[Mapping[str, Any]] | None = None,
        tool_choice: str | Mapping[str, Any] | None = None,
    ) -> PreparedModelRequest:
        """Build the exact request body without reserving budget or using a network."""
        return self._prepare_request(messages, response_format=response_format, responses_schema_mode=True,
                                     chat_tools=chat_tools, tool_choice=tool_choice)

    def _prepare_request(
        self,
        messages: Sequence[Mapping[str, str]],
        *,
        response_format: Mapping[str, Any] | None = None,
        responses_schema_mode: bool,
        chat_tools: Sequence[Mapping[str, Any]] | None = None,
        tool_choice: str | Mapping[str, Any] | None = None,
    ) -> PreparedModelRequest:
        normalized_tool_choice: str | dict[str, Any] | None = None
        if chat_tools is None:
            if tool_choice is not None:
                raise BudgetedProviderError("REQUEST_INVALID", "tool_choice requires chat_tools")
            normalized = self._messages(messages)
        else:
            from aq_next.providers.openai_compatible import extract_chat_tool_message

            if self._protocol != "openai-chat-completions" or response_format is not None:
                raise BudgetedProviderError("CHAT_TOOLS_UNSUPPORTED", "tools require Chat Completions")
            normalized = []
            try:
                for item in messages:
                    if item.get("role") == "assistant":
                        normalized.append(extract_chat_tool_message(item))
                    elif item.get("role") == "tool" and isinstance(item.get("tool_call_id"), str):
                        content = item.get("content")
                        if not isinstance(content, str) or not content:
                            raise ValueError("tool output must be text")
                        normalized.append({"role": "tool", "content": content, "tool_call_id": item["tool_call_id"]})
                    else:
                        normalized.extend(self._messages([item]))
                chat_tools = json.loads(json.dumps(chat_tools, allow_nan=False))
                if tool_choice is not None:
                    if isinstance(tool_choice, str):
                        if tool_choice not in {"auto", "none", "required"}:
                            raise ValueError("unsupported tool_choice")
                        normalized_tool_choice = tool_choice
                    elif isinstance(tool_choice, Mapping):
                        normalized_tool_choice = json.loads(json.dumps(dict(tool_choice), allow_nan=False))
                    else:
                        raise ValueError("invalid tool_choice")
            except (AttributeError, TypeError, ValueError, RecursionError) as exc:
                raise BudgetedProviderError("REQUEST_INVALID", "chat tool messages or schemas are invalid") from exc
        # Provider-owned options are derived from this exact endpoint and
        # protocol before the payload is hashed or reserved.
        try:
            options = effective_request_options(
                self._endpoint, self._protocol, self._request_options,
            )
        except ValueError as exc:
            raise BudgetedProviderError("REQUEST_INVALID", "request options are invalid") from exc
        normalized_format = None
        if response_format is not None:
            if not isinstance(response_format, Mapping):
                raise BudgetedProviderError("REQUEST_INVALID", "response_format must be a mapping")
            try:
                encoded_format = json.dumps(
                    response_format, ensure_ascii=False, sort_keys=True,
                    separators=(",", ":"), allow_nan=False,
                )
                normalized_format = json.loads(encoded_format)
            except (TypeError, ValueError) as exc:
                raise BudgetedProviderError("REQUEST_INVALID", "response_format must be finite JSON") from exc
            if not isinstance(normalized_format, dict):
                raise BudgetedProviderError("REQUEST_INVALID", "response_format must encode an object")
        if self._protocol in NATIVE_PROTOCOLS:
            try:
                outgoing = build_native_request_body(
                    self._protocol, model=self._model, messages=normalized,
                    max_output_tokens=self._max_output_tokens, options=options,
                    response_format=normalized_format,
                )
            except (TypeError, ValueError) as exc:
                raise BudgetedProviderError("REQUEST_INVALID", "native model request is invalid") from exc
        elif self._protocol == "openai-chat-completions":
            from aq_next.providers.openai_compatible import chat_completion_token_limit

            # Frozen role requests use their existing schema-bound wire contract.
            token_limit = chat_completion_token_limit(self._model) if normalized_format is None else "max_tokens"
            if token_limit == "max_completion_tokens":
                options.pop("temperature", None)
            outgoing = {"model": self._model, "messages": normalized, token_limit: self._max_output_tokens, **options}
            if chat_tools is not None:
                outgoing["tools"] = chat_tools
                if normalized_tool_choice is not None:
                    outgoing["tool_choice"] = normalized_tool_choice
        else:
            outgoing = {"model": self._model, "input": normalized, "max_output_tokens": self._max_output_tokens, **options}
        if response_format is not None:
            if self._protocol in NATIVE_PROTOCOLS:
                # Native adapters encoded the complete schema while building
                # the body so the exact provider request is the one reserved.
                pass
            elif self._protocol == "openai-chat-completions":
                outgoing["response_format"] = normalized_format
            else:
                text_format = (
                    _responses_text_format(normalized_format)
                    if responses_schema_mode else normalized_format
                )
                outgoing["text"] = {"format": text_format}
        payload_bytes = json.dumps(outgoing, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        if len(payload_bytes) > self._max_input_bytes:
            raise BudgetedProviderError("INPUT_BYTES_LIMIT", "request payload exceeded the fixed input byte limit")
        request_identity = {
            "endpoint": self._endpoint,
            "evidence_origin": self._evidence.origin.value,
            "model_location": self._evidence.model_location.value,
            "provider_id": self._evidence.provider_id,
            "grant_id": self._grant_id,
            "grant_version": self._grant_version,
            "grant_config_hash": self._grant_config_hash,
            "effective_policy_hash": self._effective_policy_hash,
            "effective_policy_owner": self._effective_policy_owner,
            "worst_case_cost": None if self._request_worst_cost is None else _canonical_decimal(self._request_worst_cost),
            "max_input_bytes": self._max_input_bytes,
            "input_bytes": len(payload_bytes),
            "max_output_tokens": self._max_output_tokens,
            "max_response_bytes": self._max_response_bytes,
            "local_process_binding_id": self._local_binding_id,
            "payload": outgoing,
        }
        identity_bytes = json.dumps(
            request_identity, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        payload_hash = hashlib.sha256(identity_bytes).hexdigest()
        return PreparedModelRequest(
            payload_bytes,
            hashlib.sha256(payload_bytes).hexdigest(),
            payload_hash,
            self._model,
            self._protocol,
            self._max_input_bytes,
            self._max_output_tokens,
            self._max_response_bytes,
            chat_tools is not None,
        )

    def complete_with_metadata(
        self,
        request_id: str,
        messages: Sequence[Mapping[str, str]],
        *,
        response_format: Mapping[str, Any] | None = None,
        expected_body_digest: str,
        timeout_budget_seconds: float | None = None,
        pre_dispatch_guard: Callable[[], str | None] | None = None,
        chat_tools: Sequence[Mapping[str, Any]] | None = None,
        tool_choice: str | Mapping[str, Any] | None = None,
    ) -> ModelCompletionEnvelope:
        """Dispatch the shared prepared body and report only observed metadata."""
        started_at = monotonic()
        if not isinstance(expected_body_digest, str) or len(expected_body_digest) != 64:
            raise BudgetedProviderError("PREPARED_BODY_DIGEST_MISMATCH", "prepared body digest is invalid")
        if timeout_budget_seconds is not None:
            if (isinstance(timeout_budget_seconds, bool)
                    or not isinstance(timeout_budget_seconds, (int, float))
                    or not math.isfinite(float(timeout_budget_seconds))
                    or timeout_budget_seconds <= 0
                    or timeout_budget_seconds > self._timeout_seconds):
                raise BudgetedProviderError("REQUEST_TIMEOUT_BUDGET_EXHAUSTED", "request has no valid remaining transport time")
        if pre_dispatch_guard is not None and not callable(pre_dispatch_guard):
            raise PreDispatchGuardRejected("PREDISPATCH_GUARD_REJECTED")
        if self._evidence.origin is EvidenceOrigin.DEFERRED_LOCAL_PROCESS:
            raise BudgetedProviderError(
                "LOCAL_MODEL_NOT_STARTED",
                "the product has not issued a verified local-process capability",
            )
        timeout_seconds = (
            self._timeout_seconds if timeout_budget_seconds is None else float(timeout_budget_seconds)
        )
        deadline = started_at + timeout_seconds
        prepared = self._prepare_request(messages, response_format=response_format, responses_schema_mode=True,
                                         chat_tools=chat_tools, tool_choice=tool_choice)
        if prepared.body_digest != expected_body_digest:
            raise BudgetedProviderError("PREPARED_BODY_DIGEST_MISMATCH", "request body changed after preflight")
        return self._execute_prepared(
            request_id, prepared, deadline=deadline, pre_dispatch_guard=pre_dispatch_guard,
            preserve_late_response=True,
        )

    def count_responses_input_tokens(
        self, request_id: str, count_request: Any, *,
        pre_dispatch_guard: Callable[[], str | None],
        replay_only: bool = False,
    ) -> bytes:
        """Official count operation, charged through this original MODEL grant.

        Reserve the same conservative per-request allowance, never assume a
        free endpoint. Zero generated output tokens is not a zero cost claim.
        The dedicated request namespace preserves retries and unknown sends in
        the original BudgetStore, without adding a second request ledger.
        """
        from aq_next.research.openai_responses_input_tokens import (
            OpenAIResponsesInputTokenCountRequest, _official_endpoint,
            _canonical_json_bytes, _parse_strict_json_bytes, _COUNT_REQUEST_FIELDS,
        )
        if (type(count_request) is not OpenAIResponsesInputTokenCountRequest
                or self._protocol != "openai-responses" or not callable(pre_dispatch_guard)
                or type(request_id) is not str or not 1 <= len(request_id.strip()) <= 512
                or type(replay_only) is not bool):
            raise BudgetedProviderError("INPUT_COUNT_REQUEST_INVALID", "count request binding is invalid")
        endpoint = _official_endpoint(self._base_url_identity)
        try:
            body = _parse_strict_json_bytes(count_request.body)
            wire = _canonical_json_bytes({**body, "max_output_tokens": self._max_output_tokens})
            expected = {
                "schema": "AQN-OPENAI-RESPONSES-INPUT-COUNT-REQUEST/1", "endpoint": endpoint,
                "model_id": self._model, "protocol": self._protocol,
                "route_digest": count_request.route_digest,
                "wire_body_digest": hashlib.sha256(wire).hexdigest(),
                "count_body_digest": hashlib.sha256(count_request.body).hexdigest(),
                "output_reserve_tokens": self._max_output_tokens,
            }
            valid = (type(body) is dict and _canonical_json_bytes(body) == count_request.body
                and {"model", "input"}.issubset(body) and set(body).issubset(_COUNT_REQUEST_FIELDS)
                and (body["input"] is None or type(body["input"]) in (str, list))
                and type(count_request.route_digest) is str
                and re.fullmatch(r"[0-9a-f]{64}", count_request.route_digest) is not None
                and len(wire) <= self._max_input_bytes and body.get("model") == self._model
                and count_request.model_id == self._model and count_request.endpoint == endpoint
                and count_request.output_reserve_tokens == self._max_output_tokens
                and count_request.count_body_digest == expected["count_body_digest"]
                and count_request.wire_body_digest == expected["wire_body_digest"]
                and count_request.request_identity == hashlib.sha256(_canonical_json_bytes(expected)).hexdigest())
        except Exception:
            valid = False
        if not valid:
            raise BudgetedProviderError("INPUT_COUNT_REQUEST_INVALID", "count request binding is invalid")
        identity = {
            "operation": "OPENAI_RESPONSES_INPUT_TOKENS", "request_identity": count_request.request_identity,
            "grant_id": self._grant_id, "grant_version": self._grant_version,
            "grant_config_hash": self._grant_config_hash, "effective_policy_hash": self._effective_policy_hash,
            "effective_policy_owner": self._effective_policy_owner,
            "worst_case_cost": None if self._request_worst_cost is None else _canonical_decimal(self._request_worst_cost),
            "max_response_bytes": self._max_response_bytes,
        }
        prepared = PreparedModelRequest(count_request.body, count_request.count_body_digest,
            hashlib.sha256(_canonical_json_bytes(identity)).hexdigest(), self._model, self._protocol,
            self._max_input_bytes, self._max_output_tokens, self._max_response_bytes)
        deadline = monotonic() + self._timeout_seconds

        def guard():
            # An external request cannot inherit a store/ProfileLease operation
            # from a caller that would prevent shutdown or unrelated progress.
            lease = getattr(self._store, "_profile_lease", None)
            if lease is not None and (lease._active_operations.get(threading.get_ident(), 0)
                                      or lease._commit_operations.get(threading.get_ident(), 0)):
                return "INPUT_COUNT_LEASE_OPERATION_HELD"
            self.assert_usage_grant_active()
            return pre_dispatch_guard()

        if replay_only:
            self._check_new_dispatch_window(deadline, guard)
            receipt = self.reservation("INPUT-COUNT:" + request_id)
            if receipt is None:
                raise BudgetedProviderError("INPUT_COUNT_RECEIPT_UNAVAILABLE", "count receipt is unavailable")
            if (receipt.payload_hash != prepared.budget_request_identity_hash
                    or receipt.request_type is not BudgetRequestType.RESPONSES_INPUT_TOKEN_COUNT):
                raise BudgetedProviderError("IDEMPOTENCY_CONFLICT", "count receipt has another request identity")
            if (receipt.status is not ReservationStatus.SUCCEEDED
                    or type(receipt.input_tokens) is not int or receipt.input_tokens < 0):
                raise BudgetedProviderError("INPUT_COUNT_RECEIPT_UNAVAILABLE", "count receipt is not completed")
            self._check_new_dispatch_window(deadline, guard)
            return _canonical_json_bytes({"object": "response.input_tokens", "input_tokens": receipt.input_tokens})
        result = self._execute_prepared("INPUT-COUNT:" + request_id, prepared, deadline=deadline,
            pre_dispatch_guard=guard, preserve_late_response=False, _input_count_endpoint=endpoint)
        self._check_new_dispatch_window(deadline, guard)
        if type(result) is not bytes:
            raise BudgetedProviderError("INPUT_COUNT_RESPONSE_INVALID", "count receipt is invalid")
        return result

    def _execute_prepared(
        self,
        request_id: str,
        prepared: PreparedModelRequest,
        *,
        deadline: float | None = None,
        pre_dispatch_guard: Callable[[], str | None] | None = None,
        preserve_late_response: bool,
        _input_count_endpoint: str | None = None,
    ) -> ModelCompletionEnvelope | bytes:
        if self._evidence.origin is EvidenceOrigin.DEFERRED_LOCAL_PROCESS:
            raise BudgetedProviderError(
                "LOCAL_MODEL_NOT_STARTED",
                "the product has not issued a verified local-process capability",
            )
        payload_bytes = prepared.wire_bytes
        payload_hash = prepared.budget_request_identity_hash
        if deadline is not None and deadline - monotonic() <= 0:
            raise BudgetedProviderError(
                "REQUEST_TIMEOUT_BUDGET_EXHAUSTED", "request deadline expired before budget reservation",
            )
        if pre_dispatch_guard is not None:
            # The @2 router may have a shorter absolute route deadline than
            # this client's method-entry deadline. Recheck its trusted guard
            # after preparing the exact body but before creating a reservation.
            self._check_new_dispatch_window(deadline, pre_dispatch_guard)
        reservation = self._store.reserve(
            self._grant_id, request_id, payload_hash, self._request_worst_cost,
            0 if _input_count_endpoint is not None else prepared.max_output_tokens,
            enforce_budget=self._enforce_budget,
            output_token_capacity=self._usage_output_capacity,
            _configured_usage_capacity=self._configured_product_usage,
            input_bytes=len(payload_bytes),
            expected_policy_hash=self._effective_policy_hash,
            request_type=(BudgetRequestType.RESPONSES_INPUT_TOKEN_COUNT if _input_count_endpoint is not None
                          else BudgetRequestType.MODEL_COMPLETION),
        )
        if not reservation.newly_created:
            if reservation.status is ReservationStatus.SUCCEEDED:
                if _input_count_endpoint is not None:
                    if (reservation.request_type is not BudgetRequestType.RESPONSES_INPUT_TOKEN_COUNT
                            or type(reservation.input_tokens) is not int or reservation.input_tokens < 0):
                        raise BudgetedProviderError("INPUT_COUNT_RESPONSE_INVALID", "count receipt is invalid")
                    return json.dumps({"object": "response.input_tokens", "input_tokens": reservation.input_tokens},
                                      sort_keys=True, separators=(",", ":")).encode("utf-8")
                completion = self._completion(reservation, cached=True)
                return ModelCompletionEnvelope(
                    completion, None, "UNKNOWN", False, None, None, prepared.body_digest,
                )
            if reservation.status in {ReservationStatus.RESERVED, ReservationStatus.DISPATCHED}:
                raise BudgetedProviderError("REQUEST_IN_PROGRESS", "request is already reserved; it will not be called again")
            raise BudgetedProviderError(reservation.error_code or "PREVIOUS_CALL_FAILED", "request was already attempted")
        if deadline is not None and deadline - monotonic() <= 0:
            failed = self._store.fail_reserved(
                self._grant_id, request_id, "REQUEST_TIMEOUT_BUDGET_EXHAUSTED",
            )
            if failed.status is not ReservationStatus.FAILED:
                raise BudgetedProviderError(
                    "REQUEST_IN_PROGRESS", "expired reservation could not be sealed before dispatch",
                ) from None
            raise BudgetedProviderError(
                "REQUEST_TIMEOUT_BUDGET_EXHAUSTED", "request deadline expired during budget reservation",
            )
        if self._local_process_capability is not None:
            from aq_next.providers.local_llama import LocalLlamaError

            try:
                self._local_process_capability.assert_dispatch_binding(self._local_binding_id)
            except LocalLlamaError as exc:
                self._store.fail_reserved(self._grant_id, request_id, exc.code)
                raise BudgetedProviderError(exc.code, "verified local process failed its dispatch binding check") from exc
        if deadline is not None or pre_dispatch_guard is not None:
            try:
                self._check_new_dispatch_window(deadline, pre_dispatch_guard)
            except BudgetedProviderError as exc:
                failed = self._store.fail_reserved(self._grant_id, request_id, exc.code)
                if failed.status is not ReservationStatus.FAILED:
                    raise BudgetedProviderError(
                        "REQUEST_IN_PROGRESS", "pre-dispatch rejection could not seal its reservation",
                    ) from None
                raise
        # A revocation after reservation but before dispatch must still stop the
        # external call. Once dispatched, the retained reservation covers the
        # in-flight result even if later completion is blocked by revocation.
        dispatched = self._store.mark_dispatched(self._grant_id, request_id)
        if dispatched.status is not ReservationStatus.DISPATCHED:
            raise BudgetedProviderError(
                dispatched.error_code or "REQUEST_IN_PROGRESS",
                "request did not acquire the dispatch point",
            )
        if self._protocol in NATIVE_PROTOCOLS:
            headers = native_headers(self._protocol, self._api_key)
            headers["Content-Type"] = "application/json"
        else:
            headers = {"Accept": "application/json", "Content-Type": "application/json"}
            if self._api_key:
                headers["Authorization"] = f"Bearer {self._api_key}"
        transport_endpoint = _input_count_endpoint or self._endpoint
        request = Request(transport_endpoint, data=payload_bytes, headers=headers, method="POST")
        if deadline is None and pre_dispatch_guard is None:
            # The legacy API retains its historical timeout start point, after
            # the reservation and dispatch point.
            transport_timeout = self._timeout_seconds
            transport_deadline = monotonic() + transport_timeout
        else:
            try:
                self._check_new_dispatch_window(deadline, pre_dispatch_guard)
            except BudgetedProviderError as exc:
                failed = self._store.finish_failure(
                    self._grant_id, request_id, exc.code, indeterminate=False,
                )
                if failed.status is not ReservationStatus.FAILED:
                    raise BudgetedProviderError(
                        "REQUEST_IN_PROGRESS", "known-unsent rejection could not seal its reservation",
                    ) from None
                raise
            transport_timeout = self._timeout_seconds if deadline is None else deadline - monotonic()
            if transport_timeout <= 0:
                failed = self._store.finish_failure(
                    self._grant_id, request_id, "REQUEST_TIMEOUT_BUDGET_EXHAUSTED", indeterminate=False,
                )
                if failed.status is not ReservationStatus.FAILED:
                    raise BudgetedProviderError(
                        "REQUEST_IN_PROGRESS", "known-unsent timeout could not seal its reservation",
                    ) from None
                raise BudgetedProviderError(
                    "REQUEST_TIMEOUT_BUDGET_EXHAUSTED", "request deadline expired before provider transport",
                )
            transport_deadline = deadline if deadline is not None else monotonic() + transport_timeout
        try:
            # Keep the configured connect/read timeout exact for transports
            # that expose it as evidence.  The response reader still enforces
            # the monotonic end-to-end deadline below.
            with self._opener(request, timeout=transport_timeout) as response:
                response_url = response.geturl() if hasattr(response, "geturl") else transport_endpoint
                if (urlparse(response_url).netloc != urlparse(transport_endpoint).netloc
                        or (_input_count_endpoint is not None and response_url != transport_endpoint)):
                    raise BudgetedProviderError("REDIRECT_REJECTED", "provider response crossed endpoint origin")
                raw = _read_bounded_response(response, self._max_response_bytes, transport_deadline)
                if len(raw) > self._max_response_bytes:
                    raise BudgetedProviderError("RESPONSE_TOO_LARGE", "provider response exceeded the byte limit")
            if _input_count_endpoint is not None:
                from aq_next.research.openai_responses_input_tokens import _parse_strict_json_bytes
                try:
                    body = _parse_strict_json_bytes(raw)
                    if (type(body) is not dict or set(body) != {"object", "input_tokens"}
                            or body["object"] != "response.input_tokens"
                            or type(body["input_tokens"]) is not int or body["input_tokens"] < 0):
                        raise ValueError()
                except (ValueError, UnicodeError, TypeError, RecursionError):
                    raise BudgetedProviderError("INPUT_COUNT_RESPONSE_INVALID", "count response is invalid") from None
                content = json.dumps(body, sort_keys=True, separators=(",", ":"))
                output_tokens, input_tokens, reported = 0, body["input_tokens"], None
                self._check_new_dispatch_window(deadline, pre_dispatch_guard)
            else:
                body = json.loads(raw.decode("utf-8"))
            if _input_count_endpoint is not None:
                pass
            elif self._protocol == "openai-chat-completions":
                message = body["choices"][0]["message"]
                if prepared.chat_tools:
                    from aq_next.providers.openai_compatible import extract_chat_tool_message

                    try:
                        content = json.dumps(extract_chat_tool_message(message), ensure_ascii=False)
                    except (AttributeError, ValueError) as exc:
                        raise BudgetedProviderError("RESPONSE_INVALID", "provider returned invalid tool calls") from exc
                else:
                    content = message["content"]
                output_tokens = body["usage"]["completion_tokens"]
                usage = body.get("usage")
                input_tokens = None
                if isinstance(usage, Mapping):
                    reported_input_tokens = usage.get("prompt_tokens")
                    if type(reported_input_tokens) is int and reported_input_tokens >= 0:
                        input_tokens = reported_input_tokens
                reported = body.get("model")
            elif self._protocol == "openai-responses":
                content = body.get("output_text")
                if not isinstance(content, str):
                    parts = []
                    for item in body.get("output", []):
                        if not isinstance(item, Mapping):
                            continue
                        for part in item.get("content", []):
                            if isinstance(part, Mapping) and isinstance(part.get("text"), str):
                                parts.append(part["text"])
                    content = "\n".join(parts)
                output_tokens = body["usage"]["output_tokens"]
                usage = body.get("usage")
                input_tokens = None
                if isinstance(usage, Mapping):
                    reported_input_tokens = usage.get("input_tokens")
                    if type(reported_input_tokens) is int and reported_input_tokens >= 0:
                        input_tokens = reported_input_tokens
                reported = body.get("model")
            else:
                try:
                    content, output_tokens, input_tokens, reported = parse_native_completion(
                        self._protocol, body,
                    )
                except NativeProtocolError as exc:
                    raise BudgetedProviderError(exc.code, "provider completion metadata was invalid") from exc
            if not isinstance(content, str) or not content.strip():
                raise BudgetedProviderError("RESPONSE_INVALID", "provider returned empty content")
            if not isinstance(output_tokens, int) or isinstance(output_tokens, bool) or output_tokens < 0:
                raise BudgetedProviderError("OUTPUT_TOKENS_UNKNOWN", "provider did not report valid output tokens")
            if output_tokens > self._max_output_tokens:
                raise BudgetedProviderError("OUTPUT_TOKEN_LIMIT_EXCEEDED", "provider exceeded the output token limit")
            if not isinstance(reported, str) or not reported.strip():
                reported = None
                model_source = "UNKNOWN"
            else:
                model_source = "PROVIDER_RESPONSE_FIELD"
            response_bytes = len(raw)
        except BudgetedProviderError as exc:
            self._store.finish_failure(self._grant_id, request_id, exc.code, indeterminate=False)
            raise
        except (TimeoutError, socket.timeout) as exc:
            self._store.finish_failure(self._grant_id, request_id, "TIMEOUT", indeterminate=True)
            raise BudgetedProviderError("TIMEOUT", "provider result is unknown; reservation was retained") from exc
        except HTTPError as exc:
            try:
                if self._local_process_capability is not None and exc.code in (408, 504):
                    self._store.finish_failure(self._grant_id, request_id, "TIMEOUT", indeterminate=True)
                    raise BudgetedProviderError("TIMEOUT", "provider result is unknown; reservation was retained") from exc
                if exc.code == 413:
                    code = "PROVIDER_CONTEXT_LIMIT_EXCEEDED"
                elif self._evidence.origin is EvidenceOrigin.REMOTE_TEST_SERVICE:
                    code = {
                        401: "REMOTE_AUTH_FAILED",
                        403: "REMOTE_AUTH_FAILED",
                        404: "REMOTE_MODEL_OR_ENDPOINT_NOT_FOUND",
                        400: "REMOTE_PARAMETER_UNSUPPORTED",
                        422: "REMOTE_PARAMETER_UNSUPPORTED",
                        429: "REMOTE_RATE_LIMITED",
                    }.get(exc.code, "REDIRECT_REJECTED" if 300 <= exc.code < 400 else "REMOTE_HTTP_ERROR")
                else:
                    code = {
                        400: "PROVIDER_REQUEST_REJECTED",
                        422: "PROVIDER_REQUEST_REJECTED",
                        429: "PROVIDER_RATE_LIMITED",
                    }.get(
                        exc.code,
                        "REDIRECT_REJECTED" if 300 <= exc.code < 400 else "HTTP_ERROR",
                    )
                self._store.finish_failure(self._grant_id, request_id, code, indeterminate=False)
                raise BudgetedProviderError(code, f"provider returned HTTP {exc.code}") from exc
            finally:
                exc.close()
        except (IncompleteRead, _IncompleteResponseError) as exc:
            self._store.finish_failure(self._grant_id, request_id, "RESULT_UNKNOWN", indeterminate=True)
            raise BudgetedProviderError("RESULT_UNKNOWN", "provider response was incomplete; reservation was retained") from exc
        except (URLError, OSError) as exc:
            self._store.finish_failure(self._grant_id, request_id, "RESULT_UNKNOWN", indeterminate=True)
            raise BudgetedProviderError("RESULT_UNKNOWN", "provider result is unknown; reservation was retained") from exc
        except (UnicodeDecodeError, json.JSONDecodeError, KeyError, IndexError, TypeError) as exc:
            self._store.finish_failure(self._grant_id, request_id, "RESPONSE_INVALID", indeterminate=False)
            raise BudgetedProviderError("RESPONSE_INVALID", "provider response was not a valid completion") from exc
        if _input_count_endpoint is not None:
            finished = self._store.finish_input_token_count_success(self._grant_id, request_id, input_tokens)
            if finished.status is not ReservationStatus.SUCCEEDED:
                raise BudgetedProviderError(finished.error_code or "PREVIOUS_CALL_FAILED",
                                            "count request was sealed before settlement")
            return content.encode("utf-8")
        if input_tokens is not None and input_tokens >= 2**63:
            input_tokens = None
        finished = self._store.finish_success(
            self._grant_id, request_id, content, output_tokens, input_tokens=input_tokens,
        )
        if finished.status is not ReservationStatus.SUCCEEDED:
            completion = ModelCompletion(
                request_id, content, output_tokens, finished.reserved_cost,
                self._evidence.origin, self._evidence.model_location, self._evidence.provider_id,
                self._model, False,
            )
            late = ModelCompletionEnvelope(
                completion, reported, model_source, False, input_tokens, response_bytes, prepared.body_digest,
            )
            if preserve_late_response:
                raise UnselectedModelResponse(late, finished.status)
            raise BudgetedProviderError(
                finished.error_code or "PREVIOUS_CALL_FAILED",
                "the dispatched request was sealed before its result could be recorded",
            )
        completion = self._completion(finished, cached=False)
        return ModelCompletionEnvelope(
            completion,
            reported,
            model_source,
            False,
            finished.input_tokens,
            response_bytes,
            prepared.body_digest,
        )

    @staticmethod
    def _check_new_dispatch_window(
        deadline: float | None,
        pre_dispatch_guard: Callable[[], str | None] | None,
    ) -> None:
        if deadline is not None and deadline - monotonic() <= 0:
            raise BudgetedProviderError(
                "REQUEST_TIMEOUT_BUDGET_EXHAUSTED", "request deadline expired before provider transport",
            )
        if pre_dispatch_guard is not None:
            try:
                refusal = pre_dispatch_guard()
            except Exception:
                raise PreDispatchGuardRejected("PREDISPATCH_GUARD_REJECTED") from None
            if refusal is not None:
                code = (
                    refusal if type(refusal) is str and _PRE_DISPATCH_GUARD_CODE.fullmatch(refusal)
                    else "PREDISPATCH_GUARD_REJECTED"
                )
                raise PreDispatchGuardRejected(code)
        if deadline is not None and deadline - monotonic() <= 0:
            raise BudgetedProviderError(
                "REQUEST_TIMEOUT_BUDGET_EXHAUSTED", "request deadline expired during pre-dispatch checks",
            )

    def _completion(self, reservation: Reservation, *, cached: bool) -> ModelCompletion:
        if reservation.output is None or reservation.output_tokens is None:
            raise BudgetedProviderError("RESPONSE_INVALID", "successful reservation has no stored response")
        return ModelCompletion(
            reservation.request_id, reservation.output, reservation.output_tokens, reservation.reserved_cost,
            self._evidence.origin, self._evidence.model_location, self._evidence.provider_id,
            self._model, cached,
        )


def verify_profile_backup_connection(
    db: sqlite3.Connection, *, expected_profile_binding_hash: str | None = None,
) -> dict[str, Any]:
    """Verify a recognized BudgetStore schema and rows without opening a store.

    The supplied connection is read-only in profile-backup dispatch. This
    function deliberately performs no schema ensure, migration, or writes.
    Legacy v0/v1 profiles are verified against their original row hashes.
    """
    try:
        schema_profile = _budget_schema_profile(db)
    except ValueError as exc:
        raise ValueError("PROFILE_BACKUP_BUDGET_SCHEMA_INVALID") from exc
    if schema_profile is None:
        return {
            "validator_id": "BudgetStore.backup_connection/1",
            "result": "UNVERIFIED",
            "detail_code": "PROFILE_BACKUP_LAZY_STORE_UNPROVEN",
            "facts": {"grant_count": 0, "reservation_count": 0},
        }
    if expected_profile_binding_hash is not None and (
        type(expected_profile_binding_hash) is not str
        or not re.fullmatch(r"[0-9a-f]{64}", expected_profile_binding_hash)
    ):
        raise ValueError("PROFILE_BACKUP_BUDGET_PROFILE_BINDING_INVALID")
    profile_binding_result = (
        "NOT_PROVIDED" if expected_profile_binding_hash is None
        else "SCHEMA_UNSUPPORTED" if schema_profile < _BUDGET_SCHEMA_VERSION
        else "NO_GRANTS"
    )

    if db.execute("PRAGMA foreign_key_check").fetchone() is not None:
        raise ValueError("PROFILE_BACKUP_BUDGET_FOREIGN_KEY_INVALID")

    previous_row_factory = db.row_factory
    db.row_factory = sqlite3.Row
    try:
        grant_ids = [row["grant_id"] for row in db.execute(
            "SELECT grant_id FROM budget_grants ORDER BY grant_id"
        )]
        reservation_count = db.execute("SELECT COUNT(*) FROM budget_reservations").fetchone()[0]
        try:
            for grant_id in grant_ids:
                grant, _active, _rows = BudgetStore._verify_integrity_schema(
                    db, grant_id, schema_version=schema_profile,
                )
                if schema_profile >= _BUDGET_SCHEMA_VERSION and expected_profile_binding_hash is not None:
                    grant_row = db.execute(
                        "SELECT * FROM budget_grants WHERE grant_id=?", (grant_id,),
                    ).fetchone()
                    events = BudgetStore._policy_chain(db, grant, grant_row)
                    if events[-1]["profile_binding_hash"] != expected_profile_binding_hash:
                        raise BudgetedProviderError(
                            "BUDGET_POLICY_BINDING_MISMATCH", "backup policy belongs to another profile",
                        )
            if (
                schema_profile >= _BUDGET_SCHEMA_VERSION
                and expected_profile_binding_hash is not None
                and grant_ids
            ):
                profile_binding_result = "PASS"
        except BudgetedProviderError as exc:
            raise ValueError("PROFILE_BACKUP_BUDGET_ROWS_INVALID") from exc
    finally:
        db.row_factory = previous_row_factory

    return {
        "validator_id": "BudgetStore.backup_connection/1",
        "result": "PASS" if profile_binding_result == "PASS" else "UNVERIFIED",
        "detail_code": None if profile_binding_result == "PASS" else "PROFILE_BACKUP_BUDGET_BINDING_UNVERIFIED",
        "facts": {
            "schema_result": "PASS",
            "grant_count": len(grant_ids),
            "reservation_count": reservation_count,
            "row_integrity_result": "PASS",
            "profile_binding_result": profile_binding_result,
        },
    }


def verify_usage_policy_cold_connection(
    db: sqlite3.Connection, *, expected_profile_binding_hash: str,
) -> dict[str, Any]:
    """Read-only cold check for current owner-issued MODEL/DATA usage policy.

    The caller supplies an existing SQLite connection opened read-only and a
    profile binding hash obtained from the original profile identity. This
    function does not create a BudgetStore, initialize or migrate a schema,
    or write rows. Missing files are classified by the caller before opening;
    an empty or legacy connection remains UNVERIFIED here.
    """
    return _verify_usage_policy_cold_connection(
        db, expected_profile_binding_hash=expected_profile_binding_hash,
        allow_deferred_local_model=False,
    )


def _verify_usage_policy_cold_connection(
    db: sqlite3.Connection, *, expected_profile_binding_hash: str,
    allow_deferred_local_model: bool,
) -> dict[str, Any]:
    if not isinstance(db, sqlite3.Connection):
        raise ValueError("BUDGET_COLD_CONNECTION_REQUIRED")
    if type(expected_profile_binding_hash) is not str or not re.fullmatch(
        r"[0-9a-f]{64}", expected_profile_binding_hash,
    ):
        raise ValueError("BUDGET_COLD_PROFILE_BINDING_REQUIRED")

    proof_version = 1

    def unknown(detail_code: str, *, schema_version: int | None = None) -> dict[str, Any]:
        return {
            "validator_id": f"BudgetStore.usage_policy_cold_connection/{proof_version}",
            "result": "UNVERIFIED",
            "detail_code": detail_code,
            "facts": {
                "schema_result": "UNVERIFIED",
                "budget_schema_version": schema_version,
                "policy_schema_id": "AQN-BUDGET-POLICY-OWNER/1",
                "profile_binding_result": "UNVERIFIED",
                "grant_count": 0,
                "reservation_count": 0,
                "unknown_cost_reservation_count": 0,
                "model_policy": {"status": "UNKNOWN", "grant_count": 0, "used_calls": 0},
                "data_policy": {"status": "UNKNOWN", "grant_count": 0, "used_calls": 0},
            },
        }

    try:
        schema_version = _budget_schema_profile(db)
    except ValueError as exc:
        raise ValueError("BUDGET_COLD_SCHEMA_INVALID") from exc
    proof_version = 2 if schema_version == 4 else 1
    if schema_version is None:
        return unknown("BUDGET_COLD_STORE_LAZY_OR_EMPTY")
    if schema_version not in {_BUDGET_SCHEMA_VERSION, 4}:
        return unknown("BUDGET_COLD_OWNER_POLICY_SCHEMA_UNSUPPORTED", schema_version=schema_version)
    if schema_version == 4:
        previous_row_factory = db.row_factory
        db.row_factory = sqlite3.Row
        try:
            BudgetStore._verify_config6_bindings(db)
        except Exception:
            return unknown("BUDGET_COLD_CONFIG6_BINDING_UNVERIFIED", schema_version=schema_version)
        finally:
            db.row_factory = previous_row_factory

    try:
        base = verify_profile_backup_connection(
            db, expected_profile_binding_hash=expected_profile_binding_hash,
        )
    except ValueError as exc:
        raise ValueError("BUDGET_COLD_ROWS_OR_PROFILE_INVALID") from exc
    if base["result"] != "PASS":
        return unknown(
            base.get("detail_code") or "BUDGET_COLD_PROFILE_BINDING_UNVERIFIED",
            schema_version=schema_version,
        )

    deferred_local_models = 0
    previous_row_factory = db.row_factory
    db.row_factory = sqlite3.Row
    try:
        grant_ids = [row[0] for row in db.execute("SELECT grant_id FROM budget_grants ORDER BY grant_id")]
        reservation_count = db.execute("SELECT COUNT(*) FROM budget_reservations").fetchone()[0]
        unknown_cost_count = db.execute(
            "SELECT COUNT(*) FROM budget_reservations WHERE actual_cost IS NULL"
        ).fetchone()[0]
        owner_summary = {
            "MODEL": {"grant_count": 0, "used_calls": 0, "bound_count": 0, "owner_required_count": 0, "revoked_count": 0},
            "DATA": {"grant_count": 0, "used_calls": 0, "bound_count": 0, "owner_required_count": 0, "revoked_count": 0},
        }
        for grant_id in grant_ids:
            grant, active, reservations = BudgetStore._verify_integrity_schema(
                db, grant_id, schema_version=schema_version,
            )
            owner_kind = (
                "MODEL" if grant.currency in {"USER_MODEL_CALL_UNITS", "LOCAL_CONTEXT_TOKEN_CAPACITY"}
                else "DATA" if grant.currency == "DATA_SOURCE_CALL_UNITS"
                else None
            )
            if owner_kind is None:
                continue
            expected_owner = (
                _MODEL_USAGE_POLICY_OWNER_ID if grant.currency == "USER_MODEL_CALL_UNITS"
                else _LOCAL_MODEL_USAGE_POLICY_OWNER_ID if grant.currency == "LOCAL_CONTEXT_TOKEN_CAPACITY"
                else _DATA_USAGE_POLICY_OWNER_ID
            )
            policy_rows = BudgetStore._policy_chain(
                db, grant, db.execute("SELECT * FROM budget_grants WHERE grant_id=?", (grant_id,)).fetchone(),
            )
            event = policy_rows[-1]
            summary = owner_summary[owner_kind]
            summary["grant_count"] += 1
            summary["used_calls"] += len(reservations)
            if not active:
                summary["revoked_count"] += 1
            elif (
                event["owner_id"] == expected_owner
                and event["effective_policy"] == ConsumptionPolicy.UNLIMITED.value
                and event["profile_binding_hash"] == expected_profile_binding_hash
                and event["grant_version"] == grant.grant_version
                and event["account_id"] == grant.account_id
            ):
                summary["bound_count"] += 1
            else:
                summary["owner_required_count"] += 1
                if (
                    allow_deferred_local_model
                    and grant.kind is BudgetKind.MODEL
                    and grant.currency == "LOCAL_CONTEXT_TOKEN_CAPACITY"
                    and grant.consumption_policy is ConsumptionPolicy.LIMITED
                    and len(policy_rows) == 1
                    and event["owner_id"] == _GRANT_POLICY_OWNER_ID
                    and event["effective_policy"] == ConsumptionPolicy.LIMITED.value
                    and not reservations
                ):
                    deferred_local_models += 1
    finally:
        db.row_factory = previous_row_factory

    def status(value: Mapping[str, int]) -> str:
        if value["grant_count"] == 0:
            return "NOT_APPLICABLE"
        if value["revoked_count"]:
            return "REVOKED"
        if value["owner_required_count"]:
            return "OWNER_REQUIRED"
        return "PASS" if value["bound_count"] == value["grant_count"] else "UNVERIFIED"

    model_status = status(owner_summary["MODEL"])
    data_status = status(owner_summary["DATA"])
    # The deferred product launcher can leave an unused, finite seed grant.
    # Preserve its OWNER_REQUIRED status in backup facts; it cannot authorize use.
    model_verified = model_status in {"PASS", "NOT_APPLICABLE"} or (
        model_status == "OWNER_REQUIRED"
        and deferred_local_models == owner_summary["MODEL"]["owner_required_count"]
    )
    overall = "PASS" if model_verified and data_status in {"PASS", "NOT_APPLICABLE"} else "UNVERIFIED"
    detail = None if overall == "PASS" else "BUDGET_COLD_USAGE_POLICY_NOT_ACTIVE"
    return {
        "validator_id": f"BudgetStore.usage_policy_cold_connection/{proof_version}",
        "result": overall,
        "detail_code": detail,
        "facts": {
            "schema_result": "PASS",
            "budget_schema_version": schema_version,
            "policy_schema_id": "AQN-BUDGET-POLICY-OWNER/1",
            "profile_binding_result": "PASS",
            "grant_count": len(grant_ids),
            "reservation_count": reservation_count,
            "unknown_cost_reservation_count": unknown_cost_count,
            "model_policy": {"status": model_status, "grant_count": owner_summary["MODEL"]["grant_count"], "used_calls": owner_summary["MODEL"]["used_calls"]},
            "data_policy": {"status": data_status, "grant_count": owner_summary["DATA"]["grant_count"], "used_calls": owner_summary["DATA"]["used_calls"]},
        },
    }


__all__ = [
    "BudgetGrant", "BudgetKind", "BudgetState", "BudgetStore", "BudgetedModelClient",
    "BudgetedProviderError", "EvidenceOrigin", "ModelCompletion", "ModelCompletionEnvelope",
    "EffectiveBudgetPolicy", "ModelLocation", "PreparedModelRequest", "PreDispatchGuardRejected", "UnselectedModelResponse",
    "ModelServiceEvidence", "Reservation", "ReservationStatus", "verify_profile_backup_connection",
    "BudgetCandidateNamespaceObservation", "Config6GrantCandidate", "Config6GrantEnsureResult",
    "Config6BudgetOwnerOwnCommitContinuation", "verify_usage_policy_cold_connection",
]
