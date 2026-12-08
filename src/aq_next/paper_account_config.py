"""Versioned configuration binding for a C15-initialized Paper account.

Configuration never re-initializes the ledger, copies balances, or rewrites
origin.  It records one auditable, account-bound selection of policy,
calendar, schedule, model, data, and clock identities.  Saving a
configuration does not grant runtime readiness.
"""

from __future__ import annotations

from collections import OrderedDict
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from functools import wraps
import hashlib
import json
import os
from pathlib import Path, PureWindowsPath
import re
from threading import RLock
from types import MappingProxyType
from typing import Any, Literal, Mapping, Sequence
from urllib.parse import urlsplit
import weakref

from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.paper_account import (
    PaperAccountError,
    inspect_account_identity,
    inspect_initialized_account,
    profile_initialization_lock,
    validate_command_key,
    validate_initial_cash,
)
from aq_next.paper_profile import calendar_binding_digest, policy_binding_digest
from aq_next.paper_scheduler import PaperSchedulerError, ScheduleManifest
from aq_next.persistence.ledger import (
    LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE,
    PAPER_SIMULATED_COMMIT_DEADLINE,
    PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
)
from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_regular_owned_file,
)
from aq_next.persistence.profile_lease import ProfileLease


class PaperAccountConfigError(RuntimeError):
    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code


def _profile_lease_commit(method):
    """Fence one complete account-configuration mutation with its exact Lease."""

    @wraps(method)
    def guarded(profile: Path, *args, **kwargs):
        profile_lease = kwargs.get("profile_lease")
        if type(profile_lease) is not ProfileLease:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_LEASE_REQUIRED")
        try:
            resolved_profile = Path(profile).expanduser().absolute().resolve(strict=True)
            leased_profile = Path(profile_lease.profile_root).resolve(strict=True)
        except (OSError, RuntimeError, ValueError) as exc:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_LEASE_MISMATCH") from exc
        if resolved_profile != leased_profile:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_LEASE_MISMATCH")
        with profile_lease.commit_operation():
            return method(resolved_profile, *args, **kwargs)

    return guarded


SCHEMA = "AQN-PAPER-ACCOUNT-CONFIG/3"
SCHEMA_V4 = "AQN-PAPER-ACCOUNT-CONFIG/4"
SCHEMA_V5 = "AQN-PAPER-ACCOUNT-CONFIG/5"
SCHEMA_V6 = "AQN-PAPER-ACCOUNT-CONFIG/6"
SCHEMA_V7 = "AQN-PAPER-ACCOUNT-CONFIG/7"
CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA = "AQN-PAPER-CONFIG6-PROSPECTIVE-CANDIDATE/1"
CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2 = "AQN-PAPER-CONFIG6-PROSPECTIVE-CANDIDATE/2"
CONFIG6_CANDIDATE_ADMISSION_SCHEMA = "AQN-PAPER-CONFIG6-CANDIDATE-ADMISSION/1"
CONFIG6_DERIVATION_REQUEST_SCHEMA = "AQN-PAPER-CONFIG6-DERIVATION-REQUEST/2"
CONFIG6_DERIVATION_RESULT_SCHEMA = "AQN-PAPER-CONFIG6-DERIVATION-RESULT/2"
CONFIG6_CONFIGURE_REQUEST_SCHEMA = "AQN-PAPER-CONFIG6-CONFIGURE-REQUEST/1"
CONFIG6_CONFIGURE_RESULT_SCHEMA = "AQN-PAPER-CONFIG6-CONFIGURE-RESULT/1"
EXECUTION_BUNDLE_SCHEMA = "AQN-PAPER-EXECUTION-BUNDLE/1"
EXECUTION_BUNDLE_SCHEMA_V2 = "AQN-PAPER-EXECUTION-BUNDLE/2"
PHASE_CONSUMER_BINDING_SCHEMA = "AQN-PAPER-PHASE-CONSUMER-BINDING/1"
_ROLE_SPEC_VERSION_V2 = "research-team-roles@2"
_CONFIG_V4_FIELDS = frozenset({
    "research_team_role_spec_version",
    "minute_bar_source_provider_contract_ids",
    "team_role_routes",
})
_CONFIG_V5_FIELDS = frozenset({"execution_bundle"})
_CONFIG_V6_FIELDS = frozenset({"phase_execution_binding"})
_CONFIG_V7_FIELDS = frozenset({
    "research_team_role_spec_version", "team_role_routes",
    "daily_bar_source_provider_contract_ids", "daily_execution_bundle",
})
# /1 had no embedded schedule body and /2 carried the schedule but accepted a
# merely well-shaped digest.  Neither can prove the policy/calendar it claims
# to bind, so both are refused explicitly instead of being silently upgraded.
_LEGACY_SCHEMAS = frozenset(
    {"AQN-PAPER-ACCOUNT-CONFIG/1", "AQN-PAPER-ACCOUNT-CONFIG/2"}
)
FILE_NAME = "paper-account-config.json"
# Mirrors ``paper_account_assembly.RECEIPT_NAME``.  Held by value rather than
# imported from that module, which imports this one, to keep the dependency
# acyclic.
ASSEMBLY_RECEIPT_NAME = "paper-account-assembly.json"
# A fully bound ALL_MARKET CONFIG6 body repeats the dated per-instrument
# execution rules.  The canonical 10,000-symbol form is about 1.33 MiB; keep a
# hard parser/writer limit while leaving enough bounded headroom for the full
# supported universe and its ordinary metadata.
MAX_BYTES = 2 * 1024 * 1024
_CONFIG7_PARSE_CACHE_MAX_ENTRIES = 4
_CONFIG7_PARSE_CACHE: OrderedDict[bytes, None] = OrderedDict()
_CONFIG7_PARSE_CACHE_LOCK = RLock()


def _config7_parse_cache_contains(raw: bytes) -> bool:
    with _CONFIG7_PARSE_CACHE_LOCK:
        if raw not in _CONFIG7_PARSE_CACHE:
            return False
        _CONFIG7_PARSE_CACHE.move_to_end(raw)
        return True


def _remember_config7_parse_success(raw: bytes) -> None:
    with _CONFIG7_PARSE_CACHE_LOCK:
        _CONFIG7_PARSE_CACHE[raw] = None
        _CONFIG7_PARSE_CACHE.move_to_end(raw)
        while len(_CONFIG7_PARSE_CACHE) > _CONFIG7_PARSE_CACHE_MAX_ENTRIES:
            _CONFIG7_PARSE_CACHE.popitem(last=False)


_IDENTIFIER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:@+-]{0,127}$")
_SYMBOL = re.compile(r"^[0-9]{6}\.(?:SH|SZ|BJ)$")
_DIGEST = re.compile(r"^[0-9a-f]{64}$")
_CONFIG6_CHOICE_DECIMAL = re.compile(r"^(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$")
_CONFIG6_CHOICE_FIELDS = frozenset({
    "model_name", "max_cash_fraction", "max_position_lots",
    "research_interval_minutes", "market_observation_interval_seconds",
    "closeout_choice",
})
_CONFIG6_CHOICE_OPTIONAL_FIELDS = frozenset({
    "minimum_listing_calendar_months",
})
_CONFIG6_DERIVATION_REQUEST_FIELDS = frozenset({
    "schema", "command_key", "choices",
})
_CONFIG6_CONFIGURE_REQUEST_FIELDS = frozenset({
    "schema", "command_key", "derivation_ref",
})
_CONFIG6_DERIVATION_REF = re.compile(r"[A-Za-z0-9_-]{43}\Z")
_CONFIG6_CLOSEOUT_CHOICES = frozenset({
    "AFTER_WINDOW_PLUS_2_MINUTES", "WINDOW_EVIDENCE_ONLY",
})
_CONFIG6_PROSPECTIVE_CANDIDATE_FIELDS = frozenset({
    "schema", "account_id", "initial_cash", "profile_binding",
    "profile_lease_generation", "choices", "model_route_generation",
    "server_defaults", "planned_model_grant", "source_projection",
    "prospective_candidate_digest",
})
_CONFIG6_PROSPECTIVE_CANDIDATE_V2_SEED_FIELDS = frozenset({
    "schema", "account_id", "initial_cash_minor", "profile_binding_hash",
    "profile_lease_instance_nonce", "profile_lease_lifecycle_generation",
    "canonical_choices", "public_model_route_projection_digest",
    "public_model_route_generation", "server_defaults", "planned_grant_identity",
    "selected_source_route_scope_projection",
})
_CONFIG6_PROSPECTIVE_CANDIDATE_V2_FIELDS = frozenset({
    *_CONFIG6_PROSPECTIVE_CANDIDATE_V2_SEED_FIELDS,
    "prospective_candidate_digest",
})
_CONFIG6_PROSPECTIVE_CANDIDATE_V2_DOMAIN = (
    b"AQN-PAPER-CONFIG6-PROSPECTIVE-CANDIDATE/2\n"
)
_CONFIG6_PROSPECTIVE_CANDIDATE_V2_SERVER_DEFAULT_FIELDS = frozenset({
    "universe_mode", "research_mode", "strategy_version", "schedule_id",
    "schedule_version", "calendar_id", "calendar_digest", "trading_days",
    "trusted_clock_display_name",
})
_CONFIG6_PROSPECTIVE_CANDIDATE_V2_GRANT_IDENTITY_FIELDS = frozenset({
    "account_id", "model_grant_id", "model_grant_version", "model_account_id",
})
_CONFIG6_PROSPECTIVE_CANDIDATE_V2_SOURCE_SCOPE_FIELDS = frozenset({
    "provider_id", "requested_model_id", "route_scope",
})
_CONFIG6_PROSPECTIVE_CANDIDATE_V2_ROUTE_SCOPE_FIELDS = frozenset({
    "endpoint_identity",
})
_CONFIG6_PROSPECTIVE_CANDIDATE_V2_FIELD_ORDER = (
    "schema", "account_id", "initial_cash_minor", "profile_binding_hash",
    "profile_lease_instance_nonce", "profile_lease_lifecycle_generation",
    "canonical_choices", "public_model_route_projection_digest",
    "public_model_route_generation", "server_defaults", "planned_grant_identity",
    "selected_source_route_scope_projection", "prospective_candidate_digest",
)
_CONFIG6_PROSPECTIVE_V2_FORBIDDEN_PROJECTION_KEYS = frozenset({
    "owner", "ownerid", "ownergeneration", "ownergenerations",
    "ownerobservation", "ownerobservations", "observation", "observations",
    "rightsreceipt", "receipt", "derivationref", "candidateid",
    "operationid", "candidatenonce", "subjectdigest", "sourcestatedigest",
    "providerfact", "providerfacts", "capacity", "capacitybasis",
    "contexttokens", "maxinputbytes", "maxoutputtokens", "maxresponsebytes",
    "clockbindingid", "rawsourceconfig", "sourceconfig",
})


@dataclass(frozen=True)
class Config6ProspectiveCandidateV2:
    schema: Literal["AQN-PAPER-CONFIG6-PROSPECTIVE-CANDIDATE/2"]
    account_id: str
    initial_cash_minor: int
    profile_binding_hash: str
    profile_lease_instance_nonce: str
    profile_lease_lifecycle_generation: int
    canonical_choices: Mapping[str, object]
    public_model_route_projection_digest: str
    public_model_route_generation: int
    server_defaults: Mapping[str, object]
    planned_grant_identity: Mapping[str, object]
    selected_source_route_scope_projection: Mapping[str, object]
    prospective_candidate_digest: str
_CONFIG6_ADMISSION_OWNERS = frozenset({
    "POLICY_SOURCE", "PHASE_SOURCE", "MINUTE_SOURCE", "CALENDAR",
    "TEAM_CAPACITY", "PIT_RIGHTS", "NEWS_RIGHTS", "MODEL_ROUTE",
    "MODEL_GRANT",
})
_CONFIG6_ADMISSION_OWNER_ORDER = (
    "POLICY_SOURCE", "PHASE_SOURCE", "MINUTE_SOURCE", "CALENDAR",
    "TEAM_CAPACITY", "PIT_RIGHTS", "NEWS_RIGHTS", "MODEL_ROUTE",
    "MODEL_GRANT",
)
CONFIG6_PROSPECTIVE_SUBJECT_SCHEMA = "AQN-PAPER-CONFIG6-PROSPECTIVE-SUBJECT/1"
CONFIG6_OWNER_GENERATION_SCHEMA = "AQN-PAPER-CONFIG6-OWNER-GENERATION/1"


@dataclass(frozen=True)
class AdmissionBlocker:
    """One immutable Stage14 blocker with exactly its owner and source code."""
    owner: Literal[
        "POLICY_SOURCE", "PHASE_SOURCE", "MINUTE_SOURCE", "CALENDAR",
        "TEAM_CAPACITY", "PIT_RIGHTS", "NEWS_RIGHTS", "MODEL_ROUTE", "MODEL_GRANT",
    ]
    code: str


@dataclass(frozen=True, eq=False)
class Config6ProspectiveSubject:
    schema: Literal["AQN-PAPER-CONFIG6-PROSPECTIVE-SUBJECT/1"]
    account_id: str
    initial_cash_minor: int
    profile_binding_hash: str
    prospective_candidate_digest: str


@dataclass(frozen=True, eq=False)
class Config6OwnerGenerationObservation:
    schema: Literal["AQN-PAPER-CONFIG6-OWNER-GENERATION/1"]
    owner_id: Literal[
        "POLICY_SOURCE", "PHASE_SOURCE", "MINUTE_SOURCE", "CALENDAR",
        "TEAM_CAPACITY", "PIT_RIGHTS", "NEWS_RIGHTS", "MODEL_ROUTE", "MODEL_GRANT",
    ]
    owner_instance_nonce: str
    observation_generation: int
    subject_digest: str
    source_state_digest: str
    state: Literal["READY", "NOT_READY"]
    blockers: tuple[AdmissionBlocker, ...]


_CONFIG6_PROSPECTIVE_SUBJECT_ISSUANCE_LOCK = RLock()
_CONFIG6_PROSPECTIVE_SUBJECT_ISSUANCES: dict[
    int, tuple[weakref.ReferenceType[Config6ProspectiveSubject], tuple[object, ...]]
] = {}


def _config6_prospective_subject_invalid() -> PaperAccountConfigError:
    return PaperAccountConfigError("ACCOUNT_CONFIG_PROSPECTIVE_SUBJECT_INVALID")


def _config6_subject_snapshot(subject: Config6ProspectiveSubject) -> tuple[object, ...]:
    return (
        subject.schema, subject.account_id, subject.initial_cash_minor,
        subject.profile_binding_hash, subject.prospective_candidate_digest,
    )


def _drop_config6_subject_issuance(
    identity: int, reference: weakref.ReferenceType[Config6ProspectiveSubject],
) -> None:
    with _CONFIG6_PROSPECTIVE_SUBJECT_ISSUANCE_LOCK:
        current = _CONFIG6_PROSPECTIVE_SUBJECT_ISSUANCES.get(identity)
        if current is not None and current[0] is reference:
            _CONFIG6_PROSPECTIVE_SUBJECT_ISSUANCES.pop(identity, None)


def build_config6_prospective_subject(
    candidate: object,
) -> Config6ProspectiveSubject:
    """Issue a CONFIG/6 subject only from a validated V2 candidate seed."""
    try:
        verified = validate_config6_prospective_candidate_v2(candidate)
    except PaperAccountConfigError as exc:
        raise _config6_prospective_subject_invalid() from exc
    subject = Config6ProspectiveSubject(
        schema=CONFIG6_PROSPECTIVE_SUBJECT_SCHEMA,
        account_id=verified.account_id,
        initial_cash_minor=verified.initial_cash_minor,
        profile_binding_hash=verified.profile_binding_hash,
        prospective_candidate_digest=verified.prospective_candidate_digest,
    )
    identity = id(subject)
    reference = weakref.ref(
        subject,
        lambda current, subject_id=identity: _drop_config6_subject_issuance(
            subject_id, current,
        ),
    )
    with _CONFIG6_PROSPECTIVE_SUBJECT_ISSUANCE_LOCK:
        _CONFIG6_PROSPECTIVE_SUBJECT_ISSUANCES[identity] = (
            reference, _config6_subject_snapshot(subject),
        )
    return subject


def validate_config6_prospective_subject(
    value: object,
) -> Config6ProspectiveSubject:
    """Validate the exact owner-issued subject object and its seed fields."""
    if type(value) is not Config6ProspectiveSubject:
        raise _config6_prospective_subject_invalid()
    subject = value
    if (
        subject.schema != CONFIG6_PROSPECTIVE_SUBJECT_SCHEMA
        or type(subject.account_id) is not str
        or _IDENTIFIER.fullmatch(subject.account_id) is None
        or type(subject.initial_cash_minor) is not int
        or subject.initial_cash_minor < 1
        or type(subject.profile_binding_hash) is not str
        or _DIGEST.fullmatch(subject.profile_binding_hash) is None
        or type(subject.prospective_candidate_digest) is not str
        or _DIGEST.fullmatch(subject.prospective_candidate_digest) is None
    ):
        raise _config6_prospective_subject_invalid()
    with _CONFIG6_PROSPECTIVE_SUBJECT_ISSUANCE_LOCK:
        issued = _CONFIG6_PROSPECTIVE_SUBJECT_ISSUANCES.get(id(subject))
        if (
            issued is None or issued[0]() is not subject
            or issued[1] != _config6_subject_snapshot(subject)
        ):
            raise _config6_prospective_subject_invalid()
    return subject


def _config6_owner_generation_invalid() -> PaperAccountConfigError:
    return PaperAccountConfigError("ACCOUNT_CONFIG_OWNER_GENERATION_INVALID")


def validate_config6_owner_generation_observation(
    value: object, *, expected_owner: str | None = None,
    expected_subject_digest: str | None = None,
) -> Config6OwnerGenerationObservation:
    """Validate an immutable Stage16 owner observation without issuing one."""
    if type(value) is not Config6OwnerGenerationObservation:
        raise _config6_owner_generation_invalid()
    observed = value
    if (
        observed.schema != CONFIG6_OWNER_GENERATION_SCHEMA
        or type(observed.owner_id) is not str
        or observed.owner_id not in _CONFIG6_ADMISSION_OWNERS
        or expected_owner is not None and observed.owner_id != expected_owner
        or type(observed.owner_instance_nonce) is not str
        or _DIGEST.fullmatch(observed.owner_instance_nonce) is None
        or type(observed.observation_generation) is not int
        or observed.observation_generation < 1
        or type(observed.subject_digest) is not str
        or _DIGEST.fullmatch(observed.subject_digest) is None
        or expected_subject_digest is not None
        and observed.subject_digest != expected_subject_digest
        or type(observed.source_state_digest) is not str
        or _DIGEST.fullmatch(observed.source_state_digest) is None
        or type(observed.state) is not str
        or observed.state not in {"READY", "NOT_READY"}
        or type(observed.blockers) is not tuple
    ):
        raise _config6_owner_generation_invalid()
    blocker_keys: list[tuple[int, str]] = []
    for blocker in observed.blockers:
        if (
            type(blocker) is not AdmissionBlocker
            or type(blocker.owner) is not str
            or blocker.owner not in _CONFIG6_ADMISSION_OWNERS
            or type(blocker.code) is not str
            or not blocker.code or len(blocker.code) > 128
        ):
            raise _config6_owner_generation_invalid()
        blocker_keys.append((_CONFIG6_ADMISSION_OWNER_ORDER.index(blocker.owner), blocker.code))
    if blocker_keys != sorted(set(blocker_keys)):
        raise _config6_owner_generation_invalid()
    if (
        observed.state == "READY" and observed.blockers
        or observed.state == "NOT_READY" and not observed.blockers
    ):
        raise _config6_owner_generation_invalid()
    return observed


_CONFIG6_CANDIDATE_ADMISSION_FIELDS = frozenset({
    "schema", "owner", "state", "prospective_candidate_digest",
    "owner_generation", "revocation_generation", "code", "source_projection",
})
_CLOCK_BINDING_IDS = frozenset({
    "PAPER-DEFAULT-CLOCK",
    "system-clock",
    "PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1",
    # CN-1: a mainland-reachable NTP source.  Overseas pools (time.windows.com,
    # time.cloudflare.com) are unreachable from some CN networks whose proxies
    # blackhole UDP 123; this entry adds the same kind of leased, bounded
    # w32tm sample against a domestically reachable pool.  Trust semantics
    # are unchanged: the source only feeds the existing WindowsNtpClock.
    "PAPER-CLOCK-WINDOWS-NTP-ALIYUN-V1",
})
_DEFAULT_CLOCK_BINDING_ID = "PAPER-DEFAULT-CLOCK"
# ---------------------------------------------------------------------------
# Optional risk envelope
# ---------------------------------------------------------------------------
#
# ``max_position_lots``, ``max_cash_fraction`` and
# ``minimum_listing_calendar_months`` are the operator's risk envelope. The
# lot/cash terms used to be pinned inside the policy builder -- one board lot
# per instrument and 20% of initial cash per order -- which made accumulation,
# scaling in and any position-sizing study impossible. They are configuration
# fields, as is the listing-age control that now travels through the same
# account and policy binding.
#
# Three rules make this safe:
#
#   1. **Persisted omissions stay omitted.**  Read/validation and Ledger repair
#      preserve an absent listing-age term exactly, with its effective legacy
#      value of 12 calendar months. New account derivation materializes 12 so
#      the approved default is explicit. Existing bodies are compared against
#      their original digest and are never rewritten by this parser.
#
#   2. **Absent is not zero.**  A legacy policy with no listing-age term is
#      interpreted as 12 months; explicit ``None`` is refused. A caller that
#      omits ``max_cash_fraction`` gets the builder's ``"0.20"``; explicit
#      ``None`` is refused there too.
#
#   3. **The bounds match the builder.**  Validating one way here and another
#      way there would let a configuration pass the write path and then fail
#      to rebuild its own policy on the read path, which is the exact class of
#      drift ``expected_binding_digests`` exists to prevent.
#
# ``price_lower``/``price_upper`` are the per-instrument price band.  They are
# *not* in this set: ``SimulationRule.lower``/``upper`` feed the worst-price
# coverage proof, whose domain is re-derived from the fee profile on every
# bound, so admitting them needs that proof re-examined rather than a field
# added.  They remain builder parameters with their existing safe defaults, and
# are recorded here as a known, deliberate gap rather than an oversight.
_RISK_FIELDS = frozenset({
    "max_position_lots", "max_cash_fraction", "minimum_listing_calendar_months",
})
# One million lots is the builder's own ceiling; keeping the two equal means a
# value accepted here can never be refused by the builder.
_MAX_POSITION_LOTS_CEILING = 1_000_000
_MIN_LISTING_CALENDAR_MONTHS = (1, 120)


def _risk_field(value: object, field: str) -> Any:
    """Validate one optional risk-envelope value against the builder's rules.

    ``None`` is refused rather than treated as "use the default".  A JSON body
    that says ``"max_position_lots": null`` is a caller error, not a request to
    omit the field, and silently repairing it would hide a form that is
    submitting the wrong shape.
    """
    if value is None:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", field)
    if field == "max_position_lots":
        # A bool is an int in Python; refuse it so ``true`` cannot mean one lot.
        if (
            isinstance(value, bool)
            or type(value) is not int
            or not 1 <= value <= _MAX_POSITION_LOTS_CEILING
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", field)
        return value
    if field == "minimum_listing_calendar_months":
        if (
            isinstance(value, bool)
            or type(value) is not int
            or not _MIN_LISTING_CALENDAR_MONTHS[0]
                <= value <= _MIN_LISTING_CALENDAR_MONTHS[1]
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", field)
        return value
    if type(value) is not str:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", field)
    try:
        fraction = Decimal(value)
    except (InvalidOperation, ValueError) as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", field) from exc
    # NaN compares false against everything, so it has to be rejected by name
    # instead of slipping past the range check below.
    if not fraction.is_finite() or not Decimal("0") < fraction <= Decimal("1"):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", field)
    return value


def _risk_envelope(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Return only the risk fields a request actually carried."""
    return {
        field: _risk_field(payload[field], field)
        for field in sorted(_RISK_FIELDS)
        if field in payload
    }


def _validate_listing_age_risk_projection(
    policy: object, risk: Mapping[str, Any] | None,
) -> None:
    """Require an explicit account projection to match its bound policy term."""
    if risk is None:
        return
    if not isinstance(risk, Mapping):
        raise ValueError("invalid risk projection")
    configured = risk.get("minimum_listing_calendar_months", _CLOSEOUT_UNSET)
    policy_months = getattr(policy, "minimum_listing_calendar_months", None)
    if policy_months is None:
        if configured is not _CLOSEOUT_UNSET:
            raise ValueError("listing age risk is absent from the bound policy")
        return
    if configured is _CLOSEOUT_UNSET:
        raise ValueError("listing age risk projection is missing")
    if _risk_field(configured, "minimum_listing_calendar_months") != policy_months:
        raise ValueError("listing age risk projection mismatch")


# ---------------------------------------------------------------------------
# Optional research scope
# ---------------------------------------------------------------------------
#
# ``exclude_symbols`` and ``research_universe_max`` govern which instruments a
# research cycle looks at.  Neither is a *risk* parameter -- they do not enter
# the policy manifest or its digest -- but both were previously unreachable:
# the cap was the ``_RESEARCH_UNIVERSE_MAX`` constant and there was no way to
# keep an instrument out of the candidate universe at all.
#
# They are stored on the body like every other configuration field so that the
# account's research scope is auditable, but unlike the risk envelope they are
# *not* forwarded to the policy builder: the policy is the same object whatever
# the scope is, and routing them through it would change every digest for a
# change that has no bearing on execution.
_SCOPE_FIELDS = frozenset({"exclude_symbols", "research_universe_max"})
_CLOSEOUT_FIELDS = frozenset({"simulation_closeout_policy_id"})
_CLOSEOUT_UNSET = object()
_UNIVERSE_MODE_FIELDS = frozenset({"universe_mode", "research_mode", "catalog_binding"})
_CADENCE_FIELDS = frozenset({"research_interval_minutes", "market_observation_interval_seconds"})
_CATALOG_BINDING_FIELDS = frozenset({
    "schema", "provider_id", "market", "observed_at", "catalog_digest",
    "symbols_digest", "reported_total", "retrieved_count", "eligible_count",
})
_ALL_MARKET_MODE = "ALL_MARKET"
_LAYERED_RESEARCH_MODE = "LAYERED"
_CATALOG_SCHEMA = "AQN-SH-SZ-A-DIRECTORY/1"
_CATALOG_PROVIDER_ID = "EASTMONEY_SH_SZ_A_DIRECTORY"
_OFFICIAL_CATALOG_PROVIDER_ID = "OFFICIAL_SH_SZ_EXCHANGE_DIRECTORY"
_OFFICIAL_SOURCE_IDENTITY = "OFFICIAL_SH_SZ_EXCHANGE_DIRECTORY/1"
_CATALOG_MARKET = "SH_SZ_A"
_OFFICIAL_CATALOG_FIELDS = frozenset({
    "source_identity", "partitions", "listing_effective_at",
    "cross_source_reconciliation", "coverage_note",
})
_OFFICIAL_PARTITION_FIELDS = frozenset({
    "partition_id", "provider_id", "domain", "query_identity", "observed_at",
    "reported_total", "retrieved_count", "eligible_count", "excluded_count",
    "exclusion_reasons", "coverage_basis",
})
_OFFICIAL_PARTITIONS = (
    ("SZ_A", "www.szse.cn", "SHOWTYPE=xlsx;CATALOGID=1110;TABKEY=tab1;A股列表", "OFFICIAL_EXPORT"),
    ("SH_MAIN_A", "query.sse.com.cn", "sqlId=COMMON_SSE_CP_GPJCTPZ_GPLB_GP_L;STOCK_TYPE=1;COMPANY_STATUS=2,4,5,7,8", "OFFICIAL_PAGINATION"),
    ("SH_STAR_A", "query.sse.com.cn", "sqlId=COMMON_SSE_CP_GPJCTPZ_GPLB_GP_L;STOCK_TYPE=8;COMPANY_STATUS=2,4,5,7,8", "OFFICIAL_PAGINATION"),
)
_OFFICIAL_COVERAGE_NOTE = "当前仅含沪深三分区，不含北交所；不得视为四板全市场目录。"
_LEGACY_OFFICIAL_COVERAGE_NOTE = "沪深交易所名单范围已覆盖；第三方统计口径差异待核。"
_MAX_CATALOG_SYMBOLS = 10_000
# Kept in step with ``paper_application._RESEARCH_UNIVERSE_CEILING``.  The
# configuration layer refuses an over-large bound here so the failure is a
# precise field error at configure time rather than a general config fault when
# the application is opened.
_RESEARCH_UNIVERSE_CEILING = 16


def _scope_field(value: object, field: str) -> Any:
    """Validate one optional research-scope value.

    ``None`` is refused, for the same reason the risk envelope refuses it: a
    JSON body that says ``null`` is a shape error, not a request to omit.
    """
    if value is None:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", field)
    if field == "exclude_symbols":
        if type(value) is not list or len(value) > 128:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", field)
        seen: list[str] = []
        for item in value:
            if type(item) is not str or _SYMBOL.fullmatch(item) is None:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", field)
            if item not in seen:
                seen.append(item)
        return seen
    if isinstance(value, bool) or type(value) is not int:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", field)
    if not 1 <= value <= _RESEARCH_UNIVERSE_CEILING:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", field)
    return value


def _research_scope_fields(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Return only the research-scope fields a request actually carried."""
    return {
        field: _scope_field(payload[field], field)
        for field in sorted(_SCOPE_FIELDS)
        if field in payload
    }


def _closeout_fields(
    payload: Mapping[str, Any], *, allow_partial: bool = False,
    allow_null_selection: bool = False,
) -> dict[str, Any]:
    if "simulation_closeout_policy_id" not in payload:
        return {}
    value = payload["simulation_closeout_policy_id"]
    if value is None and allow_null_selection:
        return {"simulation_closeout_policy_id": None}
    if value not in {
        LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE,
        PAPER_SIMULATED_COMMIT_DEADLINE,
        *(
            {PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE}
            if allow_partial else set()
        ),
    }:
        raise PaperAccountConfigError(
            "ACCOUNT_CONFIG_FIELD_INVALID", "simulation_closeout_policy_id"
        )
    return {"simulation_closeout_policy_id": value}


def _symbols_digest(symbols: Sequence[str]) -> str:
    return hashlib.sha256(_canonical(list(symbols)).encode("utf-8")).hexdigest()


def _official_partitions(value: Any, expected_symbols: int) -> list[dict[str, Any]]:
    if type(value) is not list or len(value) != len(_OFFICIAL_PARTITIONS):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
    normalized: list[dict[str, Any]] = []
    for raw, fixed in zip(value, _OFFICIAL_PARTITIONS, strict=True):
        if type(raw) is not dict or set(raw) != _OFFICIAL_PARTITION_FIELDS:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        partition_id, domain, query_identity, coverage_basis = fixed
        if (
            raw.get("partition_id") != partition_id
            or raw.get("provider_id") != _OFFICIAL_CATALOG_PROVIDER_ID
            or raw.get("domain") != domain
            or raw.get("query_identity") != query_identity
            or raw.get("coverage_basis") != coverage_basis
            or type(raw.get("observed_at")) is not str
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        try:
            observed_at = datetime.fromisoformat(raw["observed_at"].replace("Z", "+00:00"))
            observed_text = observed_at.astimezone(timezone.utc).isoformat(
                timespec="seconds"
            ).replace("+00:00", "Z")
            if observed_at.tzinfo is None or observed_at.utcoffset() is None:
                raise ValueError
        except (TypeError, ValueError) as exc:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID") from exc
        counts = [raw.get(field) for field in ("retrieved_count", "eligible_count", "excluded_count")]
        if any(isinstance(item, bool) or type(item) is not int or item < 0 for item in counts):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        retrieved, eligible, excluded = counts
        reasons_raw = raw.get("exclusion_reasons")
        if type(reasons_raw) is not list:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        reasons: list[dict[str, Any]] = []
        for entry in reasons_raw:
            if (type(entry) is not dict or set(entry) != {"reason", "count"}
                    or type(entry.get("reason")) is not str
                    or re.fullmatch(r"[A-Z0-9_]{1,64}", entry["reason"]) is None
                    or isinstance(entry.get("count"), bool) or type(entry.get("count")) is not int
                    or entry["count"] <= 0):
                raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
            reasons.append({"reason": entry["reason"], "count": entry["count"]})
        if reasons != sorted(reasons, key=lambda item: item["reason"]):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        if sum(item["count"] for item in reasons) != excluded or retrieved != eligible + excluded:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        if partition_id == "SZ_A":
            if raw.get("reported_total") is not None or retrieved <= 0:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        elif (isinstance(raw.get("reported_total"), bool)
              or type(raw.get("reported_total")) is not int
              or raw["reported_total"] != retrieved or retrieved <= 0):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        normalized.append({
            "partition_id": partition_id,
            "provider_id": _OFFICIAL_CATALOG_PROVIDER_ID,
            "domain": domain,
            "query_identity": query_identity,
            "observed_at": observed_text,
            "reported_total": raw["reported_total"],
            "retrieved_count": retrieved,
            "eligible_count": eligible,
            "excluded_count": excluded,
            "exclusion_reasons": reasons,
            "coverage_basis": coverage_basis,
        })
    if sum(item["eligible_count"] for item in normalized) != expected_symbols:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
    return normalized


def _four_board_partitions(
    value: Any, *, provider_id: str, expected_symbols: int,
) -> list[dict[str, Any]]:
    """Validate and retain the source identity for each four-board partition."""
    from aq_next.data.four_board_directory import (
        FREE_BSE_PROVIDER_ID,
        OFFICIAL_BSE_PROVIDER_ID,
        PROVIDER_ID as COMPOSITE_PROVIDER_ID,
        TUSHARE_PROVIDER_ID as FALLBACK_PROVIDER_ID,
    )
    from aq_next.data.tushare_history import MAX_ROWS_PER_REQUEST, STOCK_BASIC_FIELDS

    if provider_id in {COMPOSITE_PROVIDER_ID, FREE_BSE_PROVIDER_ID, OFFICIAL_BSE_PROVIDER_ID}:
        bse_provider_id = "TUSHARE"
        if provider_id == OFFICIAL_BSE_PROVIDER_ID:
            from aq_next.data.official_bse_directory import (
                PROVIDER_ID as bse_provider_id,
            )
        elif provider_id == FREE_BSE_PROVIDER_ID:
            from aq_next.data.eastmoney_bse_directory import (
                PROVIDER_ID as bse_provider_id,
            )
        expected = {
            "BSE_A": (bse_provider_id, "BSE"),
            "SH_MAIN_A": (_OFFICIAL_CATALOG_PROVIDER_ID, None),
            "SH_STAR_A": (_OFFICIAL_CATALOG_PROVIDER_ID, None),
            "SZ_A": (_OFFICIAL_CATALOG_PROVIDER_ID, None),
        }
    elif provider_id == FALLBACK_PROVIDER_ID:
        expected = {
            "BSE_A": ("TUSHARE", "BSE"),
            "SSE_A": ("TUSHARE", "SSE"),
            "SZSE_A": ("TUSHARE", "SZSE"),
        }
    else:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
    if type(value) is not list or len(value) != len(expected):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")

    official_specs = {
        partition_id: (domain, query_identity, coverage_basis)
        for partition_id, domain, query_identity, coverage_basis in _OFFICIAL_PARTITIONS
    }
    normalized: list[dict[str, Any]] = []
    for raw in value:
        if type(raw) is not dict or set(raw) != _OFFICIAL_PARTITION_FIELDS:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        partition_id = raw.get("partition_id")
        if type(partition_id) is not str:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        source_provider, exchange = expected.get(partition_id, (None, None))
        if (
            source_provider is None
            or raw.get("provider_id") != source_provider
            or type(raw.get("query_identity")) is not str
            or not raw["query_identity"]
            or type(raw.get("coverage_basis")) is not str
            or not raw["coverage_basis"]
            or type(raw.get("observed_at")) is not str
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        if source_provider == _OFFICIAL_CATALOG_PROVIDER_ID:
            fixed = official_specs.get(partition_id)
            if fixed is None or (
                raw["domain"], raw["query_identity"], raw["coverage_basis"]
            ) != fixed:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        elif source_provider == "TUSHARE":
            if raw["domain"] != "CURRENT_LISTED_SECURITIES":
                raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
            fields = ",".join(STOCK_BASIC_FIELDS)
            query_identity = (
                f"stock_basic(exchange={exchange},list_status=L;fields={fields};"
                f"pagination=none;cap={MAX_ROWS_PER_REQUEST})"
            )
            expected_basis = (
                "Official stock_basic returns the complete exchange-filtered list in one response "
                "below the documented 6000-row cap; no page/offset parameter is exposed."
            )
            if raw["query_identity"] != query_identity or raw["coverage_basis"] != expected_basis:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        elif provider_id in {FREE_BSE_PROVIDER_ID, OFFICIAL_BSE_PROVIDER_ID} and partition_id == "BSE_A":
            if provider_id == OFFICIAL_BSE_PROVIDER_ID:
                from aq_next.data.official_bse_directory import COVERAGE_BASIS, QUERY_IDENTITY
            else:
                from aq_next.data.eastmoney_bse_directory import COVERAGE_BASIS, QUERY_IDENTITY
            if (
                raw["domain"], raw["query_identity"], raw["coverage_basis"]
            ) != ("CURRENT_LISTED_SECURITIES", QUERY_IDENTITY, COVERAGE_BASIS):
                raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        else:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        try:
            observed_at = datetime.fromisoformat(raw["observed_at"].replace("Z", "+00:00"))
            if observed_at.tzinfo is None or observed_at.utcoffset() is None:
                raise ValueError
            observed_text = observed_at.astimezone(timezone.utc).isoformat(
                timespec=(
                    "auto" if provider_id in {FREE_BSE_PROVIDER_ID, OFFICIAL_BSE_PROVIDER_ID} and partition_id == "BSE_A"
                    else "seconds"
                ),
            ).replace("+00:00", "Z")
        except (TypeError, ValueError) as exc:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID") from exc
        counts = [
            raw.get(field)
            for field in ("retrieved_count", "eligible_count", "excluded_count")
        ]
        if any(
            isinstance(item, bool) or type(item) is not int or item < 0
            for item in counts
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        retrieved, eligible, excluded = counts
        if (
            observed_text != raw["observed_at"]
            or retrieved <= 0
            or retrieved != eligible + excluded
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        reported_total = raw.get("reported_total")
        if partition_id == "SZ_A":
            if reported_total is not None:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        elif (
            isinstance(reported_total, bool)
            or type(reported_total) is not int
            or reported_total != retrieved
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        reasons_raw = raw.get("exclusion_reasons")
        if type(reasons_raw) is not list:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        reasons: list[dict[str, Any]] = []
        for entry in reasons_raw:
            if (
                type(entry) is not dict
                or set(entry) != {"reason", "count"}
                or type(entry.get("reason")) is not str
                or re.fullmatch(r"[A-Z0-9_]{1,64}", entry["reason"]) is None
                or isinstance(entry.get("count"), bool)
                or type(entry.get("count")) is not int
                or entry["count"] <= 0
            ):
                raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
            reasons.append({"reason": entry["reason"], "count": entry["count"]})
        if (
            reasons != sorted(reasons, key=lambda item: item["reason"])
            or sum(item["count"] for item in reasons) != excluded
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        normalized.append({
            "partition_id": partition_id,
            "provider_id": source_provider,
            "domain": raw["domain"],
            "query_identity": raw["query_identity"],
            "observed_at": observed_text,
            "reported_total": reported_total,
            "retrieved_count": retrieved,
            "eligible_count": eligible,
            "excluded_count": excluded,
            "exclusion_reasons": reasons,
            "coverage_basis": raw["coverage_basis"],
        })
    if (
        [item["partition_id"] for item in normalized]
        != sorted(expected)
        or sum(item["eligible_count"] for item in normalized) != expected_symbols
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
    return normalized


def _universe_fields(payload: Mapping[str, Any], symbols: Sequence[str]) -> dict[str, Any]:
    present = _UNIVERSE_MODE_FIELDS & set(payload)
    if not present:
        return {}
    if present != _UNIVERSE_MODE_FIELDS:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
    if payload.get("universe_mode") != _ALL_MARKET_MODE or payload.get("research_mode") != _LAYERED_RESEARCH_MODE:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
    binding = payload.get("catalog_binding")
    if type(binding) is not dict or not _CATALOG_BINDING_FIELDS <= set(binding):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
    provider_id = binding.get("provider_id")
    from aq_next.data.four_board_directory import (
        FREE_BSE_PROVIDER_ID as FOUR_BOARD_FREE_BSE_PROVIDER_ID,
        FREE_BSE_SOURCE_IDENTITY as FOUR_BOARD_FREE_BSE_SOURCE_IDENTITY,
        OFFICIAL_BSE_PROVIDER_ID as FOUR_BOARD_OFFICIAL_BSE_PROVIDER_ID,
        OFFICIAL_BSE_SOURCE_IDENTITY as FOUR_BOARD_OFFICIAL_BSE_SOURCE_IDENTITY,
        OFFICIAL_BSE_SOURCE_CLAIM,
        MARKET as FOUR_BOARD_MARKET,
        PROVIDER_ID as FOUR_BOARD_PROVIDER_ID,
        SCHEMA as FOUR_BOARD_SCHEMA,
        SOURCE_IDENTITY as FOUR_BOARD_SOURCE_IDENTITY,
        TUSHARE_PROVIDER_ID as FOUR_BOARD_TUSHARE_PROVIDER_ID,
        TUSHARE_SOURCE_IDENTITY as FOUR_BOARD_TUSHARE_SOURCE_IDENTITY,
    )

    four_board_provider = (
        type(provider_id) is str
        and provider_id in {
            FOUR_BOARD_PROVIDER_ID, FOUR_BOARD_TUSHARE_PROVIDER_ID,
            FOUR_BOARD_FREE_BSE_PROVIDER_ID,
            FOUR_BOARD_OFFICIAL_BSE_PROVIDER_ID,
        }
    )
    if provider_id == _CATALOG_PROVIDER_ID:
        if set(binding) != _CATALOG_BINDING_FIELDS:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
    elif provider_id == _OFFICIAL_CATALOG_PROVIDER_ID:
        if set(binding) != _CATALOG_BINDING_FIELDS | _OFFICIAL_CATALOG_FIELDS:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
    elif four_board_provider:
        if set(binding) != _CATALOG_BINDING_FIELDS | _OFFICIAL_CATALOG_FIELDS:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
    else:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
    expected_schema = FOUR_BOARD_SCHEMA if four_board_provider else _CATALOG_SCHEMA
    expected_market = FOUR_BOARD_MARKET if four_board_provider else _CATALOG_MARKET
    if (
        binding.get("schema") != expected_schema
        or binding.get("market") != expected_market
        or type(binding.get("observed_at")) is not str
        or type(binding.get("catalog_digest")) is not str
        or _DIGEST.fullmatch(binding["catalog_digest"]) is None
        or type(binding.get("symbols_digest")) is not str
        or _DIGEST.fullmatch(binding["symbols_digest"]) is None
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
    try:
        observed_at = datetime.fromisoformat(binding["observed_at"].replace("Z", "+00:00"))
        if observed_at.tzinfo is None or observed_at.utcoffset() is None:
            raise ValueError
        observed_at_text = observed_at.astimezone(timezone.utc).isoformat(
            timespec="seconds"
        ).replace("+00:00", "Z")
    except (TypeError, ValueError) as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID") from exc
    counts = [binding.get(field) for field in ("reported_total", "retrieved_count", "eligible_count")]
    if any(isinstance(value, bool) or type(value) is not int for value in counts):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
    reported, retrieved, eligible = counts
    official_extras: dict[str, Any] = {}
    if provider_id == _OFFICIAL_CATALOG_PROVIDER_ID:
        coverage_note = binding.get("coverage_note")
        if (
            binding.get("source_identity") != _OFFICIAL_SOURCE_IDENTITY
            or binding.get("listing_effective_at") is not None
            or binding.get("cross_source_reconciliation") != "UNKNOWN"
            or coverage_note not in (
                _OFFICIAL_COVERAGE_NOTE,
                _LEGACY_OFFICIAL_COVERAGE_NOTE,
            )
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        parts = _official_partitions(binding.get("partitions"), len(symbols))
        partition_raw = sum(item["retrieved_count"] for item in parts)
        partition_excluded = sum(item["excluded_count"] for item in parts)
        if partition_raw != retrieved or partition_excluded != retrieved - len(symbols):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        official_extras = {
            "source_identity": _OFFICIAL_SOURCE_IDENTITY,
            "partitions": parts,
            "listing_effective_at": None,
            "cross_source_reconciliation": "UNKNOWN",
            "coverage_note": coverage_note,
        }
    elif four_board_provider:
        expected_identity = (
            FOUR_BOARD_SOURCE_IDENTITY
            if provider_id == FOUR_BOARD_PROVIDER_ID
            else FOUR_BOARD_FREE_BSE_SOURCE_IDENTITY
            if provider_id == FOUR_BOARD_FREE_BSE_PROVIDER_ID
            else FOUR_BOARD_OFFICIAL_BSE_SOURCE_IDENTITY
            if provider_id == FOUR_BOARD_OFFICIAL_BSE_PROVIDER_ID
            else FOUR_BOARD_TUSHARE_SOURCE_IDENTITY
        )
        expected_reconciliation = (
            "DISJOINT_EXCHANGE_PARTITIONS"
            if provider_id in {FOUR_BOARD_PROVIDER_ID, FOUR_BOARD_FREE_BSE_PROVIDER_ID, FOUR_BOARD_OFFICIAL_BSE_PROVIDER_ID}
            else "SINGLE_PROVIDER_ALL_EXCHANGES"
        )
        coverage_note = binding.get("coverage_note")
        source_claim = (
            OFFICIAL_BSE_SOURCE_CLAIM
            if provider_id == FOUR_BOARD_OFFICIAL_BSE_PROVIDER_ID else
            "Shanghai/Shenzhen came from the original official directory; "
            "Beijing came from Eastmoney current membership and listing-date metadata."
            if provider_id == FOUR_BOARD_FREE_BSE_PROVIDER_ID else
            "All three exchanges came from TuShare stock_basic fallback."
            if provider_id == FOUR_BOARD_TUSHARE_PROVIDER_ID else
            "Shanghai/Shenzhen came from the original official directory; "
            "Beijing came from TuShare stock_basic."
        )
        coverage_prefix = (
            r"Current listed membership only; no historical point-in-time status claim\. "
            if provider_id in {FOUR_BOARD_FREE_BSE_PROVIDER_ID, FOUR_BOARD_OFFICIAL_BSE_PROVIDER_ID} else
            r"Current list_status=L only; no historical point-in-time status claim\. "
        )
        note_match = (
            re.fullmatch(
                coverage_prefix
                + r"(?:Minimum listing age of "
                r"(?P<years>0|[1-9][0-9]?) calendar years was applied|"
                r"Minimum listing age of "
                r"(?P<months>[1-9]|[1-9][0-9]|1[0-2][0-9]) calendar months was applied "
                r"\(listing-date anniversary clamped to the last day of the target month\))"
                r"\. "
                + re.escape(source_claim),
                coverage_note,
            )
            if type(coverage_note) is str else None
        )
        age_match = (
            note_match is not None
            and (
                int(note_match.group("years")) <= 20
                if note_match.group("years") is not None
                else int(note_match.group("months")) <= 120
            )
        )
        if (
            binding.get("source_identity") != expected_identity
            or binding.get("listing_effective_at") is not None
            or binding.get("cross_source_reconciliation") != expected_reconciliation
            or not age_match
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        parts = _four_board_partitions(
            binding.get("partitions"),
            provider_id=provider_id,
            expected_symbols=len(symbols),
        )
        partition_raw = sum(item["retrieved_count"] for item in parts)
        partition_excluded = sum(item["excluded_count"] for item in parts)
        if partition_raw != retrieved or partition_excluded != retrieved - len(symbols):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
        official_extras = {
            "source_identity": expected_identity,
            "partitions": parts,
            "listing_effective_at": None,
            "cross_source_reconciliation": expected_reconciliation,
            "coverage_note": coverage_note,
        }
    if (
        observed_at_text != binding["observed_at"]
        or not 1 <= reported <= _MAX_CATALOG_SYMBOLS
        or retrieved != reported
        or eligible != len(symbols)
        or not 1 <= eligible <= reported
        or len(symbols) > _MAX_CATALOG_SYMBOLS
        or list(symbols) != sorted(symbols)
        or _symbols_digest(symbols) != binding["symbols_digest"]
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
    return {
        "universe_mode": _ALL_MARKET_MODE,
        "research_mode": _LAYERED_RESEARCH_MODE,
        "catalog_binding": {
            "schema": expected_schema,
            "provider_id": provider_id,
            "market": expected_market,
            "observed_at": observed_at_text,
            "catalog_digest": binding["catalog_digest"],
            "symbols_digest": binding["symbols_digest"],
            "reported_total": reported,
            "retrieved_count": retrieved,
            "eligible_count": eligible,
            **official_extras,
        },
    }


def _cadence_fields(payload: Mapping[str, Any]) -> dict[str, int]:
    """Validate optional Stage 1 cadence values without changing old bodies."""
    present = _CADENCE_FIELDS & set(payload)
    if not present:
        return {}
    if (
        payload.get("universe_mode") != _ALL_MARKET_MODE
        or payload.get("research_mode") != _LAYERED_RESEARCH_MODE
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_CADENCE_INVALID")
    research = payload.get("research_interval_minutes")
    observation = payload.get("market_observation_interval_seconds")
    if (
        ("research_interval_minutes" in present
         and (type(research) is not int or not 5 <= research <= 120))
        or ("market_observation_interval_seconds" in present
            and (type(observation) is not int or not 30 <= observation <= 300))
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_CADENCE_INVALID")
    return {key: payload[key] for key in present}


_CONFIG_LOCKS_GUARD = RLock()
_CONFIG_LOCKS: dict[str, RLock] = {}
_BODY_FIELDS = frozenset(
    {
        "schema",
        "status",
        "command_key",
        "account_id",
        "initial_cash",
        "strategy_version",
        "policy_id",
        "policy_digest",
        "calendar_id",
        "calendar_digest",
        "schedule_id",
        "schedule_version",
        "schedule",
        "symbols",
        "model_grant_id",
        "model_grant_version",
        "model_account_id",
        "model_name",
        "model_provider_id",
        "local_model_resource_dir",
        "data_binding_id",
        "clock_binding_id",
    }
    # The optional risk envelope.  These are *not* a second policy: they are
    # the operator-facing knobs the policy builder reads, and they enter the
    # digest through ``expected_binding_digests`` like every other input.  They
    # are in the body-field set so the reader accepts them, but they are
    # deliberately absent from ``_REQUEST_FIELDS`` and from
    # ``_DERIVATION_REQUIRED``/``_DERIVATION_OPTIONAL`` -- see the block comment
    # above ``_RISK_FIELDS`` for why an omitted knob must stay omitted rather
    # than be materialized into a default.
    | _RISK_FIELDS
    # The optional research scope.  Recorded on the body for auditability but
    # never forwarded to the policy builder, so it moves no digest.
    | _SCOPE_FIELDS
    | _CLOSEOUT_FIELDS
    | _UNIVERSE_MODE_FIELDS
    | _CADENCE_FIELDS
    | _CONFIG_V4_FIELDS
    | _CONFIG_V5_FIELDS
    | _CONFIG_V6_FIELDS
    | _CONFIG_V7_FIELDS
)
# The sixteen fields every request must carry, and the only fields a request
# may carry.  Kept as a separate name because the two sets now differ: the body
# may additionally hold the optional risk envelope and research scope, plus the
# five bookkeeping fields ``_build_body`` adds (``schema``/``status``/
# ``command_key``) and the two the caller's account supplies
# (``account_id``/``initial_cash``).
_BOOKKEEPING_FIELDS = frozenset(
    {"schema", "status", "command_key", "account_id", "initial_cash"}
)
_OPTIONAL_FIELDS = (
    _RISK_FIELDS | _SCOPE_FIELDS | _CLOSEOUT_FIELDS | _UNIVERSE_MODE_FIELDS
    | _CADENCE_FIELDS | frozenset({"local_model_resource_dir"})
)
_REQUEST_FIELDS = (
    _BODY_FIELDS - _OPTIONAL_FIELDS - _BOOKKEEPING_FIELDS
    - _CONFIG_V4_FIELDS - _CONFIG_V5_FIELDS - _CONFIG_V6_FIELDS - _CONFIG_V7_FIELDS
)
assert len(_REQUEST_FIELDS) == 16, sorted(_REQUEST_FIELDS)
_SCHEDULE_FIELDS = {
    "schedule_id",
    "version",
    "calendar_id",
    "trading_days",
    "run_times",
    "window_start",
    "window_end",
    "freeze_time",
    "max_lateness_seconds",
    "max_clock_uncertainty_seconds",
    "timezone",
    "schema",
}


def _canonical(value: Any) -> str:
    return json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
    )


def _identifier(value: object, field: str) -> str:
    if type(value) is not str or _IDENTIFIER.fullmatch(value) is None:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", field)
    return value


def _local_model_resource_directory(value: object, *, model_name: str, provider_id: str) -> str:
    field = "local_model_resource_dir"
    if (
        provider_id != "llama-cpp"
        or model_name != "aqn-qwen3-4b-pinned-candidate"
        or type(value) is not str
        or not value.strip()
        or len(value) > 32760
        or "\x00" in value
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", field)
    path = PureWindowsPath(value.strip())
    if (
        not path.is_absolute()
        or re.fullmatch(r"[A-Za-z]:", path.drive) is None
        or ".." in path.parts
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", field)
    return str(path)


def _clock_binding_id(value: object) -> str:
    binding_id = _identifier(value, "clock_binding_id")
    if binding_id not in _CLOCK_BINDING_IDS:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", "clock_binding_id")
    return binding_id


def _digest(value: object, field: str) -> str:
    if type(value) is not str or _DIGEST.fullmatch(value) is None:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", field)
    return value


def validate_config6_derivation_choices(value: object) -> dict[str, Any]:
    """Validate CONFIG/6 Setup choices without resolving owners.

    The six pre-existing choices remain required. Listing months is an
    optional additive choice for older clients and canonicalizes to 12.
    Browser choices are not a source of route facts, identities, or rights.
    """
    invalid = "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID"
    if (
        type(value) is not dict
        or _CONFIG6_CHOICE_FIELDS - set(value)
        or set(value) - (_CONFIG6_CHOICE_FIELDS | _CONFIG6_CHOICE_OPTIONAL_FIELDS)
    ):
        raise PaperAccountConfigError(invalid)
    model_name = value.get("model_name")
    if type(model_name) is not str or _IDENTIFIER.fullmatch(model_name) is None:
        raise PaperAccountConfigError(invalid)
    fraction = value.get("max_cash_fraction")
    if type(fraction) is not str or _CONFIG6_CHOICE_DECIMAL.fullmatch(fraction) is None:
        raise PaperAccountConfigError(invalid)
    try:
        parsed_fraction = Decimal(fraction)
    except (InvalidOperation, ValueError) as exc:
        raise PaperAccountConfigError(invalid) from exc
    if not parsed_fraction.is_finite() or not Decimal("0") < parsed_fraction <= Decimal("1"):
        raise PaperAccountConfigError(invalid)
    integer_bounds = {
        "max_position_lots": (1, _MAX_POSITION_LOTS_CEILING),
        "research_interval_minutes": (5, 120),
        "market_observation_interval_seconds": (30, 300),
    }
    normalized: dict[str, Any] = {
        "model_name": model_name,
        "max_cash_fraction": fraction,
    }
    for field, (minimum, maximum) in integer_bounds.items():
        selected = value.get(field)
        if type(selected) is not int or not minimum <= selected <= maximum:
            raise PaperAccountConfigError(invalid)
        normalized[field] = selected
    listing_months = value.get("minimum_listing_calendar_months", 12)
    if (
        isinstance(listing_months, bool)
        or type(listing_months) is not int
        or not _MIN_LISTING_CALENDAR_MONTHS[0]
            <= listing_months <= _MIN_LISTING_CALENDAR_MONTHS[1]
    ):
        raise PaperAccountConfigError(invalid)
    normalized["minimum_listing_calendar_months"] = listing_months
    closeout = value.get("closeout_choice")
    if type(closeout) is not str or closeout not in _CONFIG6_CLOSEOUT_CHOICES:
        raise PaperAccountConfigError(invalid)
    normalized["closeout_choice"] = closeout
    return normalized


def validate_config6_derivation_request(value: object) -> dict[str, Any]:
    """Validate the exact parsed Stage14 derive DTO.

    HTTP framing and duplicate-key handling belong to ``web.py``. This helper
    accepts only the already-parsed object and never guesses a legacy request
    from a partial CONFIG/6 shape.
    """
    invalid = "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID"
    if (
        type(value) is not dict
        or set(value) != _CONFIG6_DERIVATION_REQUEST_FIELDS
        or value.get("schema") != CONFIG6_DERIVATION_REQUEST_SCHEMA
    ):
        raise PaperAccountConfigError(invalid)
    try:
        command_key = validate_command_key(value.get("command_key"))
    except PaperAccountError as exc:
        raise PaperAccountConfigError(invalid) from exc
    try:
        choices = validate_config6_derivation_choices(value.get("choices"))
    except PaperAccountConfigError as exc:
        raise PaperAccountConfigError(invalid) from exc
    return {
        "schema": CONFIG6_DERIVATION_REQUEST_SCHEMA,
        "command_key": command_key,
        "choices": choices,
    }


def validate_config6_configure_request(value: object) -> dict[str, Any]:
    """Validate the exact parsed CONFIG/6 confirmation DTO."""
    invalid = "ACCOUNT_CONFIG_CONFIGURE_REQUEST_INVALID"
    if (
        type(value) is not dict
        or set(value) != _CONFIG6_CONFIGURE_REQUEST_FIELDS
        or value.get("schema") != CONFIG6_CONFIGURE_REQUEST_SCHEMA
    ):
        raise PaperAccountConfigError(invalid)
    try:
        command_key = validate_command_key(value.get("command_key"))
    except PaperAccountError as exc:
        raise PaperAccountConfigError(invalid) from exc
    reference = value.get("derivation_ref")
    if type(reference) is not str or _CONFIG6_DERIVATION_REF.fullmatch(reference) is None:
        raise PaperAccountConfigError(invalid)
    return {
        "schema": CONFIG6_CONFIGURE_REQUEST_SCHEMA,
        "command_key": command_key,
        "derivation_ref": reference,
    }


def config6_blockers_in_contract_order(values: object) -> list[dict[str, str]]:
    """Return a sorted, deduplicated Stage14 blocker list.

    Accepted inputs are owner-issued blocker records (or their exact public
    ``{owner, code}`` projection). The original owner code remains intact.
    """
    if type(values) not in (list, tuple):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_CANDIDATE_ADMISSION_INVALID")
    owner_rank = {
        owner: index for index, owner in enumerate(_CONFIG6_ADMISSION_OWNER_ORDER)
    }
    blockers: set[tuple[str, str]] = set()
    for item in values:
        if type(item) is dict:
            if set(item) != {"owner", "code"}:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_CANDIDATE_ADMISSION_INVALID")
            owner, code = item["owner"], item["code"]
        else:
            owner, code = getattr(item, "owner", None), getattr(item, "code", None)
        if (
            type(owner) is not str or owner not in owner_rank
            or type(code) is not str
            or re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", code) is None
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_CANDIDATE_ADMISSION_INVALID")
        blockers.add((owner, code))
    return [
        {"owner": owner, "code": code}
        for owner, code in sorted(
            blockers, key=lambda pair: (owner_rank[pair[0]], pair[1]),
        )
    ]


def _config6_json_object(value: object, field: str, error_code: str) -> dict[str, Any]:
    if type(value) is not dict:
        raise PaperAccountConfigError(error_code, field)
    try:
        encoded = _canonical(value).encode("utf-8")
        if len(encoded) > MAX_BYTES:
            raise ValueError("projection exceeds CONFIG/6 bound")
        return json.loads(encoded.decode("utf-8"))
    except (TypeError, ValueError, RecursionError) as exc:
        raise PaperAccountConfigError(error_code, field) from exc


def _config6_candidate_unsigned(
    *, account_id: object, initial_cash: object, profile_binding: object,
    profile_lease_generation: object, choices: object,
    model_route_generation: object, server_defaults: object,
    planned_model_grant: object, source_projection: object,
) -> dict[str, Any]:
    invalid = "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID"
    if type(account_id) is not str or _IDENTIFIER.fullmatch(account_id) is None:
        raise PaperAccountConfigError(invalid)
    try:
        cash = validate_initial_cash(initial_cash)
    except PaperAccountError as exc:
        raise PaperAccountConfigError(invalid) from exc
    if type(profile_binding) is not str or _DIGEST.fullmatch(profile_binding) is None:
        raise PaperAccountConfigError(invalid)
    if profile_lease_generation is not None and (
        type(profile_lease_generation) is not int or profile_lease_generation < 0
    ):
        raise PaperAccountConfigError(invalid)
    if model_route_generation is not None and (
        type(model_route_generation) is not int or model_route_generation < 0
    ):
        raise PaperAccountConfigError(invalid)
    return {
        "schema": CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA,
        "account_id": account_id,
        "initial_cash": cash,
        "profile_binding": profile_binding,
        "profile_lease_generation": profile_lease_generation,
        "choices": validate_config6_derivation_choices(choices),
        "model_route_generation": model_route_generation,
        "server_defaults": _config6_json_object(
            server_defaults, "server_defaults", invalid,
        ),
        "planned_model_grant": _config6_json_object(
            planned_model_grant, "planned_model_grant", invalid,
        ),
        "source_projection": _config6_json_object(
            source_projection, "source_projection", invalid,
        ),
    }


def build_config6_prospective_candidate(
    *, account_id: str, initial_cash: str, profile_binding: str,
    profile_lease_generation: int | None, choices: Mapping[str, Any],
    model_route_generation: int | None, server_defaults: Mapping[str, Any],
    planned_model_grant: Mapping[str, Any], source_projection: Mapping[str, Any],
) -> dict[str, Any]:
    """Build a detached candidate projection and its SHA-256 identity.

    ``planned_model_grant`` and ``source_projection`` are server-owned JSON
    projections. This helper neither resolves them nor issues an owner right.
    A missing route generation remains ``None``; it is never replaced with a
    made-up zero. The current ProfileLease API has no public generation, so
    callers preserve that absence as ``None`` until the original owner adds it.
    """
    unsigned = _config6_candidate_unsigned(
        account_id=account_id, initial_cash=initial_cash,
        profile_binding=profile_binding,
        profile_lease_generation=profile_lease_generation, choices=choices,
        model_route_generation=model_route_generation,
        server_defaults=server_defaults,
        planned_model_grant=planned_model_grant,
        source_projection=source_projection,
    )
    canonical_unsigned = _canonical(unsigned).encode("utf-8")
    if len(canonical_unsigned) > MAX_BYTES:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID")
    candidate = dict(unsigned)
    candidate["prospective_candidate_digest"] = hashlib.sha256(canonical_unsigned).hexdigest()
    return candidate


def validate_config6_prospective_candidate(value: object) -> dict[str, Any]:
    """Validate a candidate DTO, including its canonical projection digest."""
    if (
        type(value) is not dict
        or set(value) != _CONFIG6_PROSPECTIVE_CANDIDATE_FIELDS
        or value.get("schema") != CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID")
    unsigned = _config6_candidate_unsigned(
        account_id=value.get("account_id"),
        initial_cash=value.get("initial_cash"),
        profile_binding=value.get("profile_binding"),
        profile_lease_generation=value.get("profile_lease_generation"),
        choices=value.get("choices"),
        model_route_generation=value.get("model_route_generation"),
        server_defaults=value.get("server_defaults"),
        planned_model_grant=value.get("planned_model_grant"),
        source_projection=value.get("source_projection"),
    )
    canonical_unsigned = _canonical(unsigned).encode("utf-8")
    if len(canonical_unsigned) > MAX_BYTES:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID")
    supplied_digest = value.get("prospective_candidate_digest")
    expected_digest = hashlib.sha256(canonical_unsigned).hexdigest()
    if type(supplied_digest) is not str or supplied_digest != expected_digest:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_PROSPECTIVE_CANDIDATE_DIGEST_INVALID")
    result = dict(unsigned)
    result["prospective_candidate_digest"] = expected_digest
    return result


def _config6_prospective_v2_invalid(field: str | None = None) -> PaperAccountConfigError:
    return PaperAccountConfigError(
        "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID",
        field or "prospective candidate /2",
    )


def _config6_prospective_v2_json_value(
    value: object, *, depth: int = 0,
) -> object:
    """Copy JSON values into detached built-ins and refuse non-JSON numbers."""
    if depth > 32:
        raise _config6_prospective_v2_invalid("projection depth")
    if isinstance(value, Mapping):
        result: dict[str, object] = {}
        for key, nested in value.items():
            if type(key) is not str:
                raise _config6_prospective_v2_invalid("projection key")
            result[key] = _config6_prospective_v2_json_value(
                nested, depth=depth + 1,
            )
        return result
    if type(value) in (list, tuple):
        return [
            _config6_prospective_v2_json_value(nested, depth=depth + 1)
            for nested in value
        ]
    if value is None or type(value) in (str, int, bool):
        return value
    # In particular, floats (including NaN and infinities), Decimal, bytes,
    # and custom scalar objects never enter the canonical seed.
    raise _config6_prospective_v2_invalid("non-JSON projection value")


def _config6_prospective_v2_assert_public_projection(value: object) -> None:
    if isinstance(value, Mapping):
        for key, nested in value.items():
            normalized = "".join(character for character in key.casefold() if character.isalnum())
            if (
                normalized in _CONFIG6_PROSPECTIVE_V2_FORBIDDEN_PROJECTION_KEYS
                or normalized.startswith("owner")
                or normalized in {"ref", "reference"}
                or any(
                    fragment in normalized
                    for fragment in (
                        "secret", "credential", "password", "authorization",
                        "apikey", "privatekey", "bearertoken", "accesskey",
                        "rightsreceipt", "providerfact", "capacitybasis",
                        "maxinputbytes", "maxoutputtokens", "contexttokens",
                        "maxresponsebytes", "observedat", "latency",
                    )
                )
                or (
                    normalized.endswith("ref")
                    and any(part in normalized for part in ("candidate", "derivation", "owner"))
                )
            ):
                raise _config6_prospective_v2_invalid("non-public projection field")
            _config6_prospective_v2_assert_public_projection(nested)
    elif type(value) in (list, tuple):
        for nested in value:
            _config6_prospective_v2_assert_public_projection(nested)


def _config6_prospective_v2_validate_source_scope(value: object) -> dict[str, object]:
    """Accept only the normalized public route selection used by CONFIG/6.

    The settings digest binds the full saved settings snapshot. This separate
    projection contains only the selected provider/model and public endpoint
    identity; it must not become a second, open-ended provider configuration.
    """
    if type(value) is not dict or set(value) != _CONFIG6_PROSPECTIVE_CANDIDATE_V2_SOURCE_SCOPE_FIELDS:
        raise _config6_prospective_v2_invalid("selected_source_route_scope_projection")

    provider_id = value.get("provider_id")
    requested_model_id = value.get("requested_model_id")
    if (
        type(provider_id) is not str
        or _IDENTIFIER.fullmatch(provider_id) is None
        or type(requested_model_id) is not str
        or _IDENTIFIER.fullmatch(requested_model_id) is None
    ):
        raise _config6_prospective_v2_invalid("selected_source_route_scope_projection")

    route_scope = value.get("route_scope")
    if (
        type(route_scope) is not dict
        or set(route_scope) != _CONFIG6_PROSPECTIVE_CANDIDATE_V2_ROUTE_SCOPE_FIELDS
    ):
        raise _config6_prospective_v2_invalid("selected_source_route_scope_projection.route_scope")
    endpoint = route_scope.get("endpoint_identity")
    try:
        parsed_endpoint = urlsplit(endpoint) if type(endpoint) is str else None
        endpoint_is_safe = (
            parsed_endpoint is not None
            and 0 < len(endpoint) <= 2048
            and endpoint == endpoint.strip()
            and endpoint == endpoint.rstrip("/")
            and parsed_endpoint.scheme in {"http", "https"}
            and bool(parsed_endpoint.hostname)
            and (
                parsed_endpoint.port is None
                or 1 <= parsed_endpoint.port <= 65535
            )
            and parsed_endpoint.username is None
            and parsed_endpoint.password is None
            and not parsed_endpoint.query
            and not parsed_endpoint.fragment
            and not any(character.isspace() or ord(character) < 0x20 for character in endpoint)
        )
    except (TypeError, ValueError):
        endpoint_is_safe = False
    if not endpoint_is_safe:
        raise _config6_prospective_v2_invalid(
            "selected_source_route_scope_projection.route_scope.endpoint_identity"
        )
    return value


def _config6_prospective_v2_normalize_seed(
    seed_payload: object,
) -> dict[str, object]:
    if not isinstance(seed_payload, Mapping):
        raise _config6_prospective_v2_invalid("seed payload")
    if set(seed_payload) != _CONFIG6_PROSPECTIVE_CANDIDATE_V2_SEED_FIELDS:
        raise _config6_prospective_v2_invalid("seed fields")

    detached = _config6_prospective_v2_json_value(seed_payload)
    if type(detached) is not dict or set(detached) != _CONFIG6_PROSPECTIVE_CANDIDATE_V2_SEED_FIELDS:
        raise _config6_prospective_v2_invalid("seed fields")
    if detached["schema"] != CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2:
        # The builder never upgrades /1 or unknown schema markers into /2.
        raise _config6_prospective_v2_invalid("schema")

    account_id = detached["account_id"]
    if type(account_id) is not str or _IDENTIFIER.fullmatch(account_id) is None:
        raise _config6_prospective_v2_invalid("account_id")
    cash_minor = detached["initial_cash_minor"]
    if type(cash_minor) is not int or cash_minor <= 0:
        raise _config6_prospective_v2_invalid("initial_cash_minor")
    for field in (
        "profile_binding_hash", "profile_lease_instance_nonce",
        "public_model_route_projection_digest",
    ):
        value = detached[field]
        if type(value) is not str or _DIGEST.fullmatch(value) is None:
            raise _config6_prospective_v2_invalid(field)
    for field in (
        "profile_lease_lifecycle_generation", "public_model_route_generation",
    ):
        value = detached[field]
        if type(value) is not int or value <= 0:
            raise _config6_prospective_v2_invalid(field)

    choices_value = detached["canonical_choices"]
    if type(choices_value) is not dict:
        raise _config6_prospective_v2_invalid("canonical_choices")
    try:
        choices = validate_config6_derivation_choices(choices_value)
    except PaperAccountConfigError as exc:
        raise _config6_prospective_v2_invalid("canonical_choices") from exc

    defaults_value = detached["server_defaults"]
    if type(defaults_value) is not dict or set(defaults_value) != _CONFIG6_PROSPECTIVE_CANDIDATE_V2_SERVER_DEFAULT_FIELDS:
        raise _config6_prospective_v2_invalid("server_defaults")
    if (
        defaults_value.get("universe_mode") != "ALL_MARKET"
        or defaults_value.get("research_mode") != "LAYERED"
        or defaults_value.get("strategy_version") != "paper-default@1"
    ):
        raise _config6_prospective_v2_invalid("server_defaults")
    for field in ("schedule_id", "calendar_id"):
        value = defaults_value.get(field)
        if type(value) is not str or _IDENTIFIER.fullmatch(value) is None:
            raise _config6_prospective_v2_invalid(f"server_defaults.{field}")
    schedule_version = defaults_value.get("schedule_version")
    if type(schedule_version) is not int or schedule_version <= 0:
        raise _config6_prospective_v2_invalid("server_defaults.schedule_version")
    calendar_digest = defaults_value.get("calendar_digest")
    if type(calendar_digest) is not str or _DIGEST.fullmatch(calendar_digest) is None:
        raise _config6_prospective_v2_invalid("server_defaults.calendar_digest")
    trading_days = defaults_value.get("trading_days")
    if type(trading_days) is not list or not trading_days:
        raise _config6_prospective_v2_invalid("server_defaults.trading_days")
    normalized_days: list[str] = []
    for day in trading_days:
        if type(day) is not str:
            raise _config6_prospective_v2_invalid("server_defaults.trading_days")
        try:
            canonical_day = datetime.strptime(day, "%Y-%m-%d").date().isoformat()
        except ValueError as exc:
            raise _config6_prospective_v2_invalid("server_defaults.trading_days") from exc
        if canonical_day != day or day in normalized_days:
            raise _config6_prospective_v2_invalid("server_defaults.trading_days")
        normalized_days.append(day)
    clock_display = defaults_value.get("trusted_clock_display_name")
    if (
        type(clock_display) is not str
        or not clock_display.strip()
        or clock_display != clock_display.strip()
    ):
        raise _config6_prospective_v2_invalid("server_defaults.trusted_clock_display_name")
    _config6_prospective_v2_assert_public_projection(defaults_value)

    grant_value = detached["planned_grant_identity"]
    if (
        type(grant_value) is not dict
        or set(grant_value) != _CONFIG6_PROSPECTIVE_CANDIDATE_V2_GRANT_IDENTITY_FIELDS
    ):
        raise _config6_prospective_v2_invalid("planned_grant_identity")
    expected_grant_id = "paper-model-grant-" + hashlib.sha256(
        account_id.encode("utf-8")
    ).hexdigest()[:24]
    if (
        grant_value.get("account_id") != account_id
        or grant_value.get("model_account_id") != account_id
        or grant_value.get("model_grant_id") != expected_grant_id
        or type(grant_value.get("model_grant_version")) is not int
        or grant_value.get("model_grant_version") != 1
    ):
        raise _config6_prospective_v2_invalid("planned_grant_identity")

    source_scope = detached["selected_source_route_scope_projection"]
    source_scope = _config6_prospective_v2_validate_source_scope(source_scope)
    _config6_prospective_v2_assert_public_projection(source_scope)
    if source_scope["requested_model_id"] != choices["model_name"]:
        raise _config6_prospective_v2_invalid(
            "selected_source_route_scope_projection.requested_model_id"
        )

    result: dict[str, object] = {
        "schema": CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
        "account_id": account_id,
        "initial_cash_minor": cash_minor,
        "profile_binding_hash": detached["profile_binding_hash"],
        "profile_lease_instance_nonce": detached["profile_lease_instance_nonce"],
        "profile_lease_lifecycle_generation": detached[
            "profile_lease_lifecycle_generation"
        ],
        "canonical_choices": choices,
        "public_model_route_projection_digest": detached[
            "public_model_route_projection_digest"
        ],
        "public_model_route_generation": detached["public_model_route_generation"],
        "server_defaults": defaults_value,
        "planned_grant_identity": grant_value,
        "selected_source_route_scope_projection": source_scope,
    }
    try:
        encoded = _canonical(result).encode("utf-8")
    except (TypeError, ValueError, RecursionError) as exc:
        raise _config6_prospective_v2_invalid("canonical seed") from exc
    if len(encoded) > MAX_BYTES:
        raise _config6_prospective_v2_invalid("canonical seed size")
    return result


def _config6_prospective_v2_freeze(value: object) -> object:
    if isinstance(value, Mapping):
        return MappingProxyType({
            key: _config6_prospective_v2_freeze(nested)
            for key, nested in value.items()
        })
    if type(value) is list:
        return tuple(_config6_prospective_v2_freeze(nested) for nested in value)
    return value


def _config6_prospective_v2_dto(
    seed: Mapping[str, object], digest: str,
) -> Config6ProspectiveCandidateV2:
    return Config6ProspectiveCandidateV2(
        schema=CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
        account_id=seed["account_id"],
        initial_cash_minor=seed["initial_cash_minor"],
        profile_binding_hash=seed["profile_binding_hash"],
        profile_lease_instance_nonce=seed["profile_lease_instance_nonce"],
        profile_lease_lifecycle_generation=seed["profile_lease_lifecycle_generation"],
        canonical_choices=_config6_prospective_v2_freeze(seed["canonical_choices"]),
        public_model_route_projection_digest=seed[
            "public_model_route_projection_digest"
        ],
        public_model_route_generation=seed["public_model_route_generation"],
        server_defaults=_config6_prospective_v2_freeze(seed["server_defaults"]),
        planned_grant_identity=_config6_prospective_v2_freeze(
            seed["planned_grant_identity"]
        ),
        selected_source_route_scope_projection=_config6_prospective_v2_freeze(
            seed["selected_source_route_scope_projection"]
        ),
        prospective_candidate_digest=digest,
    )


def build_config6_prospective_candidate_v2(
    *, seed_payload: Mapping[str, object],
) -> Config6ProspectiveCandidateV2:
    """Build an immutable, pre-owner CONFIG/6 prospective seed /2."""
    seed = _config6_prospective_v2_normalize_seed(seed_payload)
    canonical_seed = _canonical(seed).encode("utf-8")
    digest = hashlib.sha256(
        _CONFIG6_PROSPECTIVE_CANDIDATE_V2_DOMAIN + canonical_seed
    ).hexdigest()
    return _config6_prospective_v2_dto(seed, digest)


def validate_config6_prospective_candidate_v2(
    value: object,
) -> Config6ProspectiveCandidateV2:
    """Validate the exact /2 seed DTO and return a detached immutable copy."""
    if type(value) is Config6ProspectiveCandidateV2:
        candidate_value: Mapping[str, object] = {
            field: getattr(value, field)
            for field in _CONFIG6_PROSPECTIVE_CANDIDATE_V2_FIELD_ORDER
        }
    elif isinstance(value, Mapping):
        candidate_value = value
    else:
        raise _config6_prospective_v2_invalid("candidate")
    try:
        if set(candidate_value) != _CONFIG6_PROSPECTIVE_CANDIDATE_V2_FIELDS:
            raise _config6_prospective_v2_invalid("candidate fields")
        supplied_digest = candidate_value.get("prospective_candidate_digest")
        unsigned = {
            field: candidate_value[field]
            for field in _CONFIG6_PROSPECTIVE_CANDIDATE_V2_SEED_FIELDS
        }
    except (KeyError, TypeError, AttributeError) as exc:
        raise _config6_prospective_v2_invalid("candidate fields") from exc
    seed = _config6_prospective_v2_normalize_seed(unsigned)
    if type(supplied_digest) is not str or _DIGEST.fullmatch(supplied_digest) is None:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_PROSPECTIVE_CANDIDATE_DIGEST_INVALID")
    expected_digest = hashlib.sha256(
        _CONFIG6_PROSPECTIVE_CANDIDATE_V2_DOMAIN + _canonical(seed).encode("utf-8")
    ).hexdigest()
    if supplied_digest != expected_digest:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_PROSPECTIVE_CANDIDATE_DIGEST_INVALID")
    return _config6_prospective_v2_dto(seed, expected_digest)


def dispatch_config6_prospective_candidate(
    value: object,
) -> dict[str, Any] | Config6ProspectiveCandidateV2:
    """Dispatch only explicit, exact /1 and /2 candidate schemas."""
    if type(value) is Config6ProspectiveCandidateV2:
        schema = value.schema
    elif isinstance(value, Mapping):
        schema = value.get("schema")
    else:
        raise _config6_prospective_v2_invalid("candidate")
    if schema == CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA:
        return validate_config6_prospective_candidate(value)
    if schema == CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2:
        return validate_config6_prospective_candidate_v2(value)
    raise _config6_prospective_v2_invalid("schema")


def validate_config6_candidate_admission(
    value: object, *, expected_candidate_digest: str | None = None,
    expected_owner: str | None = None,
) -> dict[str, Any]:
    """Validate the common original-owner admission DTO used by CONFIG/6.

    ``None`` generations are valid only for NOT_READY. This parser never
    infers, fills, or upgrades owner generations from a candidate or catalog.
    """
    if (
        type(value) is not dict
        or set(value) != _CONFIG6_CANDIDATE_ADMISSION_FIELDS
        or value.get("schema") != CONFIG6_CANDIDATE_ADMISSION_SCHEMA
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_CANDIDATE_ADMISSION_INVALID")
    owner = value.get("owner")
    state = value.get("state")
    candidate_digest = value.get("prospective_candidate_digest")
    owner_generation = value.get("owner_generation")
    revocation_generation = value.get("revocation_generation")
    code = value.get("code")
    projection = value.get("source_projection")
    if (
        type(owner) is not str or owner not in _CONFIG6_ADMISSION_OWNERS
        or expected_owner is not None and owner != expected_owner
        or type(state) is not str or state not in {"ADMISSIBLE", "NOT_READY"}
        or type(candidate_digest) is not str or _DIGEST.fullmatch(candidate_digest) is None
        or expected_candidate_digest is not None and candidate_digest != expected_candidate_digest
        or owner_generation is not None and (
            type(owner_generation) is not int or owner_generation < 0
        )
        or revocation_generation is not None and (
            type(revocation_generation) is not int or revocation_generation < 0
        )
        or code is not None and (type(code) is not str or not code or len(code) > 128)
        or projection is not None and type(projection) is not dict
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_CANDIDATE_ADMISSION_INVALID")
    if state == "ADMISSIBLE":
        if (
            owner_generation is None or revocation_generation is None or code is not None
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_CANDIDATE_ADMISSION_INVALID")
    elif code is None:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_CANDIDATE_ADMISSION_INVALID")
    if projection is not None:
        projection = _config6_json_object(
            projection, "source_projection",
            "ACCOUNT_CONFIG_CANDIDATE_ADMISSION_INVALID",
        )
    return {
        "schema": CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
        "owner": owner,
        "state": state,
        "prospective_candidate_digest": candidate_digest,
        "owner_generation": owner_generation,
        "revocation_generation": revocation_generation,
        "code": code,
        "source_projection": projection,
    }


@contextmanager
def profile_configuration_lock(profile: Path):
    key = os.path.normcase(str(Path(profile).resolve(strict=True)))
    with _CONFIG_LOCKS_GUARD:
        lock = _CONFIG_LOCKS.setdefault(key, RLock())
    with lock:
        yield


def _body_digest(body: dict[str, Any]) -> str:
    unsigned = dict(body)
    unsigned.pop("digest", None)
    return hashlib.sha256(_canonical(unsigned).encode("utf-8")).hexdigest()


def _command_key(value: object) -> str:
    try:
        return validate_command_key(value)
    except PaperAccountError as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", "command_key") from exc


def _normalize_schedule(value: object, *, schedule_id: str, version: int, calendar_id: str) -> dict[str, Any]:
    if type(value) is not dict or set(value) != _SCHEDULE_FIELDS:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", "schedule")
    if value.get("schedule_id") != schedule_id or value.get("version") != version or value.get("calendar_id") != calendar_id:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", "schedule")
    try:
        manifest = ScheduleManifest(
            schedule_id=value["schedule_id"],
            version=value["version"],
            calendar_id=value["calendar_id"],
            trading_days=tuple(value["trading_days"]),
            run_times=tuple(value["run_times"]),
            window_start=value["window_start"],
            window_end=value["window_end"],
            freeze_time=value["freeze_time"],
            max_lateness_seconds=value["max_lateness_seconds"],
            max_clock_uncertainty_seconds=value["max_clock_uncertainty_seconds"],
            timezone=value["timezone"],
            schema=value["schema"],
        ).validated()
    except (KeyError, TypeError, PaperSchedulerError) as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", "schedule") from exc
    return manifest.body()


def expected_binding_digests(
    *,
    policy_id: str,
    symbols: Any,
    calendar_id: str,
    trading_days: Any,
    risk: Mapping[str, Any] | None = None,
    simulation_closeout_policy_id: object = _CLOSEOUT_UNSET,
    execution_bundle: Mapping[str, Any] | None = None,
    schedule: Mapping[str, Any] | None = None,
    selected_source_ids: Sequence[str] | None = None,
    daily_execution_bundle: Mapping[str, Any] | None = None,
) -> tuple[str, str]:
    """The (policy, calendar) digests a configuration for these inputs must carry.

    This is the *single* definition of what a configuration's digests mean.
    The derivation entry point and the write/read validator both call it, so a
    configuration can never be saved with digests that disagree with the
    policy and calendar it actually names.  Two copies of this rule would
    drift and re-create the very "digest that proves nothing" defect this
    exists to prevent.

    ``known_at`` mirrors ``spec_from_account_configuration`` exactly, because
    that is the policy the ledger will really bind for this configuration.

    ``risk`` is the optional risk envelope.  It is forwarded to the builder
    unchanged and only when present, so an account configured before these
    fields existed still computes the digest it always did.  Every caller --
    the derivation path, the write path and the read path -- must pass the same
    envelope, which is why this stays the only place the digest is defined.
    """
    if daily_execution_bundle is not None:
        if (type(daily_execution_bundle) is not dict
                or type(daily_execution_bundle.get("policy_manifest")) is not dict
                or execution_bundle is not None or schedule is None or selected_source_ids is None):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_DAILY_EXECUTION_BUNDLE_INVALID")
        from aq_next.paper_daily_execution_bundle import validate_daily_execution_bundle
        daily = validate_daily_execution_bundle(
            dict(daily_execution_bundle), policy_id=policy_id,
            policy_digest=policy_binding_digest(daily_execution_bundle.get("policy_manifest", {})),
            symbols=symbols, schedule=schedule, selected_source_ids=selected_source_ids, risk=risk,
        )
        return (policy_binding_digest(daily["policy_manifest"]),
                calendar_binding_digest(calendar_id, tuple(trading_days)))
    if execution_bundle is not None:
        if schedule is None or selected_source_ids is None:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID")
        if (
            type(execution_bundle) is dict
            and execution_bundle.get("schema") == EXECUTION_BUNDLE_SCHEMA_V2
        ):
            validated = validate_execution_bundle_v2(
                dict(execution_bundle),
                policy_id=policy_id,
                policy_digest=policy_binding_digest(
                    execution_bundle.get("policy_manifest")
                    if type(execution_bundle.get("policy_manifest")) is dict
                    else {}
                ),
                symbols=symbols,
                schedule=schedule,
                selected_source_ids=selected_source_ids,
                risk=risk,
                simulation_closeout_policy_id=simulation_closeout_policy_id,
            )
        else:
            validated = validate_execution_bundle(
                dict(execution_bundle),
                policy_id=policy_id,
                policy_digest=policy_binding_digest(
                    execution_bundle.get("policy_manifest")
                    if type(execution_bundle) is dict
                    and type(execution_bundle.get("policy_manifest")) is dict
                    else {}
                ),
                symbols=symbols,
                schedule=schedule,
                selected_source_ids=selected_source_ids,
                risk=risk,
                simulation_closeout_policy_id=(
                    None if simulation_closeout_policy_id is _CLOSEOUT_UNSET
                    else simulation_closeout_policy_id
                ),
            )
        return (
            policy_binding_digest(validated["policy_manifest"]),
            calendar_binding_digest(calendar_id, tuple(trading_days)),
        )

    options: dict[str, Any] = {}
    if risk:
        for field in sorted(_RISK_FIELDS):
            if field in risk:
                options[field] = _risk_field(risk[field], field)
    try:
        policy = paper_default_policy_from_config(
            policy_id=policy_id,
            known_at=f"{trading_days[0]}T00:00:00+08:00",
            instruments=tuple(symbols),
            simulation_closeout_policy_id=(
                None if simulation_closeout_policy_id is _CLOSEOUT_UNSET
                else simulation_closeout_policy_id
            ),
            **options,
        )
    except Exception as exc:  # noqa: BLE001 - surfaced as a stable config code
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", "policy_id") from exc
    return (
        policy_binding_digest(policy.manifest()),
        calendar_binding_digest(calendar_id, tuple(trading_days)),
    )


def validate_execution_bundle(
    value: object,
    *,
    policy_id: str,
    policy_digest: str,
    symbols: Sequence[str],
    schedule: Mapping[str, Any],
    selected_source_ids: Sequence[str],
    risk: Mapping[str, Any] | None = None,
    simulation_closeout_policy_id: str | None = None,
) -> dict[str, Any]:
    """Validate the immutable /7 execution manifest carried by CONFIG/5.

    This is deliberately a pure read of the supplied manifest.  It never
    consults today's market-source registry, protected model settings, or a
    budget grant.  The caller must supply the static source selection and
    schedule that the account body already binds.
    """
    if type(value) is not dict or set(value) != {"schema", "policy_manifest"}:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID")
    if value.get("schema") != EXECUTION_BUNDLE_SCHEMA:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID")
    manifest = value.get("policy_manifest")
    if type(manifest) is not dict:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID")
    try:
        # Round-trip through JSON rejects custom objects and non-finite values,
        # while preserving the exact list order that the policy contract uses.
        supplied = json.loads(_canonical(value))
        from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest

        policy = paper_default_policy_from_manifest(supplied["policy_manifest"])
        canonical_manifest = json.loads(_canonical(policy.manifest()))
        if (
            canonical_manifest.get("implementation") != "paper-default-policy/7"
            or supplied["policy_manifest"] != canonical_manifest
        ):
            raise ValueError("execution manifest is not canonical /7")
        expected_policy_id = _identifier(policy_id, "policy_id")
        expected_digest = _digest(policy_digest, "policy_digest")
        if (
            policy.policy_id != expected_policy_id
            or policy_binding_digest(canonical_manifest) != expected_digest
        ):
            raise ValueError("execution policy identity mismatch")
        _validate_listing_age_risk_projection(policy, risk)

        if (
            not isinstance(symbols, (list, tuple))
            or not symbols
            or any(type(symbol) is not str or _SYMBOL.fullmatch(symbol) is None for symbol in symbols)
            or len(symbols) != len(set(symbols))
        ):
            raise ValueError("invalid configured symbols")
        rule_symbols = [rule["instrument_id"] for rule in canonical_manifest["rules"]]
        if rule_symbols != list(symbols):
            raise ValueError("execution instrument order mismatch")

        if type(schedule) is not dict:
            raise ValueError("invalid schedule")
        schedule_id = _identifier(schedule.get("schedule_id"), "schedule_id")
        schedule_version = schedule.get("version")
        calendar_id = _identifier(schedule.get("calendar_id"), "calendar_id")
        if type(schedule_version) is not int or schedule_version < 1:
            raise ValueError("invalid schedule version")
        canonical_schedule = _normalize_schedule(
            schedule,
            schedule_id=schedule_id,
            version=schedule_version,
            calendar_id=calendar_id,
        )
        trading_days = canonical_schedule["trading_days"]
        if not trading_days or canonical_manifest["known_at"] != f"{trading_days[0]}T00:00:00+08:00":
            raise ValueError("execution knowledge date does not match schedule")
        # Computing this here makes the calendar side of the schedule summary
        # pass through the same canonical digest implementation used by the
        # configuration validator below.
        calendar_binding_digest(calendar_id, tuple(trading_days))

        if (
            not isinstance(selected_source_ids, (list, tuple))
            or not selected_source_ids
            or any(type(item) is not str for item in selected_source_ids)
            or len(selected_source_ids) != len(set(selected_source_ids))
        ):
            raise ValueError("invalid selected source ids")
        sources = canonical_manifest["minute_bar_source"]["provider_contract_ids"]
        if list(selected_source_ids) != sources:
            raise ValueError("execution source order mismatch")

        if risk is not None:
            if not isinstance(risk, Mapping) or set(risk) - _RISK_FIELDS:
                raise ValueError("invalid risk projection")
            if "max_position_lots" in risk:
                from aq_next.execution.lot_rules import board_lot_for

                lots = {
                    rule["max_position"] // board_lot_for(rule["instrument_id"]).min_quantity
                    for rule in canonical_manifest["rules"]
                }
                projected = _risk_field(risk["max_position_lots"], "max_position_lots")
                if lots != {projected}:
                    raise ValueError("max position projection mismatch")
            if "max_cash_fraction" in risk:
                projected = _risk_field(risk["max_cash_fraction"], "max_cash_fraction")
                if projected != policy.max_cash_fraction:
                    raise ValueError("cash fraction projection mismatch")
        if simulation_closeout_policy_id is not None:
            projected_closeout = _identifier(
                simulation_closeout_policy_id, "simulation_closeout_policy_id"
            )
            if projected_closeout != policy.simulation_closeout_policy_id:
                raise ValueError("closeout projection mismatch")
    except PaperAccountConfigError:
        raise
    except Exception as exc:  # noqa: BLE001 - keep parser/manifest internals private
        raise PaperAccountConfigError("ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID") from exc
    return {
        "schema": EXECUTION_BUNDLE_SCHEMA,
        "policy_manifest": canonical_manifest,
    }


def validate_execution_bundle_v2(
    value: object,
    *,
    policy_id: str,
    policy_digest: str,
    symbols: Sequence[str],
    schedule: Mapping[str, Any],
    selected_source_ids: Sequence[str],
    risk: Mapping[str, Any] | None = None,
    simulation_closeout_policy_id: object = _CLOSEOUT_UNSET,
) -> dict[str, Any]:
    """Validate a complete canonical /8 execution manifest for CONFIG/6.

    The /1 validator remains the CONFIG/5 contract. This additive path first
    rebuilds the entire /8 manifest, then projects its non-phase body through
    the unchanged /7 validator so all existing symbols, schedule, source,
    quantity, fee, capacity, risk and closeout checks stay authoritative.
    """
    if type(value) is not dict or set(value) != {"schema", "policy_manifest"}:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID")
    if value.get("schema") != EXECUTION_BUNDLE_SCHEMA_V2:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID")
    if type(value.get("policy_manifest")) is not dict:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID")
    try:
        supplied = json.loads(_canonical(value))
        from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest

        policy = paper_default_policy_from_manifest(supplied["policy_manifest"])
        canonical_manifest = json.loads(_canonical(policy.manifest()))
        if (
            canonical_manifest.get("implementation") != "paper-default-policy/8"
            or supplied["policy_manifest"] != canonical_manifest
        ):
            raise ValueError("execution manifest is not canonical /8")
        expected_policy_id = _identifier(policy_id, "policy_id")
        expected_digest = _digest(policy_digest, "policy_digest")
        if (
            policy.policy_id != expected_policy_id
            or policy_binding_digest(canonical_manifest) != expected_digest
        ):
            raise ValueError("execution policy identity mismatch")
        _validate_listing_age_risk_projection(policy, risk)

        source_block = canonical_manifest["minute_bar_source"]
        if type(source_block) is not dict:
            raise ValueError("missing minute source block")
        manifest_source_ids = source_block.get("provider_contract_ids")
        if (
            type(manifest_source_ids) is not list
            or not manifest_source_ids
            or any(type(item) is not str for item in manifest_source_ids)
            or list(selected_source_ids) != manifest_source_ids
        ):
            raise ValueError("execution source order mismatch")
        from aq_next.data.paper_phase_evidence import validate_phase_manifest_block

        phase_block = validate_phase_manifest_block(
            canonical_manifest["phase_execution"],
            expected_minute_source_ids=tuple(manifest_source_ids),
            expected_minute_participation_rate=policy.participation_rate,
        )
        if phase_block.canonical_json != _canonical(canonical_manifest["phase_execution"]):
            raise ValueError("phase block is not canonical")

        # Every non-phase projection is validated by the unchanged /7 parser.
        projected_manifest = dict(canonical_manifest)
        projected_manifest["implementation"] = "paper-default-policy/7"
        projected_manifest.pop("phase_execution")
        projected_manifest.pop("listing_age_policy", None)
        projected_risk = (
            None if risk is None else {
                key: item for key, item in risk.items()
                if key != "minimum_listing_calendar_months"
            }
        )
        projected_bundle = {
            "schema": EXECUTION_BUNDLE_SCHEMA,
            "policy_manifest": projected_manifest,
        }
        selected_closeout_present = policy.selected_closeout_policy_present
        if selected_closeout_present:
            if simulation_closeout_policy_id is _CLOSEOUT_UNSET:
                raise ValueError("selected closeout choice is missing")
            selected_closeout = simulation_closeout_policy_id
            if selected_closeout is not None:
                selected_closeout = _identifier(
                    selected_closeout, "simulation_closeout_policy_id"
                )
            if selected_closeout != policy.selected_closeout_policy_id:
                raise ValueError("selected closeout projection mismatch")
            execution_closeout_policy_id = policy.simulation_closeout_policy_id
        else:
            # The /7 projection keeps the legacy interpretation when /8 has
            # no selected-closeout field. CONFIG6 request normalization checks
            # explicit null against that field before calling this validator.
            execution_closeout_policy_id = (
                None if simulation_closeout_policy_id is _CLOSEOUT_UNSET
                else simulation_closeout_policy_id
            )
        validate_execution_bundle(
            projected_bundle,
            policy_id=policy_id,
            policy_digest=policy_binding_digest(projected_manifest),
            symbols=symbols,
            schedule=schedule,
            selected_source_ids=selected_source_ids,
            risk=projected_risk,
            simulation_closeout_policy_id=execution_closeout_policy_id,
        )
    except PaperAccountConfigError:
        raise
    except Exception as exc:  # noqa: BLE001 - stable schema boundary
        raise PaperAccountConfigError("ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID") from exc
    return {
        "schema": EXECUTION_BUNDLE_SCHEMA_V2,
        "policy_manifest": canonical_manifest,
    }


def validate_phase_execution_binding(
    value: object,
    *,
    policy_manifest: Mapping[str, Any],
    policy_digest: str,
    selected_source_ids: Sequence[str],
) -> dict[str, Any]:
    """Validate CONFIG/6's six-key selector against the full /8 manifest."""
    expected_keys = {
        "schema",
        "consumer_contract_id",
        "phase_evidence_contract_id",
        "phase_id",
        "execution_policy_digest",
        "phase_manifest_digest",
    }
    if type(value) is not dict or set(value) != expected_keys:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_PHASE_BINDING_INVALID")
    try:
        from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
        from aq_next.data.paper_phase_evidence import validate_phase_manifest_block

        policy = paper_default_policy_from_manifest(dict(policy_manifest))
        canonical_manifest = json.loads(_canonical(policy.manifest()))
        if (
            canonical_manifest.get("implementation") != "paper-default-policy/8"
            or canonical_manifest != dict(policy_manifest)
        ):
            raise ValueError("phase policy manifest mismatch")
        if policy_binding_digest(canonical_manifest) != _digest(policy_digest, "policy_digest"):
            raise ValueError("phase policy digest mismatch")
        source_ids = canonical_manifest["minute_bar_source"]["provider_contract_ids"]
        if list(selected_source_ids) != source_ids:
            raise ValueError("phase source projection mismatch")
        phase = validate_phase_manifest_block(
            canonical_manifest["phase_execution"],
            expected_minute_source_ids=tuple(source_ids),
            expected_minute_participation_rate=policy.participation_rate,
        )
        expected = {
            "schema": "AQN-PAPER-PHASE-CONSUMER-BINDING/1",
            "consumer_contract_id": "AQN-PAPER-PHASE-CONTINUOUS-CONSUMER/1",
            "phase_evidence_contract_id": "AQN-PAPER-PHASE-EVIDENCE/1",
            "phase_id": "CONTINUOUS",
            "execution_policy_digest": policy_binding_digest(canonical_manifest),
            "phase_manifest_digest": phase.manifest_digest,
        }
        if value != expected:
            raise ValueError("phase binding differs")
    except PaperAccountConfigError:
        raise
    except Exception as exc:  # noqa: BLE001 - stable schema boundary
        raise PaperAccountConfigError("ACCOUNT_CONFIG_PHASE_BINDING_INVALID") from exc
    return expected


def _is_retired_policy_binding(
    digest: str,
    *,
    policy_id: str,
    symbols: Any,
    trading_days: Any,
    risk: Mapping[str, Any] | None = None,
) -> bool:
    """True when ``digest`` is exactly what a retired policy identity produced.

    Uses the same inputs the current expectation uses, so the check cannot be
    reached by editing the stored configuration: changing the symbols or the
    trading days moves the value this is compared against.

    ``/1`` is the fee schedule before it was versioned; ``/2`` is the uniform
    100-share lot before the STAR market's 200-share minimum was modelled.

    A non-empty ``risk`` envelope disqualifies the match outright.  The retired
    builders never took one, so a configuration that asks for a raised position
    cap cannot be the same object as one built without it -- treating it as
    superseded would let a caller reach a manifest the retired path never
    produced.
    """
    if not trading_days:
        return False
    if risk:
        return False
    from aq_next.execution.paper_default_policy_retired import (
        retired_policy_manifest,
        retired_policy_manifest_v2,
    )

    for builder in (retired_policy_manifest, retired_policy_manifest_v2):
        try:
            retired = builder(
                policy_id=policy_id,
                known_at=f"{trading_days[0]}T00:00:00+08:00",
                instruments=tuple(symbols),
            )
            if policy_binding_digest(retired) == digest:
                return True
        except Exception:  # noqa: BLE001 - a non-matching digest is simply not retired
            continue
    return False


_LEGACY_V1_FINGERPRINT_SCHEMA = "AQN-LEGACY-POLICY-FINGERPRINT/1"
_LEGACY_V1_FINGERPRINT_STATUS = "LEGACY_V1_FEE_FINGERPRINT_ONLY"
_LEGACY_V1_POLICY_TEMPLATE_FIELDS = frozenset({
    "implementation", "origin", "execution_timing", "event_allocation",
    "policy_id", "buy_profile", "sell_profile", "rules", "known_at",
    "max_cash_fraction", "max_pairs",
})
_LEGACY_V1_CURRENT_BUY_EXPRESSION = {
    "terms": [{"rate": "0.0003"}, {"rate": "0.00001"}],
}
_LEGACY_V1_CURRENT_SELL_EXPRESSION = {
    "terms": [
        {"rate": "0.0003"}, {"rate": "0.00001"}, {"rate": "0.0005"},
    ],
}


def _project_legacy_v1_fee_policy_template(template: object) -> dict[str, Any] | None:
    """Return the exact earlier /1 fee projection from a controlled /1 template.

    Only the two historical expression subtrees are changed. This projection
    consumes and transforms in-memory mappings only; it performs no I/O. The
    enclosing diagnostic retains its existing read-only account identity check,
    which loads Ledger state. The added fingerprint does not load, compare, or
    revalidate a stored Ledger policy manifest; stored_manifest remains
    NOT_REVALIDATED. The existing ledger_binding field describes the binding
    comparison stage only.
    """
    if type(template) is not dict:
        return None
    try:
        template = json.loads(_canonical(template))
    except (TypeError, ValueError, RecursionError):
        return None
    if (
        type(template) is not dict
        or set(template) != _LEGACY_V1_POLICY_TEMPLATE_FIELDS
        or template.get("implementation") != "paper-default-policy/1"
        or template.get("origin") != "PAPER_DEFAULT"
    ):
        return None
    try:
        buy_expression = template["buy_profile"]["lines"][0]["treatment"]["expression"]
        sell_expression = template["sell_profile"]["lines"][0]["treatment"]["expression"]
    except (KeyError, IndexError, TypeError):
        return None
    if (
        buy_expression != _LEGACY_V1_CURRENT_BUY_EXPRESSION
        or sell_expression != _LEGACY_V1_CURRENT_SELL_EXPRESSION
    ):
        return None
    projected = template
    projected["buy_profile"]["lines"][0]["treatment"]["expression"] = {
        "rate": "0.0003",
    }
    projected["sell_profile"]["lines"][0]["treatment"]["expression"] = {
        "terms": [{"rate": "0.0003"}, {"rate": "0.0010"}],
    }
    return projected


def _legacy_v1_fee_policy_manifest_for_config(body: object) -> dict[str, Any] | None:
    """Rebuild an in-memory /1-shaped candidate from a CONFIG/3 body.

    The base is the current in-tree read-only /1 template. The projection above
    pins the historical fee AST from the accepted source review and leaves every
    non-fee field generated from the configuration inputs unchanged.
    """
    if type(body) is not dict or body.get("schema") != SCHEMA:
        return None
    policy_id = body.get("policy_id")
    symbols = body.get("symbols")
    schedule = body.get("schedule")
    if (
        type(policy_id) is not str
        or _IDENTIFIER.fullmatch(policy_id) is None
        or type(symbols) is not list
        or not symbols
        or any(type(symbol) is not str or _SYMBOL.fullmatch(symbol) is None for symbol in symbols)
        or len(symbols) != len(set(symbols))
        or type(schedule) is not dict
    ):
        return None
    trading_days = schedule.get("trading_days")
    if (
        type(trading_days) is not list
        or not trading_days
        or any(type(day) is not str for day in trading_days)
    ):
        return None
    known_at = trading_days[0] + "T00:00:00+08:00"
    try:
        from aq_next.execution.paper_default_policy_retired import retired_policy_manifest

        template = json.loads(_canonical(retired_policy_manifest(
            policy_id=policy_id,
            known_at=known_at,
            instruments=tuple(symbols),
        )))
    except Exception:  # noqa: BLE001 - reconstruction failure is not a match
        return None
    expected_rules = [
        {
            "instrument_id": symbol,
            "lower": "0.01",
            "upper": "100000.00",
            "buy_step": 100,
            "max_quantity": 100,
            "max_position": 100,
        }
        for symbol in symbols
    ]
    if (
        type(template) is not dict
        or set(template) != _LEGACY_V1_POLICY_TEMPLATE_FIELDS
        or template.get("policy_id") != policy_id
        or template.get("known_at") != known_at
        or template.get("rules") != expected_rules
        or template.get("max_cash_fraction") != "0.20"
        or type(template.get("max_pairs")) is not int
        or template.get("max_pairs") != 100000
    ):
        return None
    return _project_legacy_v1_fee_policy_template(template)


def _classify_legacy_v1_fee_policy_digest(
    body: object,
    *,
    parser_code: str | None,
    body_digest_valid: bool,
    account_identity: str,
    calendar_binding: str,
) -> dict[str, Any] | None:
    """Classify a CONFIG3 policy digest fingerprint without granting authority.

    A match says only that the configuration digest reproduces from a strict
    historical fee projection for its verified body/account/calendar inputs.
    It does not load or revalidate the Ledger's stored policy manifest.
    """
    if (
        parser_code != "ACCOUNT_CONFIG_DIGEST_MISMATCH"
        or type(body_digest_valid) is not bool
        or body_digest_valid is not True
        or account_identity != "VERIFIED"
        or calendar_binding != "MATCH"
        or type(body) is not dict
    ):
        return None
    expected_body_fields = _REQUEST_FIELDS | _BOOKKEEPING_FIELDS | {"digest"}
    if (
        set(body) != expected_body_fields
        or body.get("schema") != SCHEMA
        or body.get("status") != "CONFIGURED"
        or type(body.get("policy_digest")) is not str
        or _DIGEST.fullmatch(body["policy_digest"]) is None
    ):
        return None
    try:
        if body.get("digest") != _body_digest(body):
            return None
        schedule = body.get("schedule")
        days = schedule.get("trading_days") if type(schedule) is dict else None
        if (
            type(days) is not list
            or not days
            or body.get("calendar_digest")
                != calendar_binding_digest(body.get("calendar_id"), tuple(days))
        ):
            return None
        projection = _legacy_v1_fee_policy_manifest_for_config(body)
        if (
            projection is None
            or body["policy_digest"] != policy_binding_digest(projection)
        ):
            return None
    except Exception:  # noqa: BLE001 - malformed or unreproducible is not a match
        return None
    return {
        "schema": _LEGACY_V1_FINGERPRINT_SCHEMA,
        "status": _LEGACY_V1_FINGERPRINT_STATUS,
        "classification": "CONFIG_POLICY_DIGEST_FINGERPRINT_ONLY",
        "stored_manifest": "NOT_REVALIDATED",
        "execution_authority": False,
        "migration_authority": False,
    }


def _normalize_request(payload: dict[str, Any], *, account_id: str, initial_cash: str) -> dict[str, Any]:
    if type(payload) is not dict:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_REQUEST_INVALID")
    required = set(_REQUEST_FIELDS)
    daily = "daily_execution_bundle" in payload or "daily_bar_source_provider_contract_ids" in payload
    if daily and (
        not _CONFIG_V7_FIELDS <= set(payload)
        or {"minute_bar_source_provider_contract_ids", "execution_bundle", "phase_execution_binding"} & set(payload)
        or _CLOSEOUT_FIELDS & set(payload)
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_V7_FIELDS_INVALID")
    # The risk envelope and the research scope are accepted but never required.
    # Both helpers validate and return only what was carried, so a request that
    # omits them stays byte-identical to one written before they existed.
    config5_present = _CONFIG_V5_FIELDS & set(payload)
    config6_present = _CONFIG_V6_FIELDS & set(payload)
    risk = _risk_envelope(payload)
    scope = _research_scope_fields(payload)
    closeout = _closeout_fields(
        payload,
        allow_partial=bool(config5_present or config6_present),
        allow_null_selection=bool(config6_present),
    )
    cadence = _cadence_fields(payload)
    config4_present = _CONFIG_V4_FIELDS & set(payload)
    if not daily and config4_present and config4_present != _CONFIG_V4_FIELDS:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_V4_FIELDS_INCOMPLETE")
    if config5_present and config4_present != _CONFIG_V4_FIELDS:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_V5_FIELDS_INCOMPLETE")
    if config6_present and config6_present != _CONFIG_V6_FIELDS:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_V6_FIELDS_INCOMPLETE")
    if config6_present and (
        config5_present != _CONFIG_V5_FIELDS
        or config4_present != _CONFIG_V4_FIELDS
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_V6_FIELDS_INCOMPLETE")
    if closeout.get("simulation_closeout_policy_id", _CLOSEOUT_UNSET) is None:
        execution_bundle = payload.get("execution_bundle")
        policy_manifest = (
            execution_bundle.get("policy_manifest")
            if type(execution_bundle) is dict else None
        )
        if (
            type(policy_manifest) is not dict
            or "selected_closeout_policy_id" not in policy_manifest
        ):
            raise PaperAccountConfigError(
                "ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID",
            )
    if set(payload) - _OPTIONAL_FIELDS - _CONFIG_V4_FIELDS - _CONFIG_V5_FIELDS - _CONFIG_V6_FIELDS - _CONFIG_V7_FIELDS != required:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_REQUEST_INVALID")
    symbols = payload["symbols"]
    symbol_limit = _MAX_CATALOG_SYMBOLS if payload.get("universe_mode") == _ALL_MARKET_MODE else 128
    if (
        type(symbols) is not list
        or not symbols
        or len(symbols) > symbol_limit
        or any(type(item) is not str or _SYMBOL.fullmatch(item) is None for item in symbols)
        or len(symbols) != len(set(symbols))
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", "symbols")
    universe = _universe_fields(payload, symbols)
    version = payload["schedule_version"]
    if type(version) is not int or not 1 <= version <= 2_147_483_647:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", "schedule_version")
    grant_version = payload["model_grant_version"]
    if type(grant_version) is not int or not 1 <= grant_version <= 2_147_483_647:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", "model_grant_version")
    schedule_id = _identifier(payload["schedule_id"], "schedule_id")
    calendar_id = _identifier(payload["calendar_id"], "calendar_id")
    policy_id = _identifier(payload["policy_id"], "policy_id")
    policy_digest = _digest(payload["policy_digest"], "policy_digest")
    calendar_digest = _digest(payload["calendar_digest"], "calendar_digest")
    schedule = _normalize_schedule(
        payload["schedule"],
        schedule_id=schedule_id,
        version=version,
        calendar_id=calendar_id,
    )
    # A well-shaped digest proves nothing on its own.  Rebuild the policy and
    # calendar this configuration names, using the single shared definition,
    # and require the submitted digests to match.  Without this the browser's
    # literal "a"*64 / "b"*64 placeholders are stored as CONFIGURED and the
    # binding path never notices.  Both the write path and the read path reach
    # this function, so an on-disk body is held to the same rule as a new one.
    expected_policy, expected_calendar = expected_binding_digests(
        policy_id=policy_id,
        symbols=symbols,
        calendar_id=calendar_id,
        trading_days=schedule["trading_days"],
        risk=risk,
        simulation_closeout_policy_id=closeout.get(
            "simulation_closeout_policy_id", _CLOSEOUT_UNSET,
        ),
        execution_bundle=(payload["execution_bundle"] if config5_present else None),
        schedule=(schedule if config5_present or daily else None),
        selected_source_ids=(
            payload["daily_bar_source_provider_contract_ids"] if daily
            else payload["minute_bar_source_provider_contract_ids"] if config5_present else None
        ),
        daily_execution_bundle=payload["daily_execution_bundle"] if daily else None,
    )
    if policy_digest != expected_policy or calendar_digest != expected_calendar:
        # A digest the *previous* policy identity would have produced is not
        # damage.  Rebuild the retired manifest for exactly the inputs this
        # configuration names and require the stored digest to reproduce it; a
        # binding the fee-schedule correction superseded then gets its own code
        # so the account can be re-assembled instead of reported as broken.
        # The tamper defence is unchanged: a digest that does not reproduce from
        # the frozen builder is still refused, and the calendar must match
        # regardless, so widening the trading days cannot reach this branch.
        if calendar_digest == expected_calendar and _is_retired_policy_binding(
            policy_digest,
            policy_id=policy_id,
            symbols=symbols,
            trading_days=schedule["trading_days"],
            risk=risk,
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_POLICY_SUPERSEDED")
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DIGEST_MISMATCH")
    model_account_id = _identifier(payload["model_account_id"], "model_account_id")
    model_grant_id = _identifier(payload["model_grant_id"], "model_grant_id")
    normalized = {
        "strategy_version": _identifier(payload["strategy_version"], "strategy_version"),
        "policy_id": policy_id,
        "policy_digest": policy_digest,
        "calendar_id": calendar_id,
        "calendar_digest": calendar_digest,
        "schedule_id": schedule_id,
        "schedule_version": version,
        "schedule": schedule,
        "symbols": list(symbols),
        "model_grant_id": model_grant_id,
        "model_grant_version": grant_version,
        "model_account_id": model_account_id,
        "model_name": _identifier(payload["model_name"], "model_name"),
        "model_provider_id": _identifier(payload["model_provider_id"], "model_provider_id"),
        "data_binding_id": _identifier(payload["data_binding_id"], "data_binding_id"),
        "clock_binding_id": _clock_binding_id(payload["clock_binding_id"]),
        "account_id": account_id,
        "initial_cash": initial_cash,
    }
    if "local_model_resource_dir" in payload:
        normalized["local_model_resource_dir"] = _local_model_resource_directory(
            payload["local_model_resource_dir"],
            model_name=normalized["model_name"],
            provider_id=normalized["model_provider_id"],
        )
    # Sorted, so two configurations that carry the same envelope serialize
    # identically regardless of the order the caller's dict happened to have.
    normalized.update(risk)
    normalized.update(scope)
    normalized.update(closeout)
    normalized.update(universe)
    normalized.update(cadence)
    if config4_present or daily:
        if payload["research_team_role_spec_version"] != _ROLE_SPEC_VERSION_V2:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_TEAM_ROLE_VERSION_INVALID")
        if model_account_id != account_id:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_MODEL_ACCOUNT_BINDING_MISMATCH")
        expected_grant_id = "paper-model-grant-" + hashlib.sha256(
            account_id.encode("utf-8")
        ).hexdigest()[:24]
        if model_grant_id != expected_grant_id or grant_version != 1:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_MODEL_GRANT_BINDING_MISMATCH")
        source_field = "daily_bar_source_provider_contract_ids" if daily else "minute_bar_source_provider_contract_ids"
        source_ids = payload[source_field]
        if (
            type(source_ids) is not list
            or any(type(item) is not str for item in source_ids)
            or len(source_ids) != len(set(source_ids))
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_DAILY_SOURCE_INVALID" if daily else "ACCOUNT_CONFIG_MINUTE_SOURCE_INVALID")
        from aq_next.execution.paper_default_policy import CONFIGURED_MINUTE_REPLAY_PARTIAL_PROVIDER_CONTRACT_ID

        # The isolated replay contract uses a slash in its registered ID.
        # Save-time validation still requires the original replay market owner.
        normalized_sources = [
            item if not daily and not config5_present and item == CONFIGURED_MINUTE_REPLAY_PARTIAL_PROVIDER_CONTRACT_ID
            else _identifier(item, "daily_bar_source_provider_contract_id" if daily else "minute_bar_source_provider_contract_id")
            for item in source_ids
        ]
        normalized_routes = _normalize_config4_team_routes(
            payload["team_role_routes"], account_id=account_id,
            grant_id=expected_grant_id,
        )
        normalized.update({
            "research_team_role_spec_version": _ROLE_SPEC_VERSION_V2,
            source_field: normalized_sources,
            "team_role_routes": normalized_routes,
        })
    if daily:
        from aq_next.paper_daily_execution_bundle import validate_daily_execution_bundle
        normalized["daily_execution_bundle"] = validate_daily_execution_bundle(
            payload["daily_execution_bundle"], policy_id=policy_id, policy_digest=expected_policy,
            symbols=symbols, schedule=schedule,
            selected_source_ids=normalized["daily_bar_source_provider_contract_ids"], risk=risk,
        )
    if config5_present:
        validator = validate_execution_bundle_v2 if config6_present else validate_execution_bundle
        closeout_projection = closeout.get(
            "simulation_closeout_policy_id", _CLOSEOUT_UNSET,
        )
        if not config6_present and closeout_projection is _CLOSEOUT_UNSET:
            closeout_projection = None
        normalized["execution_bundle"] = validator(
            payload["execution_bundle"],
            policy_id=policy_id,
            policy_digest=expected_policy,
            symbols=symbols,
            schedule=schedule,
            selected_source_ids=normalized["minute_bar_source_provider_contract_ids"],
            risk=risk,
            simulation_closeout_policy_id=closeout_projection,
        )
    if config6_present:
        normalized["phase_execution_binding"] = validate_phase_execution_binding(
            payload["phase_execution_binding"],
            policy_manifest=normalized["execution_bundle"]["policy_manifest"],
            policy_digest=expected_policy,
            selected_source_ids=normalized["minute_bar_source_provider_contract_ids"],
        )
    return normalized


def _normalize_config4_team_routes(value: object, *, account_id: str, grant_id: str) -> list[dict[str, Any]]:
    """Validate route declarations with the frozen public team-binding schema.

    This checks only stored shape and canonical values. Current protected
    settings and source registration are checked on the explicit save/issue
    path, never while reading a previously saved CONFIG/4.
    """
    from aq_next.research.team_binding import (
        BINDING_SCHEMA_ID,
        MODEL_ROLE_IDS,
        ROLE_DEPENDENCIES,
        build_team_binding,
    )

    if type(value) is not list or len(value) != len(MODEL_ROLE_IDS):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_TEAM_ROUTES_INVALID")
    role_rows = []
    for order, role_id in enumerate(MODEL_ROLE_IDS, start=1):
        raw = value[order - 1]
        if type(raw) is not dict or set(raw) != {"role_id", "primary", "fallbacks"}:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_TEAM_ROUTES_INVALID")
        if raw.get("role_id") != role_id or type(raw.get("fallbacks")) is not list:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_TEAM_ROUTES_INVALID")
        role_rows.append({
            "role_id": role_id,
            "order": order,
            "depends_on": list(ROLE_DEPENDENCIES[role_id]),
            "prompt_digest": "0" * 64,
            "response_schema_digest": "0" * 64,
            "primary": raw["primary"],
            "fallbacks": raw["fallbacks"],
        })
    try:
        binding = build_team_binding({
            "schema_id": BINDING_SCHEMA_ID,
            "run_id": "CONFIG4-STATIC-ROUTES",
            "task_id": "CONFIG4-STATIC-ROUTES",
            "task_payload_digest": "0" * 64,
            "snapshot_id": "CONFIG4-STATIC-ROUTES",
            "snapshot_hash": "0" * 64,
            "evidence_digest": "0" * 64,
            "account_id": account_id,
            "profile_id": "CONFIG4-STATIC-ROUTES",
            "account_profile_binding_id": "CONFIG4-STATIC-ROUTES",
            "strategy_version": "paper-default@1",
            "preset_id": "CONFIG4-STATIC-ROUTES",
            "preset_version": "paper-default@1",
            "preset_digest": "0" * 64,
            "preset_qualification": "FIXED_CONFIGURATION_REFERENCE",
            "created_at": "2000-01-01T00:00:00+00:00",
            "expires_at": "2000-01-01T00:01:00+00:00",
            "role_spec_version": _ROLE_SPEC_VERSION_V2,
            "roles": role_rows,
            "usage_grant": {"grant_id": grant_id, "version": 1, "account_id": account_id},
        })
    except Exception as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_TEAM_ROUTES_INVALID") from exc
    return [
        {"role_id": role["role_id"], "primary": role["primary"], "fallbacks": role["fallbacks"]}
        for role in binding["roles"]
    ]


def validate_config4_current_bindings(
    profile: Path,
    request: Mapping[str, Any],
    *,
    profile_lease: ProfileLease,
    model_source_profile: Path | None = None,
    model_source_lease: ProfileLease | None = None,
    replay_market_data: Any | None = None,
) -> None:
    """Require the explicitly saved @2 routes and source IDs to be current.

    Reads protected settings and the curated source registry but performs no
    model or data request. Call only for a new derived/configure write.
    """
    if not isinstance(request, Mapping) or request.get("research_team_role_spec_version") != _ROLE_SPEC_VERSION_V2:
        return
    if type(profile_lease) is not ProfileLease:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEASE_REQUIRED")
    try:
        resolved_profile = Path(profile).expanduser().absolute().resolve(strict=True)
        leased_profile = Path(profile_lease.profile_root).resolve(strict=True)
    except (OSError, RuntimeError, ValueError) as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEASE_MISMATCH") from exc
    if resolved_profile != leased_profile:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEASE_MISMATCH")
    # A replay child owns its configuration, ledger and usage independently.
    # Only its host can supply a separate, still-owned protected connection.
    # These arguments never become configuration fields or copy credentials.
    settings_profile, settings_lease = resolved_profile, profile_lease
    if model_source_profile is not None or model_source_lease is not None:
        try:
            if model_source_profile is None or type(model_source_lease) is not ProfileLease:
                raise ValueError("model source pair required")
            settings_profile = Path(model_source_profile).resolve(strict=True)
            settings_lease = model_source_lease
            if Path(settings_lease.profile_root).resolve(strict=True) != settings_profile:
                raise ValueError("model source lease mismatch")
            if settings_profile == resolved_profile and settings_lease is not profile_lease:
                raise ValueError("same profile requires same owner")
            profile_lease.assert_owner()
            settings_lease.assert_store_path(settings_profile / "settings.json")
        except Exception as exc:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_MODEL_SOURCE_BINDING_INVALID") from exc
    from aq_next.data.paper_market_data import registered_minute_bar_source_provider_contract_ids
    from aq_next.providers.configured_model import (
        ConfiguredModelError,
        endpoint_identity,
        load_configured_model,
        public_connection_digest,
    )
    from aq_next.providers.settings import LLMSettingsStore

    daily = _CONFIG_V7_FIELDS <= set(request)
    try:
        if daily:
            from aq_next.data.paper_daily_market_data import supported_daily_fact_provider_contract_ids
            available = set(supported_daily_fact_provider_contract_ids())
        else:
            available = set(registered_minute_bar_source_provider_contract_ids())
    except Exception as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DAILY_FACT_ADAPTER_UNAVAILABLE" if daily else "ACCOUNT_CONFIG_MINUTE_SOURCE_NOT_READY") from exc
    sources = request["daily_bar_source_provider_contract_ids" if daily else "minute_bar_source_provider_contract_ids"]
    if daily:
        if replay_market_data is not None or not sources or not set(sources).issubset(available):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_DAILY_FACT_ADAPTER_UNAVAILABLE")
    elif replay_market_data is None:
        # Empty is a readable historical-replay declaration, not a valid
        # ordinary product minute-source selection.
        if not sources or not available or not set(sources).issubset(available):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_MINUTE_SOURCE_NOT_READY")
    else:
        try:
            from aq_next.backtest_runner import replay_team_source_contract_ids

            replay_sources = replay_team_source_contract_ids(
                replay_market_data, profile_dir=resolved_profile,
                profile_lease=profile_lease,
            )
            if type(replay_sources) is not tuple or list(replay_sources) != list(sources):
                raise ValueError("frozen replay source differs from saved selection")
        except Exception as exc:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_REPLAY_SOURCE_BINDING_INVALID") from exc
    if daily and request.get("model_provider_id") == "llama-cpp":
        if request.get("model_name") != "aqn-qwen3-4b-pinned-candidate":
            raise PaperAccountConfigError("ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY")
        selected_directory = request.get("local_model_resource_dir")
        if selected_directory is not None:
            try:
                normalized_directory = _local_model_resource_directory(
                    selected_directory,
                    model_name="aqn-qwen3-4b-pinned-candidate",
                    provider_id="llama-cpp",
                )
            except PaperAccountConfigError as exc:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY") from exc
            if normalized_directory != selected_directory:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY")
        try:
            routes = request["team_role_routes"]
            observed_at = routes[0]["primary"]["capacity"]["capacity_basis"]["observed_at"]
            from aq_next.paper_daily_configuration import (
                local_daily_model_team_role_routes,
            )

            expected_routes = local_daily_model_team_role_routes(
                observed_at=observed_at,
            )
            if routes != expected_routes:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY")
        except PaperAccountConfigError:
            raise
        except Exception as exc:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY") from exc
        return
    try:
        capability = load_configured_model(
            settings_profile,
            expected_model=str(request["model_name"]),
            profile_lease=settings_lease,
        )
        if not capability.config.enabled:
            raise ConfiguredModelError("MODEL_NOT_ENABLED")
        endpoint = endpoint_identity(capability.config)
        if capability.provider_id != request["model_provider_id"]:
            raise ConfiguredModelError("MODEL_PROVIDER_BINDING_MISMATCH")
        team_config, team_config_saved = LLMSettingsStore(
            settings_profile,
            profile_lease=settings_lease,
        ).team_model_settings()
        if team_config_saved:
            from aq_next.providers.team_model_config import (
                TeamModelConfigError,
                resolve_team_model_routes,
                route_binding_identity,
            )

            global_config = {
                "provider_type": capability.config.provider_type,
                "base_url": capability.config.base_url,
                "protocol": capability.config.protocol,
                "deployment": capability.config.deployment,
                "api_key_ref": capability.config.api_key_ref,
                "quick_model": capability.config.quick_model,
            }
            try:
                expected_roles = resolve_team_model_routes(global_config, team_config)
            except TeamModelConfigError as exc:
                raise ConfiguredModelError(exc.code) from exc
            actual_roles = request["team_role_routes"]
            if len(actual_roles) != len(expected_roles):
                raise ConfiguredModelError("ROLE_ROUTE_BINDING_MISMATCH")
            matching_model = False
            for actual, expected in zip(actual_roles, expected_roles, strict=True):
                if actual["role_id"] != expected["role_id"]:
                    raise ConfiguredModelError("ROLE_ROUTE_BINDING_MISMATCH")
                actual_routes = [actual["primary"], *actual["fallbacks"]]
                expected_routes = [expected["primary"], *expected["fallbacks"]]
                if len(actual_routes) != len(expected_routes):
                    raise ConfiguredModelError("ROLE_ROUTE_BINDING_MISMATCH")
                for actual_route, expected_route in zip(actual_routes, expected_routes, strict=True):
                    try:
                        identity = route_binding_identity(expected_route)
                    except TeamModelConfigError as exc:
                        raise ConfiguredModelError(exc.code) from exc
                    if any(actual_route.get(field) != value for field, value in identity.items()):
                        raise ConfiguredModelError("ROLE_ROUTE_BINDING_MISMATCH")
                    # Only the existing protected connection is resolvable in
                    # this release. A different public credential reference is
                    # saved as NOT_READY and cannot enter an account binding.
                    if expected_route["credential_ref"] != capability.config.api_key_ref:
                        raise ConfiguredModelError("ROLE_CREDENTIAL_REFERENCE_NOT_READY")
                    if (
                        expected_route["deployment"] == "USER_CONFIGURED_REMOTE"
                        and not capability.api_key
                    ):
                        raise ConfiguredModelError("ROLE_CREDENTIAL_NOT_READY")
                    matching_model |= (
                        identity["requested_model_id"] == request["model_name"]
                        and identity["provider_id"] == request["model_provider_id"]
                    )
            if not matching_model:
                # CONFIG/4 still carries the original account-level model
                # identity. Keep it represented by at least one bound route
                # until the existing budget-client/account contract is revised.
                raise ConfiguredModelError("MODEL_ROUTE_NOT_SELECTED")
        else:
            connection = public_connection_digest(
                provider_id=capability.provider_id,
                endpoint=endpoint,
                protocol=capability.config.protocol,
                deployment=capability.config.deployment,
                credential_ref=capability.config.api_key_ref,
            )
            matching_model = False
            for role in request["team_role_routes"]:
                for route in (role["primary"], *role["fallbacks"]):
                    if (
                        route["provider_id"] != capability.provider_id
                        or route["public_connection_digest"] != connection
                        or route["endpoint_identity"] != endpoint
                        or route["protocol"] != capability.config.protocol
                        or route["deployment"] != capability.config.deployment
                        or route["credential_ref"] != capability.config.api_key_ref
                        or route["requested_model_id"] not in {
                            capability.config.quick_model, capability.config.deep_model,
                        }
                    ):
                        raise ConfiguredModelError("ROLE_ROUTE_BINDING_MISMATCH")
                    matching_model |= route["requested_model_id"] == request["model_name"]
            if not matching_model:
                raise ConfiguredModelError("MODEL_ROUTE_NOT_SELECTED")
    except ConfiguredModelError as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY") from exc


# ---------------------------------------------------------------------------
# Derived configuration entry point
# ---------------------------------------------------------------------------
#
# The 16-field request above is exact on purpose: a caller that drops one
# identity must fail closed instead of binding a half-configured account.
# That exactness, however, pushed the two real digests onto the browser, and
# the shipped workbench form still submits literal placeholders (64 "a" for
# the policy digest, 64 "b" for the calendar digest).  ``_digest`` only checked
# the 64-hex *shape*, never the bound value, so such a request used to be
# accepted and stored as CONFIGURED even though its digests proved nothing
# about the policy or calendar they claimed to bind.
#
# Two layers now close that gap and they share one definition of what a digest
# means (``expected_binding_digests``):
#   * ``_normalize_request`` refuses any request whose digests do not match
#     the policy/calendar it names -- on the write path *and* the read path;
#   * ``derive_account_request`` lets a caller skip the arithmetic entirely by
#     deriving every identity from real objects.
_DERIVATION_REQUIRED = {
    "symbols",
    "strategy_version",
    "model_name",
    "model_provider_id",
}
# ``trading_days`` is optional.  When the caller omits it the days come from a
# source-verified calendar (see ``aq_next.data.trading_calendar``) instead of
# being a value the user has to declare.  A caller may still supply them, and
# that is recorded as USER_DECLARED rather than passed off as verified.
_DERIVATION_OPTIONAL = (
    {"schedule", "trading_days", "data_binding_id", "clock_binding_id"}
    | set(_OPTIONAL_FIELDS)
    | set(_CONFIG_V4_FIELDS)
    | set(_CONFIG_V5_FIELDS)
    | set(_CONFIG_V6_FIELDS)
    | set(_CONFIG_V7_FIELDS)
)
# How many upcoming trading days a derived calendar covers.  Bounded on
# purpose: the schedule needs a horizon, not the whole published history.
_DERIVATION_HORIZON_DAYS = 20
_DERIVATION_SCHEDULE_OVERRIDES = {
    "schedule_id",
    "version",
    "calendar_id",
    "run_times",
    "window_start",
    "window_end",
    "freeze_time",
    "max_lateness_seconds",
    "max_clock_uncertainty_seconds",
}
# The repository deliberately has no exchange calendar (see
# ``free_market_data.latest_available_trade_date``).  Trading days are a
# caller-supplied projection, so the derived calendar id must not claim an
# exchange whose sessions cannot be verified here.
_DERIVED_CALENDAR_ID = "PAPER-DEFAULT-CALENDAR"
_DERIVED_SCHEDULE_ID = "PAPER-DEFAULT-SCHEDULE"
_DERIVED_POLICY_ID = "PAPER_DEFAULT_POLICY"
# These are scheduler wake slots for the original phase runner, not exchange
# event timestamps or market-rule windows.  The phase IDs are admitted only
# after the original /8 phase manifest and CONFIG/6 binding validators pass.
# In particular, 15:30 is an exclusive window/freeze boundary, never a run slot.
_CONFIG6_PHASE_WAKE_TIMES = (
    ("OPEN_AUCTION", "09:15:00"),
    ("CLOSE_AUCTION", "14:57:00"),
    ("FIXED_PRICE_MATCH", "15:05:00"),
)
_CONFIG6_PHASE_DEFAULT_WINDOW_START = "09:15:00"
_CONFIG6_PHASE_DEFAULT_WINDOW_END = "15:30:00"
_CONFIG6_PHASE_DEFAULT_FREEZE_TIME = "15:30:00"
# Two cycles a day, one per session, so an account that is left running keeps
# re-evaluating rather than looking once at 10:00 and then doing nothing until
# the next trading day.  The scheduler has always supported this -- ``run_times``
# is a tuple and the slot grid is the cartesian product of days and runs -- but
# the derived default carried a single slot, which made "one cycle per day" look
# like a capability limit rather than a default.  Both times sit inside
# 09:30..15:00 and strictly before the 15:00 freeze, as the schedule validator
# requires.  Exposure stays bounded by the policy's ``max_position`` and
# ``max_cash_fraction``, so a second cycle re-evaluates rather than doubles up.
_DERIVED_RUN_TIMES = ("10:00:00", "14:00:00")
_DERIVED_WINDOW_START = "09:30:00"
_DERIVED_WINDOW_END = "15:00:00"
_DERIVED_FREEZE_TIME = "15:00:00"
# CONFIG/7 research timing and scheduler thresholds must all be chosen by
# the caller.  Identity fields may still use the existing derived names, but
# no daily run slot, window, freeze boundary or lateness threshold is guessed.
_DAILY_EXPLICIT_SCHEDULE_FIELDS = frozenset({
    "run_times", "window_start", "window_end", "freeze_time",
    "max_lateness_seconds", "max_clock_uncertainty_seconds",
})


def _interval_run_times(minutes: int) -> tuple[str, ...]:
    if type(minutes) is not int or not 5 <= minutes <= 120:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_CADENCE_INVALID")
    result: list[str] = []
    for start, end in ((9 * 60 + 30, 11 * 60 + 30), (13 * 60, 15 * 60)):
        minute = start
        while minute < end:
            result.append(f"{minute // 60:02d}:{minute % 60:02d}:00")
            minute += minutes
    return tuple(result)


def _resolve_trading_days(
    minimal: Mapping[str, Any], *, calendar: Any | None, as_of: Any | None
) -> tuple[str, ...]:
    """Take the days the caller supplied, or read them off a verified calendar.

    Supplying days is still allowed -- an operator may need to pin an exact
    window -- but it is *declared*, not verified.  Omitting them is the path
    that does not make the user responsible for knowing the exchange calendar.
    """
    supplied = minimal.get("trading_days")
    if supplied is not None:
        if type(supplied) is not list:
            raise PaperAccountConfigError(
                "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID", "trading_days"
            )
        return tuple(supplied)
    if calendar is None:
        raise PaperAccountConfigError(
            "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID",
            "trading_days is absent and no verified calendar was supplied",
        )
    if as_of is None:
        raise PaperAccountConfigError(
            "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID", "as_of is required to derive days"
        )
    if hasattr(as_of, "date") and not isinstance(as_of, str):
        reference = as_of.date().isoformat()
    elif isinstance(as_of, str):
        reference = as_of[:10]
    else:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID", "as_of")
    upcoming = tuple(day for day in calendar.days if day >= reference)
    if len(upcoming) < _DERIVATION_HORIZON_DAYS:
        # Do not shorten the horizon silently, and do not invent days.
        raise PaperAccountConfigError(
            "ACCOUNT_CONFIG_CALENDAR_COVERAGE_INSUFFICIENT",
            f"{len(upcoming)} day(s) from {reference}, need {_DERIVATION_HORIZON_DAYS}; "
            f"calendar covers {calendar.coverage_start}..{calendar.coverage_end}",
        )
    return upcoming[:_DERIVATION_HORIZON_DAYS]


def _validated_config6_phase_ids(minimal: Mapping[str, Any]) -> tuple[str, ...]:
    """Read the phase IDs only from the original validated CONFIG/6 /8 binding."""
    bundle = minimal.get("execution_bundle")
    if (
        type(bundle) is not dict
        or bundle.get("schema") != EXECUTION_BUNDLE_SCHEMA_V2
        or type(bundle.get("policy_manifest")) is not dict
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID")
    try:
        from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest

        supplied_manifest = json.loads(_canonical(bundle["policy_manifest"]))
        policy = paper_default_policy_from_manifest(supplied_manifest)
        canonical_manifest = json.loads(_canonical(policy.manifest()))
        if (
            canonical_manifest.get("implementation") != "paper-default-policy/8"
            or canonical_manifest != supplied_manifest
        ):
            raise ValueError("phase schedule requires the exact /8 manifest")
        source_ids = minimal["minute_bar_source_provider_contract_ids"]
        validate_phase_execution_binding(
            minimal["phase_execution_binding"],
            policy_manifest=canonical_manifest,
            policy_digest=policy_binding_digest(canonical_manifest),
            selected_source_ids=source_ids,
        )
        phase_ids = tuple(row["phase_id"] for row in canonical_manifest["phase_execution"]["phases"])
        supported = {"CONTINUOUS", "FIXED_PRICE_ACCEPTANCE", *(phase for phase, _time in _CONFIG6_PHASE_WAKE_TIMES)}
        if not phase_ids or set(phase_ids) - supported:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_PHASE_BINDING_INVALID")
        return phase_ids
    except PaperAccountConfigError:
        raise
    except Exception as exc:  # noqa: BLE001 - keep the CONFIG/6 validation boundary stable
        raise PaperAccountConfigError("ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID") from exc


def _expected_config6_cadence_phase_run_times(
    cadence: Mapping[str, Any],
    phase_ids: Sequence[str],
    override: Mapping[str, Any],
) -> tuple[str, ...] | None:
    """Return the exact phase-aware cadence persisted by a CONFIG/6 default.

    This is used only by ledger-binding reconstruction.  It deliberately does
    not normalize a caller's schedule: a malformed boundary or any additional
    or missing run time simply fails the exact comparison and stays an
    explicit cadence conflict.
    """
    if "research_interval_minutes" not in cadence:
        return None
    start = override.get("window_start", _CONFIG6_PHASE_DEFAULT_WINDOW_START)
    end = override.get("window_end", _CONFIG6_PHASE_DEFAULT_WINDOW_END)
    freeze = override.get("freeze_time", _CONFIG6_PHASE_DEFAULT_FREEZE_TIME)
    if any(type(value) is not str for value in (start, end, freeze)):
        return None
    allowed = set(phase_ids)
    phase_times = (
        run_time for phase_id, run_time in _CONFIG6_PHASE_WAKE_TIMES
        if phase_id in allowed and start <= run_time < end and run_time < freeze
    )
    return tuple(sorted(set(_interval_run_times(cadence["research_interval_minutes"])) | set(phase_times)))


def _derive_schedule_manifest(
    minimal: Mapping[str, Any], *, calendar: Any | None = None, as_of: Any | None = None,
    config6_phase_defaults: bool = False,
    phase_ids: Sequence[str] = (),
    restore_config6_phase_schedule: bool = False,
) -> ScheduleManifest:
    """Build the real schedule object the derived calendar digest binds to.

    ``trading_days`` may be supplied by the caller or read from a verified
    calendar.  Every other schedule knob has a paper-default value that the
    caller may override.
    """
    override = minimal.get("schedule")
    if override is None:
        override = {}
    if type(override) is not dict or set(override) - _DERIVATION_SCHEDULE_OVERRIDES:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID", "schedule")
    trading_days = _resolve_trading_days(minimal, calendar=calendar, as_of=as_of)
    cadence = _cadence_fields(minimal)
    if type(restore_config6_phase_schedule) is not bool:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID")
    if "research_interval_minutes" in cadence and "run_times" in override:
        if not restore_config6_phase_schedule:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_CADENCE_CONFLICT")
        restored_times = override.get("run_times")
        expected = _expected_config6_cadence_phase_run_times(
            cadence, phase_ids, override
        )
        if (
            expected is None
            or type(restored_times) not in {list, tuple}
            or any(type(value) is not str for value in restored_times)
            or tuple(restored_times) != expected
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_CADENCE_CONFLICT")
    default_run_times = (
        _interval_run_times(cadence["research_interval_minutes"])
        if "research_interval_minutes" in cadence else _DERIVED_RUN_TIMES
    )
    phase_wake_times: tuple[str, ...] = ()
    if config6_phase_defaults and "run_times" not in override:
        allowed = set(phase_ids)
        requested = tuple(
            run_time for phase_id, run_time in _CONFIG6_PHASE_WAKE_TIMES
            if phase_id in allowed
        )
        start = override.get("window_start", _CONFIG6_PHASE_DEFAULT_WINDOW_START)
        end = override.get("window_end", _CONFIG6_PHASE_DEFAULT_WINDOW_END)
        freeze = override.get("freeze_time", _CONFIG6_PHASE_DEFAULT_FREEZE_TIME)
        # Caller-supplied bounds remain authoritative; add only default phase
        # wakeups that fit their selected window and freeze. Continuous cadence
        # remains untouched and is still validated by ScheduleManifest.
        if all(type(value) is str for value in (start, end, freeze)):
            phase_wake_times = tuple(
                run_time for run_time in requested
                if start <= run_time < end and run_time < freeze
            )
        default_run_times = tuple(sorted(set(default_run_times) | set(phase_wake_times)))
    try:
        return ScheduleManifest(
            schedule_id=override.get("schedule_id", _DERIVED_SCHEDULE_ID),
            version=override.get("version", 1),
            calendar_id=override.get("calendar_id", _DERIVED_CALENDAR_ID),
            trading_days=tuple(trading_days),
            run_times=tuple(override.get("run_times", default_run_times)),
            window_start=override.get(
                "window_start",
                _CONFIG6_PHASE_DEFAULT_WINDOW_START if config6_phase_defaults else _DERIVED_WINDOW_START,
            ),
            window_end=override.get(
                "window_end",
                _CONFIG6_PHASE_DEFAULT_WINDOW_END if config6_phase_defaults else _DERIVED_WINDOW_END,
            ),
            freeze_time=override.get(
                "freeze_time",
                _CONFIG6_PHASE_DEFAULT_FREEZE_TIME if config6_phase_defaults else _DERIVED_FREEZE_TIME,
            ),
            max_lateness_seconds=override.get("max_lateness_seconds", 60),
            max_clock_uncertainty_seconds=override.get("max_clock_uncertainty_seconds", 1),
        ).validated()
    except (TypeError, PaperSchedulerError) as exc:
        raise PaperAccountConfigError(
            "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID", "schedule"
        ) from exc


def derive_account_request(
    minimal: Mapping[str, Any],
    *,
    account_id: str,
    initial_cash: str,
    calendar: Any | None = None,
    as_of: Any | None = None,
    _apply_cadence_defaults: bool = True,
    _restore_config6_phase_schedule: bool = False,
    _preserve_listing_age_policy: bool = False,
) -> dict[str, Any]:
    """Derive the 16 base identities plus effective account controls.

    ``symbols``, ``strategy_version``, ``model_name`` and ``model_provider_id``
    are required.  ``trading_days``, ``schedule`` and the risk envelope
    (``max_position_lots``, ``max_cash_fraction`` and
    ``minimum_listing_calendar_months``) are optional: omit
    ``trading_days`` and supply a verified ``calendar`` plus ``as_of``, and the
    upcoming trading days are read from it rather than demanded from the user.
    The returned dict is exactly the payload ``_normalize_request`` accepts, so
    it can be handed to ``configure_account`` unchanged -- derivation never
    saves anything.  Supplying any CONFIG/7 field requires all four daily
    fields and forbids the minute-mode trio; daily research also requires an
    explicit run window and scheduler thresholds instead of inheriting the
    intraday defaults.
    """
    if type(minimal) is not dict:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID")
    missing = _DERIVATION_REQUIRED - set(minimal)
    unknown = set(minimal) - _DERIVATION_REQUIRED - _DERIVATION_OPTIONAL
    if missing or unknown:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID")
    daily_fields = {"daily_bar_source_provider_contract_ids", "daily_execution_bundle"} & set(minimal)
    config7 = _CONFIG_V7_FIELDS & set(minimal) if daily_fields else frozenset()
    if config7 and config7 != _CONFIG_V7_FIELDS:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_V7_FIELDS_INVALID")
    minute_mode_fields = {
        "minute_bar_source_provider_contract_ids",
        "execution_bundle",
        "phase_execution_binding",
    } & set(minimal)
    if config7 and (minute_mode_fields or _CLOSEOUT_FIELDS & set(minimal)):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_V7_FIELDS_INVALID")
    daily = bool(config7)
    # Validated once, up front, and carried through to the digest and the
    # returned request: the derivation path must never emit a request that its
    # own validator would refuse.
    config5 = _CONFIG_V5_FIELDS & set(minimal)
    config6 = _CONFIG_V6_FIELDS & set(minimal)
    risk = _risk_envelope(minimal)
    if type(_preserve_listing_age_policy) is not bool:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID")
    if "minimum_listing_calendar_months" not in risk and not _preserve_listing_age_policy:
        manifest = None
        if daily:
            daily_bundle = minimal.get("daily_execution_bundle")
            if type(daily_bundle) is dict:
                candidate = daily_bundle.get("policy_manifest")
                if type(candidate) is dict:
                    manifest = candidate
        elif config5:
            execution_bundle = minimal.get("execution_bundle")
            if type(execution_bundle) is dict:
                candidate = execution_bundle.get("policy_manifest")
                if type(candidate) is dict:
                    manifest = candidate
        listing_age_policy = (
            manifest.get("listing_age_policy") if type(manifest) is dict else None
        )
        if type(listing_age_policy) is dict:
            risk["minimum_listing_calendar_months"] = _risk_field(
                listing_age_policy.get("minimum_months"),
                "minimum_listing_calendar_months",
            )
        elif not daily and not config5:
            risk["minimum_listing_calendar_months"] = 12
    scope = _research_scope_fields(minimal)
    closeout = _closeout_fields(
        minimal,
        allow_partial=bool(config5 or config6),
        allow_null_selection=bool(config6),
    )
    cadence = _cadence_fields(minimal)
    if type(_restore_config6_phase_schedule) is not bool:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID")
    if _apply_cadence_defaults and not daily and minimal.get("universe_mode") == _ALL_MARKET_MODE:
        explicit_run_times = (
            type(minimal.get("schedule")) is dict
            and "run_times" in minimal["schedule"]
        )
        cadence = {
            **({} if explicit_run_times else {"research_interval_minutes": 15}),
            "market_observation_interval_seconds": 60,
            **cadence,
        }
        # Use one local effective payload for both schedule compilation and
        # the saved fields; never mutate the caller's object.
        minimal = {**minimal, **cadence}

    schedule_minimal = minimal
    if daily:
        supplied_schedule = minimal.get("schedule")
        if type(supplied_schedule) is not dict:
            raise PaperAccountConfigError(
                "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID", "schedule",
            )
        if not _DAILY_EXPLICIT_SCHEDULE_FIELDS <= set(supplied_schedule):
            raise PaperAccountConfigError(
                "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID", "schedule",
            )
        schedule_override = dict(supplied_schedule)
        has_trading_days = "trading_days" in schedule_override
        supplied_trading_days = schedule_override.pop("trading_days", None)
        has_timezone = "timezone" in schedule_override
        supplied_timezone = schedule_override.pop("timezone", None)
        has_schema = "schema" in schedule_override
        supplied_schema = schedule_override.pop("schema", None)
        if has_timezone and supplied_timezone != "Asia/Shanghai":
            raise PaperAccountConfigError(
                "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID", "schedule",
            )
        if has_schema and supplied_schema != "AQN-PAPER-SCHEDULE/1":
            raise PaperAccountConfigError(
                "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID", "schedule",
            )
        if has_trading_days:
            if (
                type(supplied_trading_days) not in (list, tuple)
                or any(type(day) is not str for day in supplied_trading_days)
            ):
                raise PaperAccountConfigError(
                    "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID", "trading_days",
                )
            existing_trading_days = schedule_minimal.get("trading_days")
            if existing_trading_days is not None:
                if (
                    type(existing_trading_days) is not list
                    or existing_trading_days != list(supplied_trading_days)
                ):
                    raise PaperAccountConfigError(
                        "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID", "trading_days",
                    )
            else:
                schedule_minimal = {
                    **schedule_minimal,
                    "trading_days": list(supplied_trading_days),
                }
        schedule_minimal = {**schedule_minimal, "schedule": schedule_override}

    symbols = minimal["symbols"]
    symbol_limit = _MAX_CATALOG_SYMBOLS if minimal.get("universe_mode") == _ALL_MARKET_MODE else 128
    if (
        type(symbols) is not list
        or not symbols
        or len(symbols) > symbol_limit
        or any(type(item) is not str or _SYMBOL.fullmatch(item) is None for item in symbols)
        or len(symbols) != len(set(symbols))
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", "symbols")
    universe = _universe_fields(minimal, symbols)

    strategy_version = _identifier(minimal["strategy_version"], "strategy_version")
    model_name = _identifier(minimal["model_name"], "model_name")
    model_provider_id = _identifier(minimal["model_provider_id"], "model_provider_id")

    complete_config6 = (
        (_CONFIG_V4_FIELDS & set(minimal)) == _CONFIG_V4_FIELDS
        and (_CONFIG_V5_FIELDS & set(minimal)) == _CONFIG_V5_FIELDS
        and (_CONFIG_V6_FIELDS & set(minimal)) == _CONFIG_V6_FIELDS
    )
    config6_phase_defaults = _apply_cadence_defaults and complete_config6
    phase_ids = ()
    if config6_phase_defaults or _restore_config6_phase_schedule:
        if not complete_config6:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_V6_FIELDS_INCOMPLETE")
        schedule_override = minimal.get("schedule")
        explicit_run_times = type(schedule_override) is dict and "run_times" in schedule_override
        if config6_phase_defaults and not explicit_run_times:
            phase_ids = _validated_config6_phase_ids(minimal)
        elif _restore_config6_phase_schedule:
            if not explicit_run_times or "research_interval_minutes" not in cadence:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_CADENCE_CONFLICT")
            phase_ids = _validated_config6_phase_ids(minimal)
            config6_phase_defaults = True
    schedule = _derive_schedule_manifest(
        schedule_minimal,
        calendar=calendar,
        as_of=as_of,
        config6_phase_defaults=config6_phase_defaults,
        phase_ids=phase_ids,
        restore_config6_phase_schedule=_restore_config6_phase_schedule,
    )
    schedule_id = _identifier(schedule.schedule_id, "schedule_id")
    calendar_id = _identifier(schedule.calendar_id, "calendar_id")
    trading_days = schedule.trading_days

    config4 = frozenset() if daily else _CONFIG_V4_FIELDS & set(minimal)
    config5 = _CONFIG_V5_FIELDS & set(minimal)
    config6 = _CONFIG_V6_FIELDS & set(minimal)
    if not daily:
        if config4 and config4 != _CONFIG_V4_FIELDS:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_V4_FIELDS_INCOMPLETE")
        if config6 and config6 != _CONFIG_V6_FIELDS:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_V6_FIELDS_INCOMPLETE")
        if config6 and (config5 != _CONFIG_V5_FIELDS or config4 != _CONFIG_V4_FIELDS):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_V6_FIELDS_INCOMPLETE")
        if config5 and config4 != _CONFIG_V4_FIELDS:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_V5_FIELDS_INCOMPLETE")
    policy_id = _DERIVED_POLICY_ID
    if daily:
        try:
            daily_manifest = minimal["daily_execution_bundle"]["policy_manifest"]
            if type(daily_manifest) is not dict:
                raise TypeError
            policy_id = _identifier(daily_manifest.get("policy_id"), "policy_id")
        except (KeyError, TypeError, AttributeError, PaperAccountConfigError) as exc:
            raise PaperAccountConfigError(
                "ACCOUNT_CONFIG_DAILY_EXECUTION_BUNDLE_INVALID"
            ) from exc
    elif config5:
        try:
            execution_manifest = minimal["execution_bundle"]["policy_manifest"]
            expected_implementation = "paper-default-policy/8" if config6 else "paper-default-policy/7"
            expected_bundle_schema = (
                EXECUTION_BUNDLE_SCHEMA_V2 if config6 else EXECUTION_BUNDLE_SCHEMA
            )
            if (
                type(execution_manifest) is not dict
                or minimal["execution_bundle"].get("schema") != expected_bundle_schema
                or execution_manifest.get("implementation") != expected_implementation
            ):
                raise TypeError
            policy_id = _identifier(execution_manifest.get("policy_id"), "policy_id")
        except (KeyError, TypeError, AttributeError) as exc:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID") from exc

    # Same single definition the validator uses, so the derived request is
    # digest-consistent with the policy/calendar it names by construction.
    policy_digest, calendar_digest = expected_binding_digests(
        policy_id=policy_id,
        symbols=symbols,
        calendar_id=calendar_id,
        trading_days=trading_days,
        risk=risk,
        simulation_closeout_policy_id=closeout.get(
            "simulation_closeout_policy_id", _CLOSEOUT_UNSET,
        ),
        execution_bundle=(minimal["execution_bundle"] if config5 else None),
        daily_execution_bundle=(
            minimal["daily_execution_bundle"] if daily else None
        ),
        schedule=(schedule.body() if config5 or daily else None),
        selected_source_ids=(
            minimal["daily_bar_source_provider_contract_ids"] if daily
            else minimal["minute_bar_source_provider_contract_ids"] if config5 else None
        ),
    )

    # A verified model grant, data binding and clock binding do not exist at
    # configuration time -- the budget grant is only created during assembly.
    # These are therefore stable paper-default identities derived from the
    # model selection rather than a claimed verification; the bounded digest
    # keeps the id valid without pretending to be an issued grant.  The two
    # digest fields above are the ones that must be real, and they are.
    selection = hashlib.sha256(
        f"{model_provider_id}\x00{model_name}".encode("utf-8")
    ).hexdigest()[:24]

    request = {
        "strategy_version": strategy_version,
        "policy_id": policy_id,
        "policy_digest": policy_digest,
        "calendar_id": calendar_id,
        "calendar_digest": calendar_digest,
        "schedule_id": schedule_id,
        "schedule_version": schedule.version,
        "schedule": schedule.body(),
        "symbols": list(symbols),
        "model_grant_id": f"paper-model-grant-{selection}",
        "model_grant_version": 1,
        "model_account_id": f"paper-model-account-{selection}",
        "model_name": model_name,
        "model_provider_id": model_provider_id,
        "data_binding_id": _identifier(
            minimal.get("data_binding_id", "PAPER-DEFAULT-DATA"), "data_binding_id"
        ),
        "clock_binding_id": _clock_binding_id(
            minimal.get("clock_binding_id", _DEFAULT_CLOCK_BINDING_ID)
        ),
    }
    if "local_model_resource_dir" in minimal:
        request["local_model_resource_dir"] = minimal["local_model_resource_dir"]
    if config4 or daily:
        request.update({
            "model_grant_id": "paper-model-grant-" + hashlib.sha256(
                str(account_id).encode("utf-8")
            ).hexdigest()[:24],
            "model_grant_version": 1,
            "model_account_id": str(account_id),
        })
        if daily:
            request.update({
                "research_team_role_spec_version": minimal[
                    "research_team_role_spec_version"
                ],
                "daily_bar_source_provider_contract_ids": minimal[
                    "daily_bar_source_provider_contract_ids"
                ],
                "team_role_routes": minimal["team_role_routes"],
                "daily_execution_bundle": minimal["daily_execution_bundle"],
            })
        else:
            request.update({
                "research_team_role_spec_version": minimal["research_team_role_spec_version"],
                "minute_bar_source_provider_contract_ids": minimal[
                    "minute_bar_source_provider_contract_ids"
                ],
                "team_role_routes": minimal["team_role_routes"],
            })
    if config5:
        request["execution_bundle"] = minimal["execution_bundle"]
    if config6:
        request["phase_execution_binding"] = minimal["phase_execution_binding"]
    # Re-run the legacy validator so a derivation bug fails closed here rather
    # than reaching the save path as a half-valid configuration.  It returns
    # the sixteen identities plus the account pair plus whichever risk fields
    # were carried, and only those keys are echoed back -- the derivation adds
    # no key the caller did not ask for.
    normalized = _normalize_request(
        {**request, **risk, **scope, **closeout, **universe, **cadence},
        account_id=str(account_id),
        initial_cash=str(initial_cash),
    )
    return {
        key: normalized[key]
        for key in (
            list(request) + sorted(risk) + sorted(scope) + sorted(closeout)
            + sorted(universe) + sorted(cadence)
            + sorted(config4) + sorted(config5) + sorted(config6)
        )
    }


def derive_request_from_ledger_bindings(
    *,
    policy_manifest: Mapping[str, Any],
    calendar_id: str,
    calendar_days: Sequence[Any],
    strategy_version: str,
    model_name: str,
    model_provider_id: str,
    schedule_overrides: Mapping[str, Any] | None = None,
    universe_mode: object | None = None,
    research_mode: object | None = None,
    catalog_binding: Mapping[str, Any] | None = None,
    cadence_fields: Mapping[str, Any] | None = None,
    team_configuration: Mapping[str, Any] | None = None,
    account_id: str = "pending",
) -> dict[str, Any]:
    """Rebuild a configuration from what the ledger is actually bound to.

    A PAPER_DEFAULT account's policy and calendar bindings are immutable per
    id -- ``bind_execution_policy`` refuses to replace one with a different
    manifest -- so a legacy configuration can only be brought forward to the
    binding the ledger already holds.  The ledger's own binding is the
    independently verifiable source for what that is, which is what makes this
    a repair rather than a guess: the digests below are computed from the
    binding's real content, and the resulting configuration is accepted only if
    it matches what the ledger will compare against.

    The symbols and the knowledge cutoff come out of the manifest, so the
    rebuilt policy is the same object the ledger bound, not a new one that
    happens to look similar.
    """
    if type(policy_manifest) is not dict:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")
    policy_id = _identifier(policy_manifest.get("policy_id"), "policy_id")
    known_at = policy_manifest.get("known_at")
    if type(known_at) is not str or "T" not in known_at:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID", "known_at")
    rules = policy_manifest.get("rules")
    # ``asdict`` leaves a tuple-typed field a tuple, and the manifest is read
    # back out of JSON in some paths and out of the object in others, so both
    # sequence types have to be accepted.
    if not isinstance(rules, (list, tuple)) or not rules:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID", "rules")
    symbols: list[str] = []
    for rule in rules:
        instrument = str(rule.get("instrument_id", ""))
        # The configuration's symbols are the exchange-suffixed form the policy
        # builder was handed, so the manifest's rule ids are already
        # ``600000.SH``.  A ``CN.SH.600000`` id is accepted too, because the
        # runtime namespaces instruments that way and a manifest that carries
        # one must still be readable.
        parts = instrument.split(".")
        if len(parts) == 2 and _SYMBOL.fullmatch(instrument):
            symbols.append(instrument)
        elif len(parts) == 3 and parts[0] == "CN":
            converted = f"{parts[2]}.{parts[1]}"
            if _SYMBOL.fullmatch(converted) is None:
                raise PaperAccountConfigError(
                    "ACCOUNT_CONFIG_LEDGER_BINDING_INVALID", instrument
                )
            symbols.append(converted)
        else:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID", instrument)
    if len(symbols) != len(set(symbols)):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID", "symbols")

    days = [str(day) for day in calendar_days]
    if not days:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID", "calendar_days")
    # The ledger bound this calendar to exactly these days, and the schedule has
    # to name the same ones or the application refuses to open.
    override = dict(schedule_overrides or {})
    override.setdefault("calendar_id", calendar_id)
    minimal = {
        "symbols": symbols,
        "strategy_version": strategy_version,
        "model_name": model_name,
        "model_provider_id": model_provider_id,
        "trading_days": days,
        "schedule": override,
    }
    listing_age_policy = policy_manifest.get("listing_age_policy")
    if type(listing_age_policy) is dict:
        minimal["minimum_listing_calendar_months"] = _risk_field(
            listing_age_policy.get("minimum_months"),
            "minimum_listing_calendar_months",
        )
    if universe_mode is not None or research_mode is not None or catalog_binding is not None:
        minimal.update({
            "universe_mode": universe_mode,
            "research_mode": research_mode,
            "catalog_binding": dict(catalog_binding) if isinstance(catalog_binding, Mapping) else catalog_binding,
        })
    if cadence_fields is not None:
        if not isinstance(cadence_fields, Mapping):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID", "cadence")
        minimal.update({key: cadence_fields[key] for key in _CADENCE_FIELDS if key in cadence_fields})
        # A cadence-derived schedule is persisted as concrete run_times. While
        # rebuilding that same binding, let the validated interval reproduce
        # those times instead of treating its own persisted schedule as a
        # conflicting user override. Any mismatch still fails the binding
        # digest check below.
        if "research_interval_minutes" in minimal:
            expected_times = _interval_run_times(minimal["research_interval_minutes"])
            if tuple(override.get("run_times", ())) == expected_times:
                override.pop("run_times", None)
    if team_configuration is not None:
        if not isinstance(team_configuration, Mapping):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID", "team configuration")
        team_fields = _CONFIG_V4_FIELDS & set(team_configuration)
        if team_fields != _CONFIG_V4_FIELDS:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID", "team routes")
        if policy_manifest.get("implementation") == "paper-default-policy/8":
            if (_CONFIG_V5_FIELDS | _CONFIG_V6_FIELDS) - set(team_configuration):
                raise PaperAccountConfigError(
                    "ACCOUNT_CONFIG_LEDGER_BINDING_INVALID", "phase configuration"
                )
        elif _CONFIG_V6_FIELDS & set(team_configuration):
            raise PaperAccountConfigError(
                "ACCOUNT_CONFIG_LEDGER_BINDING_INVALID", "unexpected phase configuration"
            )
        minimal.update({field: team_configuration[field] for field in _CONFIG_V4_FIELDS})
        if "execution_bundle" in team_configuration:
            minimal["execution_bundle"] = team_configuration["execution_bundle"]
        if "phase_execution_binding" in team_configuration:
            minimal["phase_execution_binding"] = team_configuration["phase_execution_binding"]
    restore_config6_phase_schedule = False
    if (
        policy_manifest.get("implementation") == "paper-default-policy/8"
        and (_CONFIG_V4_FIELDS | _CONFIG_V5_FIELDS | _CONFIG_V6_FIELDS) <= set(minimal)
        and "research_interval_minutes" in minimal
        and "run_times" in override
    ):
        # New CONFIG/6 defaults persist the continuous cadence plus only the
        # original manifest's scheduler wake slots.  Reconstruct that exact
        # schedule without changing ordinary explicit cadence/run-time
        # conflicts.  Legacy cadence-only run_times are popped above and keep
        # following their historical window and phase behavior.
        phase_ids = _validated_config6_phase_ids(minimal)
        expected_times = _expected_config6_cadence_phase_run_times(
            {key: minimal[key] for key in _CADENCE_FIELDS if key in minimal},
            phase_ids,
            override,
        )
        saved_times = override.get("run_times")
        restore_config6_phase_schedule = (
            expected_times is not None
            and type(saved_times) in {list, tuple}
            and all(type(value) is str for value in saved_times)
            and tuple(saved_times) == expected_times
        )
    closeout = policy_manifest.get("simulation_closeout")
    if closeout is not None:
        try:
            from aq_next.persistence.ledger import simulation_closeout_capability

            capability = simulation_closeout_capability(dict(policy_manifest))
        except Exception as exc:
            raise PaperAccountConfigError(
                "ACCOUNT_CONFIG_LEDGER_BINDING_INVALID", "simulation_closeout"
            ) from exc
        minimal["simulation_closeout_policy_id"] = capability["policy_id"]
    return _verify_reproduces_binding(
        derive_account_request(
            minimal, account_id=account_id, initial_cash="0.00",
            _apply_cadence_defaults=False,
            _restore_config6_phase_schedule=restore_config6_phase_schedule,
            _preserve_listing_age_policy=True,
        ),
        policy_manifest=policy_manifest,
        calendar_id=calendar_id,
        calendar_days=days,
    )


def _verify_reproduces_binding(
    request: dict[str, Any],
    *,
    policy_manifest: Mapping[str, Any],
    calendar_id: str,
    calendar_days: Sequence[str],
) -> dict[str, Any]:
    """Prove the rebuilt configuration is the binding the ledger holds.

    Reconstructing a policy from a manifest is only a repair if the result is
    byte-for-byte the same binding.  Comparing the digests is what turns "this
    looks like the same policy" into "this is the same policy", and a mismatch
    is refused rather than written.
    """
    if request["policy_digest"] != policy_binding_digest(policy_manifest):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_NOT_REPRODUCIBLE", "policy")
    if request["calendar_digest"] != calendar_binding_digest(calendar_id, tuple(calendar_days)):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_NOT_REPRODUCIBLE", "calendar")
    return request


@_profile_lease_commit
def repair_configuration_from_ledger(
    profile: Path,
    *,
    profile_lease: ProfileLease,
    command_key: object,
) -> dict[str, Any]:
    """Bring this account's configuration onto the binding the ledger holds.

    Used when a configuration names a policy or calendar the ledger was never
    bound to -- which is exactly what a legacy placeholder configuration did,
    and what any configuration written before the binding was understood can
    do.  The ledger's own binding is the source, the rebuilt request is checked
    against it, and the superseded body is archived before it is replaced.
    """
    from aq_next.persistence.ledger import PaperLedgerStore

    profile = Path(profile).resolve(strict=True)
    key = _command_key(command_key)
    path = profile / FILE_NAME
    with profile_initialization_lock(profile), profile_configuration_lock(profile):
        try:
            account = inspect_account_identity(profile)
        except PaperAccountError as exc:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_ACCOUNT_INVALID") from exc
        if account is None:
            raise PaperAccountConfigError("ACCOUNT_NOT_INITIALIZED")
        summary = account["account"]
        if summary.get("account_type") == "PAPER_CREDIT":
            raise PaperAccountConfigError("CREDIT_CONFIGURATION_NOT_CONNECTED")

        try:
            state = PaperLedgerStore(
                profile / "paper.sqlite3", policies={}, calendars={},
                profile_lease=profile_lease,
            ).snapshot()
        except Exception as exc:  # noqa: BLE001 - surfaced as a stable code
            raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_UNREADABLE") from exc
        bindings = state.get("policy_bindings") or {}
        calendars = state.get("calendar_bindings") or {}
        if len(bindings) != 1 or len(calendars) != 1:
            # The application compares these against exactly one policy and one
            # calendar, so anything else cannot be repaired into a match.
            raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")
        _policy_id, manifest_json = next(iter(bindings.items()))
        calendar_id, calendar_days = next(iter(calendars.items()))
        try:
            manifest = json.loads(manifest_json)
        except json.JSONDecodeError as exc:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID") from exc

        try:
            existing = assert_regular_owned_file(path, allow_missing=True)
        except (OSError, PathGuardError) as exc:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_PATH_UNTRUSTED") from exc
        if existing is None:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID")
        raw = path.read_bytes()
        try:
            legacy = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID") from exc
        if type(legacy) is not dict:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID")

        team_configuration = None
        manifest_is_v7 = manifest.get("implementation") == "paper-default-policy/7"
        manifest_is_v8 = manifest.get("implementation") == "paper-default-policy/8"
        legacy_schema = legacy.get("schema")
        if legacy_schema == SCHEMA_V5 and not manifest_is_v7:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")
        if legacy_schema == SCHEMA_V6 and not manifest_is_v8:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")
        if manifest_is_v8 and legacy_schema != SCHEMA_V6:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")
        if manifest_is_v7:
            # A /7 binding can only be repaired from a fully verified saved
            # CONFIG/4 or CONFIG/5 static route/source selection.  Do not
            # reconstruct these fields from raw JSON, current settings, or a
            # current provider registry.
            if legacy_schema not in {SCHEMA_V4, SCHEMA_V5}:
                raise PaperAccountConfigError(
                    "ACCOUNT_CONFIG_LEDGER_BINDING_INVALID", "static team material missing"
                )
            verified_legacy = _parse_body(raw)
            if verified_legacy["policy_id"] != _policy_id:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")
            try:
                from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest

                bound_policy = paper_default_policy_from_manifest(manifest)
            except Exception as exc:  # noqa: BLE001 - ledger material must be exact /7
                raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID") from exc
            if bound_policy.manifest().get("implementation") != "paper-default-policy/7":
                raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")
            selected_sources = verified_legacy["minute_bar_source_provider_contract_ids"]
            manifest_sources = manifest["minute_bar_source"]["provider_contract_ids"]
            if selected_sources != manifest_sources:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")
            if legacy_schema == SCHEMA_V5 and (
                verified_legacy["execution_bundle"]["policy_manifest"] != manifest
            ):
                raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")
            team_configuration = {
                **{field: verified_legacy[field] for field in _CONFIG_V4_FIELDS},
                "execution_bundle": {
                    "schema": EXECUTION_BUNDLE_SCHEMA,
                    "policy_manifest": manifest,
                },
            }
        elif manifest_is_v8:
            if legacy_schema != SCHEMA_V6:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")
            verified_legacy = _parse_body(raw)
            if verified_legacy["policy_id"] != _policy_id:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")
            try:
                from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest

                bound_policy = paper_default_policy_from_manifest(manifest)
            except Exception as exc:  # noqa: BLE001 - ledger material must be exact /8
                raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID") from exc
            if (
                bound_policy.manifest().get("implementation") != "paper-default-policy/8"
                or verified_legacy["execution_bundle"]["schema"] != EXECUTION_BUNDLE_SCHEMA_V2
                or verified_legacy["execution_bundle"]["policy_manifest"] != manifest
            ):
                raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")
            selected_sources = verified_legacy["minute_bar_source_provider_contract_ids"]
            if selected_sources != manifest["minute_bar_source"]["provider_contract_ids"]:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")
            team_configuration = {
                **{field: verified_legacy[field] for field in _CONFIG_V4_FIELDS},
                "execution_bundle": verified_legacy["execution_bundle"],
                **{field: verified_legacy[field] for field in _CONFIG_V6_FIELDS},
            }

        # The model identity is not in the ledger's binding -- the manifest
        # carries the policy, not the model -- so the only source is the file
        # being repaired.  This used to fall back to "qwen3-4b"/"llama-cpp"
        # when the field was absent, which contradicts what this function is
        # for: the docstring of ``derive_request_from_ledger_bindings`` promises
        # a repair rather than a guess, and a fabricated model identity is a
        # guess that would silently bind the account to a model it was never
        # configured with.  A file that does not carry its own identity is
        # refused, and the operator re-configures.
        identity = {
            name: legacy.get(name)
            for name in ("strategy_version", "model_name", "model_provider_id")
        }
        if any(
            type(value) is not str or not value.strip() for value in identity.values()
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_MODEL_IDENTITY_MISSING")
        request = derive_request_from_ledger_bindings(
            policy_manifest=manifest,
            calendar_id=calendar_id,
            calendar_days=calendar_days,
            strategy_version=identity["strategy_version"],
            model_name=identity["model_name"],
            model_provider_id=identity["model_provider_id"],
            account_id=str(summary["account_id"]),
            team_configuration=team_configuration,
            schedule_overrides=(
                {
                    field: legacy["schedule"][field]
                    for field in _DERIVATION_SCHEDULE_OVERRIDES
                    if field in legacy.get("schedule", {})
                }
                if team_configuration is not None else None
            ),
            **{
                field: legacy[field]
                for field in _UNIVERSE_MODE_FIELDS
                if field in legacy
            },
            cadence_fields={
                field: legacy[field]
                for field in _CADENCE_FIELDS
                if field in legacy
            },
        )
        normalized = _normalize_request(
            request, account_id=str(summary["account_id"]),
            initial_cash=str(summary["initial_cash"]),
        )
        # ``_normalize_request`` returns the sixteen request fields plus the
        # account identity, which is exactly what the body carries; passing the
        # narrower request dict here would drop two fields and produce a body
        # its own reader rejects.
        desired = _build_body(command_key=key, request=normalized)

        if raw == (_canonical(desired) + "\n").encode("utf-8"):
            return desired
        _preserve_legacy_material(path, raw)
        payload = (_canonical(desired) + "\n").encode("utf-8")
        if len(payload) > MAX_BYTES:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID")
        try:
            assert_regular_owned_file(path)
            path.write_bytes(payload)
        except (OSError, PathGuardError) as exc:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_STORAGE_UNAVAILABLE") from exc
        repaired = inspect_account_configuration(profile)
        if repaired["status"] != "CONFIGURED" or repaired["configuration"] != desired:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_VERIFY_FAILED")
        return desired


def _build_body(*, command_key: str, request: dict[str, Any]) -> dict[str, Any]:
    body = {
        "schema": (
            SCHEMA_V7 if _CONFIG_V7_FIELDS <= set(request)
            else SCHEMA_V6 if _CONFIG_V6_FIELDS <= set(request)
            else SCHEMA_V5 if _CONFIG_V5_FIELDS <= set(request)
            else SCHEMA_V4 if _CONFIG_V4_FIELDS <= set(request)
            else SCHEMA
        ),
        "status": "CONFIGURED",
        "command_key": command_key,
        **request,
    }
    body["digest"] = _body_digest(body)
    return body


def _parse_body(raw: bytes) -> dict[str, Any]:
    if type(raw) is not bytes or not raw or len(raw) > MAX_BYTES:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID")
    try:
        body = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID") from exc
    if type(body) is not dict:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID")
    if body.get("schema") == SCHEMA_V7:
        required = _REQUEST_FIELDS | _BOOKKEEPING_FIELDS | _CONFIG_V7_FIELDS | {"digest"}
        allowed = required | (_OPTIONAL_FIELDS - _CLOSEOUT_FIELDS)
        if not required <= set(body) <= allowed or body.get("status") != "CONFIGURED":
            raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID")
        if _config7_parse_cache_contains(raw):
            return body
        if body.get("digest") != _body_digest(body):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_DIGEST_INVALID")
        try:
            validate_initial_cash(body["initial_cash"])
        except PaperAccountError as exc:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID") from exc
        _identifier(body["account_id"], "account_id")
        normalized = _normalize_request(
            {key: value for key, value in body.items() if key not in _BOOKKEEPING_FIELDS | {"digest"}},
            account_id=body["account_id"], initial_cash=body["initial_cash"],
        )
        if _build_body(command_key=_command_key(body["command_key"]), request=normalized) != body:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID")
        _remember_config7_parse_success(raw)
        return body
    if body.get("schema") in _LEGACY_SCHEMAS:
        # /2 carried the embedded schedule but accepted a digest that only had
        # the right shape; /1 lacked the schedule body entirely.  Neither can
        # be trusted, so the read path refuses them by name instead of letting
        # the digest rule below report a confusing mismatch.
        raise PaperAccountConfigError(
            "ACCOUNT_CONFIG_SCHEMA_UNSUPPORTED", str(body.get("schema"))
        )
    # The risk envelope is optional, so a body may or may not carry either of
    # its two fields.  The check is therefore "every key is known, and every
    # non-optional key is present" rather than an exact-set comparison -- an
    # exact set would refuse every configuration written before the envelope
    # existed.  The final ``_BODY_FIELDS | {"digest"}`` bound still holds: no
    # key outside the known set can appear.
    body_keys = set(body)
    if not (
        _REQUEST_FIELDS | _BOOKKEEPING_FIELDS | _OPTIONAL_FIELDS
        | _CONFIG_V4_FIELDS | _CONFIG_V5_FIELDS | _CONFIG_V6_FIELDS | {"digest"}
    ) >= body_keys:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID")
    required_body_keys = _REQUEST_FIELDS | _BOOKKEEPING_FIELDS | {"digest"}
    if body.get("schema") in {SCHEMA_V4, SCHEMA_V5, SCHEMA_V6}:
        required_body_keys |= _CONFIG_V4_FIELDS
    if body.get("schema") in {SCHEMA_V5, SCHEMA_V6}:
        required_body_keys |= _CONFIG_V5_FIELDS
    if body.get("schema") == SCHEMA_V6:
        required_body_keys |= _CONFIG_V6_FIELDS
    if not required_body_keys <= body_keys:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID")
    if body["schema"] not in {SCHEMA, SCHEMA_V4, SCHEMA_V5, SCHEMA_V6} or body["status"] != "CONFIGURED":
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID")
    v4_fields = _CONFIG_V4_FIELDS & body_keys
    v5_fields = _CONFIG_V5_FIELDS & body_keys
    v6_fields = _CONFIG_V6_FIELDS & body_keys
    if (
        (body["schema"] in {SCHEMA_V4, SCHEMA_V5, SCHEMA_V6} and v4_fields != _CONFIG_V4_FIELDS)
        or (body["schema"] == SCHEMA and (v4_fields or v5_fields or v6_fields))
        or (body["schema"] == SCHEMA_V4 and (v5_fields or v6_fields))
        or (body["schema"] == SCHEMA_V5 and (v5_fields != _CONFIG_V5_FIELDS or v6_fields))
        or (body["schema"] == SCHEMA_V6 and (
            v5_fields != _CONFIG_V5_FIELDS or v6_fields != _CONFIG_V6_FIELDS
        ))
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID")
    # Re-apply the same field grammar as the write path so a recomputed digest
    # over a crafted body cannot promote garbage fields to CONFIGURED.
    if body["digest"] != _body_digest(body):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DIGEST_INVALID")
    try:
        _command_key(body["command_key"])
        _identifier(body["account_id"], "account_id")
        _identifier(body["strategy_version"], "strategy_version")
        _identifier(body["policy_id"], "policy_id")
        _digest(body["policy_digest"], "policy_digest")
        _identifier(body["calendar_id"], "calendar_id")
        _digest(body["calendar_digest"], "calendar_digest")
        _identifier(body["schedule_id"], "schedule_id")
        _identifier(body["model_grant_id"], "model_grant_id")
        _identifier(body["model_account_id"], "model_account_id")
        _identifier(body["model_name"], "model_name")
        _identifier(body["model_provider_id"], "model_provider_id")
        _identifier(body["data_binding_id"], "data_binding_id")
        _identifier(body["clock_binding_id"], "clock_binding_id")
        # Only the risk fields this body actually carries are forwarded, and
        # they are validated by ``_normalize_request`` itself -- so a crafted
        # body cannot present a digest computed without the envelope it names.
        normalized = _normalize_request(
            {
                "strategy_version": body["strategy_version"],
                "policy_id": body["policy_id"],
                "policy_digest": body["policy_digest"],
                "calendar_id": body["calendar_id"],
                "calendar_digest": body["calendar_digest"],
                "schedule_id": body["schedule_id"],
                "schedule_version": body["schedule_version"],
                "schedule": body["schedule"],
                "symbols": body["symbols"],
                "model_grant_id": body["model_grant_id"],
                "model_grant_version": body["model_grant_version"],
                "model_account_id": body["model_account_id"],
                "model_name": body["model_name"],
                "model_provider_id": body["model_provider_id"],
                "data_binding_id": body["data_binding_id"],
                "clock_binding_id": body["clock_binding_id"],
                **{field: body[field] for field in _OPTIONAL_FIELDS if field in body},
                **{field: body[field] for field in _CONFIG_V4_FIELDS if field in body},
                **{field: body[field] for field in _CONFIG_V5_FIELDS if field in body},
                **{field: body[field] for field in _CONFIG_V6_FIELDS if field in body},
            },
            account_id=str(body["account_id"]),
            initial_cash=str(body["initial_cash"]),
        )
        if any(
            normalized.get(field) != body.get(field)
            for field in _CONFIG_V4_FIELDS | _CONFIG_V5_FIELDS | _CONFIG_V6_FIELDS
        ) or (
            "local_model_resource_dir" in body
            and normalized.get("local_model_resource_dir") != body.get("local_model_resource_dir")
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID")
    except PaperAccountConfigError:
        raise
    except PaperAccountError as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID") from exc
    try:
        validate_initial_cash(body["initial_cash"])
    except PaperAccountError as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID") from exc
    return body


EXECUTABLE_PRESET_SCHEMA = "AQN-PAPER-EXECUTABLE-PRESET/1"
_EXECUTABLE_PRESET_DIGEST_FIELDS = frozenset({
    "schema", "preset_id", "preset_version", "parent", "account_id",
    "strategy_version", "account_configuration",
})
_EXECUTABLE_PRESET_CHANGE_FIELDS = frozenset({
    "risk_envelope", "exclude_symbols", "research_universe_max",
    "research_interval_minutes", "market_observation_interval_seconds",
})


def executable_preset_digest(value: Mapping[str, Any]) -> str:
    """Return the contract digest for one unsigned immutable preset payload."""
    if type(value) is not dict or set(value) != _EXECUTABLE_PRESET_DIGEST_FIELDS:
        raise PaperAccountConfigError("PAPER_PRESET_BODY_INVALID")
    if value.get("schema") != EXECUTABLE_PRESET_SCHEMA:
        raise PaperAccountConfigError("PAPER_PRESET_BODY_INVALID")
    try:
        return "sha256:" + hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()
    except (TypeError, ValueError, OverflowError) as exc:
        raise PaperAccountConfigError("PAPER_PRESET_BODY_INVALID") from exc


def _preset_policy_fraction(value: object) -> str:
    normalized = _risk_field(value, "max_cash_fraction")
    return format(Decimal(normalized).normalize(), "f")


def _preset_policy_risk_terms(manifest: Mapping[str, Any]) -> tuple[int, str, int | None]:
    if type(manifest) is not dict or type(manifest.get("rules")) not in {list, tuple}:
        raise PaperAccountConfigError("PAPER_PRESET_POLICY_BINDING_INVALID")
    try:
        from aq_next.execution.lot_rules import board_lot_for

        lot_counts: list[int] = []
        instruments: list[str] = []
        for rule in manifest["rules"]:
            if type(rule) is not dict:
                raise ValueError
            instrument = rule.get("instrument_id")
            maximum = rule.get("max_position")
            if type(instrument) is not str or type(maximum) is not int or maximum <= 0:
                raise ValueError
            lot_size = board_lot_for(instrument).min_quantity
            if maximum % lot_size:
                raise ValueError
            instruments.append(instrument)
            lot_counts.append(maximum // lot_size)
        if not lot_counts or len(instruments) != len(set(instruments)) or len(set(lot_counts)) != 1:
            raise ValueError
        listing_age_policy = manifest.get("listing_age_policy")
        months = None
        if listing_age_policy is not None:
            if (
                type(listing_age_policy) is not dict
                or set(listing_age_policy) != {
                    "schema_id", "basis", "minimum_months", "leap_day_rule",
                }
                or listing_age_policy.get("schema_id")
                    != "AQN-PAPER-LISTING-AGE-POLICY/1"
                or listing_age_policy.get("basis") != "CALENDAR_MONTHS"
                or listing_age_policy.get("leap_day_rule")
                    != "CLAMP_TO_LAST_DAY_OF_MONTH"
            ):
                raise ValueError
            months = _risk_field(
                listing_age_policy.get("minimum_months"),
                "minimum_listing_calendar_months",
            )
        return (
            lot_counts[0], _preset_policy_fraction(manifest.get("max_cash_fraction")),
            months,
        )
    except PaperAccountConfigError:
        raise
    except Exception as exc:  # noqa: BLE001 - fail closed at the policy owner boundary
        raise PaperAccountConfigError("PAPER_PRESET_POLICY_BINDING_INVALID") from exc


def _preset_policy_nonrisk_projection(manifest: Mapping[str, Any]) -> dict[str, Any]:
    if type(manifest) is not dict:
        raise PaperAccountConfigError("PAPER_PRESET_POLICY_BINDING_INVALID")
    projection = json.loads(_canonical(manifest))
    projection.pop("policy_id", None)
    projection.pop("max_cash_fraction", None)
    projection.pop("listing_age_policy", None)
    rules = projection.get("rules")
    if type(rules) is not list:
        raise PaperAccountConfigError("PAPER_PRESET_POLICY_BINDING_INVALID")
    for rule in rules:
        if type(rule) is not dict or "max_position" not in rule:
            raise PaperAccountConfigError("PAPER_PRESET_POLICY_BINDING_INVALID")
        rule.pop("max_position")
    return projection


def _preset_risk_policy_id(
    *, base_policy_id: str, base_policy_digest: str,
    max_position_lots: int, max_cash_fraction: str,
    minimum_listing_calendar_months: int | None = None,
) -> str:
    identity = {
        "schema": "AQN-PAPER-PRESET-RISK-POLICY-ID/1",
        "base_policy_id": base_policy_id,
        "base_policy_digest": base_policy_digest,
        "max_position_lots": max_position_lots,
        "max_cash_fraction": _preset_policy_fraction(max_cash_fraction),
    }
    if minimum_listing_calendar_months is not None:
        identity["minimum_listing_calendar_months"] = _risk_field(
            minimum_listing_calendar_months,
            "minimum_listing_calendar_months",
        )
    suffix = hashlib.sha256(_canonical(identity).encode("utf-8")).hexdigest()[:40]
    return "PAPER-RISK-" + suffix


def normalize_executable_preset_changes(
    base_configuration: Mapping[str, Any], changes: Mapping[str, Any],
) -> dict[str, Any]:
    """Normalize typed edit receipts without changing equivalent risk terms."""
    if not isinstance(base_configuration, Mapping) or type(changes) is not dict:
        raise PaperAccountConfigError("PAPER_PRESET_CHANGE_INVALID")
    if set(changes) - _EXECUTABLE_PRESET_CHANGE_FIELDS:
        raise PaperAccountConfigError("PAPER_PRESET_CHANGE_INVALID")
    try:
        base = _parse_body((_canonical(dict(base_configuration)) + "\n").encode("utf-8"))
    except PaperAccountConfigError:
        raise
    except Exception as exc:
        raise PaperAccountConfigError("PAPER_PRESET_BASE_CONFIGURATION_INVALID") from exc
    normalized = json.loads(_canonical(changes))
    envelope = normalized.get("risk_envelope")
    if "risk_envelope" in normalized:
        if type(envelope) is not dict or set(envelope) - _RISK_FIELDS:
            raise PaperAccountConfigError("PAPER_PRESET_CHANGE_INVALID", "risk_envelope")
        for field in tuple(envelope):
            envelope[field] = _risk_field(envelope[field], field)
        if "max_cash_fraction" in envelope:
            requested = _preset_policy_fraction(envelope["max_cash_fraction"])
            # CONFIG/7 keeps the same risk projection in its daily bundle;
            # minute bodies keep the original execution-bundle lookup.
            bundle = base.get("daily_execution_bundle")
            if type(bundle) is not dict:
                bundle = base.get("execution_bundle")
            manifest = bundle.get("policy_manifest") if type(bundle) is dict else None
            prior = (
                manifest.get("max_cash_fraction") if type(manifest) is dict
                else base.get("max_cash_fraction")
            )
            if type(prior) is str:
                try:
                    if Decimal(requested) == Decimal(_risk_field(prior, "max_cash_fraction")):
                        requested = prior
                except (InvalidOperation, PaperAccountConfigError):
                    pass
            envelope["max_cash_fraction"] = requested
    return normalized


def _validate_preset_policy_manifests(
    base_manifest: Mapping[str, Any], target_manifest: Mapping[str, Any], *,
    expected_base_digest: str,
) -> dict[str, Any]:
    if (
        type(base_manifest) is not dict or type(target_manifest) is not dict
        or type(base_manifest.get("policy_id")) is not str
        or not base_manifest["policy_id"]
        or type(target_manifest.get("policy_id")) is not str
        or not target_manifest["policy_id"]
        or policy_binding_digest(base_manifest) != expected_base_digest
    ):
        raise PaperAccountConfigError("PAPER_PRESET_POLICY_BINDING_INVALID")
    if _preset_policy_nonrisk_projection(base_manifest) != _preset_policy_nonrisk_projection(target_manifest):
        raise PaperAccountConfigError("PAPER_PRESET_POLICY_NONRISK_CHANGE_REFUSED")
    base_lots, base_cash, base_months = _preset_policy_risk_terms(base_manifest)
    target_lots, target_cash, target_months = _preset_policy_risk_terms(target_manifest)
    risk_changed = (
        base_lots, base_cash, base_months or 12
    ) != (
        target_lots, target_cash, target_months or 12
    )
    expected_policy_id = (
        _preset_risk_policy_id(
            base_policy_id=base_manifest["policy_id"],
            base_policy_digest=expected_base_digest,
            max_position_lots=target_lots,
            max_cash_fraction=target_cash,
            minimum_listing_calendar_months=target_months,
        )
        if risk_changed else base_manifest["policy_id"]
    )
    if target_manifest["policy_id"] != expected_policy_id:
        raise PaperAccountConfigError("PAPER_PRESET_POLICY_BINDING_INVALID")
    return {
        "base_policy_id": base_manifest["policy_id"],
        "base_policy_digest": expected_base_digest,
        "target_policy_id": target_manifest["policy_id"],
        "target_policy_digest": policy_binding_digest(target_manifest),
        "max_position_lots": target_lots,
        "max_cash_fraction": target_cash,
        "minimum_listing_calendar_months": target_months or 12,
        "risk_changed": risk_changed,
    }


def validate_executable_preset_policy_binding(
    base_configuration: Mapping[str, Any], target_configuration: Mapping[str, Any],
) -> dict[str, Any]:
    """Verify the only permitted policy rebind is a derived risk-envelope edit."""
    try:
        base_daily = "daily_execution_bundle" in base_configuration
        target_daily = "daily_execution_bundle" in target_configuration
        base_minute = "execution_bundle" in base_configuration
        target_minute = "execution_bundle" in target_configuration
        if base_daily or target_daily:
            # CONFIG/7 binds only its daily /10 bundle: a missing counterpart
            # or any mixed minute/day bundle is never a valid policy rebind.
            if not (base_daily and target_daily) or base_minute or target_minute:
                raise PaperAccountConfigError("PAPER_PRESET_POLICY_BINDING_INVALID")
            base_bundle = base_configuration["daily_execution_bundle"]
            target_bundle = target_configuration["daily_execution_bundle"]
        else:
            base_bundle = base_configuration.get("execution_bundle")
            target_bundle = target_configuration.get("execution_bundle")
        base_manifest = base_bundle.get("policy_manifest") if type(base_bundle) is dict else None
        target_manifest = target_bundle.get("policy_manifest") if type(target_bundle) is dict else None
        base_digest = policy_binding_digest(base_manifest)
        if (
            base_configuration.get("policy_digest") != base_digest
            or base_configuration.get("policy_id") != base_manifest.get("policy_id")
            or target_configuration.get("policy_id") != target_manifest.get("policy_id")
            or target_configuration.get("policy_digest") != policy_binding_digest(target_manifest)
        ):
            raise PaperAccountConfigError("PAPER_PRESET_POLICY_BINDING_INVALID")
        result = _validate_preset_policy_manifests(
            base_manifest, target_manifest, expected_base_digest=base_digest,
        )
        if target_configuration.get("schema") == SCHEMA_V6:
            phase = target_configuration.get("phase_execution_binding")
            if (
                type(phase) is not dict
                or phase.get("execution_policy_digest") != result["target_policy_digest"]
            ):
                raise PaperAccountConfigError("PAPER_PRESET_POLICY_BINDING_INVALID")
        return result
    except PaperAccountConfigError:
        raise
    except Exception as exc:  # noqa: BLE001 - malformed bindings fail closed
        raise PaperAccountConfigError("PAPER_PRESET_POLICY_BINDING_INVALID") from exc


def _preset_policy_bundle(
    base: Mapping[str, Any], request: dict[str, Any], *, risk_changed: bool,
) -> None:
    """Rebuild an existing /7 or /8 bundle through its original policy owner."""
    if not risk_changed:
        return
    if "daily_execution_bundle" in request:
        if "execution_bundle" in request:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_V7_FIELDS_INVALID")
        _preset_daily_policy_bundle(base, request)
        return
    if "execution_bundle" not in request:
        return
    bundle = base.get("execution_bundle")
    manifest = bundle.get("policy_manifest") if type(bundle) is dict else None
    if type(manifest) is not dict:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID")
    try:
        from aq_next.execution.lot_rules import board_lot_for
        from aq_next.execution.paper_default_policy import (
            paper_default_policy_from_config,
            paper_default_policy_from_manifest,
        )

        prior = paper_default_policy_from_manifest(manifest)
        rules = manifest.get("rules")
        if type(rules) is not list or not rules:
            raise ValueError
        lower_values = {row["lower"] for row in rules if type(row) is dict}
        upper_values = {row["upper"] for row in rules if type(row) is dict}
        lot_counts = {
            row["max_position"] // board_lot_for(row["instrument_id"]).min_quantity
            for row in rules if type(row) is dict
        }
        if (
            len(lower_values) != 1 or len(upper_values) != 1
            or len(lot_counts) != 1 or len(rules) != len(base.get("symbols", ()))
        ):
            raise ValueError
        base_policy_digest = policy_binding_digest(manifest)
        base_lots, base_cash, base_months = _preset_policy_risk_terms(manifest)
        if (
            base.get("policy_id") != prior.policy_id
            or base.get("policy_digest") != base_policy_digest
            or base_lots != next(iter(lot_counts))
        ):
            raise ValueError
        target_lots = _risk_field(
            request.get("max_position_lots", base_lots), "max_position_lots",
        )
        target_cash = _preset_policy_fraction(
            request.get("max_cash_fraction", prior.max_cash_fraction),
        )
        target_months = (
            _risk_field(
                request["minimum_listing_calendar_months"],
                "minimum_listing_calendar_months",
            )
            if "minimum_listing_calendar_months" in request
            else prior.minimum_listing_calendar_months
        )
        base_effective_months = base_months or 12
        target_effective_months = target_months or 12
        target_policy_id = (
            _preset_risk_policy_id(
                base_policy_id=prior.policy_id,
                base_policy_digest=base_policy_digest,
                max_position_lots=target_lots,
                max_cash_fraction=target_cash,
                minimum_listing_calendar_months=target_months,
            )
            if (
                target_lots, target_cash, target_effective_months
            ) != (
                base_lots, base_cash, base_effective_months
            )
            else prior.policy_id
        )
        source_block = manifest.get("minute_bar_source")
        source_ids = source_block.get("provider_contract_ids") if type(source_block) is dict else None
        if type(source_ids) is not list or not source_ids:
            raise ValueError
        closeout = (
            prior.selected_closeout_policy_id
            if prior.selected_closeout_policy_present
            else prior.simulation_closeout_policy_id
        )
        rebuilt = paper_default_policy_from_config(
            policy_id=target_policy_id,
            known_at=prior.known_at,
            instruments=tuple(row["instrument_id"] for row in rules),
            lower=next(iter(lower_values)),
            upper=next(iter(upper_values)),
            max_position_lots=request.get("max_position_lots", next(iter(lot_counts))),
            max_cash_fraction=request.get("max_cash_fraction", prior.max_cash_fraction),
            minimum_listing_calendar_months=target_months,
            simulation_closeout_policy_id=closeout,
            quantity_contract_id=prior.quantity_contract_id,
            max_order_quantity=prior.max_order_quantity,
            partial_fill_policy_id=prior.partial_fill_policy_id,
            capacity_policy_id=prior.capacity_policy_id,
            participation_rate=prior.participation_rate,
            fee_policy_id=prior.fee_policy_id,
            minute_bar_source_provider_contract_ids=tuple(source_ids),
        )
        if base.get("schema") == SCHEMA_V6:
            from aq_next.data.paper_phase_evidence import validate_phase_manifest_block
            from aq_next.execution.paper_default_policy import paper_default_policy_with_phase_execution

            phase_block = validate_phase_manifest_block(
                manifest.get("phase_execution"),
                expected_minute_source_ids=tuple(source_ids),
                expected_minute_participation_rate=prior.participation_rate,
            )
            rebuilt = paper_default_policy_with_phase_execution(rebuilt, phase_block)
        rebuilt_manifest = rebuilt.manifest()
        _validate_preset_policy_manifests(
            manifest, rebuilt_manifest, expected_base_digest=base_policy_digest,
        )
        request["execution_bundle"] = {
            "schema": bundle["schema"], "policy_manifest": rebuilt_manifest,
        }
        if base.get("schema") == SCHEMA_V6:
            phase_binding = dict(base["phase_execution_binding"])
            phase_binding["execution_policy_digest"] = policy_binding_digest(rebuilt_manifest)
            request["phase_execution_binding"] = phase_binding
    except PaperAccountConfigError:
        raise
    except Exception as exc:  # noqa: BLE001 - fail closed at the original policy boundary
        raise PaperAccountConfigError("ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID") from exc


def _preset_daily_policy_bundle(base: Mapping[str, Any], request: dict[str, Any]) -> None:
    """Rebuild the CONFIG/7 daily /10 bundle through its original policy owner.

    Only the approved risk-envelope terms move.  known_at, price bands,
    participation, daily source ids, max order quantity and every fee,
    capacity and timing contract stay exactly as the verified base manifest
    carries them, and the result is validated by the original preset policy
    contract before it can reach a request.
    """
    bundle = base.get("daily_execution_bundle")
    manifest = bundle.get("policy_manifest") if type(bundle) is dict else None
    if type(manifest) is not dict:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DAILY_EXECUTION_BUNDLE_INVALID")
    try:
        from aq_next.execution.lot_rules import board_lot_for
        from aq_next.execution.paper_default_policy import (
            paper_default_daily_policy_from_config,
            paper_default_policy_from_manifest,
        )
        from aq_next.paper_daily_execution_bundle import build_daily_execution_bundle

        prior = paper_default_policy_from_manifest(manifest)
        rules = manifest.get("rules")
        if type(rules) is not list or not rules:
            raise ValueError
        lower_values = {row["lower"] for row in rules if type(row) is dict}
        upper_values = {row["upper"] for row in rules if type(row) is dict}
        lot_counts = {
            row["max_position"] // board_lot_for(row["instrument_id"]).min_quantity
            for row in rules if type(row) is dict
        }
        if (
            len(lower_values) != 1 or len(upper_values) != 1
            or len(lot_counts) != 1 or len(rules) != len(base.get("symbols", ()))
        ):
            raise ValueError
        base_policy_digest = policy_binding_digest(manifest)
        base_lots, base_cash, base_months = _preset_policy_risk_terms(manifest)
        if (
            base.get("policy_id") != prior.policy_id
            or base.get("policy_digest") != base_policy_digest
            or base_lots != next(iter(lot_counts))
        ):
            raise ValueError
        target_lots = _risk_field(
            request.get("max_position_lots", base_lots), "max_position_lots",
        )
        target_cash = _preset_policy_fraction(
            request.get("max_cash_fraction", prior.max_cash_fraction),
        )
        target_months = (
            _risk_field(
                request["minimum_listing_calendar_months"],
                "minimum_listing_calendar_months",
            )
            if "minimum_listing_calendar_months" in request
            else prior.minimum_listing_calendar_months
        )
        base_effective_months = base_months or 12
        target_effective_months = target_months or 12
        target_policy_id = (
            _preset_risk_policy_id(
                base_policy_id=prior.policy_id,
                base_policy_digest=base_policy_digest,
                max_position_lots=target_lots,
                max_cash_fraction=target_cash,
                minimum_listing_calendar_months=target_months,
            )
            if (
                target_lots, target_cash, target_effective_months
            ) != (
                base_lots, base_cash, base_effective_months
            )
            else prior.policy_id
        )
        source_block = manifest.get("daily_open_simulation")
        source_ids = (
            source_block.get("source_provider_contract_ids")
            if type(source_block) is dict else None
        )
        participation_rate = (
            source_block.get("participation_rate")
            if type(source_block) is dict else None
        )
        if (
            type(source_ids) is not list or not source_ids
            or type(participation_rate) is not str or not participation_rate
        ):
            raise ValueError
        rebuilt = paper_default_daily_policy_from_config(
            policy_id=target_policy_id,
            known_at=prior.known_at,
            instruments=tuple(row["instrument_id"] for row in rules),
            lower=next(iter(lower_values)),
            upper=next(iter(upper_values)),
            max_position_lots=request.get("max_position_lots", next(iter(lot_counts))),
            max_cash_fraction=request.get("max_cash_fraction", prior.max_cash_fraction),
            minimum_listing_calendar_months=target_months,
            participation_rate=participation_rate,
            daily_bar_source_provider_contract_ids=tuple(source_ids),
            max_order_quantity=prior.max_order_quantity,
        )
        rebuilt_manifest = rebuilt.manifest()
        _validate_preset_policy_manifests(
            manifest, rebuilt_manifest, expected_base_digest=base_policy_digest,
        )
        request["daily_execution_bundle"] = build_daily_execution_bundle(rebuilt)
    except PaperAccountConfigError:
        raise
    except Exception as exc:  # noqa: BLE001 - fail closed at the daily policy boundary
        raise PaperAccountConfigError(
            "ACCOUNT_CONFIG_DAILY_EXECUTION_BUNDLE_INVALID"
        ) from exc


def derive_executable_preset_configuration(
    base_configuration: Mapping[str, Any],
    changes: Mapping[str, Any],
    *,
    command_key: str,
) -> dict[str, Any]:
    """Derive a complete canonical CONFIG body for a typed preset without saving it.

    Identity, account cash, model/source bindings, and every field outside the
    explicitly typed preset change set come from the verified current CONFIG.
    The function runs the same derivation and normalization path as account
    setup but never writes ``paper-account-config.json`` or the Ledger.
    """
    if not isinstance(base_configuration, Mapping) or type(changes) is not dict:
        raise PaperAccountConfigError("PAPER_PRESET_CHANGE_INVALID")
    if set(changes) - _EXECUTABLE_PRESET_CHANGE_FIELDS:
        raise PaperAccountConfigError("PAPER_PRESET_CHANGE_INVALID")
    command = _command_key(command_key)
    try:
        supplied_base = dict(base_configuration)
        base = _parse_body((_canonical(supplied_base) + "\n").encode("utf-8"))
    except PaperAccountConfigError:
        raise
    except (TypeError, ValueError, UnicodeError) as exc:
        raise PaperAccountConfigError("PAPER_PRESET_BASE_CONFIGURATION_INVALID") from exc
    changes = normalize_executable_preset_changes(base, changes)

    minimal = {
        key: value for key, value in base.items()
        if key in (_DERIVATION_REQUIRED | _DERIVATION_OPTIONAL)
    }
    if not _DERIVATION_REQUIRED <= set(minimal):
        raise PaperAccountConfigError("PAPER_PRESET_BASE_CONFIGURATION_INVALID")
    # A persisted schedule is the complete AQN-PAPER-SCHEDULE object, while
    # derive_account_request accepts only its original editable override DTO.
    # Re-project the approved keys and keep trading_days in its original field.
    persisted_schedule = minimal.get("schedule")
    if type(persisted_schedule) is dict:
        schedule_overrides = {
            key: value for key, value in persisted_schedule.items()
            if key in _DERIVATION_SCHEDULE_OVERRIDES
        }
        minimal["schedule"] = schedule_overrides
        if "trading_days" not in minimal and type(persisted_schedule.get("trading_days")) is list:
            minimal["trading_days"] = list(persisted_schedule["trading_days"])

    normalized_changes: dict[str, Any] = {}
    risk_envelope = changes.get("risk_envelope", {})
    if "risk_envelope" in changes:
        if type(risk_envelope) is not dict or set(risk_envelope) - _RISK_FIELDS:
            raise PaperAccountConfigError("PAPER_PRESET_CHANGE_INVALID", "risk_envelope")
        normalized_changes.update(risk_envelope)
    for field in _SCOPE_FIELDS | _CADENCE_FIELDS:
        if field in changes:
            normalized_changes[field] = changes[field]
    minimal.update(normalized_changes)

    cadence_fields = _CADENCE_FIELDS & set(changes)
    if cadence_fields and base.get("schema") == SCHEMA_V7:
        # CONFIG/7 has no minute cadence to re-derive: its explicit
        # run_times/window/freeze are the approved daily timing contract.
        # Refuse the old minute edit naming the exact unsupported field
        # instead of inventing a window-wide research schedule.
        raise PaperAccountConfigError(
            "PAPER_PRESET_DAILY_CADENCE_CHANGE_REFUSED",
            ",".join(sorted(cadence_fields)),
        )

    risk_changed = any(field in normalized_changes for field in _RISK_FIELDS)
    _preset_policy_bundle(base, minimal, risk_changed=risk_changed)

    cadence_changed = any(field in changes for field in _CADENCE_FIELDS)
    restore_config6_phase_schedule = (
        base.get("schema") == SCHEMA_V6
        and not cadence_changed
        and "research_interval_minutes" in _cadence_fields(minimal)
        and type(minimal.get("schedule")) is dict
        and "run_times" in minimal["schedule"]
    )
    if cadence_changed:
        schedule = minimal.get("schedule")
        if type(schedule) is not dict:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", "schedule")
        next_version = base["schedule_version"] + 1
        if next_version > 2_147_483_647:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", "schedule_version")
        schedule = dict(schedule)
        schedule["version"] = next_version
        # The run slots are derived from the new typed cadence while the
        # original trading-day/window/source bindings remain supplied values.
        schedule.pop("run_times", None)
        minimal["schedule"] = schedule

    request = derive_account_request(
        minimal,
        account_id=base["account_id"],
        initial_cash=base["initial_cash"],
        _restore_config6_phase_schedule=restore_config6_phase_schedule,
        _preserve_listing_age_policy=True,
    )
    normalized = _normalize_request(
        request, account_id=base["account_id"], initial_cash=base["initial_cash"],
    )
    result = _build_body(command_key=command, request=normalized)
    if result.get("schema") != base.get("schema"):
        raise PaperAccountConfigError("PAPER_PRESET_SCHEMA_CHANGE_REFUSED")
    # Keep the full account body safe for StrategyWorkspace archival. References
    # remain identifiers; actual keys/secrets are never accepted by CONFIG.
    def contains_secret_field(value: object) -> bool:
        if type(value) is dict:
            return any(
                key.lower() in {"api_key", "api_secret", "secret", "password", "access_token"}
                or contains_secret_field(nested)
                for key, nested in value.items() if type(key) is str
            )
        if type(value) is list:
            return any(contains_secret_field(item) for item in value)
        return False

    if contains_secret_field(result):
        raise PaperAccountConfigError("PAPER_PRESET_SECRET_FIELD_REFUSED")
    _parse_body((_canonical(result) + "\n").encode("utf-8"))
    return result


def _require_legacy_identity(raw: bytes, summary: Mapping[str, Any]) -> None:
    """Gate a legacy-schema replacement on the ledger identity still matching.

    ``/1`` lacked the embedded schedule body and ``/2`` accepted a placeholder
    digest, so neither can be read as CONFIGURED any more.  Replacing one is
    allowed only through an explicit ``configure_account`` command whose new
    payload already validated against the current schema, and only while the
    file still names this exact ledger.
    """
    try:
        body = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID") from exc
    if type(body) is not dict or body.get("schema") not in _LEGACY_SCHEMAS:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID")
    if body.get("account_id") != summary["account_id"] or body.get("initial_cash") != summary["initial_cash"]:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_ACCOUNT_MISMATCH")


LEGACY_ARCHIVE_NAME = "paper-account-config.legacy.json"


def _preserve_legacy_material(path: Path, raw: bytes) -> str:
    """Keep the superseded schema body before an upgrade overwrites it.

    The upgrade is one-way: ``/1`` and ``/2`` can no longer be read as
    CONFIGURED, so once the file is replaced the original declaration is gone
    for good.  Keeping the exact bytes beside it is what lets an operator see
    what the account previously claimed, and it is what stops a migration from
    silently erasing the material it was derived from.

    The archive is write-once.  The *oldest* material is the interesting one --
    it is the only record of what the account originally declared -- so a later
    upgrade must not overwrite it.  An existing archive is therefore success,
    not a conflict.

    A failure here aborts the upgrade rather than proceeding without a record.
    """
    archive = path.parent / LEGACY_ARCHIVE_NAME
    try:
        if archive.exists():
            return LEGACY_ARCHIVE_NAME
        descriptor = os.open(
            archive,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0),
            0o600,
        )
    except FileExistsError:
        # Lost a benign race with a concurrent upgrade; the material is kept.
        return LEGACY_ARCHIVE_NAME
    except OSError as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEGACY_ARCHIVE_FAILED") from exc
    try:
        remaining = memoryview(raw)
        while remaining:
            written = os.write(descriptor, remaining)
            if written <= 0:
                raise OSError("legacy archive write made no progress")
            remaining = remaining[written:]
        os.fsync(descriptor)
    except OSError as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEGACY_ARCHIVE_FAILED") from exc
    finally:
        os.close(descriptor)
    return LEGACY_ARCHIVE_NAME


def inspect_account_configuration(profile: Path) -> dict[str, Any]:
    """Return UNCONFIGURED or a verified configuration bound to this profile."""
    profile = Path(profile).resolve(strict=True)
    path = profile / FILE_NAME
    try:
        assert_owned_directory(profile)
        state = assert_regular_owned_file(path, allow_missing=True)
    except (OSError, PathGuardError) as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_PATH_UNTRUSTED") from exc
    if state is None:
        return {"status": "UNCONFIGURED", "configuration": None}
    before = (state.st_dev, state.st_ino, state.st_size)
    try:
        raw = path.read_bytes()
        body = _parse_body(raw)
        after = assert_regular_owned_file(path)
    except PaperAccountConfigError:
        raise
    except (OSError, PathGuardError) as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_PATH_UNTRUSTED") from exc
    if after is None or (after.st_dev, after.st_ino, after.st_size) != before:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_CHANGED_DURING_READ")
    try:
        from aq_next.paper_account import inspect_account_identity, inspect_initialized_account

        account = None
        try:
            account = inspect_initialized_account(profile)
        except PaperAccountError:
            account = None
        if account is None:
            account = inspect_account_identity(profile)
    except PaperAccountError as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_ACCOUNT_INVALID") from exc
    if account is None:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_ACCOUNT_INVALID")
    summary = account["account"]
    if summary.get("account_type") == "PAPER_CREDIT":
        raise PaperAccountConfigError("CREDIT_CONFIGURATION_NOT_CONNECTED")
    if body["account_id"] != summary["account_id"] or body["initial_cash"] != summary["initial_cash"]:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_ACCOUNT_MISMATCH")
    return {"status": "CONFIGURED", "configuration": body}


def diagnose_account_configuration(profile: Path) -> dict[str, Any]:
    """Classify a rejected configuration without treating it as usable.

    This read-only diagnostic is deliberately separate from
    ``inspect_account_configuration``: runtime callers keep receiving the
    original fail-closed error. It exposes only validation states and stable
    error codes, never account/model identifiers or configuration contents.
    It does not inspect the ledger, grants, credentials, sources, or providers.
    """
    try:
        profile = Path(profile).resolve(strict=True)
        assert_owned_directory(profile)
        path = profile / FILE_NAME
        state = assert_regular_owned_file(path, allow_missing=True)
    except (OSError, PathGuardError):
        return {
            "status": "UNCLASSIFIED",
            "reason": "ACCOUNT_CONFIG_PATH_UNTRUSTED",
            "migration_candidate": {"status": "NOT_ISSUED", "payload": None},
            "profile_mutation": "NONE",
        }
    if state is None:
        return {
            "status": "UNCONFIGURED",
            "reason": None,
            "migration_candidate": {"status": "NOT_NEEDED", "payload": None},
            "profile_mutation": "NONE",
        }

    before = (state.st_dev, state.st_ino, state.st_size)
    try:
        raw = path.read_bytes()
        after = assert_regular_owned_file(path)
    except (OSError, PathGuardError):
        return {
            "status": "UNCLASSIFIED",
            "reason": "ACCOUNT_CONFIG_PATH_UNTRUSTED",
            "migration_candidate": {"status": "NOT_ISSUED", "payload": None},
            "profile_mutation": "NONE",
        }
    if after is None or (after.st_dev, after.st_ino, after.st_size) != before:
        return {
            "status": "UNCLASSIFIED",
            "reason": "ACCOUNT_CONFIG_CHANGED_DURING_READ",
            "migration_candidate": {"status": "NOT_ISSUED", "payload": None},
            "profile_mutation": "NONE",
        }

    try:
        body = _parse_body(raw)
        parser_code = None
    except PaperAccountConfigError as exc:
        parser_code = exc.code
        if parser_code not in {
            "ACCOUNT_CONFIG_DIGEST_MISMATCH",
            "ACCOUNT_CONFIG_POLICY_SUPERSEDED",
        }:
            return {
                "status": "REJECTED",
                "reason": parser_code,
                "body_digest": "NOT_VERIFIED",
                "account_identity": "NOT_CHECKED",
                "policy_binding": "NOT_CLASSIFIED",
                "calendar_binding": "NOT_CLASSIFIED",
                "ledger_binding": "NOT_READ",
                "model_grant": "NOT_QUERIED",
                "credential_binding": "NOT_READ",
                "source_qualification": "NOT_QUERIED",
                "migration_candidate": {"status": "NOT_ISSUED", "payload": None},
                "profile_mutation": "NONE",
            }
        try:
            body = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return {
                "status": "UNCLASSIFIED",
                "reason": "ACCOUNT_CONFIG_FILE_INVALID",
                "migration_candidate": {"status": "NOT_ISSUED", "payload": None},
                "profile_mutation": "NONE",
            }

    body_digest_valid = (
        type(body) is dict
        and type(body.get("digest")) is str
        and body["digest"] == _body_digest(
            {key: value for key, value in body.items() if key != "digest"}
        )
    )
    if not body_digest_valid:
        return {
            "status": "REJECTED",
            "reason": "ACCOUNT_CONFIG_DIGEST_INVALID",
            "body_digest": "INVALID",
            "account_identity": "NOT_CHECKED",
            "policy_binding": "NOT_CLASSIFIED",
            "calendar_binding": "NOT_CLASSIFIED",
            "ledger_binding": "NOT_READ",
            "model_grant": "NOT_QUERIED",
            "credential_binding": "NOT_READ",
            "source_qualification": "NOT_QUERIED",
            "migration_candidate": {"status": "NOT_ISSUED", "payload": None},
            "profile_mutation": "NONE",
        }

    try:
        from aq_next.paper_account import (
            PaperAccountError,
            inspect_account_identity,
        )

        account = inspect_account_identity(profile)
        account_summary = account.get("account") if type(account) is dict else None
        identity_matches = (
            type(account_summary) is dict
            and body.get("account_id") == account_summary.get("account_id")
            and body.get("initial_cash") == account_summary.get("initial_cash")
            and account_summary.get("account_type") != "PAPER_CREDIT"
        )
        identity_status = "VERIFIED" if identity_matches else "MISMATCH"
    except PaperAccountError as exc:
        identity_matches = False
        identity_status = "UNVERIFIED"
        identity_code = exc.code
    except Exception:
        identity_matches = False
        identity_status = "UNVERIFIED"
        identity_code = "ACCOUNT_CONFIG_ACCOUNT_INVALID"
    else:
        identity_code = None

    policy_status = "NOT_CLASSIFIED"
    calendar_status = "NOT_CLASSIFIED"
    if parser_code in {
        "ACCOUNT_CONFIG_DIGEST_MISMATCH",
        "ACCOUNT_CONFIG_POLICY_SUPERSEDED",
    }:
        try:
            risk = {
                field: body[field]
                for field in _RISK_FIELDS
                if field in body
            }
            has_config5 = _CONFIG_V5_FIELDS <= set(body)
            expected_policy, expected_calendar = expected_binding_digests(
                policy_id=body["policy_id"],
                symbols=body["symbols"],
                calendar_id=body["calendar_id"],
                trading_days=body["schedule"]["trading_days"],
                risk=risk,
                simulation_closeout_policy_id=body.get(
                    "simulation_closeout_policy_id", _CLOSEOUT_UNSET,
                ),
                execution_bundle=(body["execution_bundle"] if has_config5 else None),
                schedule=(body["schedule"] if has_config5 else None),
                selected_source_ids=(
                    body["minute_bar_source_provider_contract_ids"] if has_config5 else None
                ),
            )
            calendar_status = (
                "MATCH" if body["calendar_digest"] == expected_calendar else "MISMATCH"
            )
            if body["policy_digest"] == expected_policy:
                policy_status = "CURRENT_MATCH"
            elif (
                not (_CONFIG_V4_FIELDS | _CONFIG_V5_FIELDS | _CONFIG_V6_FIELDS) & set(body)
                and not body.get("simulation_closeout_policy_id")
                and _is_retired_policy_binding(
                    body["policy_digest"],
                    policy_id=body["policy_id"],
                    symbols=body["symbols"],
                    trading_days=body["schedule"]["trading_days"],
                    risk=risk,
                )
                and calendar_status == "MATCH"
            ):
                policy_status = "EXACT_RETIRED_MATCH"
            else:
                policy_status = "UNREPRODUCED"
        except Exception:
            policy_status = "UNREPRODUCED"
            calendar_status = "UNREPRODUCED"

    if identity_status == "MISMATCH":
        reason = "ACCOUNT_CONFIG_ACCOUNT_MISMATCH"
    elif identity_status == "UNVERIFIED":
        reason = identity_code
    else:
        reason = parser_code or "ACCOUNT_CONFIG_REJECTED"

    migration_candidate = (
        {"status": "NOT_NEEDED", "payload": None, "reason": None}
        if parser_code is None and identity_matches
        else {
            "status": "NOT_ISSUED",
            "payload": None,
            "reason": (
                "ACCOUNT_IDENTITY_NOT_VERIFIED"
                if not identity_matches
                else "LEDGER_BINDING_NOT_VERIFIED"
            ),
        }
    )

    result = {
        "status": "CONFIGURED" if parser_code is None and identity_matches else "REJECTED",
        "reason": reason,
        "body_digest": "VALID",
        "account_identity": identity_status,
        "policy_binding": policy_status,
        "calendar_binding": calendar_status,
        "ledger_binding": "NOT_READ",
        "model_grant": "NOT_QUERIED",
        "credential_binding": "NOT_READ",
        "source_qualification": "NOT_QUERIED",
        "migration_candidate": migration_candidate,
        "profile_mutation": "NONE",
    }
    legacy_fingerprint = _classify_legacy_v1_fee_policy_digest(
        body,
        parser_code=parser_code,
        body_digest_valid=body_digest_valid,
        account_identity=identity_status,
        calendar_binding=calendar_status,
    )
    if legacy_fingerprint is not None:
        result["legacy_policy_fingerprint"] = legacy_fingerprint
    return result


def _validate_config5_ledger_binding(
    profile: Path, request: Mapping[str, Any], *, profile_lease: ProfileLease,
) -> None:
    """Allow a /5 save only for an unbound account or its exact /7 binding."""
    from aq_next.persistence.ledger import PaperLedgerStore

    ledger_path = Path(profile) / "paper.sqlite3"
    try:
        ledger_state_file = assert_regular_owned_file(ledger_path)
        if ledger_state_file is None:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")
        state = PaperLedgerStore(
            ledger_path, policies={}, calendars={}, profile_lease=profile_lease,
        ).snapshot()
    except PaperAccountConfigError:
        raise
    except Exception as exc:  # noqa: BLE001 - do not replace damaged ledger state
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID") from exc
    policy_bindings = state.get("policy_bindings") or {}
    calendar_bindings = state.get("calendar_bindings") or {}
    if not policy_bindings and not calendar_bindings:
        if (
            state.get("version") == 0
            and not state.get("orders")
            and not state.get("lots")
        ):
            return
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")

    manifest = request["execution_bundle"]["policy_manifest"]
    policy_id = request["policy_id"]
    if (
        manifest.get("implementation") != "paper-default-policy/7"
        or len(policy_bindings) != 1
        or policy_id not in policy_bindings
        or len(calendar_bindings) != 1
        or request["calendar_id"] not in calendar_bindings
        or tuple(calendar_bindings[request["calendar_id"]])
            != tuple(request["schedule"]["trading_days"])
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")
    try:
        bound_manifest = json.loads(policy_bindings[policy_id])
    except (TypeError, json.JSONDecodeError) as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID") from exc
    if (
        type(bound_manifest) is not dict
        or bound_manifest.get("implementation") != "paper-default-policy/7"
        or _canonical(bound_manifest) != _canonical(manifest)
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")


def _validate_config6_ledger_binding(
    profile: Path, request: Mapping[str, Any], *, profile_lease: ProfileLease,
) -> None:
    """Permit the exact base and owner-proven preset/future daily bindings."""
    from aq_next.persistence.ledger import PaperLedgerStore

    ledger_path = Path(profile) / "paper.sqlite3"
    try:
        ledger_state_file = assert_regular_owned_file(ledger_path)
        if ledger_state_file is None:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")
        state = PaperLedgerStore(
            ledger_path, policies={}, calendars={}, profile_lease=profile_lease,
        ).snapshot()
    except PaperAccountConfigError:
        raise
    except Exception as exc:  # noqa: BLE001 - never replace damaged ledger state
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID") from exc

    policy_bindings = state.get("policy_bindings") or {}
    calendar_bindings = state.get("calendar_bindings") or {}
    if type(policy_bindings) is not dict or type(calendar_bindings) is not dict:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")
    if not policy_bindings and not calendar_bindings:
        if (
            type(state.get("version")) is int
            and state.get("version") == 0
            and not state.get("orders")
            and not state.get("lots")
        ):
            return
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")

    daily = _CONFIG_V7_FIELDS <= set(request)
    manifest = request["daily_execution_bundle" if daily else "execution_bundle"]["policy_manifest"]
    implementation = "paper-default-policy/10" if daily else "paper-default-policy/8"
    policy_id = request["policy_id"]
    if (
        manifest.get("implementation") != implementation
        or not policy_bindings
        or policy_id not in policy_bindings
        or (not daily and len(calendar_bindings) != 1)
        or request["calendar_id"] not in calendar_bindings
        or tuple(calendar_bindings[request["calendar_id"]])
            != tuple(request["schedule"]["trading_days"])
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")
    try:
        bound_manifest = json.loads(policy_bindings[policy_id])
    except (TypeError, json.JSONDecodeError) as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID") from exc
    if (
        type(bound_manifest) is not dict
        or bound_manifest.get("implementation") != implementation
        or _canonical(bound_manifest) != _canonical(manifest)
    ):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID")

    appended_policy_ids = set(policy_bindings) - {policy_id}
    appended_calendar_ids = set(calendar_bindings) - {request["calendar_id"]}
    if not appended_policy_ids and not appended_calendar_ids:
        return
    try:
        saved = inspect_account_configuration(profile)
        saved_body = saved.get("configuration") if isinstance(saved, Mapping) else None
        if (
            saved.get("status") != "CONFIGURED"
            or type(saved_body) is not dict
            or type(saved_body.get("command_key")) is not str
            or _build_body(
                command_key=saved_body["command_key"],
                request=dict(request),
            ) != saved_body
        ):
            raise ValueError("CONFIG/6 recovery request differs from saved base")
        if daily:
            from aq_next.daily_scope_ledger import verify_daily_scope_recovery_bindings
            from aq_next.paper_daily_source_transition import archived_daily_source_policy

            # During reassembly the old Scheduler still belongs to the old
            # CONFIG, or is being replaced. The exact old/new base pair is
            # independently proved by the transition's archive and BIND.
            retired = archived_daily_source_policy(profile, saved_body, profile_lease=profile_lease)
            if retired and set(retired) == appended_policy_ids and not appended_calendar_ids:
                return
            verify_daily_scope_recovery_bindings(
                Path(profile), saved_body, profile_lease=profile_lease,
            )
            return
        from aq_next.paper_runtime_resources import (
            _verified_config6_preset_policy_additions,
        )

        proven_additions = _verified_config6_preset_policy_additions(
            Path(profile), saved_body, profile_lease=profile_lease,
        )
        if type(proven_additions) is not dict or set(proven_additions) != appended_policy_ids:
            raise ValueError("Ledger policy appends lack consumed preset evidence")
        for appended_policy_id in appended_policy_ids:
            raw = policy_bindings.get(appended_policy_id)
            if type(raw) is not str:
                raise ValueError("Ledger policy binding is malformed")
            appended_manifest = json.loads(raw)
            expected_manifest = proven_additions[appended_policy_id]
            if (
                type(appended_manifest) is not dict
                or type(expected_manifest) is not str
                or _canonical(appended_manifest) != expected_manifest
                or _canonical(appended_manifest) != raw
            ):
                raise ValueError("Ledger policy binding differs from consumed preset")
    except PaperAccountConfigError:
        raise
    except Exception as exc:  # noqa: BLE001 - appended bindings require owner proof
        raise PaperAccountConfigError("ACCOUNT_CONFIG_LEDGER_BINDING_INVALID") from exc


@_profile_lease_commit
def save_account_configuration(
    profile: Path,
    *,
    profile_lease: ProfileLease,
    command_key: object,
    configuration: object,
    model_source_profile: Path | None = None,
    model_source_lease: ProfileLease | None = None,
    replay_market_data: Any | None = None,
) -> dict[str, Any]:
    """Create or replay the sole configuration binding for an initialized account."""
    profile = Path(profile).resolve(strict=True)
    key = _command_key(command_key)
    if type(configuration) is not dict:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_REQUEST_INVALID")
    path = profile / FILE_NAME
    with profile_initialization_lock(profile), profile_configuration_lock(profile):
        try:
            account = inspect_initialized_account(profile)
        except PaperAccountError as exc:
            # An account that has been opened acquires verified bind/control
            # records, after which the exact C15 initializer history is no
            # longer the only thing on the ledger.  That is normal evolution,
            # not damage -- and such an account is precisely the one that may
            # still be carrying a legacy configuration, so refusing here would
            # leave it with no upgrade path at all.  Fall back to the stable
            # identity, the same way the assembly verifier does.
            if getattr(exc, "code", None) != "PAPER_ACCOUNT_HISTORY_INVALID":
                raise PaperAccountConfigError("ACCOUNT_CONFIG_ACCOUNT_INVALID") from exc
            try:
                account = inspect_account_identity(profile)
            except PaperAccountError as identity_error:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_ACCOUNT_INVALID") from identity_error
        if account is None:
            raise PaperAccountConfigError("ACCOUNT_NOT_INITIALIZED")
        summary = account["account"]
        if summary.get("account_type") == "PAPER_CREDIT":
            raise PaperAccountConfigError("CREDIT_CONFIGURATION_NOT_CONNECTED")
        request = _normalize_request(
            configuration,
            account_id=str(summary["account_id"]),
            initial_cash=str(summary["initial_cash"]),
        )
        if replay_market_data is not None and (
            not _CONFIG_V4_FIELDS <= set(request) or _CONFIG_V5_FIELDS <= set(request)
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_REPLAY_SOURCE_BINDING_INVALID")
        if _CONFIG_V4_FIELDS <= set(request) or _CONFIG_V7_FIELDS <= set(request):
            validate_config4_current_bindings(
                profile, request, profile_lease=profile_lease,
                model_source_profile=model_source_profile,
                model_source_lease=model_source_lease,
                replay_market_data=replay_market_data,
            )
        elif model_source_profile is not None or model_source_lease is not None:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_MODEL_SOURCE_BINDING_INVALID")
        if _CONFIG_V6_FIELDS <= set(request) or _CONFIG_V7_FIELDS <= set(request):
            _validate_config6_ledger_binding(
                profile, request, profile_lease=profile_lease
            )
        elif _CONFIG_V5_FIELDS <= set(request):
            _validate_config5_ledger_binding(
                profile, request, profile_lease=profile_lease
            )
        desired = _build_body(command_key=key, request=request)
        try:
            assert_owned_directory(profile)
            existing = assert_regular_owned_file(path, allow_missing=True)
        except (OSError, PathGuardError) as exc:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_PATH_UNTRUSTED") from exc
        if existing is not None:
            raw = path.read_bytes()
            try:
                current = _parse_body(raw)
            except PaperAccountConfigError as exc:
                if exc.code != "ACCOUNT_CONFIG_SCHEMA_UNSUPPORTED":
                    raise
                # Controlled upgrade: a legacy CONFIG/1 or CONFIG/2 file can no
                # longer be read as CONFIGURED (/1 had no schedule body, /2
                # accepted a placeholder digest).  Replace only when the ledger
                # identity still matches and the new payload already validated
                # above.
                _require_legacy_identity(raw, summary)
                # Keep the superseded material before this file is replaced:
                # the upgrade is one-way and the old declaration cannot be
                # recovered from anywhere else once it is gone.
                _preserve_legacy_material(path, raw)
                current = None
            if current is not None:
                if current["command_key"] == key:
                    # Same-key replay succeeds only when the complete body
                    # still matches; a changed request remains a conflict.
                    if current != desired:
                        raise PaperAccountConfigError("ACCOUNT_CONFIG_IDEMPOTENCY_CONFLICT")
                    if (
                        current["account_id"] != summary["account_id"]
                        or current["initial_cash"] != summary["initial_cash"]
                    ):
                        raise PaperAccountConfigError("ACCOUNT_CONFIG_ACCOUNT_MISMATCH")
                    return current
                if (
                    current["account_id"] != summary["account_id"]
                    or current["initial_cash"] != summary["initial_cash"]
                ):
                    raise PaperAccountConfigError("ACCOUNT_CONFIG_ACCOUNT_MISMATCH")
                raise PaperAccountConfigError("ACCOUNT_ALREADY_CONFIGURED")
            # Legacy → CONFIG/3 upgrade path: rewrite only this known file.
            payload = (_canonical(desired) + "\n").encode("utf-8")
            if len(payload) > MAX_BYTES:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID")
            try:
                assert_regular_owned_file(path)
                path.write_bytes(payload)
            except (OSError, PathGuardError) as exc:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_STORAGE_UNAVAILABLE") from exc
            upgraded = inspect_account_configuration(profile)
            if upgraded["status"] != "CONFIGURED" or upgraded["configuration"] != desired:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_VERIFY_FAILED")
            return desired
        payload = (_canonical(desired) + "\n").encode("utf-8")
        if len(payload) > MAX_BYTES:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID")
        descriptor = -1
        created = False
        committed = False
        try:
            descriptor = os.open(
                path,
                os.O_WRONLY
                | os.O_CREAT
                | os.O_EXCL
                | getattr(os, "O_BINARY", 0),
                0o600,
            )
            created = True
            remaining = memoryview(payload)
            while remaining:
                written = os.write(descriptor, remaining)
                if written <= 0:
                    raise OSError("configuration write made no progress")
                remaining = remaining[written:]
            os.fsync(descriptor)
            os.close(descriptor)
            descriptor = -1
            current = inspect_account_configuration(profile)
            if current["status"] != "CONFIGURED" or current["configuration"] != desired:
                raise PaperAccountConfigError("ACCOUNT_CONFIG_VERIFY_FAILED")
            committed = True
            return desired
        except PaperAccountConfigError:
            raise
        except (OSError, PathGuardError) as exc:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_STORAGE_UNAVAILABLE") from exc
        finally:
            if descriptor >= 0:
                os.close(descriptor)
            if created and not committed:
                # Only remove a file this attempt created when verification
                # never reached a trusted CONFIGURED state.
                try:
                    path.unlink()
                except OSError:
                    pass


__all__ = [
    "FILE_NAME",
    "CONFIG6_CONFIGURE_REQUEST_SCHEMA",
    "CONFIG6_CONFIGURE_RESULT_SCHEMA",
    "CONFIG6_DERIVATION_REQUEST_SCHEMA",
    "CONFIG6_DERIVATION_RESULT_SCHEMA",
    "EXECUTION_BUNDLE_SCHEMA",
    "EXECUTION_BUNDLE_SCHEMA_V2",
    "EXECUTABLE_PRESET_SCHEMA",
    "LEGACY_ARCHIVE_NAME",
    "PaperAccountConfigError",
    "CONFIG6_CANDIDATE_ADMISSION_SCHEMA",
    "CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA",
    "CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2",
    "Config6ProspectiveCandidateV2",
    "SCHEMA",
    "SCHEMA_V4",
    "SCHEMA_V5",
    "SCHEMA_V6",
    "PHASE_CONSUMER_BINDING_SCHEMA",
    "build_config6_prospective_candidate",
    "build_config6_prospective_candidate_v2",
    "dispatch_config6_prospective_candidate",
    "config6_blockers_in_contract_order",
    "derive_account_request",
    "derive_executable_preset_configuration",
    "executable_preset_digest",
    "diagnose_account_configuration",
    "expected_binding_digests",
    "inspect_account_configuration",
    "save_account_configuration",
    "validate_execution_bundle",
    "validate_execution_bundle_v2",
    "validate_config6_candidate_admission",
    "validate_config6_configure_request",
    "validate_config6_derivation_choices",
    "validate_config6_derivation_request",
    "validate_config6_prospective_candidate",
    "validate_config6_prospective_candidate_v2",
    "validate_phase_execution_binding",
]
