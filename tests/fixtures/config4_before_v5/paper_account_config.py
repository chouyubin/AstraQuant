"""Versioned configuration binding for a C15-initialized Paper account.

Configuration never re-initializes the ledger, copies balances, or rewrites
origin.  It records one auditable, account-bound selection of policy,
calendar, schedule, model, data, and clock identities.  Saving a
configuration does not grant runtime readiness.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import os
from pathlib import Path
import re
from threading import RLock
from typing import Any, Mapping, Sequence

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
)
from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_regular_owned_file,
)


class PaperAccountConfigError(RuntimeError):
    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code


SCHEMA = "AQN-PAPER-ACCOUNT-CONFIG/3"
SCHEMA_V4 = "AQN-PAPER-ACCOUNT-CONFIG/4"
_ROLE_SPEC_VERSION_V2 = "research-team-roles@2"
_CONFIG_V4_FIELDS = frozenset({
    "research_team_role_spec_version",
    "minute_bar_source_provider_contract_ids",
    "team_role_routes",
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
MAX_BYTES = 256 * 1024
_IDENTIFIER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:@+-]{0,127}$")
_SYMBOL = re.compile(r"^[0-9]{6}\.(?:SH|SZ)$")
_DIGEST = re.compile(r"^[0-9a-f]{64}$")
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
# ``max_position_lots`` and ``max_cash_fraction`` are the operator's risk
# envelope.  They used to be pinned inside the policy builder -- one board lot
# per instrument and 20% of initial cash per order -- which made accumulation,
# scaling in and any position-sizing study impossible while leaving the two
# knobs that *did* reach the digest unable to express them.  They are now
# configuration fields.
#
# Three rules make this safe:
#
#   1. **Omitted stays omitted.**  The policy builder's own defaults reproduce
#      the previous behaviour exactly, so a configuration that does not carry
#      these fields produces the same manifest -- and therefore the same
#      policy digest -- as before.  Materializing a default into the body would
#      change the body digest of every existing account, and a stored body is
#      compared byte-for-byte against a recomputed one on every read.
#
#   2. **Absent is not zero.**  Nothing here fills a missing key with a
#      default before validation.  A caller that omits ``max_cash_fraction``
#      gets the builder's ``"0.20"``; a caller that sends ``None`` is refused.
#      The two are different statements.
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
_RISK_FIELDS = frozenset({"max_position_lots", "max_cash_fraction"})
# One million lots is the builder's own ceiling; keeping the two equal means a
# value accepted here can never be refused by the builder.
_MAX_POSITION_LOTS_CEILING = 1_000_000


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
_OFFICIAL_COVERAGE_NOTE = "沪深交易所名单范围已覆盖；第三方统计口径差异待核。"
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


def _closeout_fields(payload: Mapping[str, Any]) -> dict[str, Any]:
    if "simulation_closeout_policy_id" not in payload:
        return {}
    value = payload["simulation_closeout_policy_id"]
    if value not in {
        LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE,
        PAPER_SIMULATED_COMMIT_DEADLINE,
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
    if provider_id == _CATALOG_PROVIDER_ID:
        if set(binding) != _CATALOG_BINDING_FIELDS:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
    elif provider_id == _OFFICIAL_CATALOG_PROVIDER_ID:
        if set(binding) != _CATALOG_BINDING_FIELDS | _OFFICIAL_CATALOG_FIELDS:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
    else:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID")
    if (
        binding.get("schema") != _CATALOG_SCHEMA
        or binding.get("market") != _CATALOG_MARKET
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
        if (
            binding.get("source_identity") != _OFFICIAL_SOURCE_IDENTITY
            or binding.get("listing_effective_at") is not None
            or binding.get("cross_source_reconciliation") != "UNKNOWN"
            or binding.get("coverage_note") != _OFFICIAL_COVERAGE_NOTE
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
            "coverage_note": _OFFICIAL_COVERAGE_NOTE,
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
            "schema": _CATALOG_SCHEMA,
            "provider_id": provider_id,
            "market": _CATALOG_MARKET,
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
    _RISK_FIELDS | _SCOPE_FIELDS | _CLOSEOUT_FIELDS | _UNIVERSE_MODE_FIELDS | _CADENCE_FIELDS
)
_REQUEST_FIELDS = _BODY_FIELDS - _OPTIONAL_FIELDS - _BOOKKEEPING_FIELDS - _CONFIG_V4_FIELDS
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


def _clock_binding_id(value: object) -> str:
    binding_id = _identifier(value, "clock_binding_id")
    if binding_id not in _CLOCK_BINDING_IDS:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", "clock_binding_id")
    return binding_id


def _digest(value: object, field: str) -> str:
    if type(value) is not str or _DIGEST.fullmatch(value) is None:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", field)
    return value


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
    simulation_closeout_policy_id: str | None = None,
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
            simulation_closeout_policy_id=simulation_closeout_policy_id,
            **options,
        )
    except Exception as exc:  # noqa: BLE001 - surfaced as a stable config code
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FIELD_INVALID", "policy_id") from exc
    return (
        policy_binding_digest(policy.manifest()),
        calendar_binding_digest(calendar_id, tuple(trading_days)),
    )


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


def _normalize_request(payload: dict[str, Any], *, account_id: str, initial_cash: str) -> dict[str, Any]:
    if type(payload) is not dict:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_REQUEST_INVALID")
    required = set(_REQUEST_FIELDS)
    # The risk envelope and the research scope are accepted but never required.
    # Both helpers validate and return only what was carried, so a request that
    # omits them stays byte-identical to one written before they existed.
    risk = _risk_envelope(payload)
    scope = _research_scope_fields(payload)
    closeout = _closeout_fields(payload)
    cadence = _cadence_fields(payload)
    config4_present = _CONFIG_V4_FIELDS & set(payload)
    if config4_present and config4_present != _CONFIG_V4_FIELDS:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_V4_FIELDS_INCOMPLETE")
    if set(payload) - _OPTIONAL_FIELDS - _CONFIG_V4_FIELDS != required:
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
        simulation_closeout_policy_id=closeout.get("simulation_closeout_policy_id"),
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
    # Sorted, so two configurations that carry the same envelope serialize
    # identically regardless of the order the caller's dict happened to have.
    normalized.update(risk)
    normalized.update(scope)
    normalized.update(closeout)
    normalized.update(universe)
    normalized.update(cadence)
    if config4_present:
        if payload["research_team_role_spec_version"] != _ROLE_SPEC_VERSION_V2:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_TEAM_ROLE_VERSION_INVALID")
        if model_account_id != account_id:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_MODEL_ACCOUNT_BINDING_MISMATCH")
        expected_grant_id = "paper-model-grant-" + hashlib.sha256(
            account_id.encode("utf-8")
        ).hexdigest()[:24]
        if model_grant_id != expected_grant_id or grant_version != 1:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_MODEL_GRANT_BINDING_MISMATCH")
        source_ids = payload["minute_bar_source_provider_contract_ids"]
        if (
            type(source_ids) is not list
            or not source_ids
            or any(type(item) is not str for item in source_ids)
            or len(source_ids) != len(set(source_ids))
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_MINUTE_SOURCE_INVALID")
        normalized_sources = [
            _identifier(item, "minute_bar_source_provider_contract_id")
            for item in source_ids
        ]
        normalized_routes = _normalize_config4_team_routes(
            payload["team_role_routes"], account_id=account_id,
            grant_id=expected_grant_id,
        )
        normalized.update({
            "research_team_role_spec_version": _ROLE_SPEC_VERSION_V2,
            "minute_bar_source_provider_contract_ids": normalized_sources,
            "team_role_routes": normalized_routes,
        })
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


def validate_config4_current_bindings(profile: Path, request: Mapping[str, Any]) -> None:
    """Require the explicitly saved @2 routes and source IDs to be current.

    Reads protected settings and the curated source registry but performs no
    model or data request. Call only for a new derived/configure write.
    """
    if not isinstance(request, Mapping) or request.get("research_team_role_spec_version") != _ROLE_SPEC_VERSION_V2:
        return
    from aq_next.data.paper_market_data import registered_minute_bar_source_provider_contract_ids
    from aq_next.providers.configured_model import (
        ConfiguredModelError,
        endpoint_identity,
        load_configured_model,
        public_connection_digest,
    )

    try:
        available = set(registered_minute_bar_source_provider_contract_ids())
    except Exception as exc:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_MINUTE_SOURCE_NOT_READY") from exc
    sources = request["minute_bar_source_provider_contract_ids"]
    if not available or not set(sources).issubset(available):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_MINUTE_SOURCE_NOT_READY")
    try:
        capability = load_configured_model(
            profile, expected_model=str(request["model_name"])
        )
        if not capability.config.enabled:
            raise ConfiguredModelError("MODEL_NOT_ENABLED")
        endpoint = endpoint_identity(capability.config)
        connection = public_connection_digest(
            provider_id=capability.provider_id,
            endpoint=endpoint,
            protocol=capability.config.protocol,
            deployment=capability.config.deployment,
            credential_ref=capability.config.api_key_ref,
        )
        if capability.provider_id != request["model_provider_id"]:
            raise ConfiguredModelError("MODEL_PROVIDER_BINDING_MISMATCH")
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
        if not any(
            route["requested_model_id"] == request["model_name"]
            and route["provider_id"] == request["model_provider_id"]
            for role in request["team_role_routes"]
            for route in (role["primary"], *role["fallbacks"])
        ):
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
_DERIVATION_OPTIONAL = {
    "schedule", "trading_days", "data_binding_id", "clock_binding_id",
} | set(_OPTIONAL_FIELDS) | set(_CONFIG_V4_FIELDS)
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


def _derive_schedule_manifest(
    minimal: Mapping[str, Any], *, calendar: Any | None = None, as_of: Any | None = None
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
    if "research_interval_minutes" in cadence and "run_times" in override:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_CADENCE_CONFLICT")
    default_run_times = (
        _interval_run_times(cadence["research_interval_minutes"])
        if "research_interval_minutes" in cadence else _DERIVED_RUN_TIMES
    )
    try:
        return ScheduleManifest(
            schedule_id=override.get("schedule_id", _DERIVED_SCHEDULE_ID),
            version=override.get("version", 1),
            calendar_id=override.get("calendar_id", _DERIVED_CALENDAR_ID),
            trading_days=tuple(trading_days),
            run_times=tuple(override.get("run_times", default_run_times)),
            window_start=override.get("window_start", _DERIVED_WINDOW_START),
            window_end=override.get("window_end", _DERIVED_WINDOW_END),
            freeze_time=override.get("freeze_time", _DERIVED_FREEZE_TIME),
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
) -> dict[str, Any]:
    """Derive the full 16-field request from a small human selection.

    ``symbols``, ``strategy_version``, ``model_name`` and ``model_provider_id``
    are required.  ``trading_days``, ``schedule`` and the risk envelope
    (``max_position_lots``, ``max_cash_fraction``) are optional: omit
    ``trading_days`` and supply a verified ``calendar`` plus ``as_of``, and the
    upcoming trading days are read from it rather than demanded from the user.
    The returned dict is exactly the payload ``_normalize_request`` accepts, so
    it can be handed to ``configure_account`` unchanged -- derivation never
    saves anything.
    """
    if type(minimal) is not dict:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID")
    missing = _DERIVATION_REQUIRED - set(minimal)
    unknown = set(minimal) - _DERIVATION_REQUIRED - _DERIVATION_OPTIONAL
    if missing or unknown:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID")
    # Validated once, up front, and carried through to the digest and the
    # returned request: the derivation path must never emit a request that its
    # own validator would refuse.
    risk = _risk_envelope(minimal)
    scope = _research_scope_fields(minimal)
    closeout = _closeout_fields(minimal)
    cadence = _cadence_fields(minimal)
    if _apply_cadence_defaults and minimal.get("universe_mode") == _ALL_MARKET_MODE:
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

    schedule = _derive_schedule_manifest(minimal, calendar=calendar, as_of=as_of)
    schedule_id = _identifier(schedule.schedule_id, "schedule_id")
    calendar_id = _identifier(schedule.calendar_id, "calendar_id")
    trading_days = schedule.trading_days

    # Same single definition the validator uses, so the derived request is
    # digest-consistent with the policy/calendar it names by construction.
    policy_digest, calendar_digest = expected_binding_digests(
        policy_id=_DERIVED_POLICY_ID,
        symbols=symbols,
        calendar_id=calendar_id,
        trading_days=trading_days,
        risk=risk,
        simulation_closeout_policy_id=closeout.get("simulation_closeout_policy_id"),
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
        "policy_id": _DERIVED_POLICY_ID,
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
    config4 = _CONFIG_V4_FIELDS & set(minimal)
    if config4:
        if config4 != _CONFIG_V4_FIELDS:
            raise PaperAccountConfigError("ACCOUNT_CONFIG_V4_FIELDS_INCOMPLETE")
        request.update({
            "model_grant_id": "paper-model-grant-" + hashlib.sha256(
                str(account_id).encode("utf-8")
            ).hexdigest()[:24],
            "model_grant_version": 1,
            "model_account_id": str(account_id),
            "research_team_role_spec_version": minimal["research_team_role_spec_version"],
            "minute_bar_source_provider_contract_ids": minimal[
                "minute_bar_source_provider_contract_ids"
            ],
            "team_role_routes": minimal["team_role_routes"],
        })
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
            + sorted(config4)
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
            minimal, account_id="pending", initial_cash="0.00",
            _apply_cadence_defaults=False,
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


def repair_configuration_from_ledger(profile: Path, *, command_key: object) -> dict[str, Any]:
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
                profile / "paper.sqlite3", policies={}, calendars={}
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
        "schema": SCHEMA_V4 if _CONFIG_V4_FIELDS <= set(request) else SCHEMA,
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
    if not _REQUEST_FIELDS | _BOOKKEEPING_FIELDS | _OPTIONAL_FIELDS | _CONFIG_V4_FIELDS | {"digest"} >= body_keys:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID")
    required_body_keys = _REQUEST_FIELDS | _BOOKKEEPING_FIELDS | {"digest"}
    if body.get("schema") == SCHEMA_V4:
        required_body_keys |= _CONFIG_V4_FIELDS
    if not required_body_keys <= body_keys:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID")
    if body["schema"] not in {SCHEMA, SCHEMA_V4} or body["status"] != "CONFIGURED":
        raise PaperAccountConfigError("ACCOUNT_CONFIG_FILE_INVALID")
    v4_fields = _CONFIG_V4_FIELDS & body_keys
    if (
        (body["schema"] == SCHEMA_V4 and v4_fields != _CONFIG_V4_FIELDS)
        or (body["schema"] == SCHEMA and v4_fields)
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
            },
            account_id=str(body["account_id"]),
            initial_cash=str(body["initial_cash"]),
        )
        if any(normalized.get(field) != body.get(field) for field in _CONFIG_V4_FIELDS):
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


def save_account_configuration(
    profile: Path,
    *,
    command_key: object,
    configuration: object,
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
        if _CONFIG_V4_FIELDS <= set(request):
            validate_config4_current_bindings(profile, request)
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
    "LEGACY_ARCHIVE_NAME",
    "PaperAccountConfigError",
    "SCHEMA",
    "derive_account_request",
    "expected_binding_digests",
    "inspect_account_configuration",
    "save_account_configuration",
]
