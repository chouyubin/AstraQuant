"""Immutable future daily-scope version proposals (D023 / D024).

This module is a *proposal* primitive.  It validates caller-supplied
original source objects and emits one immutable, deterministic proposal
record (``AQN-PAPER-DAILY-SCOPE-VERSION-PROPOSAL/1``).  Every shape, type,
grade and digest check below is an ordinary data check over the supplied
record: it is **not** Source proof, Source permission, activation authority,
risk approval or account execution, and ``record()`` always reports
``activation_authority=False`` and ``source_authority=False``.

Main owns Source issuers and currentness, the original Lease / ledger /
session / scheduler storage, persistence, adoption and approval, and binds
every proposal to the original account and current source owner.  This
primitive never persists, activates, binds the Ledger, acquires or creates
profiles, imports credentials, issues Source or model permission, runs
accounts, or adds a second runtime / history / PIT exception; it is not an
end-to-end renewal and must not be reported as one.

Missing source or coverage stays unknown / wait: weekdays, tradability and
missing rows are never inferred, a needed horizon is never truncated, and an
empty eligible set refuses instead of deactivating anything.  Refusals raise
``DailyScopeVersionError`` with one of the stable public codes below.

Stable public error codes:

* common: ``DAILY_SCOPE_KNOWN_AT_INVALID``, ``DAILY_SCOPE_ID_INVALID``,
  ``DAILY_SCOPE_CURRENT_ITEMS_INVALID``, ``DAILY_SCOPE_SOURCE_METADATA_MISSING``,
  ``DAILY_SCOPE_PROPOSAL_INVALID``
* calendar: ``DAILY_SCOPE_CALENDAR_TYPE``, ``DAILY_SCOPE_CALENDAR_GRADE``,
  ``DAILY_SCOPE_CALENDAR_DAY_INVALID``, ``DAILY_SCOPE_CALENDAR_ACQUIRED_AT_INVALID``,
  ``DAILY_SCOPE_CALENDAR_ACQUIRED_AFTER_KNOWN``, ``DAILY_SCOPE_CALENDAR_COVERAGE_SHORT``,
  ``DAILY_SCOPE_WINDOW_INVALID``
* universe: ``DAILY_SCOPE_DIRECTORY_TYPE``, ``DAILY_SCOPE_DIRECTORY_INCOMPLETE``,
  ``DAILY_SCOPE_DIRECTORY_DIGEST_INVALID``, ``DAILY_SCOPE_DIRECTORY_OBSERVED_AT_INVALID``,
  ``DAILY_SCOPE_DIRECTORY_OBSERVED_AFTER_KNOWN``, ``DAILY_SCOPE_DIRECTORY_ROWS_INVALID``,
  ``DAILY_SCOPE_ELIGIBILITY_DAY_INVALID``, ``DAILY_SCOPE_ELIGIBILITY_DAY_PAST``,
  ``DAILY_SCOPE_LISTING_MONTHS_INVALID``, ``DAILY_SCOPE_LISTING_DATE_UNKNOWN``,
  ``DAILY_SCOPE_LISTING_DATE_INVALID``, ``DAILY_SCOPE_ELIGIBLE_EMPTY``
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time
import hashlib
import json
import re
from typing import Any, Mapping
from zoneinfo import ZoneInfo

from aq_next.data.eastmoney_catalog import (
    MAX_SYMBOLS,
    MARKET as DIRECTORY_MARKET,
    PROVIDER_ID as DIRECTORY_PROVIDER_ID,
    SCHEMA as DIRECTORY_SCHEMA,
    AshareDirectory,
    CatalogRow,
    _catalog_digest,
)
from aq_next.data.four_board_directory import (
    MARKET as FOUR_BOARD_MARKET,
    SCHEMA as FOUR_BOARD_SCHEMA,
    FourBoardDirectoryError,
    _age_filter,
    _canonical_bytes as _directory_canonical_bytes,
)
from aq_next.data.trading_calendar import (
    CALENDAR_SCHEMA,
    GRADE_SOURCE_VERIFIED,
    TradingCalendar,
)

PROPOSAL_SCHEMA = "AQN-PAPER-DAILY-SCOPE-VERSION-PROPOSAL/1"
KIND_CALENDAR = "CALENDAR"
KIND_UNIVERSE = "UNIVERSE"

_MINIMUM_LISTING_CALENDAR_MONTHS = 1
_MAXIMUM_LISTING_CALENDAR_MONTHS = 120
_CHINA_TZ = ZoneInfo("Asia/Shanghai")
_SESSION_COMPLETE_AT = time(15, 35)
_DATE_TEXT = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
_SYMBOL_TEXT = re.compile(r"^[0-9]{6}\.(SH|SZ|BJ)$")
_SHA256_TEXT = re.compile(r"^[0-9a-f]{64}$")
_VERSION_ID_PREFIX = "dsv1-"


class DailyScopeVersionError(ValueError):
    """Proposal refusal carrying a stable public ``code`` (unknown / wait)."""

    def __init__(self, code: str, detail: str = "") -> None:
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}" if detail else code)


@dataclass(frozen=True)
class DailyScopeVersionProposal:
    """Immutable proposal facts.

    The fields below are data only.  A well-shaped record, a typed source
    object, a SOURCE_VERIFIED grade or a matching digest are ordinary data
    checks -- none of them is Source proof, activation authority or risk
    approval, and none of them may be used to qualify an account, a model
    permission or an order.  Acquisition time (``source_observed_at``) is
    recorded separately from the caller's ``known_at`` / ``effective_from``.
    Main persists, binds and adopts this record later under the original
    account and source owner.
    """

    kind: str
    base_id: str
    current_id: str
    version_id: str
    items: tuple[str, ...]
    effective_from: str
    source_provider_id: str
    source_digest: str
    source_observed_at: str
    minimum_listing_calendar_months: int | None = None

    def __post_init__(self) -> None:
        if self.kind not in {KIND_CALENDAR, KIND_UNIVERSE}:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_PROPOSAL_INVALID",
                f"kind={self.kind!r} is not CALENDAR or UNIVERSE",
            )
        for name in ("base_id", "current_id", "source_provider_id"):
            value = getattr(self, name)
            if type(value) is not str or not value.strip():
                raise DailyScopeVersionError(
                    "DAILY_SCOPE_PROPOSAL_INVALID",
                    f"field '{name}' must be a non-empty string",
                )
        if (
            type(self.version_id) is not str
            or re.fullmatch(_VERSION_ID_PREFIX + r"[0-9a-f]{64}", self.version_id) is None
        ):
            raise DailyScopeVersionError(
                "DAILY_SCOPE_PROPOSAL_INVALID",
                "field 'version_id' must be the bounded prefix 'dsv1-' plus "
                "64 lowercase sha256 hex characters",
            )
        if type(self.source_digest) is not str or _SHA256_TEXT.fullmatch(self.source_digest) is None:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_PROPOSAL_INVALID",
                "field 'source_digest' must be a 64-char lowercase sha256 hex string",
            )
        _parse_aware_text(
            self.source_observed_at,
            code="DAILY_SCOPE_PROPOSAL_INVALID",
            field_name="source_observed_at",
        )
        if _canonical_date(self.effective_from) is None:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_PROPOSAL_INVALID",
                f"field 'effective_from'={self.effective_from!r} is not a canonical "
                "real YYYY-MM-DD date",
            )
        if type(self.items) is not tuple or not self.items:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_PROPOSAL_INVALID",
                "field 'items' must be a non-empty tuple",
            )
        parsed: list[str] = []
        for index, item in enumerate(self.items):
            if self.kind == KIND_CALENDAR:
                if _canonical_date(item) is None:
                    raise DailyScopeVersionError(
                        "DAILY_SCOPE_PROPOSAL_INVALID",
                        f"items[{index}]={item!r} is not a canonical real date",
                    )
            elif type(item) is not str or _SYMBOL_TEXT.fullmatch(item) is None:
                raise DailyScopeVersionError(
                    "DAILY_SCOPE_PROPOSAL_INVALID",
                    f"items[{index}]={item!r} is not a canonical external symbol",
                )
            parsed.append(item)
        if len(set(parsed)) != len(parsed):
            raise DailyScopeVersionError(
                "DAILY_SCOPE_PROPOSAL_INVALID", "field 'items' must be unique",
            )
        if list(parsed) != sorted(parsed):
            raise DailyScopeVersionError(
                "DAILY_SCOPE_PROPOSAL_INVALID", "field 'items' must be sorted",
            )
        months = self.minimum_listing_calendar_months
        if self.kind == KIND_CALENDAR:
            if months is not None:
                raise DailyScopeVersionError(
                    "DAILY_SCOPE_PROPOSAL_INVALID",
                    "CALENDAR proposals carry minimum_listing_calendar_months=None",
                )
        elif (
            type(months) is not int
            or not _MINIMUM_LISTING_CALENDAR_MONTHS <= months <= _MAXIMUM_LISTING_CALENDAR_MONTHS
        ):
            raise DailyScopeVersionError(
                "DAILY_SCOPE_PROPOSAL_INVALID",
                f"UNIVERSE proposals require minimum_listing_calendar_months in "
                f"{_MINIMUM_LISTING_CALENDAR_MONTHS}..{_MAXIMUM_LISTING_CALENDAR_MONTHS}, "
                f"got {months!r}",
            )

    def record(self) -> dict[str, Any]:
        """Small JSON-safe record; both authority facts are hard ``False``."""
        return {
            "schema": PROPOSAL_SCHEMA,
            "kind": self.kind,
            "base_id": self.base_id,
            "current_id": self.current_id,
            "version_id": self.version_id,
            "items": list(self.items),
            "effective_from": self.effective_from,
            "source_provider_id": self.source_provider_id,
            "source_digest": self.source_digest,
            "source_observed_at": self.source_observed_at,
            "minimum_listing_calendar_months": self.minimum_listing_calendar_months,
            "activation_authority": False,
            "source_authority": False,
        }
def _canonical_json(value: Any) -> bytes:
    return json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def _version_id(payload: Mapping[str, Any]) -> str:
    """Deterministic content ID: bounded prefix + sha256 of semantic content.

    Never a random UUID and never mutable observation / acquisition time, so
    an ID by itself can never create qualification of any kind.
    """
    return _VERSION_ID_PREFIX + hashlib.sha256(_canonical_json(payload)).hexdigest()


def _canonical_date(value: object) -> date | None:
    if type(value) is not str or _DATE_TEXT.fullmatch(value) is None:
        return None
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.isoformat() == value else None


def _require_known_at(known_at: object) -> datetime:
    if not isinstance(known_at, datetime) or known_at.tzinfo is None or known_at.utcoffset() is None:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_KNOWN_AT_INVALID",
            "known_at must be a timezone-aware datetime",
        )
    return known_at


def _parse_aware_text(value: object, *, code: str, field_name: str) -> datetime:
    if type(value) is not str:
        raise DailyScopeVersionError(
            code, f"field '{field_name}' must be an ISO-8601 datetime string",
        )
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise DailyScopeVersionError(
            code, f"field '{field_name}'={value!r} is not a valid ISO-8601 datetime",
        ) from None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise DailyScopeVersionError(
            code, f"field '{field_name}'={value!r} must carry a UTC offset",
        )
    return parsed


def _require_id(value: object, field_name: str) -> str:
    if type(value) is not str or not value.strip():
        raise DailyScopeVersionError(
            "DAILY_SCOPE_ID_INVALID",
            f"field '{field_name}' must be a non-empty string",
        )
    return value


def _require_current_days(current_days: object) -> tuple[str, ...]:
    if type(current_days) is not tuple or not current_days:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_CURRENT_ITEMS_INVALID",
            "current_days must be a non-empty tuple of canonical real dates",
        )
    parsed: list[str] = []
    for index, value in enumerate(current_days):
        if _canonical_date(value) is None:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_CURRENT_ITEMS_INVALID",
                f"current_days[{index}]={value!r} is not a canonical real date",
            )
        parsed.append(value)
    if len(set(parsed)) != len(parsed):
        raise DailyScopeVersionError(
            "DAILY_SCOPE_CURRENT_ITEMS_INVALID", "current_days must be unique",
        )
    if list(parsed) != sorted(parsed):
        raise DailyScopeVersionError(
            "DAILY_SCOPE_CURRENT_ITEMS_INVALID", "current_days must be ordered",
        )
    return tuple(parsed)


def _require_current_symbols(current_symbols: object) -> tuple[str, ...]:
    if type(current_symbols) is not tuple:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_CURRENT_ITEMS_INVALID",
            "current_symbols must be a tuple of canonical external symbols",
        )
    seen: set[str] = set()
    for index, value in enumerate(current_symbols):
        if type(value) is not str or _SYMBOL_TEXT.fullmatch(value) is None:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_CURRENT_ITEMS_INVALID",
                f"current_symbols[{index}]={value!r} is not a canonical external symbol",
            )
        if value in seen:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_CURRENT_ITEMS_INVALID",
                f"current_symbols contains duplicate {value!r}",
            )
        seen.add(value)
    return tuple(current_symbols)


def _require_directory_digest(
    directory: AshareDirectory, minimum_listing_calendar_months: int,
    listing_age_reference_day: str,
) -> None:
    """Data check only: recompute a known original producer digest scheme.

    The Eastmoney scheme digests rows membership; the four-board composite
    scheme additionally embeds the producer's age basis, so a directory
    frozen under another threshold cannot be reused by merely changing the
    number.  Neither scheme is Source proof -- it only proves that the
    supplied record matches its own recorded computation.
    """
    digest = directory.digest
    if type(digest) is not str or _SHA256_TEXT.fullmatch(digest) is None:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_DIRECTORY_DIGEST_INVALID",
            "field 'digest' must be a 64-char lowercase sha256 hex string",
        )
    candidates: list[str] = []
    if (
        directory.schema == DIRECTORY_SCHEMA
        and directory.provider_id == DIRECTORY_PROVIDER_ID
        and directory.market == DIRECTORY_MARKET
    ):
        try:
            candidates.append(_catalog_digest(directory.rows))
        except (AttributeError, TypeError, ValueError) as exc:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_DIRECTORY_DIGEST_INVALID",
                f"eastmoney rows-membership digest cannot be recomputed: {exc}",
            ) from exc
    if directory.schema == FOUR_BOARD_SCHEMA and directory.market == FOUR_BOARD_MARKET:
        if type(directory.partitions) is not tuple:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_DIRECTORY_DIGEST_INVALID",
                "field 'partitions' is missing on the four-board directory, so the "
                "producer age-basis provenance for "
                f"minimum_listing_calendar_months={minimum_listing_calendar_months} "
                "cannot be proven from metadata",
            )
        try:
            payload = {
                "schema": FOUR_BOARD_SCHEMA,
                "provider_id": directory.provider_id,
                "source_identity": directory.source_identity,
                "market": FOUR_BOARD_MARKET,
                "observed_at": directory.observed_at,
                "minimum_listing_calendar_months": minimum_listing_calendar_months,
                "listing_age_basis": "CALENDAR_MONTHS",
                "listing_age_clamp": "CLAMP_TO_LAST_DAY_OF_MONTH",
                "rows": [row.record() for row in directory.rows],
                "partitions": [item.record() for item in directory.partitions],
            }
            composite = hashlib.sha256(_directory_canonical_bytes(payload)).hexdigest()
            # The explicit future-age producer keeps actual membership and
            # observation timestamps, and commits the separate target-day
            # anniversary reference into its otherwise unchanged digest.
            candidates.append(hashlib.sha256(_directory_canonical_bytes({
                **payload, "listing_age_reference_day": listing_age_reference_day,
            })).hexdigest())
        except (FourBoardDirectoryError, AttributeError, TypeError, ValueError) as exc:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_DIRECTORY_DIGEST_INVALID",
                f"four-board directory record cannot be canonicalized: {exc}",
            ) from exc
        candidates.append(composite)
    if not candidates:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_DIRECTORY_DIGEST_INVALID",
            f"schema={directory.schema!r} provider_id={directory.provider_id!r} "
            f"market={directory.market!r} match no known original producer digest "
            "scheme; field provenance for "
            f"minimum_listing_calendar_months={minimum_listing_calendar_months} "
            "is missing",
        )
    if digest not in set(candidates):
        if directory.schema == FOUR_BOARD_SCHEMA:
            detail = (
                "digest does not embed the producer age basis "
                f"minimum_listing_calendar_months={minimum_listing_calendar_months} "
                "(listing_age_basis=CALENDAR_MONTHS, "
                "listing_age_clamp=CLAMP_TO_LAST_DAY_OF_MONTH); a directory frozen "
                "under another threshold cannot be expanded by changing the number"
            )
        else:
            detail = (
                "digest does not match the eastmoney rows-membership digest over "
                "code/symbol/instrument_id/name/board"
            )
        raise DailyScopeVersionError("DAILY_SCOPE_DIRECTORY_DIGEST_INVALID", detail)

def plan_daily_calendar_version(
    source_calendar: TradingCalendar,
    *,
    base_id: str,
    current_id: str,
    current_days: tuple[str, ...],
    known_at: datetime,
    window_trading_days: int = 20,
) -> DailyScopeVersionProposal | None:
    """Propose the next FUTURE calendar scope version (D023).

    Requires the exact original typed, SOURCE_VERIFIED calendar and a
    verified horizon: ``window_trading_days`` source trading days from
    ``known_at``'s China date inclusive, plus the latest source trading day
    already complete at 15:35 (deduplicated and sorted).  Insufficient
    coverage refuses with ``DAILY_SCOPE_CALENDAR_COVERAGE_SHORT`` and never
    truncates the horizon or infers weekdays.  Returns ``None`` when the
    selected items are semantically unchanged from ``current_days`` -- only
    after every input and source-metadata check passed.  The proposal keeps
    the original current tuple/id untouched and reuses the actual calendar
    metadata/body digest; cache edits and old binding IDs stay with main.
    Shape/type/grade checks here are data checks, not Source proof, and this
    call never adopts or activates anything.
    """
    if type(source_calendar) is not TradingCalendar:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_CALENDAR_TYPE",
            "source_calendar must be the original TradingCalendar instance",
        )
    if source_calendar.schema != CALENDAR_SCHEMA:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_CALENDAR_TYPE",
            f"calendar schema={source_calendar.schema!r} is not {CALENDAR_SCHEMA!r}",
        )
    known = _require_known_at(known_at)
    _require_id(base_id, "base_id")
    _require_id(current_id, "current_id")
    current = _require_current_days(current_days)
    if type(window_trading_days) is not int or window_trading_days < 1:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_WINDOW_INVALID",
            f"window_trading_days={window_trading_days!r} must be an int >= 1",
        )
    if source_calendar.source_grade != GRADE_SOURCE_VERIFIED:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_CALENDAR_GRADE",
            f"source_grade={source_calendar.source_grade!r} is not SOURCE_VERIFIED; "
            "grade is a data check, not Source proof",
        )
    days: list[date] = []
    for index, value in enumerate(source_calendar.days):
        parsed = _canonical_date(value)
        if parsed is None:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_CALENDAR_DAY_INVALID",
                f"days[{index}]={value!r} is not a canonical real date",
            )
        days.append(parsed)
    if not days:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_CALENDAR_DAY_INVALID", "days must be non-empty",
        )
    if days != sorted(days):
        raise DailyScopeVersionError(
            "DAILY_SCOPE_CALENDAR_DAY_INVALID", "days must be ordered",
        )
    if len(set(days)) != len(days):
        raise DailyScopeVersionError(
            "DAILY_SCOPE_CALENDAR_DAY_INVALID", "days must be unique",
        )
    coverage_start = _canonical_date(source_calendar.coverage_start)
    coverage_end = _canonical_date(source_calendar.coverage_end)
    if (
        coverage_start is None or coverage_end is None
        or coverage_start != days[0] or coverage_end != days[-1]
    ):
        raise DailyScopeVersionError(
            "DAILY_SCOPE_CALENDAR_DAY_INVALID",
            f"coverage {source_calendar.coverage_start!r}.."
            f"{source_calendar.coverage_end!r} must be canonical and match the "
            "first/last verified source day",
        )
    acquired = _parse_aware_text(
        source_calendar.acquired_at,
        code="DAILY_SCOPE_CALENDAR_ACQUIRED_AT_INVALID",
        field_name="acquired_at",
    )
    if acquired > known:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_CALENDAR_ACQUIRED_AFTER_KNOWN",
            f"acquired_at={source_calendar.acquired_at!r} is after known_at; "
            "future acquisition is refused",
        )
    provider_id = source_calendar.source
    if type(provider_id) is not str or not provider_id.strip():
        raise DailyScopeVersionError(
            "DAILY_SCOPE_SOURCE_METADATA_MISSING",
            "field 'source' on the original calendar is empty, so the source "
            "provider id cannot be recorded",
        )
    china_now = known.astimezone(_CHINA_TZ)
    china_day = china_now.date()
    if not (coverage_start <= china_day <= coverage_end):
        raise DailyScopeVersionError(
            "DAILY_SCOPE_CALENDAR_COVERAGE_SHORT",
            f"current China date {china_day.isoformat()} is outside verified "
            f"coverage {coverage_start.isoformat()}..{coverage_end.isoformat()}; "
            "refusing without inferring weekday tradability",
        )
    future = [day for day in days if day >= china_day]
    if len(future) < window_trading_days:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_CALENDAR_COVERAGE_SHORT",
            f"source coverage provides {len(future)} trading days from "
            f"{china_day.isoformat()} within {coverage_start.isoformat()}.."
            f"{coverage_end.isoformat()}; {window_trading_days} required "
            "(the horizon is never truncated)",
        )
    window_days = future[:window_trading_days]
    if china_day in set(days) and china_now.time() >= _SESSION_COMPLETE_AT:
        complete_day = china_day
    else:
        previous = [day for day in days if day < china_day]
        if not previous:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_CALENDAR_COVERAGE_SHORT",
                f"no source trading day is known complete at 15:35 before "
                f"{china_day.isoformat()} inside coverage "
                f"{coverage_start.isoformat()}..{coverage_end.isoformat()}",
            )
        complete_day = previous[-1]
    items = tuple(sorted(
        {day.isoformat() for day in window_days} | {complete_day.isoformat()}
    ))
    source_digest = hashlib.sha256(
        _canonical_json(source_calendar.body()),
    ).hexdigest()
    if items == current:
        # Semantic no-change, reached only after full input and source
        # metadata validation; the original tuple/id stays untouched.
        return None
    effective_from = china_day.isoformat()
    payload = {
        "kind": KIND_CALENDAR,
        "base_id": base_id,
        "current_id": current_id,
        "items": list(items),
        "effective_from": effective_from,
        "source_provider_id": provider_id,
        "window_trading_days": window_trading_days,
        "minimum_listing_calendar_months": None,
    }
    return DailyScopeVersionProposal(
        kind=KIND_CALENDAR,
        base_id=base_id,
        current_id=current_id,
        version_id=_version_id(payload),
        items=items,
        effective_from=effective_from,
        source_provider_id=provider_id,
        source_digest=source_digest,
        source_observed_at=source_calendar.acquired_at,
        minimum_listing_calendar_months=None,
    )

def plan_daily_universe_version(
    source_directory: AshareDirectory,
    *,
    base_id: str,
    current_id: str,
    current_symbols: tuple[str, ...],
    known_at: datetime,
    eligibility_day: str,
    minimum_listing_calendar_months: int,
) -> DailyScopeVersionProposal | None:
    """Propose the next FUTURE universe scope version (D024).

    Requires the exact original typed, complete directory with a matching
    recorded digest, an observation at or before ``known_at`` and bounded,
    identity-consistent rows whose listing dates are all known and canonical.
    Membership is re-filtered with the original ``_age_filter`` forward-
    anniversary rule at ``eligibility_day`` under the caller's approved
    months (1..120, bool rejected).  Unknown listing dates refuse (they are
    never silently eligible or ineligible), an empty eligible set refuses
    without deactivating anything, and ``None`` is returned only after every
    check when the eligible set is semantically unchanged from
    ``current_symbols``.  Returns sorted external symbols only -- no ST,
    tradability, exit or Source claim.  Complete/type/digest here are data
    checks, not Source authorization; main owns producer filtering, Source
    currentness, approval, persistence and adoption.
    """
    if type(source_directory) is not AshareDirectory:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_DIRECTORY_TYPE",
            "source_directory must be the original AshareDirectory instance",
        )
    if source_directory.schema not in {DIRECTORY_SCHEMA, FOUR_BOARD_SCHEMA}:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_DIRECTORY_TYPE",
            f"directory schema={source_directory.schema!r} is not a known original "
            "directory schema",
        )
    known = _require_known_at(known_at)
    _require_id(base_id, "base_id")
    _require_id(current_id, "current_id")
    current = _require_current_symbols(current_symbols)
    if (
        type(minimum_listing_calendar_months) is not int
        or not _MINIMUM_LISTING_CALENDAR_MONTHS
        <= minimum_listing_calendar_months
        <= _MAXIMUM_LISTING_CALENDAR_MONTHS
    ):
        raise DailyScopeVersionError(
            "DAILY_SCOPE_LISTING_MONTHS_INVALID",
            f"minimum_listing_calendar_months="
            f"{minimum_listing_calendar_months!r} must be an int in "
            f"{_MINIMUM_LISTING_CALENDAR_MONTHS}..{_MAXIMUM_LISTING_CALENDAR_MONTHS}",
        )
    eligibility = _canonical_date(eligibility_day)
    if eligibility is None:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_ELIGIBILITY_DAY_INVALID",
            f"eligibility_day={eligibility_day!r} is not a canonical real "
            "YYYY-MM-DD date",
        )
    china_day = known.astimezone(_CHINA_TZ).date()
    if eligibility < china_day:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_ELIGIBILITY_DAY_PAST",
            f"eligibility_day={eligibility_day!r} is before the current China date "
            f"{china_day.isoformat()}; the original calendar/target selection "
            "stays with main",
        )
    if source_directory.complete is not True:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_DIRECTORY_INCOMPLETE",
            f"directory complete={source_directory.complete!r} is not True; "
            "partial membership is unknown/wait",
        )
    observed = _parse_aware_text(
        source_directory.observed_at,
        code="DAILY_SCOPE_DIRECTORY_OBSERVED_AT_INVALID",
        field_name="observed_at",
    )
    if observed > known:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_DIRECTORY_OBSERVED_AFTER_KNOWN",
            f"observed_at={source_directory.observed_at!r} is after known_at; "
            "future observation is refused",
        )
    rows = source_directory.rows
    if type(rows) is not tuple:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_DIRECTORY_ROWS_INVALID", "field 'rows' must be a tuple",
        )
    if not rows or len(rows) > MAX_SYMBOLS:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_DIRECTORY_ROWS_INVALID",
            f"row count {len(rows)} must be within 1..{MAX_SYMBOLS}",
        )
    symbols_seen: set[str] = set()
    instruments_seen: set[str] = set()
    for index, row in enumerate(rows):
        if type(row) is not CatalogRow:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_DIRECTORY_ROWS_INVALID",
                f"rows[{index}] is not the original CatalogRow type",
            )
        symbol = row.symbol
        if type(symbol) is not str or _SYMBOL_TEXT.fullmatch(symbol) is None:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_DIRECTORY_ROWS_INVALID",
                f"rows[{index}].symbol={symbol!r} is not a canonical external symbol",
            )
        suffix = symbol[-2:]
        code = symbol[:6]
        if row.code != code:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_DIRECTORY_ROWS_INVALID",
                f"rows[{index}].code={row.code!r} does not match symbol {symbol!r}",
            )
        expected_instrument = f"CN.{suffix}.{code}"
        if row.instrument_id != expected_instrument:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_DIRECTORY_ROWS_INVALID",
                f"rows[{index}].instrument_id={row.instrument_id!r} does not match "
                f"{expected_instrument!r}",
            )
        board = row.board
        board_ok = (
            type(board) is str and bool(board)
            and (
                board.startswith("SH_") if suffix == "SH"
                else board.startswith("SZ_") if suffix == "SZ"
                else board.startswith("BSE") or board.startswith("BJ_")
            )
        )
        if not board_ok:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_DIRECTORY_ROWS_INVALID",
                f"rows[{index}].board={board!r} is inconsistent with symbol "
                f"{symbol!r}",
            )
        if symbol in symbols_seen:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_DIRECTORY_ROWS_INVALID",
                f"duplicate symbol {symbol!r} in the directory",
            )
        if row.instrument_id in instruments_seen:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_DIRECTORY_ROWS_INVALID",
                f"duplicate instrument {row.instrument_id!r} in the directory",
            )
        symbols_seen.add(symbol)
        instruments_seen.add(row.instrument_id)
        listing = row.listing_date
        if listing is None or type(listing) is not str or not listing:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_LISTING_DATE_UNKNOWN",
                f"row {symbol}: field 'listing_date' is missing/unknown, so "
                "eligibility cannot be decided; refused, never inferred",
            )
        if _canonical_date(listing) is None:
            raise DailyScopeVersionError(
                "DAILY_SCOPE_LISTING_DATE_INVALID",
                f"row {symbol}: field 'listing_date'={listing!r} is not a "
                "canonical real date",
            )
    if (
        type(source_directory.eligible_count) is not int
        or source_directory.eligible_count != len(rows)
    ):
        raise DailyScopeVersionError(
            "DAILY_SCOPE_DIRECTORY_INCOMPLETE",
            f"eligible_count={source_directory.eligible_count!r} does not match "
            f"len(rows)={len(rows)}",
        )
    if (
        type(source_directory.reported_total) is not int
        or source_directory.reported_total < len(rows)
        or type(source_directory.retrieved_count) is not int
        or source_directory.retrieved_count < len(rows)
    ):
        raise DailyScopeVersionError(
            "DAILY_SCOPE_DIRECTORY_INCOMPLETE",
            f"reported_total={source_directory.reported_total!r} / "
            f"retrieved_count={source_directory.retrieved_count!r} cannot cover "
            f"{len(rows)} rows",
        )
    provider_id = source_directory.provider_id
    if type(provider_id) is not str or not provider_id.strip():
        raise DailyScopeVersionError(
            "DAILY_SCOPE_SOURCE_METADATA_MISSING",
            "field 'provider_id' on the original directory is empty, so the "
            "source provider id cannot be recorded",
        )
    _require_directory_digest(source_directory, minimum_listing_calendar_months, eligibility_day)
    try:
        eligible, _excluded = _age_filter(
            rows,
            cutoff=eligibility,
            observed_day=eligibility,
            minimum_calendar_months=minimum_listing_calendar_months,
        )
    except FourBoardDirectoryError as exc:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_LISTING_DATE_INVALID", str(exc),
        ) from exc
    if not eligible:
        raise DailyScopeVersionError(
            "DAILY_SCOPE_ELIGIBLE_EMPTY",
            f"0 of {len(rows)} source rows reach "
            f"{minimum_listing_calendar_months} calendar months at "
            f"{eligibility_day}; refusing without deactivating anything",
        )
    items = tuple(sorted(row.symbol for row in eligible))
    if set(items) == set(current):
        # Semantic no-change, reached only after full input and source
        # metadata validation; the original tuple/id stays untouched.
        return None
    payload = {
        "kind": KIND_UNIVERSE,
        "base_id": base_id,
        "current_id": current_id,
        "items": list(items),
        "effective_from": eligibility_day,
        "source_provider_id": provider_id,
        "window_trading_days": None,
        "minimum_listing_calendar_months": minimum_listing_calendar_months,
    }
    return DailyScopeVersionProposal(
        kind=KIND_UNIVERSE,
        base_id=base_id,
        current_id=current_id,
        version_id=_version_id(payload),
        items=items,
        effective_from=eligibility_day,
        source_provider_id=provider_id,
        source_digest=source_directory.digest,
        source_observed_at=source_directory.observed_at,
        minimum_listing_calendar_months=minimum_listing_calendar_months,
    )


__all__ = [
    "DailyScopeVersionError",
    "DailyScopeVersionProposal",
    "KIND_CALENDAR",
    "KIND_UNIVERSE",
    "PROPOSAL_SCHEMA",
    "plan_daily_calendar_version",
    "plan_daily_universe_version",
]
