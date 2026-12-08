"""Current four-board A-share directory using existing source owners.

Shanghai/Shenzhen membership prefers the original exchange directory. Beijing
membership uses an explicitly supplied official BSE or Eastmoney directory
owner, or the profile-configured TuShare stock_basic owner. The legacy TuShare
path can fall back to that provider for all three exchanges; the credential-free
composition requires its original official Shanghai/Shenzhen partitions.
This provider exposes current membership only, never historical point-in-time
status or trading/model authority.
"""

from __future__ import annotations

from calendar import monthrange
from collections import Counter
from contextlib import contextmanager, nullcontext
from datetime import date, datetime, timezone
import hashlib
import json
import re
import secrets
import threading
from typing import Any, Callable, Mapping
from zoneinfo import ZoneInfo

from aq_next.data.eastmoney_catalog import (
    MAX_SYMBOLS,
    AshareDirectory,
    CatalogRow,
    DirectoryPartition,
)
from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.official_bse_directory import (
    COMPOSITE_SOURCE_CLAIM as OFFICIAL_BSE_SOURCE_CLAIM,
    PROVIDER_ID as OFFICIAL_BSE_PARTITION_PROVIDER_ID,
    OfficialBseDirectoryError,
    OfficialBseDirectoryProvider,
    OfficialBseDirectorySnapshot,
)


PROVIDER_ID = "COMPOSITE_OFFICIAL_TUSHARE_FOUR_BOARD_DIRECTORY"
SOURCE_IDENTITY = "COMPOSITE_OFFICIAL_SH_SZ_TUSHARE_BSE_DIRECTORY/1"
TUSHARE_PROVIDER_ID = "TUSHARE_STOCK_BASIC_FOUR_BOARD_DIRECTORY"
TUSHARE_SOURCE_IDENTITY = "TUSHARE_STOCK_BASIC_FOUR_BOARD_DIRECTORY/1"
FREE_BSE_PROVIDER_ID = "COMPOSITE_OFFICIAL_EASTMONEY_FOUR_BOARD_DIRECTORY"
FREE_BSE_SOURCE_IDENTITY = "COMPOSITE_OFFICIAL_SH_SZ_EASTMONEY_BSE_DIRECTORY/1"
OFFICIAL_BSE_PROVIDER_ID = "COMPOSITE_OFFICIAL_BSE_FOUR_BOARD_DIRECTORY"
OFFICIAL_BSE_SOURCE_IDENTITY = "COMPOSITE_OFFICIAL_SH_SZ_BSE_DIRECTORY/1"
SCHEMA = "AQN-CN-A-FOUR-BOARD-DIRECTORY/1"
MARKET = "CN_A_FOUR_BOARD"
DEFAULT_MINIMUM_LISTING_YEARS = 1
MAX_MINIMUM_LISTING_YEARS = 20
TUSHARE_EXCHANGES = ("SSE", "SZSE", "BSE")
_EXCHANGE_SUFFIX = {"SSE": "SH", "SZSE": "SZ", "BSE": "BJ"}
_DATE_TEXT = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")


class FourBoardDirectoryError(RuntimeError):
    """Stable, non-secret error for the current directory provider."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def _utc_iso(value: Any) -> str:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise FourBoardDirectoryError("DIRECTORY_CLOCK_INVALID")
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace(
        "+00:00", "Z",
    )


def _parse_observed(value: Any) -> datetime:
    if type(value) is not str:
        raise FourBoardDirectoryError("DIRECTORY_SOURCE_TIME_INVALID")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise FourBoardDirectoryError("DIRECTORY_SOURCE_TIME_INVALID") from None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise FourBoardDirectoryError("DIRECTORY_SOURCE_TIME_INVALID")
    return parsed


def _calendar_years_before(value: date, years: int) -> date:
    year = value.year - years
    day = value.day
    while day > 28:
        try:
            return date(year, value.month, day)
        except ValueError:
            day -= 1
    return date(year, value.month, day)


def _canonical_bytes(value: Any) -> bytes:
    try:
        return json.dumps(
            value, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise FourBoardDirectoryError("DIRECTORY_RECORD_INVALID") from exc


def _board_for_tushare_row(exchange: str, market: Any) -> tuple[str | None, str | None]:
    if market == "CDR":
        return None, "NON_TARGET_SECURITY"
    if exchange == "BSE":
        # The exchange field is the source's explicit BSE partition. Its
        # output-field value list does not consistently enumerate BSE's market
        # category, so the six-digit .BJ identity is validated separately.
        return "BSE_MAIN", None
    if exchange == "SSE":
        if market == "主板":
            return "SH_MAIN", None
        if market == "科创板":
            return "SH_STAR", None
        return None, "SECURITY_TYPE_UNVERIFIED"
    if exchange == "SZSE":
        if market == "主板":
            return "SZ_MAIN", None
        if market == "创业板":
            return "SZ_CHINEXT", None
        return None, "SECURITY_TYPE_UNVERIFIED"
    return None, "SECURITY_TYPE_UNVERIFIED"


def _catalog_row(value: Mapping[str, Any], exchange: str) -> tuple[CatalogRow | None, str | None]:
    code = value.get("symbol")
    suffix = _EXCHANGE_SUFFIX[exchange]
    if (
        value.get("exchange") != exchange
        or value.get("list_status") != "L"
        or type(code) is not str
        or re.fullmatch(r"[0-9]{6}", code) is None
        or value.get("ts_code") != f"{code}.{suffix}"
    ):
        raise FourBoardDirectoryError("DIRECTORY_TUSHARE_RESPONSE_INVALID")
    name = value.get("name")
    if type(name) is not str or not name.strip() or len(name.strip()) > 80:
        raise FourBoardDirectoryError("DIRECTORY_TUSHARE_RESPONSE_INVALID")
    listing_value = value.get("list_date")
    if type(listing_value) is not str or re.fullmatch(r"[0-9]{8}", listing_value) is None:
        raise FourBoardDirectoryError("DIRECTORY_TUSHARE_RESPONSE_INVALID")
    try:
        listing_date = datetime.strptime(listing_value, "%Y%m%d").date().isoformat()
    except ValueError:
        raise FourBoardDirectoryError("DIRECTORY_TUSHARE_RESPONSE_INVALID") from None
    board, exclusion = _board_for_tushare_row(exchange, value.get("market"))
    if exclusion is not None:
        return None, exclusion
    return CatalogRow(
        code=code,
        symbol=f"{code}.{suffix}",
        instrument_id=f"CN.{suffix}.{code}",
        name=name.strip(),
        board=board or "",
        last_price=None,
        turnover=None,
        source_as_of=None,
        listing_date=listing_date,
        product_status="L",
    ), None


def _official_partition_for_row(row: CatalogRow) -> str:
    if row.board == "SH_MAIN":
        return "SH_MAIN_A"
    if row.board == "SH_STAR":
        return "SH_STAR_A"
    if row.board in {"SZ_MAIN", "SZ_CHINEXT"}:
        return "SZ_A"
    raise FourBoardDirectoryError("DIRECTORY_PRIMARY_ROW_INVALID")


def _age_filter(
    rows: tuple[CatalogRow, ...] | list[CatalogRow], *, cutoff: date,
    observed_day: date | None = None, minimum_calendar_months: int | None = None,
) -> tuple[list[CatalogRow], int]:
    eligible: list[CatalogRow] = []
    excluded = 0
    for row in rows:
        if type(row) is not CatalogRow or type(row.listing_date) is not str or not _DATE_TEXT.fullmatch(row.listing_date):
            raise FourBoardDirectoryError("DIRECTORY_LISTING_DATE_INVALID")
        try:
            listed = date.fromisoformat(row.listing_date)
        except ValueError:
            raise FourBoardDirectoryError("DIRECTORY_LISTING_DATE_INVALID") from None
        if minimum_calendar_months is None:
            mature = listed <= cutoff
        else:
            # Compare the forward anniversary, not a reverse cutoff: a Feb 29
            # listing reaches 12 months on Feb 28 of a non-leap year.
            month_index = listed.year * 12 + listed.month - 1 + minimum_calendar_months
            year, month_zero = divmod(month_index, 12)
            month = month_zero + 1
            mature = (
                observed_day is not None and year <= 9999
                and date(year, month, min(listed.day, monthrange(year, month)[1]))
                <= observed_day
            )
        if mature:
            eligible.append(row)
        else:
            excluded += 1
    return eligible, excluded


class FourBoardDirectoryProvider:
    """Build a current four-board directory with source-partition provenance.

    ``settings`` must be the exact account-bound DataSourceSettings owner. Its
    existing ProtectedStore binding supplies the TuShare token only during a
    read; credentials are never accepted as constructor arguments or returned.
    The official provider is used for Shanghai/Shenzhen first. TuShare supplies
    Beijing and is the full-directory fallback when the original source fails.
    An explicit ``bse_provider`` selects the credential-free composition with
    its own source identity, without a TuShare fallback or credential read.
    Explicit ``minimum_listing_calendar_months`` (1..120) takes precedence over
    the legacy years filter. Omission preserves legacy filtering and digests.
    Month anniversaries include their maturity day and clamp to month end.
    """

    def __init__(
        self,
        *,
        settings: DataSourceSettings,
        official_provider: object | None = None,
        bse_provider: object | None = None,
        minimum_listing_years: int = DEFAULT_MINIMUM_LISTING_YEARS,
        minimum_listing_calendar_months: int | None = None,
        adapter_factory: Callable[[str, Mapping[str, Any], Mapping[str, Any]], Any] | None = None,
        clock: Callable[[], datetime] | None = None,
        listing_age_reference_day: date | None = None,
    ) -> None:
        if type(settings) is not DataSourceSettings:
            raise FourBoardDirectoryError("DIRECTORY_TUSHARE_SETTINGS_REQUIRED")
        if (
            type(minimum_listing_years) is not int
            or not 0 <= minimum_listing_years <= MAX_MINIMUM_LISTING_YEARS
        ):
            raise FourBoardDirectoryError("DIRECTORY_LISTING_AGE_INVALID")
        if minimum_listing_calendar_months is not None and (
            type(minimum_listing_calendar_months) is not int
            or not 1 <= minimum_listing_calendar_months <= 120
        ):
            raise FourBoardDirectoryError("DIRECTORY_LISTING_AGE_INVALID")
        if listing_age_reference_day is not None:
            if type(listing_age_reference_day) is not date:
                raise FourBoardDirectoryError("DIRECTORY_LISTING_AGE_INVALID")
            if minimum_listing_calendar_months is None:
                raise FourBoardDirectoryError("DIRECTORY_LISTING_AGE_INVALID")
        if adapter_factory is not None and not callable(adapter_factory):
            raise FourBoardDirectoryError("DIRECTORY_TUSHARE_ADAPTER_FACTORY_INVALID")
        self._settings = settings
        self._official_provider = official_provider
        self._bse_provider = bse_provider
        self._bse_provider_issued = bse_provider
        self._bse_provider_binding = (
            self._current_bse_binding() if bse_provider is not None else None
        )
        self._minimum_listing_years = minimum_listing_years
        self._minimum_listing_calendar_months = minimum_listing_calendar_months
        self._listing_age_reference_day = listing_age_reference_day
        self._adapter_factory = adapter_factory
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._config6_lock = threading.RLock()
        self._config6_owner_nonce = secrets.token_hex(32)
        self._config6_generation = 1
        self._config6_directory: AshareDirectory | None = None
        self._config6_bse_snapshot = None
        self._config6_failure_code: str | None = "DIRECTORY_SOURCE_UNAVAILABLE"
        self._config6_pin_depth: dict[int, int] = {}
        self._config6_mutation_depth: dict[int, int] = {}

    def _listing_age_digest_fields(self) -> dict[str, Any]:
        if self._minimum_listing_calendar_months is None:
            # Do not alter legacy caller digests merely by adding this option.
            return {"minimum_listing_years": self._minimum_listing_years}
        fields = {
            "minimum_listing_calendar_months": self._minimum_listing_calendar_months,
            "listing_age_basis": "CALENDAR_MONTHS",
            "listing_age_clamp": "CLAMP_TO_LAST_DAY_OF_MONTH",
        }
        if self._listing_age_reference_day is not None:
            fields["listing_age_reference_day"] = (
                self._listing_age_reference_day.isoformat()
            )
        return fields

    def fetch_directory(self) -> AshareDirectory:
        lease_scope = (
            self._settings._profile_lease.operation()
            if self._bse_provider_issued is not None else nullcontext()
        )
        with lease_scope, self._config6_mutation_scope():
            try:
                if self._bse_provider is not self._bse_provider_issued:
                    raise FourBoardDirectoryError("DIRECTORY_BSE_OWNER_CHANGED")
                if self._bse_provider_issued is not None and (
                    self._current_bse_binding() != self._bse_provider_binding
                ):
                    raise FourBoardDirectoryError("DIRECTORY_BSE_OWNER_CHANGED")
                bse = None
                observed_at = _utc_iso(self._clock())
                observed_day = _parse_observed(observed_at).astimezone(
                    ZoneInfo("Asia/Shanghai"),
                ).date()
                listing_cutoff = _calendar_years_before(
                    observed_day, self._minimum_listing_years,
                )
                official = self._fetch_official_primary()
                if self._bse_provider is not None:
                    if official is None:
                        raise FourBoardDirectoryError("DIRECTORY_PRIMARY_SOURCE_UNAVAILABLE")
                    bse = self._fetch_current_bse()
                    completed_at = _utc_iso(self._clock())
                    completed_day = _parse_observed(completed_at).astimezone(
                        ZoneInfo("Asia/Shanghai"),
                    ).date()
                    directory = self._assemble(
                        official=official, tushare={},
                        observed_at=completed_at,
                        listing_cutoff=_calendar_years_before(
                            completed_day, self._minimum_listing_years,
                        ), fallback=False,
                        bse=bse,
                    )
                elif official is not None:
                    fetched = self._fetch_tushare_partitions(("BSE",))
                    directory = self._assemble(
                        official=official,
                        tushare=fetched,
                        observed_at=observed_at,
                        listing_cutoff=listing_cutoff,
                        fallback=False,
                    )
                else:
                    fetched = self._fetch_tushare_partitions(TUSHARE_EXCHANGES)
                    directory = self._assemble(
                        official=None,
                        tushare=fetched,
                        observed_at=observed_at,
                        listing_cutoff=listing_cutoff,
                        fallback=True,
                    )
                if type(directory) is not AshareDirectory:
                    raise FourBoardDirectoryError("DIRECTORY_COMPOSITE_INCOMPLETE")
            except BaseException as exc:
                self._config6_directory = None
                self._config6_bse_snapshot = None
                code = getattr(exc, "code", None)
                self._config6_failure_code = (
                    code if type(code) is str and code.startswith("DIRECTORY_")
                    else "DIRECTORY_SOURCE_UNAVAILABLE"
                )
                self._config6_generation += 1
                raise
            self._config6_directory = directory
            self._config6_bse_snapshot = bse
            self._config6_failure_code = None
            self._config6_generation += 1
            return directory

    @contextmanager
    def _config6_mutation_scope(self):
        thread_id = threading.get_ident()
        self._config6_lock.acquire()
        if self._config6_pin_depth.get(thread_id, 0):
            self._config6_lock.release()
            raise FourBoardDirectoryError("DIRECTORY_OWNER_MUTATION_PINNED")
        self._config6_mutation_depth[thread_id] = (
            self._config6_mutation_depth.get(thread_id, 0) + 1
        )
        try:
            yield None
        finally:
            remaining = self._config6_mutation_depth.get(thread_id, 0) - 1
            if remaining:
                self._config6_mutation_depth[thread_id] = remaining
            else:
                self._config6_mutation_depth.pop(thread_id, None)
            self._config6_lock.release()

    def _config6_snapshot_locked(self) -> tuple[str, int, str, bool, str | None]:
        directory = self._config6_directory
        blocker = self._config6_failure_code
        bse_current = None
        if self._bse_provider is not self._bse_provider_issued:
            bse_current = False
            directory = None
            blocker = "DIRECTORY_BSE_OWNER_CHANGED"
        elif self._bse_provider is not None:
            try:
                bse_current = (
                    self._current_bse_binding() == self._bse_provider_binding
                )
            except Exception:
                bse_current = False
            if not bse_current:
                directory = None
                blocker = "DIRECTORY_BSE_OWNER_CHANGED"
        directory_digest: str | None = None
        metadata: dict[str, Any] | None = None
        coverage: list[dict[str, Any]] = []
        ready = False
        if directory is not None:
            try:
                partitions = directory.partitions
                if type(directory) is not AshareDirectory:
                    blocker = "DIRECTORY_RECORD_INVALID"
                elif (
                    directory.schema != SCHEMA
                    or directory.market != MARKET
                    or directory.source_as_of is not None
                    or directory.complete is not True
                    or type(directory.rows) is not tuple
                    or not directory.rows
                    or len(directory.rows) > MAX_SYMBOLS
                    or any(type(row) is not CatalogRow for row in directory.rows)
                    or tuple(row.symbol for row in directory.rows)
                    != tuple(sorted({row.symbol for row in directory.rows}))
                    or type(partitions) is not tuple
                    or any(type(item) is not DirectoryPartition for item in partitions)
                    or directory.reported_total != directory.retrieved_count
                    or directory.eligible_count != len(directory.rows)
                    or sum(item.retrieved_count for item in partitions)
                    != directory.retrieved_count
                    or sum(item.eligible_count for item in partitions)
                    != len(directory.rows)
                    or any(
                        item.retrieved_count
                        != item.eligible_count + item.excluded_count
                        for item in partitions
                    )
                ):
                    blocker = "DIRECTORY_INCOMPLETE"
                else:
                    if directory.provider_id in {PROVIDER_ID, FREE_BSE_PROVIDER_ID, OFFICIAL_BSE_PROVIDER_ID}:
                        expected_ids = ("BSE_A", "SH_MAIN_A", "SH_STAR_A", "SZ_A")
                        if directory.provider_id == OFFICIAL_BSE_PROVIDER_ID:
                            bse_provider_id = OFFICIAL_BSE_PARTITION_PROVIDER_ID
                            expected_source = OFFICIAL_BSE_SOURCE_IDENTITY
                            if type(self._config6_bse_snapshot) is not OfficialBseDirectorySnapshot:
                                raise FourBoardDirectoryError("DIRECTORY_BSE_RECORD_INVALID")
                        elif directory.provider_id == FREE_BSE_PROVIDER_ID:
                            from aq_next.data.eastmoney_bse_directory import (
                                BseDirectorySnapshot,
                                PROVIDER_ID as bse_provider_id,
                            )
                            expected_source = FREE_BSE_SOURCE_IDENTITY
                            if type(self._config6_bse_snapshot) is not BseDirectorySnapshot:
                                raise FourBoardDirectoryError("DIRECTORY_BSE_RECORD_INVALID")
                        else:
                            bse_provider_id = "TUSHARE"
                            expected_source = SOURCE_IDENTITY
                        identity_valid = (
                            directory.source_identity == expected_source
                            and (
                                directory.provider_id in {FREE_BSE_PROVIDER_ID, OFFICIAL_BSE_PROVIDER_ID}
                            ) == (self._bse_provider_issued is not None)
                            and directory.cross_source_reconciliation
                            == "DISJOINT_EXCHANGE_PARTITIONS"
                            and {item.partition_id for item in partitions}
                            == set(expected_ids)
                            and all(
                                item.provider_id == bse_provider_id
                                if item.partition_id == "BSE_A"
                                else item.provider_id == "OFFICIAL_SH_SZ_EXCHANGE_DIRECTORY"
                                for item in partitions
                            )
                        )
                    elif directory.provider_id == TUSHARE_PROVIDER_ID:
                        expected_ids = ("BSE_A", "SSE_A", "SZSE_A")
                        identity_valid = (
                            directory.source_identity == TUSHARE_SOURCE_IDENTITY
                            and self._bse_provider_issued is None
                            and directory.cross_source_reconciliation
                            == "SINGLE_PROVIDER_ALL_EXCHANGES"
                            and {item.partition_id for item in partitions}
                            == set(expected_ids)
                            and all(item.provider_id == "TUSHARE" for item in partitions)
                        )
                    else:
                        identity_valid = False
                    if not identity_valid:
                        blocker = "DIRECTORY_SOURCE_IDENTITY_UNSUPPORTED"
                    else:
                        expected_digest = hashlib.sha256(_canonical_bytes({
                            "schema": SCHEMA,
                            "provider_id": directory.provider_id,
                            "source_identity": directory.source_identity,
                            "market": MARKET,
                            "observed_at": directory.observed_at,
                            **self._listing_age_digest_fields(),
                            "rows": [row.record() for row in directory.rows],
                            "partitions": [item.record() for item in partitions],
                        })).hexdigest()
                        if directory.digest != expected_digest:
                            blocker = "DIRECTORY_RECORD_INVALID"
                        else:
                            directory_digest = directory.digest
                            record = directory.record()
                            metadata = {
                                key: value for key, value in record.items()
                                if key not in {"rows", "partitions"}
                            }
                            coverage = [item.record() for item in partitions]
                            blocker = None
                            ready = True
            except (AttributeError, TypeError, ValueError, FourBoardDirectoryError):
                blocker = "DIRECTORY_RECORD_INVALID"
        source_digest = hashlib.sha256(_canonical_bytes({
            "owner_instance_nonce": self._config6_owner_nonce,
            "owner_generation": self._config6_generation,
            "directory_digest": directory_digest,
            "directory_metadata": metadata,
            "coverage": coverage,
            "blocker": blocker,
            **({
                "bse_owner_identity": id(self._bse_provider),
                "bse_owner_current": bse_current,
                "bse_snapshot_digest": getattr(self._config6_bse_snapshot, "digest", None),
            } if self._bse_provider_issued is not None or self._bse_provider is not None else {}),
        })).hexdigest()
        return (
            self._config6_owner_nonce, self._config6_generation,
            source_digest, ready, blocker,
        )

    @contextmanager
    def _config6_read_scope(self):
        with self._config6_lock:
            if self._config6_mutation_depth.get(threading.get_ident(), 0):
                raise FourBoardDirectoryError("DIRECTORY_OWNER_MUTATION_ACTIVE")
            yield self._config6_snapshot_locked()

    @contextmanager
    def _config6_pin_scope(self):
        thread_id = threading.get_ident()
        with self._config6_lock:
            if self._config6_mutation_depth.get(thread_id, 0):
                raise FourBoardDirectoryError("DIRECTORY_OWNER_MUTATION_ACTIVE")
            self._config6_pin_depth[thread_id] = (
                self._config6_pin_depth.get(thread_id, 0) + 1
            )
            try:
                snapshot = self._config6_snapshot_locked()
                try:
                    yield snapshot
                finally:
                    if self._config6_snapshot_locked() != snapshot:
                        raise FourBoardDirectoryError(
                            "DIRECTORY_OWNER_GENERATION_STALE",
                        )
            finally:
                remaining = self._config6_pin_depth.get(thread_id, 0) - 1
                if remaining:
                    self._config6_pin_depth[thread_id] = remaining
                else:
                    self._config6_pin_depth.pop(thread_id, None)

    def _current_bse_binding(self):
        from aq_next.data.eastmoney_bse_directory import (
            EastmoneyBseDirectoryProvider,
        )

        provider = self._bse_provider
        if provider is not self._bse_provider_issued:
            raise FourBoardDirectoryError("DIRECTORY_BSE_OWNER_CHANGED")
        if type(provider) not in (EastmoneyBseDirectoryProvider, OfficialBseDirectoryProvider):
            raise FourBoardDirectoryError("DIRECTORY_BSE_OWNER_UNSUPPORTED")
        return provider.binding_snapshot()

    def _fetch_current_bse(self):
        from aq_next.data.eastmoney_bse_directory import (
            BseDirectorySnapshot,
            EastmoneyBseDirectoryError,
            PROVIDER_ID as bse_provider_id,
        )

        if self._current_bse_binding() != self._bse_provider_binding:
            raise FourBoardDirectoryError("DIRECTORY_BSE_OWNER_CHANGED")
        snapshot_type = BseDirectorySnapshot
        if type(self._bse_provider) is OfficialBseDirectoryProvider:
            snapshot_type = OfficialBseDirectorySnapshot
            bse_provider_id = OFFICIAL_BSE_PARTITION_PROVIDER_ID
        try:
            value = self._bse_provider.fetch_directory()
        except (EastmoneyBseDirectoryError, OfficialBseDirectoryError) as exc:
            code = (
                "DIRECTORY_BSE_" + exc.code.upper()
                if type(exc.code) is str and re.fullmatch(r"[A-Za-z0-9_]{1,80}", exc.code)
                else "DIRECTORY_BSE_SOURCE_UNAVAILABLE"
            )
            raise FourBoardDirectoryError(code) from None
        if self._current_bse_binding() != self._bse_provider_binding:
            raise FourBoardDirectoryError("DIRECTORY_BSE_OWNER_CHANGED")
        if type(value) is not snapshot_type:
            raise FourBoardDirectoryError("DIRECTORY_BSE_RECORD_INVALID")
        rows, partition = value.rows, value.partition
        if (
            type(rows) is not tuple or not rows or len(rows) > MAX_SYMBOLS
            or type(partition) is not DirectoryPartition
            or partition.partition_id != "BSE_A"
            or partition.provider_id != bse_provider_id
            or partition.domain != "CURRENT_LISTED_SECURITIES"
            or partition.reported_total != len(rows)
            or partition.retrieved_count != len(rows)
            or partition.eligible_count != len(rows)
            or partition.excluded_count != 0
            or partition.exclusion_reasons != ()
            or any(
                type(row) is not CatalogRow or row.board != "BSE_MAIN"
                or row.symbol != f"{row.code}.BJ"
                or row.instrument_id != f"CN.BJ.{row.code}"
                or row.product_status != "L"
                or row.last_price is not None or row.turnover is not None
                or row.source_as_of is not None
                for row in rows
            )
            or tuple(row.symbol for row in rows)
            != tuple(sorted({row.symbol for row in rows}))
        ):
            raise FourBoardDirectoryError("DIRECTORY_BSE_RECORD_INVALID")
        return value

    def _fetch_official_primary(self) -> AshareDirectory | None:
        provider = self._official_provider
        if provider is None:
            return None
        try:
            from aq_next.data.official_ashare_directory import (
                PARTITION_IDS,
                PROVIDER_ID as OFFICIAL_PROVIDER_ID,
                MARKET as OFFICIAL_MARKET,
                SCHEMA as OFFICIAL_SCHEMA,
                SOURCE_IDENTITY as OFFICIAL_SOURCE_IDENTITY,
                OfficialAshareDirectoryProvider,
            )

            if type(provider) is not OfficialAshareDirectoryProvider:
                return None
            value = provider.fetch_directory()
            if (
                type(value) is not AshareDirectory
                or value.schema != OFFICIAL_SCHEMA
                or value.provider_id != OFFICIAL_PROVIDER_ID
                or value.source_identity != OFFICIAL_SOURCE_IDENTITY
                or value.market != OFFICIAL_MARKET
                or value.complete is not True
                or value.source_as_of is not None
                or not value.rows
                or type(value.partitions) is not tuple
                or tuple(partition.partition_id for partition in value.partitions) != PARTITION_IDS
                or value.reported_total != value.retrieved_count
                or value.eligible_count != len(value.rows)
                or sum(partition.retrieved_count for partition in value.partitions)
                != value.retrieved_count
                or sum(partition.eligible_count for partition in value.partitions)
                != len(value.rows)
                or any(
                    partition.retrieved_count
                    != partition.eligible_count + partition.excluded_count
                    for partition in value.partitions
                )
            ):
                return None
            return value
        except Exception:
            # A failed primary does not become a synthetic empty directory;
            # the configured Tushare source is attempted as a whole-market fallback.
            return None

    def _fetch_tushare_partitions(
        self, exchanges: tuple[str, ...],
    ) -> dict[str, tuple[list[dict[str, Any]], DirectoryPartition]]:
        from aq_next.data.configured_history import (
            ConfiguredHistoryError,
            _default_adapter_factory,
            _load_binding,
        )
        from aq_next.data.tushare_history import (
            MAX_ROWS_PER_REQUEST,
            PROVIDER_ID as TUSHARE_PROVIDER_ID_VALUE,
            STOCK_BASIC_CONTRACT_ID,
            STOCK_BASIC_FIELDS,
            TushareHistoryError,
        )

        try:
            config, credentials = _load_binding("TUSHARE", self._settings)
            factory = self._adapter_factory or _default_adapter_factory
            adapter = factory("TUSHARE", config, credentials)
        except (ConfiguredHistoryError, TushareHistoryError) as exc:
            raise FourBoardDirectoryError(
                "DIRECTORY_" + getattr(exc, "code", "TUSHARE_CONFIGURATION_UNAVAILABLE"),
            ) from None
        except Exception:
            raise FourBoardDirectoryError("DIRECTORY_TUSHARE_CONFIGURATION_UNAVAILABLE") from None

        fetch = getattr(adapter, "fetch_stock_basic", None)
        if not callable(fetch):
            raise FourBoardDirectoryError("DIRECTORY_TUSHARE_ADAPTER_UNAVAILABLE")
        result: dict[str, tuple[list[dict[str, Any]], DirectoryPartition]] = {}
        for exchange in exchanges:
            try:
                response = fetch(exchange=exchange, list_status="L")
            except TushareHistoryError as exc:
                raise FourBoardDirectoryError("DIRECTORY_" + exc.code) from None
            except Exception:
                raise FourBoardDirectoryError("DIRECTORY_TUSHARE_REQUEST_FAILED") from None
            if type(response) is not dict or set(response) != {"rows", "source", "missing"}:
                raise FourBoardDirectoryError("DIRECTORY_TUSHARE_RESPONSE_INVALID")
            rows, source = response.get("rows"), response.get("source")
            if (
                type(rows) is not list
                or not rows
                or type(source) is not dict
                or response.get("missing") != []
                or source.get("provider_id") != TUSHARE_PROVIDER_ID_VALUE
                or source.get("api_name") != "stock_basic"
                or source.get("provider_contract_id") != STOCK_BASIC_CONTRACT_ID
                or source.get("exchange") != exchange
                or source.get("list_status") != "L"
                or source.get("fields") != list(STOCK_BASIC_FIELDS)
                or source.get("pagination") != "NONE; EXCHANGE_PARTITIONED; EXACT_LIMIT_IS_INCOMPLETE"
                or source.get("row_count") != len(rows)
                or source.get("row_limit_per_request") != MAX_ROWS_PER_REQUEST
                or source.get("point_in_time_claim") is not False
                or source.get("paper_data_eligible") is not False
                or source.get("execution_authority") is not False
                or len(rows) >= MAX_ROWS_PER_REQUEST
            ):
                raise FourBoardDirectoryError("DIRECTORY_TUSHARE_RESPONSE_INVALID")
            observed = _parse_observed(source.get("retrieved_at"))
            canonical_rows: list[dict[str, Any]] = []
            seen: set[str] = set()
            for row in rows:
                if not isinstance(row, Mapping):
                    raise FourBoardDirectoryError("DIRECTORY_TUSHARE_RESPONSE_INVALID")
                canonical = dict(row)
                item, exclusion = _catalog_row(canonical, exchange)
                if exclusion == "SECURITY_TYPE_UNVERIFIED":
                    raise FourBoardDirectoryError(
                        "DIRECTORY_TUSHARE_SECURITY_CLASSIFICATION_UNVERIFIED",
                    )
                code = canonical.get("symbol")
                if type(code) is not str or code in seen:
                    raise FourBoardDirectoryError("DIRECTORY_TUSHARE_RESPONSE_INVALID")
                seen.add(code)
                canonical_rows.append({**canonical, "_directory_candidate": item, "_exclusion": exclusion})
            partition_id = exchange + "_A"
            query_identity = (
                f"stock_basic(exchange={exchange},list_status=L;"
                f"fields={','.join(STOCK_BASIC_FIELDS)};pagination=none;cap={MAX_ROWS_PER_REQUEST})"
            )
            partition = DirectoryPartition(
                partition_id=partition_id,
                provider_id="TUSHARE",
                domain="CURRENT_LISTED_SECURITIES",
                query_identity=query_identity,
                observed_at=_utc_iso(observed),
                reported_total=len(canonical_rows),
                retrieved_count=len(canonical_rows),
                eligible_count=0,
                excluded_count=len(canonical_rows),
                exclusion_reasons=(),
                coverage_basis=(
                    "Official stock_basic returns the complete exchange-filtered list in one response "
                    "below the documented 6000-row cap; no page/offset parameter is exposed."
                ),
            )
            result[exchange] = (canonical_rows, partition)
        return result

    def _assemble(
        self,
        *,
        official: AshareDirectory | None,
        tushare: dict[str, tuple[list[dict[str, Any]], DirectoryPartition]],
        observed_at: str,
        listing_cutoff: date,
        fallback: bool,
        bse=None,
    ) -> AshareDirectory:
        observed_day = _parse_observed(observed_at).astimezone(ZoneInfo("Asia/Shanghai")).date()
        if (
            self._listing_age_reference_day is not None
            and self._listing_age_reference_day < observed_day
        ):
            raise FourBoardDirectoryError("DIRECTORY_LISTING_AGE_INVALID")
        age_reference_day = (
            observed_day
            if self._listing_age_reference_day is None
            else self._listing_age_reference_day
        )
        partition_rows: list[tuple[DirectoryPartition, list[CatalogRow], Counter[str]]] = []
        if official is not None:
            official_groups: dict[str, list[CatalogRow]] = {
                partition.partition_id: [] for partition in official.partitions
            }
            for row in official.rows:
                official_groups[_official_partition_for_row(row)].append(row)
            for partition in official.partitions:
                eligible, young_count = _age_filter(
                    official_groups[partition.partition_id], cutoff=listing_cutoff,
                    observed_day=age_reference_day,
                    minimum_calendar_months=self._minimum_listing_calendar_months,
                )
                reasons = Counter(dict(partition.exclusion_reasons))
                if young_count:
                    reasons["IPO_WITHIN_MINIMUM_LISTING_AGE"] += young_count
                partition_rows.append((
                    DirectoryPartition(
                        partition_id=partition.partition_id,
                        provider_id=partition.provider_id,
                        domain=partition.domain,
                        query_identity=partition.query_identity,
                        observed_at=partition.observed_at,
                        reported_total=partition.reported_total,
                        retrieved_count=partition.retrieved_count,
                        eligible_count=len(eligible),
                        excluded_count=partition.excluded_count + young_count,
                        exclusion_reasons=tuple(sorted(reasons.items())),
                        coverage_basis=partition.coverage_basis,
                    ), eligible, reasons,
                ))

        source_partitions = list(tushare.values())
        if bse is not None:
            source_partitions.append((
                [{"_directory_candidate": row, "_exclusion": None} for row in bse.rows],
                bse.partition,
            ))
        for raw_rows, partition in source_partitions:
            eligible_rows: list[CatalogRow] = []
            reasons: Counter[str] = Counter()
            for raw in raw_rows:
                row = raw["_directory_candidate"]
                exclusion = raw["_exclusion"]
                if exclusion is not None:
                    reasons[exclusion] += 1
                    continue
                age_rows, young = _age_filter(
                    [row], cutoff=listing_cutoff, observed_day=age_reference_day,
                    minimum_calendar_months=self._minimum_listing_calendar_months,
                )
                if young:
                    reasons["IPO_WITHIN_MINIMUM_LISTING_AGE"] += 1
                else:
                    eligible_rows.extend(age_rows)
            partition_rows.append((
                DirectoryPartition(
                    partition_id=partition.partition_id,
                    provider_id=partition.provider_id,
                    domain=partition.domain,
                    query_identity=partition.query_identity,
                    observed_at=partition.observed_at,
                    reported_total=partition.reported_total,
                    retrieved_count=partition.retrieved_count,
                    eligible_count=len(eligible_rows),
                    excluded_count=partition.retrieved_count - len(eligible_rows),
                    exclusion_reasons=tuple(sorted(reasons.items())),
                    coverage_basis=partition.coverage_basis,
                ), eligible_rows, reasons,
            ))

        rows = sorted(
            (row for _partition, values, _reasons in partition_rows for row in values),
            key=lambda item: item.symbol,
        )
        symbols = [row.symbol for row in rows]
        if not rows or len(rows) > MAX_SYMBOLS or len(set(symbols)) != len(symbols):
            raise FourBoardDirectoryError("DIRECTORY_COMPOSITE_INCOMPLETE")
        partitions = tuple(
            sorted((item[0] for item in partition_rows), key=lambda value: value.partition_id)
        )
        reported_total = sum(partition.retrieved_count for partition in partitions)
        if sum(partition.eligible_count for partition in partitions) != len(rows):
            raise FourBoardDirectoryError("DIRECTORY_COMPOSITE_INCOMPLETE")
        aggregate_exclusions: Counter[str] = Counter()
        for _partition, _rows, reasons in partition_rows:
            aggregate_exclusions.update(reasons)
        official_bse = bse is not None and type(bse) is OfficialBseDirectorySnapshot
        provider_id = (
            OFFICIAL_BSE_PROVIDER_ID if official_bse else
            FREE_BSE_PROVIDER_ID if bse is not None
            else TUSHARE_PROVIDER_ID if fallback else PROVIDER_ID
        )
        source_identity = (
            OFFICIAL_BSE_SOURCE_IDENTITY if official_bse else
            FREE_BSE_SOURCE_IDENTITY if bse is not None
            else TUSHARE_SOURCE_IDENTITY if fallback else SOURCE_IDENTITY
        )
        cross_source = (
            "SINGLE_PROVIDER_ALL_EXCHANGES" if fallback
            else "DISJOINT_EXCHANGE_PARTITIONS"
        )
        age_note = (
            f"Minimum listing age of {self._minimum_listing_years} calendar years was applied. "
            if self._minimum_listing_calendar_months is None else
            f"Minimum listing age of {self._minimum_listing_calendar_months} calendar months "
            "was applied (listing-date anniversary clamped to the last day of the target month). "
        )
        reference_day_note = (
            (
                "Listing age eligibility used separate reference day "
                f"{self._listing_age_reference_day.isoformat()}; membership and observation "
                "times remain those actually collected. "
            )
            if self._listing_age_reference_day is not None else ""
        )
        coverage_note = (
            (
                "Current listed membership only; no historical point-in-time status claim. "
                if bse is not None else
                "Current list_status=L only; no historical point-in-time status claim. "
            )
            + age_note
            + reference_day_note
            + (
                OFFICIAL_BSE_SOURCE_CLAIM if official_bse else
                "Shanghai/Shenzhen came from the original official directory; Beijing came from Eastmoney current membership and listing-date metadata."
                if bse is not None else
                "All three exchanges came from TuShare stock_basic fallback."
                if fallback else
                "Shanghai/Shenzhen came from the original official directory; Beijing came from TuShare stock_basic."
            )
        )
        row_records = [row.record() for row in rows]
        partition_records = [partition.record() for partition in partitions]
        digest = hashlib.sha256(_canonical_bytes({
            "schema": SCHEMA,
            "provider_id": provider_id,
            "source_identity": source_identity,
            "market": MARKET,
            "observed_at": observed_at,
            **self._listing_age_digest_fields(),
            "rows": row_records,
            "partitions": partition_records,
        })).hexdigest()
        return AshareDirectory(
            schema=SCHEMA,
            provider_id=provider_id,
            source_identity=source_identity,
            observed_at=observed_at,
            source_as_of=None,
            market=MARKET,
            reported_total=reported_total,
            retrieved_count=reported_total,
            eligible_count=len(rows),
            complete=True,
            rows=tuple(rows),
            exclusion_reasons=tuple(sorted(aggregate_exclusions.items())),
            digest=digest,
            partitions=partitions,
            listing_effective_at=None,
            cross_source_reconciliation=cross_source,
            coverage_note=coverage_note,
        )


__all__ = [
    "DEFAULT_MINIMUM_LISTING_YEARS",
    "FourBoardDirectoryError",
    "FourBoardDirectoryProvider",
    "FREE_BSE_PROVIDER_ID",
    "FREE_BSE_SOURCE_IDENTITY",
    "OFFICIAL_BSE_PROVIDER_ID",
    "OFFICIAL_BSE_SOURCE_IDENTITY",
    "MARKET",
    "MAX_MINIMUM_LISTING_YEARS",
    "PROVIDER_ID",
    "SCHEMA",
    "SOURCE_IDENTITY",
    "TUSHARE_PROVIDER_ID",
    "TUSHARE_SOURCE_IDENTITY",
]
