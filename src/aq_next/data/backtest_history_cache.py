"""Backtest history cache: local SQLite store for historical daily bars.

Storage layer of contract C2 (PLAN.md, 契约② 历史数据服务 fetch/cache/fallback):

- The cache file lives inside the backtest profile data directory
  (data/backtest/<backtest_id>/history-cache.sqlite3).  The path is passed
  in by the caller (B2/B4 own the profile layout); this module only
  implements the storage semantics.
- Writes are keyed (symbol, date, adjust) and never overwrite an existing
  successful row (append/merge): a repeated fetch of the same range is a
  no-op for already-stored rows, and a later row cannot silently replace
  an earlier successfully stored bar.
- Reads are pure cache reads.  Offline/fallback mode opens the file
  read-only and annotates per-day gaps so the upper layer (B2) can decide
  to raise BACKTEST_DATA_GAP (requested range entirely empty and cache
  empty).  This module never raises HTTP refusal codes itself and never
  fabricates data for a gap day.

Gap "reason" values are exactly the C1 data_gap enum:

- "UNCOVERED": the expected date is outside the cached coverage span for
  that (symbol, adjust) -- including a fully empty cache.
- "NO_EVENT_CANDIDATE": the expected date is inside the cached coverage
  span but has no stored bar (a plain data hole, e.g. a suspended day).
- "CACHE_FALLBACK": same hole position as "NO_EVENT_CANDIDATE" but the
  caller flagged the read as an offline cache fallback.

Error codes raised here (BacktestHistoryCacheError.code) are internal
storage codes in the style of existing internal codes (e.g.
PAPER_QUOTE_INVALID); they are not entries of the PLAN refusal word list
and are never surfaced as HTTP refusal codes.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import math
from pathlib import Path
import re
import sqlite3
import threading
from contextlib import contextmanager
from typing import Any, Iterable, Mapping

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.data.historical_source_receipts import (
    HISTORICAL_SOURCE_RECEIPT_SCHEMA,
    HistoricalSourceFetchReceipt,
    HistoricalSourceReceiptError,
    cache_row_set_sha256,
    canonical_json_bytes,
    validate_tushare_daily_receipt,
    verify_chain_record,
)

SCHEMA_VERSION = "1"
FETCH_POLICY = "append_merge_no_overwrite"

ADJUST_VALUES = ("raw", "qfq")
PROVIDER_IDS = ("EFINANCE", "AKSHARE", "TUSHARE", "IFIND")
_RECEIPT_CACHE_PROVIDER_IDS = (*PROVIDER_IDS, "TICKFLOW")
GAP_REASONS = ("NO_EVENT_CANDIDATE", "UNCOVERED", "CACHE_FALLBACK")
OBSERVATION_REPLAY_SCHEMA = "AQN-HISTORICAL-OBSERVATION-REPLAY/1"
OBSERVATION_PROVIDER_ID = "HITHINK_FINANCE_API"
_TUSHARE_TRANSFER_MAX_RECEIPTS = 128
_TUSHARE_TRANSFER_MAX_BODY_BYTES = 16 * 1024 * 1024
_TUSHARE_TRANSFER_MAX_ROWS = 50_000

_DATE_PATTERN = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")

_SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS daily_bars (
        symbol TEXT NOT NULL,
        date TEXT NOT NULL,
        adjust TEXT NOT NULL,
        open REAL,
        high REAL,
        low REAL,
        close REAL,
        volume REAL,
        amount REAL,
        provider_id TEXT,
        fetched_at TEXT,
        PRIMARY KEY (symbol, date, adjust)
    )
    """
    ,
    """
    CREATE TABLE IF NOT EXISTS coverage (
        symbol TEXT PRIMARY KEY,
        first_date TEXT,
        last_date TEXT,
        missing_dates TEXT,
        provider_id TEXT
    )
    """
    ,
    """
    CREATE TABLE IF NOT EXISTS meta (
        k TEXT PRIMARY KEY,
        v TEXT
    )
    """
    ,
)

_SOURCE_RECEIPT_SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS historical_source_receipts (
        sequence INTEGER PRIMARY KEY AUTOINCREMENT,
        receipt_digest TEXT NOT NULL UNIQUE,
        previous_digest TEXT,
        chain_digest TEXT NOT NULL UNIQUE,
        receipt_json TEXT NOT NULL,
        evidence BLOB,
        evidence_sha256 TEXT,
        row_links_json TEXT NOT NULL
    )
    """,
    """
    CREATE TRIGGER IF NOT EXISTS historical_source_receipts_no_update
    BEFORE UPDATE ON historical_source_receipts
    BEGIN SELECT RAISE(ABORT, 'historical source receipts are append-only'); END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS historical_source_receipts_no_delete
    BEFORE DELETE ON historical_source_receipts
    BEGIN SELECT RAISE(ABORT, 'historical source receipts are append-only'); END
    """,
)

_ADJUSTMENT_FACTOR_SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS adjustment_factors (
        symbol TEXT NOT NULL,
        date TEXT NOT NULL,
        adj_factor TEXT NOT NULL,
        provider_id TEXT NOT NULL,
        fetched_at TEXT NOT NULL,
        upstream TEXT NOT NULL,
        api_name TEXT NOT NULL,
        contract_id TEXT NOT NULL,
        provider_contract_id TEXT NOT NULL,
        retrieved_at TEXT NOT NULL,
        PRIMARY KEY (symbol, date)
    )
    """,
    """
    CREATE TRIGGER IF NOT EXISTS adjustment_factors_no_update
    BEFORE UPDATE ON adjustment_factors
    BEGIN SELECT RAISE(ABORT, 'adjustment factors are append-only'); END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS adjustment_factors_no_delete
    BEFORE DELETE ON adjustment_factors
    BEGIN SELECT RAISE(ABORT, 'adjustment factors are append-only'); END
    """,
)

_ADJUSTMENT_FACTOR_COLUMNS = (
    "symbol", "date", "adj_factor", "provider_id", "fetched_at",
    "upstream", "api_name", "contract_id", "provider_contract_id",
    "retrieved_at",
)
_SOURCE_IDENTITY = re.compile(r"^[A-Za-z0-9_.:/-]{1,128}$")

_BAR_COLUMNS = (
    "symbol", "date", "adjust", "open", "high", "low", "close",
    "volume", "amount", "provider_id", "fetched_at",
)


class BacktestHistoryCacheError(RuntimeError):
    """A cache failure carrying a stable machine-readable code."""

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code
        self.message = message


def _validate_symbol(symbol: Any) -> str:
    if (
        not isinstance(symbol, str)
        or not symbol
        or symbol != symbol.strip()
        or len(symbol) > 32
        or "\x00" in symbol
    ):
        raise BacktestHistoryCacheError(
            "BACKTEST_HISTORY_CACHE_SYMBOL_INVALID", repr(symbol)
        )
    return symbol


def _validate_adjust(adjust: Any) -> str:
    if adjust not in ADJUST_VALUES:
        raise BacktestHistoryCacheError(
            "BACKTEST_HISTORY_CACHE_ADJUST_INVALID", repr(adjust)
        )
    return adjust


def _validate_date_value(value: Any, field: str) -> str:
    if not isinstance(value, str) or _DATE_PATTERN.fullmatch(value) is None:
        raise BacktestHistoryCacheError(
            "BACKTEST_HISTORY_CACHE_RANGE_INVALID", field + "=" + repr(value)
        )
    try:
        if date.fromisoformat(value).isoformat() != value:
            raise ValueError
    except ValueError as exc:
        raise BacktestHistoryCacheError(
            "BACKTEST_HISTORY_CACHE_RANGE_INVALID", field + "=" + repr(value)
        ) from exc
    return value


def _validate_range(begin_date: Any, end_date: Any) -> tuple[str, str]:
    begin = _validate_date_value(begin_date, "begin_date")
    end = _validate_date_value(end_date, "end_date")
    if begin > end:
        raise BacktestHistoryCacheError(
            "BACKTEST_HISTORY_CACHE_RANGE_INVALID", begin + " > " + end
        )
    return begin, end


def _finite_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def _valid_iso8601(value: Any) -> bool:
    if not isinstance(value, str) or not value:
        return False
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return True


def _adjustment_factor_record(row: Any) -> dict[str, Any]:
    if not isinstance(row, Mapping):
        raise BacktestHistoryCacheError("BACKTEST_HISTORY_ADJUSTMENT_FACTOR_INVALID")
    try:
        day = _validate_date_value(row.get("date"), "date")
        value = row.get("adj_factor")
        if isinstance(value, Decimal):
            factor = value
            factor_text = str(value)
        elif type(value) is str:
            factor = Decimal(value)
            factor_text = value
        else:
            raise InvalidOperation
    except (BacktestHistoryCacheError, InvalidOperation, ValueError):
        raise BacktestHistoryCacheError(
            "BACKTEST_HISTORY_ADJUSTMENT_FACTOR_INVALID"
        ) from None
    if not factor.is_finite() or factor <= 0:
        raise BacktestHistoryCacheError("BACKTEST_HISTORY_ADJUSTMENT_FACTOR_INVALID")
    provider_id = row.get("provider_id")
    if provider_id != "TUSHARE":
        raise BacktestHistoryCacheError(
            "BACKTEST_HISTORY_ADJUSTMENT_FACTOR_PROVIDER_INVALID"
        )
    record: dict[str, Any] = {
        "date": day,
        "adj_factor": factor_text,
        "provider_id": provider_id,
    }
    for field in ("upstream", "api_name", "contract_id", "provider_contract_id"):
        identity = row.get(field)
        if type(identity) is not str or _SOURCE_IDENTITY.fullmatch(identity) is None:
            raise BacktestHistoryCacheError(
                "BACKTEST_HISTORY_ADJUSTMENT_FACTOR_SOURCE_INVALID"
            )
        record[field] = identity
    for field in ("fetched_at", "retrieved_at"):
        timestamp = row.get(field)
        if not _valid_iso8601(timestamp):
            raise BacktestHistoryCacheError(
                "BACKTEST_HISTORY_ADJUSTMENT_FACTOR_TIMESTAMP_INVALID"
            )
        try:
            parsed = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        except (TypeError, ValueError):
            raise BacktestHistoryCacheError(
                "BACKTEST_HISTORY_ADJUSTMENT_FACTOR_TIMESTAMP_INVALID"
            ) from None
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise BacktestHistoryCacheError(
                "BACKTEST_HISTORY_ADJUSTMENT_FACTOR_TIMESTAMP_INVALID"
            )
        record[field] = parsed.isoformat()
    return record


def _validate_row(row: Any) -> tuple[dict[str, Any] | None, str | None]:
    """Normalize one provider row; return (record, None) or (None, reason).

    Bad rows are rejected with an explicit reason -- never silently dropped,
    never written, and never fatal to the other rows of the same batch.
    """
    if not isinstance(row, Mapping):
        return None, "ROW_NOT_OBJECT"
    record: dict[str, Any] = {}
    for field in ("date", "open", "high", "low", "close", "volume", "amount"):
        if field not in row:
            return None, "FIELD_MISSING:" + field
    try:
        record["date"] = _validate_date_value(row["date"], "date")
    except BacktestHistoryCacheError:
        return None, "DATE_INVALID"
    for field in ("open", "high", "low", "close"):
        value = row[field]
        if not _finite_number(value) or float(value) <= 0:
            return None, field.upper() + "_INVALID"
        record[field] = float(value)
    for field in ("volume", "amount"):
        value = row[field]
        if not _finite_number(value) or float(value) < 0:
            return None, field.upper() + "_INVALID"
        record[field] = float(value)
    provider_id = row.get("provider_id")
    if provider_id not in _RECEIPT_CACHE_PROVIDER_IDS:
        return None, "PROVIDER_ID_INVALID"
    record["provider_id"] = provider_id
    fetched_at = row.get("fetched_at")
    if not _valid_iso8601(fetched_at):
        return None, "FETCHED_AT_INVALID"
    record["fetched_at"] = fetched_at
    return record, None


class BacktestHistoryCache:
    """SQLite-backed daily-bar cache for one backtest profile."""

    def __init__(
        self,
        db_path: str | Path,
        *,
        profile_lease: ProfileLease,
        provider_id: str | None = None,
        read_only: bool = False,
    ) -> None:
        if type(profile_lease) is not ProfileLease:
            raise BacktestHistoryCacheError("PROFILE_LEASE_REQUIRED")
        profile_lease.assert_owner()
        try:
            self.path = profile_lease.assert_store_path(db_path)
        except Exception as exc:
            raise BacktestHistoryCacheError("PROFILE_STORE_PATH_INVALID") from exc
        self.profile_lease = profile_lease
        self.read_only = bool(read_only)
        if provider_id is not None and provider_id not in _RECEIPT_CACHE_PROVIDER_IDS:
            raise BacktestHistoryCacheError(
                "BACKTEST_HISTORY_CACHE_PROVIDER_INVALID", repr(provider_id)
            )
        self._provider_id = provider_id
        self._lock = threading.Lock()
        if self.read_only and not self.path.is_file():
            raise BacktestHistoryCacheError(
                "BACKTEST_HISTORY_CACHE_MISSING", str(self.path)
            )

    @staticmethod
    def _schema_ready(conn: sqlite3.Connection) -> bool:
        names = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        return {"daily_bars", "coverage", "meta"}.issubset(names)

    @contextmanager
    def _connection(self, *, write: bool = False, create: bool = False):
        """Open a short-lived connection under the exact profile lease."""
        if write and self.read_only:
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_CACHE_READ_ONLY")
        scope = self.profile_lease.commit_operation() if write else self.profile_lease.operation()
        # Keep the per-profile SQLite mutex from connect through the final
        # commit/rollback and close.  Network/provider work is performed by
        # the caller outside this short storage context.
        with scope, self.profile_lease.sqlite_connection_scope():
            try:
                path = self.profile_lease.assert_store_path(self.path)
                if write:
                    if not create and not path.is_file():
                        raise BacktestHistoryCacheError(
                            "BACKTEST_HISTORY_CACHE_SCHEMA_MISSING"
                        )
                    path.parent.mkdir(parents=True, exist_ok=True)
                    self.profile_lease.assert_store_path(path)
                    conn = sqlite3.connect(str(path))
                else:
                    if not path.is_file():
                        raise BacktestHistoryCacheError(
                            "BACKTEST_HISTORY_CACHE_MISSING", str(path)
                        )
                    conn = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
                    conn.execute("PRAGMA query_only=ON")
            except BacktestHistoryCacheError:
                raise
            except (sqlite3.Error, OSError, RuntimeError) as exc:
                raise BacktestHistoryCacheError(
                    "BACKTEST_HISTORY_CACHE_UNREADABLE", str(exc)
                ) from exc
            try:
                yield conn, self._schema_ready(conn)
            finally:
                conn.close()

    def initialize_storage(self) -> None:
        """Create the cache schema only on the authorized backtest write path."""
        if self.read_only:
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_CACHE_READ_ONLY")
        with self._connection(write=True, create=True) as (conn, _ready):
            for statement in _SCHEMA_STATEMENTS:
                conn.execute(statement)
            for statement in _SOURCE_RECEIPT_SCHEMA_STATEMENTS:
                conn.execute(statement)
            if self._provider_id == "TUSHARE":
                for statement in _ADJUSTMENT_FACTOR_SCHEMA_STATEMENTS:
                    conn.execute(statement)
            now = datetime.now().astimezone().isoformat()
            for key, value in (
                ("schema_version", SCHEMA_VERSION),
                ("provider_id", self._provider_id or ""),
                ("fetch_policy", FETCH_POLICY),
                ("created_at", now),
            ):
                conn.execute(
                    "INSERT OR IGNORE INTO meta (k, v) VALUES (?, ?)",
                    (key, value),
                )
            conn.commit()

    @staticmethod
    def _source_receipt_table_ready(conn: sqlite3.Connection) -> bool:
        row = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='historical_source_receipts'"
        ).fetchone()
        return row is not None

    @staticmethod
    def _schema_object_inventory(conn: sqlite3.Connection) -> tuple[tuple[Any, ...], ...]:
        """Return every SQLite schema object, including implicit indexes.

        Unlike a table-name allowlist, this binds DDL, named indexes and
        triggers to the cache owner's current schema contract. Keeping the
        `sqlite_%` objects in the inventory also verifies SQLite's primary,
        unique and AUTOINCREMENT support objects.
        """
        return tuple(
            tuple(row)
            for row in conn.execute(
                "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name"
            )
        )

    @staticmethod
    def _schema_index_inventory(
        conn: sqlite3.Connection, table_names: Iterable[str],
    ) -> tuple[tuple[Any, ...], ...]:
        """Return index flags and indexed columns for each owner table."""
        indexes: list[tuple[Any, ...]] = []
        for table_name in sorted(table_names):
            quoted = '"' + table_name.replace('"', '""') + '"'
            for _seq, index_name, unique, origin, partial in conn.execute(f"PRAGMA index_list({quoted})"):
                quoted_index = '"' + index_name.replace('"', '""') + '"'
                columns = tuple(
                    (seqno, column_id, column_name)
                    for seqno, column_id, column_name in conn.execute(
                        f"PRAGMA index_info({quoted_index})"
                    )
                )
                indexes.append((
                    table_name, index_name, int(unique), origin, int(partial), columns,
                ))
        return tuple(sorted(indexes, key=lambda value: (value[0], value[1])))

    @staticmethod
    def _verify_adjustment_factor_contents(conn: sqlite3.Connection) -> None:
        rows = conn.execute(
            "SELECT " + ", ".join(_ADJUSTMENT_FACTOR_COLUMNS)
            + " FROM adjustment_factors ORDER BY symbol, date"
        ).fetchall()
        seen: set[tuple[str, str]] = set()
        for values in rows:
            record = dict(zip(_ADJUSTMENT_FACTOR_COLUMNS, values))
            symbol = _validate_symbol(record["symbol"])
            normalized = _adjustment_factor_record(record)
            key = (symbol, normalized["date"])
            if key in seen:
                raise BacktestHistoryCacheError(
                    "BACKTEST_HISTORY_ADJUSTMENT_FACTOR_DUPLICATE"
                )
            seen.add(key)

    @classmethod
    def _reference_schema_inventory(
        cls, *, include_source_receipts: bool,
        include_adjustment_factors: bool = False,
    ) -> tuple[tuple[tuple[Any, ...], ...], tuple[tuple[Any, ...], ...]]:
        """Build a reference inventory from this module's authoritative DDL."""
        reference = sqlite3.connect(":memory:")
        try:
            for statement in _SCHEMA_STATEMENTS:
                reference.execute(statement)
            if include_source_receipts:
                for statement in _SOURCE_RECEIPT_SCHEMA_STATEMENTS:
                    reference.execute(statement)
            if include_adjustment_factors:
                for statement in _ADJUSTMENT_FACTOR_SCHEMA_STATEMENTS:
                    reference.execute(statement)
            tables = {
                row[0]
                for row in reference.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                )
            }
            return (
                cls._schema_object_inventory(reference),
                cls._schema_index_inventory(reference, tables),
            )
        finally:
            reference.close()

    @classmethod
    def verify_readonly_connection(cls, conn: sqlite3.Connection) -> dict[str, Any]:
        """Verify a cold history-cache connection without writing or migrating.

        The original v1 cache is the exact three-table schema. Additive
        receipt and adjustment-factor variants are accepted only when every
        owner-defined object, index, trigger and DDL statement matches this
        module's DDL. Receipts and factor rows then pass their owner checks.
        """
        if not isinstance(conn, sqlite3.Connection):
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_CACHE_CONNECTION_INVALID")
        actual_objects = cls._schema_object_inventory(conn)
        app_tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            )
        }
        actual_indexes = cls._schema_index_inventory(conn, app_tables)
        legacy_objects, legacy_indexes = cls._reference_schema_inventory(
            include_source_receipts=False
        )
        if actual_objects == legacy_objects and actual_indexes == legacy_indexes:
            return {
                "schema_variant": "LEGACY_V1_THREE_TABLES",
                "receipt_chain": {
                    "status": "LEGACY_NO_RECEIPTS", "count": 0, "head_digest": None,
                },
            }
        current_objects, current_indexes = cls._reference_schema_inventory(
            include_source_receipts=True
        )
        if actual_objects == current_objects and actual_indexes == current_indexes:
            return {
                "schema_variant": "V1_ADDITIVE_SOURCE_RECEIPTS",
                "receipt_chain": cls._verify_source_receipt_chain(conn),
            }
        factor_only_objects, factor_only_indexes = cls._reference_schema_inventory(
            include_source_receipts=False, include_adjustment_factors=True,
        )
        if actual_objects == factor_only_objects and actual_indexes == factor_only_indexes:
            cls._verify_adjustment_factor_contents(conn)
            return {
                "schema_variant": "V1_ADDITIVE_ADJUSTMENT_FACTORS",
                "receipt_chain": {
                    "status": "LEGACY_NO_RECEIPTS", "count": 0, "head_digest": None,
                },
            }
        factor_receipt_objects, factor_receipt_indexes = cls._reference_schema_inventory(
            include_source_receipts=True, include_adjustment_factors=True,
        )
        if actual_objects != factor_receipt_objects or actual_indexes != factor_receipt_indexes:
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_CACHE_SCHEMA_INVALID")
        cls._verify_adjustment_factor_contents(conn)
        return {
            "schema_variant": "V1_ADDITIVE_SOURCE_RECEIPTS_AND_ADJUSTMENT_FACTORS",
            "receipt_chain": cls._verify_source_receipt_chain(conn),
        }

    @staticmethod
    def _stored_bar_projection(row: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "date": row["date"],
            "open": row["open"],
            "high": row["high"],
            "low": row["low"],
            "close": row["close"],
            "volume": row["volume"],
            "amount": row["amount"],
        }

    @classmethod
    def _verify_source_receipt_chain(cls, conn: sqlite3.Connection) -> dict[str, Any]:
        if not cls._source_receipt_table_ready(conn):
            # Legacy v1 caches remain readable. No receipt evidence existed
            # before the additive table was introduced.
            return {"status": "LEGACY_NO_RECEIPTS", "count": 0, "head_digest": None}
        records = conn.execute(
            "SELECT sequence, receipt_digest, previous_digest, chain_digest, "
            "receipt_json, evidence, evidence_sha256, row_links_json "
            "FROM historical_source_receipts ORDER BY sequence"
        ).fetchall()
        expected_sequence = 1
        previous: str | None = None
        for (sequence, receipt_digest, previous_digest, chain_digest,
             receipt_json, evidence, evidence_sha256, row_links_json) in records:
            try:
                body = verify_chain_record(
                    sequence=sequence,
                    previous_digest=previous_digest,
                    receipt_json=receipt_json,
                    evidence_bytes=evidence,
                    evidence_sha256=evidence_sha256,
                    receipt_digest=chain_digest,
                    expected_sequence=expected_sequence,
                    expected_previous_digest=previous,
                    row_links_json=row_links_json,
                )
                if body.get("schema_id") == OBSERVATION_REPLAY_SCHEMA:
                    cls._verify_observation_replay_body(body, evidence)
                    row_links = json.loads(row_links_json)
                    cls._verify_observation_replay_row_links(conn, body, row_links)
                    expected_receipt_digest = hashlib.sha256(
                        canonical_json_bytes(body)
                    ).hexdigest()
                    if expected_receipt_digest != receipt_digest:
                        raise BacktestHistoryCacheError(
                            "BACKTEST_HISTORY_OBSERVATION_REPLAY_DIGEST_INVALID"
                        )
                    previous = chain_digest
                    expected_sequence += 1
                    continue
                receipt = HistoricalSourceFetchReceipt.from_record(body, evidence_bytes=evidence)
            except HistoricalSourceReceiptError as exc:
                raise BacktestHistoryCacheError(exc.code) from exc
            if receipt.content_digest != receipt_digest:
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_DIGEST_INVALID")
            try:
                row_links = json.loads(row_links_json)
            except (TypeError, ValueError) as exc:
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_LINK_INVALID") from exc
            cls._verify_receipt_row_links(conn, receipt, row_links)
            previous = chain_digest
            expected_sequence += 1
        return {"status": "VERIFIED", "count": len(records), "head_digest": previous}

    @staticmethod
    def _verify_receipt_row_links(
        conn: sqlite3.Connection,
        receipt: HistoricalSourceFetchReceipt,
        links: Any,
    ) -> None:
        if not isinstance(links, list):
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_LINK_INVALID")
        if receipt.outcome != "SUCCESS":
            if links:
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_LINK_INVALID")
            return
        if len(links) != len(receipt.row_dates) or not links:
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_LINK_INVALID")
        incoming_rows: list[dict[str, Any]] = []
        for index, link in enumerate(links):
            if not isinstance(link, Mapping):
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_LINK_INVALID")
            try:
                row = dict(link["incoming_row"])
                date_text = receipt.row_dates[index]
                symbol = receipt.symbol
                adjustment = receipt.adjustment
                if (
                    link["index"] != index
                    or link["symbol"] != symbol
                    or link["date"] != date_text
                    or link["adjustment"] != adjustment
                    or link["source_row_sha256"] != receipt.source_row_sha256[index]
                    or row.get("date") != date_text
                ):
                    raise ValueError("scope")
                incoming_hash = cache_row_set_sha256([row], symbol=symbol, adjustment=adjustment)
                if link["incoming_row_sha256"] != incoming_hash:
                    raise ValueError("incoming hash")
                stored = conn.execute(
                    "SELECT date, open, high, low, close, volume, amount "
                    "FROM daily_bars WHERE symbol=? AND date=? AND adjust=?",
                    (symbol, date_text, adjustment),
                ).fetchone()
                if stored is None:
                    raise ValueError("missing cached row")
                stored_row = dict(zip(
                    ("date", "open", "high", "low", "close", "volume", "amount"), stored
                ))
                stored_hash = cache_row_set_sha256([stored_row], symbol=symbol, adjustment=adjustment)
                if link["stored_row_sha256"] != stored_hash:
                    raise ValueError("stored hash")
                disposition = link["cache_disposition"]
                if disposition not in {"INSERTED", "IDENTICAL_EXISTING", "CONFLICT_IGNORED"}:
                    raise ValueError("disposition")
                if disposition == "CONFLICT_IGNORED":
                    if incoming_hash == stored_hash:
                        raise ValueError("false conflict")
                elif incoming_hash != stored_hash:
                    raise ValueError("false identical")
                incoming_rows.append(row)
            except (KeyError, TypeError, ValueError, HistoricalSourceReceiptError) as exc:
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_LINK_INVALID") from exc
        if cache_row_set_sha256(
            incoming_rows, symbol=receipt.symbol, adjustment=receipt.adjustment,
        ) != receipt.normalized_row_set_sha256:
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_LINK_INVALID")

    @staticmethod
    def _observation_cache_rows(
        body: Mapping[str, Any],
    ) -> list[dict[str, Any]]:
        retrieved_at = body.get("retrieved_at")
        source_rows = body.get("source_rows")
        if not isinstance(source_rows, list):
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_OBSERVATION_REPLAY_INVALID")
        normalized: list[dict[str, Any]] = []
        for row in source_rows:
            if not isinstance(row, Mapping):
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_OBSERVATION_REPLAY_ROW_INVALID")
            try:
                day = _validate_date_value(row.get("time"), "observation_row_date")
                values = {
                    key: float(row[key])
                    for key in ("open", "high", "low", "close", "volume")
                }
            except (KeyError, TypeError, ValueError, BacktestHistoryCacheError) as exc:
                raise BacktestHistoryCacheError(
                    "BACKTEST_HISTORY_OBSERVATION_REPLAY_ROW_INVALID"
                ) from exc
            if (
                row.get("provider_id") != OBSERVATION_PROVIDER_ID
                or row.get("source") != "HITHINK_FUYAO"
                or row.get("upstream") != "HITHINK_FUYAO"
                or body.get("upstream") != "HITHINK_FUYAO"
                or row.get("provider_contract_id") != body.get("provider_contract_id")
                or row.get("source_available_at") is not None
                or row.get("raw_row_sha256") is not None
                or "amount" in row
                or not all(_finite_number(value) for value in values.values())
                or any(values[key] <= 0 for key in ("open", "high", "low", "close"))
                or values["volume"] < 0
                or not _valid_iso8601(retrieved_at)
            ):
                raise BacktestHistoryCacheError(
                    "BACKTEST_HISTORY_OBSERVATION_REPLAY_ROW_INVALID"
                )
            normalized.append({
                "date": day,
                "open": values["open"],
                "high": values["high"],
                "low": values["low"],
                "close": values["close"],
                "volume": values["volume"],
                "amount": None,
                "provider_id": OBSERVATION_PROVIDER_ID,
                "fetched_at": retrieved_at,
            })
        return normalized

    @classmethod
    def _verify_observation_replay_body(
        cls,
        body: Mapping[str, Any],
        evidence_bytes: bytes | None,
    ) -> list[dict[str, Any]]:
        """Validate a non-qualified research observation without promoting it to a fetch receipt."""
        try:
            if (
                body.get("schema_id") != OBSERVATION_REPLAY_SCHEMA
                or body.get("replay_identity") != "OBSERVATION/REPLAY"
                or body.get("evidence_class") != "SOURCE_RESEARCH_INPUT_ONLY"
                or body.get("provider_id") != OBSERVATION_PROVIDER_ID
                or body.get("upstream") != "HITHINK_FUYAO"
                or body.get("symbol") != "600000.SH"
                or body.get("instrument_id") != "CN.SH.600000"
                or body.get("outcome") != "SUCCESS"
                or body.get("acquisition_status") != "SUCCESS"
                or body.get("attempts_started") != 1
                or body.get("http_status") != 200
                or body.get("dispatch_method") != "GET"
                or body.get("dispatch_host") != "fuyao.aicubes.cn"
                or body.get("dispatch_path") != "/api/a-share/prices/historical"
                or body.get("interval") != "1d"
                or body.get("source_adjustment") != "none"
                or body.get("adjustment") != "raw"
                or body.get("adjustment_mapping") != "none->raw"
                or body.get("rights_status") != "UNKNOWN"
                or body.get("publisher_available_at_status") != "UNKNOWN"
                or body.get("source_available_at_status") != "UNKNOWN"
                or body.get("source_available_at") is not None
                or body.get("source_revision_status") != "UNKNOWN"
                or body.get("source_revision_id") is not None
                or body.get("daily_bar_finality_status") != "UNKNOWN"
                or body.get("paper_data_eligible") is not False
                or body.get("display_only") is not True
                or body.get("execution_evidence") is not False
                or body.get("local_retrieval_times_are_publisher_available_at") is not False
                or body.get("amount_status") != "NOT_PROVIDED"
                or body.get("raw_row_sha256_status") != "NOT_PROVIDED"
                or body.get("evidence_kind") != "RAW_PROVIDER_RESPONSE"
            ):
                raise ValueError("identity")
            symbol = _validate_symbol(body.get("symbol"))
            adjustment = _validate_adjust(body.get("adjustment"))
            begin, end = _validate_range(body.get("begin_date"), body.get("end_date"))
            scope = body.get("requested_scope")
            if (
                not isinstance(scope, Mapping)
                or scope.get("symbol") != symbol
                or scope.get("adjustment") != "none"
                or scope.get("interval") != "1d"
                or scope.get("effective_begin") != begin
                or scope.get("effective_end") != end
                or not isinstance(body.get("provider_contract_id"), str)
                or not body.get("provider_contract_id")
                or not isinstance(body.get("request_digest"), str)
                or re.fullmatch(r"[0-9a-f]{64}", body["request_digest"]) is None
            ):
                raise ValueError("scope")
            raw_hash = hashlib.sha256(evidence_bytes or b"").hexdigest()
            if (
                evidence_bytes is None
                or body.get("evidence_sha256") != raw_hash
                or body.get("provider_response_sha256") != raw_hash
                or not _valid_iso8601(body.get("retrieved_at"))
            ):
                raise ValueError("evidence")
            files = body.get("source_artifact_files")
            if (
                not isinstance(files, Mapping)
                or not isinstance(files.get("provider_response"), Mapping)
                or not isinstance(files.get("canonical_bars"), Mapping)
                or not isinstance(files.get("research_payload"), Mapping)
                or files["provider_response"].get("sha256") != raw_hash
                or files["canonical_bars"].get("sha256") != body.get("canonical_bars_sha256")
                or files["research_payload"].get("sha256") != body.get("research_payload_sha256")
            ):
                raise ValueError("source artifacts")
            source_rows = body.get("source_rows")
            if not isinstance(source_rows, list) or not source_rows:
                raise ValueError("rows")
            normalized = cls._observation_cache_rows(body)
            dates = [row["date"] for row in normalized]
            source_hashes = [
                hashlib.sha256(canonical_json_bytes(dict(row))).hexdigest()
                for row in source_rows
            ]
            if (
                len(dates) != body.get("row_count")
                or len(dates) != 20
                or dates != body.get("row_dates")
                or dates != body.get("actual_row_dates")
                or dates != sorted(dates)
                or len(set(dates)) != len(dates)
                or any(day < begin or day > end for day in dates)
                or source_hashes != body.get("source_row_sha256")
                or hashlib.sha256(canonical_json_bytes(source_rows)).hexdigest()
                    != body.get("canonical_bars_sha256")
            ):
                raise ValueError("row hashes")
            manifest_hashes = body.get("manifest_per_row_hashes")
            expected_manifest_hashes = [
                {"row_date": day, "canonical_sha256": digest}
                for day, digest in zip(dates, source_hashes)
            ]
            if manifest_hashes != expected_manifest_hashes:
                raise ValueError("manifest row hashes")
            if (
                not _valid_iso8601(body.get("dispatched_at"))
                or not isinstance(body.get("response_received_at_local"), Mapping)
                or body["response_received_at_local"].get("shanghai") != body.get("retrieved_at")
                or not isinstance(body.get("acquisition_started_at_local"), Mapping)
            ):
                raise ValueError("retrieval times")
            return normalized
        except BacktestHistoryCacheError:
            raise
        except (KeyError, TypeError, ValueError, HistoricalSourceReceiptError) as exc:
            raise BacktestHistoryCacheError(
                "BACKTEST_HISTORY_OBSERVATION_REPLAY_INVALID"
            ) from exc

    @classmethod
    def _verify_observation_replay_row_links(
        cls,
        conn: sqlite3.Connection,
        body: Mapping[str, Any],
        links: Any,
    ) -> None:
        # The caller has already checked evidence bytes. Rebuild the cached
        # projections from the immutable source rows for link verification.
        normalized = cls._observation_cache_rows(body)
        if not isinstance(links, list) or len(links) != len(normalized) or not links:
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_OBSERVATION_REPLAY_LINK_INVALID")
        symbol = _validate_symbol(body.get("symbol"))
        adjustment = _validate_adjust(body.get("adjustment"))
        for index, (link, record, source_hash) in enumerate(zip(
            links, normalized, body.get("source_row_sha256", ()),
        )):
            try:
                date_text = record["date"]
                incoming_projection = {
                    key: record[key]
                    for key in ("date", "open", "high", "low", "close", "volume", "amount")
                }
                if (
                    not isinstance(link, Mapping)
                    or link.get("index") != index
                    or link.get("symbol") != symbol
                    or link.get("date") != date_text
                    or link.get("adjustment") != adjustment
                    or link.get("source_row_sha256") != source_hash
                    or link.get("incoming_row") != incoming_projection
                ):
                    raise ValueError("scope")
                incoming_hash = cache_row_set_sha256(
                    [incoming_projection], symbol=symbol, adjustment=adjustment,
                )
                stored = conn.execute(
                    "SELECT date, open, high, low, close, volume, amount, provider_id, fetched_at "
                    "FROM daily_bars WHERE symbol=? AND date=? AND adjust=?",
                    (symbol, date_text, adjustment),
                ).fetchone()
                if stored is None:
                    raise ValueError("missing row")
                stored_projection = dict(zip(
                    ("date", "open", "high", "low", "close", "volume", "amount"),
                    stored[:7],
                ))
                stored_hash = cache_row_set_sha256(
                    [stored_projection], symbol=symbol, adjustment=adjustment,
                )
                disposition = link.get("cache_disposition")
                same_source = (
                    stored[7] == OBSERVATION_PROVIDER_ID
                    and stored[8] == body.get("retrieved_at")
                )
                if (
                    link.get("incoming_row_sha256") != incoming_hash
                    or link.get("stored_row_sha256") != stored_hash
                    or link.get("stored_provider_id") != stored[7]
                    or link.get("stored_fetched_at") != stored[8]
                    or disposition not in {"INSERTED", "IDENTICAL_EXISTING", "CONFLICT_IGNORED"}
                    or (disposition in {"INSERTED", "IDENTICAL_EXISTING"}
                        and (incoming_hash != stored_hash or not same_source))
                    or (disposition == "CONFLICT_IGNORED"
                        and incoming_hash == stored_hash and same_source)
                ):
                    raise ValueError("stored row")
            except (KeyError, TypeError, ValueError, HistoricalSourceReceiptError) as exc:
                raise BacktestHistoryCacheError(
                    "BACKTEST_HISTORY_OBSERVATION_REPLAY_LINK_INVALID"
                ) from exc

    def verify_historical_source_receipts(self) -> dict[str, Any]:
        """Verify the immutable fetch chain and current linked cache rows offline."""
        with self._connection() as (conn, ready):
            if not ready:
                return {"status": "LEGACY_NO_RECEIPTS", "count": 0, "head_digest": None}
            return self._verify_source_receipt_chain(conn)

    @classmethod
    def _observation_row_keys(
        cls, conn: sqlite3.Connection,
    ) -> set[tuple[str, str, str]]:
        """Return only cache keys linked to a verified observation replay."""
        if not cls._source_receipt_table_ready(conn):
            return set()
        cls._verify_source_receipt_chain(conn)
        keys: set[tuple[str, str, str]] = set()
        rows = conn.execute(
            "SELECT receipt_json, row_links_json FROM historical_source_receipts ORDER BY sequence"
        ).fetchall()
        for receipt_json, row_links_json in rows:
            receipt = json.loads(receipt_json)
            if receipt.get("schema_id") != OBSERVATION_REPLAY_SCHEMA:
                continue
            links = json.loads(row_links_json)
            for link in links:
                if (
                    link.get("cache_disposition") in {"INSERTED", "IDENTICAL_EXISTING"}
                    and link.get("incoming_row_sha256") == link.get("stored_row_sha256")
                ):
                    keys.add((link["symbol"], link["date"], link["adjustment"]))
        return keys

    def read_historical_source_receipts(self) -> tuple[dict[str, Any], ...]:
        """Return verified receipt records in acquisition order, without source I/O."""
        with self._connection() as (conn, ready):
            if not ready or not self._source_receipt_table_ready(conn):
                return ()
            self._verify_source_receipt_chain(conn)
            rows = conn.execute(
                "SELECT sequence, receipt_digest, previous_digest, chain_digest, receipt_json, "
                "evidence, evidence_sha256, row_links_json "
                "FROM historical_source_receipts ORDER BY sequence"
            ).fetchall()
        return tuple({
            "sequence": row[0],
            "receipt_digest": row[1],
            "previous_digest": row[2],
            "chain_digest": row[3],
            "receipt": json.loads(row[4]),
            "evidence": row[5],
            "evidence_sha256": row[6],
            "row_links": json.loads(row[7]),
        } for row in rows)

    def read_historical_rows_as_received(
        self,
        symbol: str,
        begin_date: str,
        end_date: str,
        adjust: str,
        *,
        knowledge_cutoff: datetime,
        provider_id: str | None = None,
    ) -> dict[str, Any]:
        """Select the latest evidence-linked row version received by a cutoff.

        Unlike ``read_daily_bars``, this is a point-in-time read of the
        append-only receipt chain.  A conflicting incoming row is a version
        candidate even though the ordinary cache correctly retained its
        first stored winner.  Unlinked legacy rows and observation receipts
        have no successful historical-fetch evidence here and are excluded.
        In a mixed cache, only receipts from the provider that won the stored
        cache key are eligible; chronology never changes source binding.

        The receipt chain is verified once in the same read transaction.  The
        returned status lets callers report empty/legacy evidence without
        repeating that full verification.
        """
        symbol = _validate_symbol(symbol)
        begin, end = _validate_range(begin_date, end_date)
        adjust = _validate_adjust(adjust)
        if provider_id is not None and provider_id not in _RECEIPT_CACHE_PROVIDER_IDS:
            raise BacktestHistoryCacheError(
                "BACKTEST_HISTORY_SOURCE_RECEIPT_SOURCE_MISMATCH"
            )
        if (
            provider_id is not None
            and self._provider_id is not None
            and provider_id != self._provider_id
        ):
            raise BacktestHistoryCacheError(
                "BACKTEST_HISTORY_SOURCE_RECEIPT_SOURCE_MISMATCH"
            )
        if (
            not isinstance(knowledge_cutoff, datetime)
            or knowledge_cutoff.tzinfo is None
            or knowledge_cutoff.utcoffset() is None
        ):
            raise BacktestHistoryCacheError(
                "BACKTEST_HISTORY_PROVIDER_KNOWLEDGE_TIME_INVALID"
            )
        cutoff = knowledge_cutoff.astimezone(timezone.utc)
        bound_provider = provider_id or self._provider_id
        with self._connection() as (conn, ready):
            if not ready or not self._source_receipt_table_ready(conn):
                return {
                    "rows": (),
                    "receipt_chain_status": "LEGACY_NO_RECEIPTS",
                }
            chain_status = self._verify_source_receipt_chain(conn)
            records = conn.execute(
                "SELECT sequence, receipt_digest, chain_digest, receipt_json, "
                "evidence, evidence_sha256, row_links_json "
                "FROM historical_source_receipts ORDER BY sequence"
            ).fetchall()
            stored_providers = {
                row[0]: row[1]
                for row in conn.execute(
                    "SELECT date, provider_id FROM daily_bars "
                    "WHERE symbol=? AND adjust=? AND date>=? AND date<=?",
                    (symbol, adjust, begin, end),
                ).fetchall()
            }
        selected: dict[str, tuple[datetime, int, dict[str, Any]]] = {}
        for (
            sequence, receipt_digest, chain_digest, receipt_json, evidence,
            evidence_hash, row_links_json,
        ) in records:
            receipt = json.loads(receipt_json)
            if (
                receipt.get("schema_id") != HISTORICAL_SOURCE_RECEIPT_SCHEMA
                or receipt.get("outcome") != "SUCCESS"
                or receipt.get("symbol") != symbol
                or receipt.get("adjustment") != adjust
            ):
                continue
            if (
                not isinstance(evidence, bytes)
                or not evidence
                or not isinstance(evidence_hash, str)
                or evidence_hash != receipt.get("evidence_sha256")
            ):
                continue
            try:
                acquired_at = datetime.fromisoformat(
                    receipt["acquired_at_end"].replace("Z", "+00:00")
                )
                if acquired_at.tzinfo is None or acquired_at.utcoffset() is None:
                    raise ValueError
                acquired_at = acquired_at.astimezone(timezone.utc)
                sequence = int(sequence)
                source_available_at = receipt.get("source_available_at")
                if source_available_at is not None:
                    source_at = datetime.fromisoformat(
                        source_available_at.replace("Z", "+00:00")
                    )
                    if source_at.tzinfo is None or source_at.utcoffset() is None:
                        raise ValueError
                    source_at = source_at.astimezone(timezone.utc)
            except (AttributeError, KeyError, TypeError, ValueError, OverflowError):
                raise BacktestHistoryCacheError(
                    "BACKTEST_HISTORY_SOURCE_RECEIPT_INVALID"
                ) from None
            if acquired_at > cutoff or (
                source_available_at is not None and source_at > cutoff
            ):
                continue
            source_labels = None
            if receipt["provider_id"] == "TICKFLOW" and bound_provider == "TICKFLOW":
                from .tickflow_daily import daily_observation_timestamp_labels

                try:
                    source_labels = daily_observation_timestamp_labels(evidence)
                except (KeyError, TypeError, ValueError) as exc:
                    raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_INVALID") from exc
            for link in json.loads(row_links_json):
                day = link["date"]
                stored_provider = stored_providers.get(day)
                if (
                    link["symbol"] != symbol
                    or link["adjustment"] != adjust
                    or not begin <= day <= end
                    or stored_provider is None
                    or receipt.get("provider_id") != stored_provider
                    or (bound_provider is not None and stored_provider != bound_provider)
                    or link["cache_disposition"] not in {
                        "INSERTED", "IDENTICAL_EXISTING", "CONFLICT_IGNORED",
                    }
                ):
                    continue
                row = dict(link["incoming_row"])
                row["provider_id"] = receipt["provider_id"]
                row["fetched_at"] = receipt["acquired_at_end"]
                version = {
                    "row": row,
                    "receipt": {
                        "version_id": receipt_digest,
                        "receipt_sequence": sequence,
                        "receipt_digest": receipt_digest,
                        "chain_digest": chain_digest,
                        "provider_id": receipt["provider_id"],
                        "acquired_at_start": receipt["acquired_at_start"],
                        "acquired_at_end": receipt["acquired_at_end"],
                        "evidence_kind": receipt["evidence_kind"],
                        "evidence_sha256": evidence_hash,
                        "source_available_at": receipt["source_available_at"],
                        "source_available_at_status": receipt[
                            "source_available_at_status"
                        ],
                        "source_revision_id": receipt["source_revision_id"],
                        "source_revision_status": receipt["source_revision_status"],
                        "rights_status": receipt["rights_status"],
                        "cache_disposition": link["cache_disposition"],
                    },
                }
                if source_labels is not None:
                    label = source_labels.get(link["source_row_sha256"])
                    if label is None:
                        raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_INVALID")
                    version["receipt"]["source_timestamp_ms"] = label
                previous = selected.get(day)
                candidate_order = (acquired_at, sequence)
                if previous is None or candidate_order > previous[:2]:
                    selected[day] = (acquired_at, sequence, version)
        return {
            "rows": tuple(selected[day][2] for day in sorted(selected)),
            "receipt_chain_status": chain_status["status"],
        }

    def copy_tushare_source_evidence(
        self, source: "BacktestHistoryCache", symbol: str, begin: str, end: str,
    ) -> dict[str, Any]:
        """Carry bounded original TuShare evidence between existing caches.

        Select the first successful observed receipt for each requested stored
        winner. A selected receipt stays whole, including supporting dates
        outside the request; replay callers retain their original date slice.
        Source winners are seeded before any incoming observation so an ignored
        source refresh cannot become a new target price. Both stores retain
        their own Lease and append/no-overwrite rules.
        """
        if self.read_only:
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_CACHE_READ_ONLY")
        if (type(source) is not BacktestHistoryCache
                or source._provider_id not in (None, "TUSHARE")
                or self._provider_id not in (None, "TUSHARE")):
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_TRANSFER_INVALID")
        symbol = _validate_symbol(symbol)
        begin, end = _validate_range(begin, end)
        assignments: list[tuple[HistoricalSourceFetchReceipt, list[dict[str, Any]]]] = []
        supporting: dict[str, dict[str, Any]] = {}
        covered: set[str] = set()
        total_bytes = total_rows = 0
        requested: dict[str, dict[str, Any]] = {}
        # Never nest source and target storage scopes. The source transaction
        # captures one consistent original chain and its actual stored bars.
        with source._lock, source._connection() as (conn, ready):
            if ready:
                conn.execute("BEGIN")
                source._verify_source_receipt_chain(conn)
                found = conn.execute(
                    "SELECT " + ", ".join(_BAR_COLUMNS) + " FROM daily_bars "
                    "WHERE symbol=? AND adjust='raw' AND date>=? AND date<=? "
                    "ORDER BY date LIMIT ?",
                    (symbol, begin, end, _TUSHARE_TRANSFER_MAX_ROWS + 1),
                ).fetchall()
                if len(found) > _TUSHARE_TRANSFER_MAX_ROWS:
                    raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_TRANSFER_LIMIT")
                requested = {row["date"]: row for values in found
                             for row in (dict(zip(_BAR_COLUMNS, values)),)}
                eligible = {day for day, row in requested.items() if row["provider_id"] == "TUSHARE"}
                requested_hashes = {
                    day: cache_row_set_sha256([requested[day]], symbol=symbol, adjustment="raw")
                    for day in eligible
                }
                if eligible and source._source_receipt_table_ready(conn):
                    candidates = conn.execute(
                        "SELECT sequence, receipt_json, row_links_json, length(evidence) "
                        "FROM historical_source_receipts ORDER BY sequence"
                    )
                    for sequence, receipt_json, links_json, evidence_size in candidates:
                        body, links = json.loads(receipt_json), json.loads(links_json)
                        if (body.get("provider_id") != "TUSHARE" or body.get("symbol") != symbol
                                or body.get("adjustment") != "raw" or body.get("outcome") != "SUCCESS"):
                            continue
                        newly_linked = {
                            link["date"] for link in links
                            if link["date"] in eligible - covered
                            and link["cache_disposition"] in {"INSERTED", "IDENTICAL_EXISTING"}
                            and link["incoming_row_sha256"] == link["stored_row_sha256"]
                            == requested_hashes[link["date"]]
                        }
                        if not newly_linked:
                            continue
                        if (len(assignments) >= _TUSHARE_TRANSFER_MAX_RECEIPTS
                                or type(evidence_size) is not int or evidence_size <= 0
                                or total_bytes + evidence_size > _TUSHARE_TRANSFER_MAX_BODY_BYTES
                                or total_rows + len(links) > _TUSHARE_TRANSFER_MAX_ROWS):
                            raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_TRANSFER_LIMIT")
                        evidence = conn.execute(
                            "SELECT evidence FROM historical_source_receipts WHERE sequence=?", (sequence,),
                        ).fetchone()[0]
                        try:
                            receipt = HistoricalSourceFetchReceipt.from_record(body, evidence_bytes=evidence)
                            incoming = []
                            for link in links:
                                day = link["date"]
                                stored_values = conn.execute(
                                    "SELECT " + ", ".join(_BAR_COLUMNS) + " FROM daily_bars "
                                    "WHERE symbol=? AND adjust='raw' AND date=?", (symbol, day),
                                ).fetchone()
                                if stored_values is None:
                                    raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_TRANSFER_INVALID")
                                winner, reason = _validate_row(dict(zip(_BAR_COLUMNS, stored_values)))
                                if (winner is None or reason is not None
                                        or (self._provider_id is not None and winner["provider_id"] != self._provider_id)
                                        or cache_row_set_sha256([winner], symbol=symbol, adjustment="raw")
                                        != link["stored_row_sha256"]):
                                    raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_TRANSFER_INVALID")
                                previous = supporting.get(day)
                                if previous is not None and previous != winner:
                                    raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_TRANSFER_INVALID")
                                supporting[day] = winner
                                item, reason = _validate_row({
                                    **link["incoming_row"], "provider_id": "TUSHARE",
                                    # Every stored winner has already been captured
                                    # separately; incoming metadata cannot replace it.
                                    "fetched_at": receipt.acquired_at_end,
                                })
                                if item is None or reason is not None:
                                    raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_TRANSFER_INVALID")
                                incoming.append(item)
                            validate_tushare_daily_receipt(receipt, incoming)
                        except (HistoricalSourceReceiptError, KeyError, TypeError, ValueError):
                            raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_TRANSFER_INVALID") from None
                        assignments.append((receipt, incoming))
                        total_bytes += evidence_size
                        total_rows += len(links)
                        covered.update(newly_linked)
                        if covered == eligible:
                            break

        summaries = []
        seed_write = {"written": 0, "duplicates": 0, "rejected": [], "total": 0}
        if assignments:
            # The original target cold check precedes all writes, too. This
            # helper does not initialize storage or introduce a new transaction
            # owner; each existing writer uses the target's own Lease.
            self.verify_historical_source_receipts()
            seed_write = self.write_daily_bars(symbol, "raw", [supporting[day] for day in sorted(supporting)])
            if seed_write["rejected"]:
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_TRANSFER_INVALID")
            for receipt, incoming in assignments:
                saved = self.write_historical_fetch(receipt, incoming)
                summaries.append({key: saved[key] for key in (
                    "receipt_digest", "receipt_sequence", "chain_digest", "idempotent",
                )})
            target_rows = {row["date"]: row for row in self.read_daily_bars(symbol, begin, end, "raw")}
            linked = sorted(day for day in covered if day in target_rows
                            and target_rows[day]["provider_id"] == "TUSHARE"
                            and cache_row_set_sha256([target_rows[day]], symbol=symbol, adjustment="raw")
                            == cache_row_set_sha256([requested[day]], symbol=symbol, adjustment="raw"))
        else:
            linked = []
        return {
            "status": "COPIED" if assignments else "RAW_RESPONSE_UNAVAILABLE",
            "selected_receipt_count": len(assignments), "support_row_count": len(supporting),
            "linked_requested_dates": linked,
            "unlinked_requested_dates": sorted(set(requested) - set(linked)),
            "receipts": summaries, "seed_write": seed_write,
            "rights_status": "RIGHTS_UNKNOWN", "source_authenticity": "UNVERIFIED",
        }

    def _ifind_source_evidence_records(self, symbol: str, begin: str, end: str):
        """Select bounded original diagnostic observations, never daily bars."""
        symbol = _validate_symbol(symbol)
        begin, end = _validate_range(begin, end)
        selected, requests = [], set()
        total_bytes = total_rows = 0
        try:
            records = self.read_historical_source_receipts()
        except BacktestHistoryCacheError as exc:
            if exc.code == "BACKTEST_HISTORY_CACHE_MISSING":
                return ()
            raise
        for record in reversed(records):
            body = record["receipt"]
            if (body.get("provider_id") != "IFIND" or body.get("symbol") != symbol
                    or body.get("adjustment") != "raw"
                    or body.get("begin_date", end) > end or body.get("end_date", begin) < begin
                    or body.get("request_digest") in requests):
                continue
            receipt = HistoricalSourceFetchReceipt.from_record(body, evidence_bytes=record["evidence"])
            if (len(selected) >= 128 or total_bytes + len(receipt.evidence_bytes or b"") > 16 * 1024 * 1024
                    or total_rows + len(receipt.row_dates) > 50_000):
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_TRANSFER_LIMIT")
            selected.append((record, receipt))
            requests.add(receipt.request_digest)
            total_bytes += len(receipt.evidence_bytes or b"")
            total_rows += len(receipt.row_dates)
        return tuple(reversed(selected))

    def read_ifind_source_evidence_summary(self, symbol: str, begin: str, end: str) -> dict[str, Any]:
        records = self._ifind_source_evidence_records(symbol, begin, end)
        dates = sorted({day for _, receipt in records for day in receipt.row_dates if begin <= day <= end})
        contracts = {}
        for _, receipt in records:
            key = receipt.provider_contract_id
            group = contracts.setdefault(key, {
                "provider_contract_id": key, "adapter_version": receipt.adapter_version,
                "upstream": receipt.upstream,
                "history_protocol": ("history_data" if key == "ifind_history_data"
                                     else "cmd_history_quotation"),
                "adjustment": "raw", "receipt_count": 0, "observed_dates": set(),
            })
            group["receipt_count"] += 1
            group["observed_dates"].update(day for day in receipt.row_dates if begin <= day <= end)
        groups = [dict(group, observed_dates=sorted(group["observed_dates"]))
                  for _, group in sorted(contracts.items())]
        single = groups[0] if len(groups) == 1 else {}
        return {
            "provider_id": "IFIND", "provider_contract_id": single.get("provider_contract_id"),
            "upstream": single.get("upstream"), "history_protocol": single.get("history_protocol"),
            "contracts": groups,
            "source_available_at_status": "UNKNOWN",
            "response_evidence": {
                "status": ("OHLC_RESPONSE_REPARSED_UNITS_UNVERIFIED" if any(receipt.row_dates for _, receipt in records)
                           else "EMPTY_RESPONSE_REPARSED" if records else "RAW_RESPONSE_UNAVAILABLE"),
                "receipt_count": len(records), "observed_ohlc_row_count": len(dates),
                "eligible_daily_row_count": 0, "rights_status": "RIGHTS_UNKNOWN",
                "source_authenticity": "UNVERIFIED",
            },
            "observed_dates": dates,
            "receipts": [{
                "receipt_sequence": record["sequence"], "receipt_digest": record["receipt_digest"],
                "chain_digest": record["chain_digest"], "evidence_sha256": receipt.evidence_sha256,
                "request_digest": receipt.request_digest, "outcome": receipt.outcome,
                "provider_contract_id": receipt.provider_contract_id,
                "adapter_version": receipt.adapter_version, "upstream": receipt.upstream,
                "error_code": receipt.error_code,
                "observed_dates": [day for day in receipt.row_dates if begin <= day <= end],
            } for record, receipt in records],
        }

    def copy_ifind_source_evidence(self, source: "BacktestHistoryCache", symbol: str,
                                   begin: str, end: str) -> dict[str, Any]:
        """Copy verified official QuantAPI diagnostics without publishing bars."""
        if self.read_only:
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_CACHE_READ_ONLY")
        if (type(source) is not BacktestHistoryCache
                or source._provider_id not in (None, "IFIND")
                or self._provider_id not in (None, "IFIND")):
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_TRANSFER_INVALID")
        records = source._ifind_source_evidence_records(symbol, begin, end)
        # All source parsing finishes before opening a target storage scope.
        self.verify_historical_source_receipts()
        for _record, receipt in records:
            self.write_historical_fetch(receipt, ())
        return self.read_ifind_source_evidence_summary(symbol, begin, end)

    def read_ifind_price_history(self, symbol: str, begin: str, end: str, *, instrument_id: str) -> dict[str, Any]:
        """Cold-reparse stored OHLC for display, without publishing daily bars."""
        from aq_next.data.historical_source_receipts import _validate_ifind_daily_evidence

        symbol = _validate_symbol(symbol)
        begin, end = _validate_range(begin, end)
        by_date: dict[str, dict[str, Any]] = {}
        for record, receipt in self._ifind_source_evidence_records(symbol, begin, end):
            if receipt.instrument_id != instrument_id:
                raise BacktestHistoryCacheError("IFIND_STORED_SOURCE_MISMATCH")
            for value in _validate_ifind_daily_evidence(receipt):
                if not begin <= value["date"] <= end:
                    continue
                existing = by_date.get(value["date"])
                if existing is not None:
                    if any(Decimal(str(existing[field])) != Decimal(str(value[field]))
                           for field in ("open", "high", "low", "close")):
                        raise BacktestHistoryCacheError("IFIND_STORED_PRICE_CONFLICT")
                    continue  # Identical support does not relabel original acquisition time.
                by_date[value["date"]] = {
                    **value, "provider_id": "IFIND", "instrument_id": receipt.instrument_id,
                    "provider_contract_id": receipt.provider_contract_id, "upstream": receipt.upstream,
                    "retrieved_at": receipt.acquired_at_end, "acquired_at_start": receipt.acquired_at_start,
                    "receipt_digest": record["receipt_digest"],
                }
        rows = [by_date[day] for day in sorted(by_date)]
        if not rows:
            raise BacktestHistoryCacheError("IFIND_STORED_HISTORY_EMPTY")
        contracts = sorted({row["provider_contract_id"] for row in rows})
        upstreams = sorted({row["upstream"] for row in rows})
        stamp = lambda value: datetime.fromisoformat(value.replace("Z", "+00:00"))
        return {
            "rows": rows,
            "source": {
                "provider_id": "IFIND", "provider_contract_id": contracts[0] if len(contracts) == 1 else None,
                "upstream": upstreams[0] if len(upstreams) == 1 else None, "contracts": contracts,
                "status": "STORED_PRICE_ONLY", "source_mode": "LOCAL_HISTORY",
                "acquired_at_start": min((row["acquired_at_start"] for row in rows), key=stamp),
                "acquired_at_end": max((row["retrieved_at"] for row in rows), key=stamp),
                "retrieved_at": max((row["retrieved_at"] for row in rows), key=stamp),
                "source_available_at": None, "freshness_status": "HISTORICAL",
                "observed_start": rows[0]["date"], "observed_end": rows[-1]["date"],
                "coverage_status": "UNATTESTED", "rights_status": "UNKNOWN",
                "receipt_count": len({row["receipt_digest"] for row in rows}),
                "source_revision": None, "source_revision_status": "HISTORICAL_UNTRACKED",
            },
            "missing": [
                {"field": "volume", "code": "IFIND_VOLUME_UNIT_UNDOCUMENTED"},
                {"field": "amount", "code": "IFIND_AMOUNT_UNIT_UNDOCUMENTED"},
            ],
        }

    def read_historical_row_source_lineage(
        self,
        symbol: str,
        begin_date: str,
        end_date: str,
        adjust: str,
        *,
        observation_replay: bool = False,
    ) -> dict[str, Any]:
        """Resolve cached replay rows to their verified fetch receipt links.

        This reports storage integrity and acquisition facts only. Receipt
        presence does not establish source rights, point-in-time availability,
        revision coverage, or Paper qualification.
        """
        symbol = _validate_symbol(symbol)
        adjust = _validate_adjust(adjust)
        begin = _validate_date_value(begin_date, "begin_date")
        end = _validate_date_value(end_date, "end_date")
        if observation_replay:
            rows = (
                self.read_observation_replay_daily_bars(symbol, begin, end, adjust)
                if begin <= end else ()
            )
        else:
            rows = self.read_daily_bars(symbol, begin, end, adjust) if begin <= end else ()
        records = self.read_historical_source_receipts()
        if records:
            chain = {
                "status": "VERIFIED",
                "count": len(records),
                "head_digest": records[-1]["chain_digest"],
            }
        else:
            chain = self.verify_historical_source_receipts()

        row_lineage: dict[str, dict[str, Any]] = {}
        projection_fields = ("date", "open", "high", "low", "close", "volume", "amount")
        for row in rows:
            day = _validate_date_value(row.get("date"), "lineage_row_date")
            if day in row_lineage:
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_LINEAGE_ROW_INVALID")
            projection = {key: row.get(key) for key in projection_fields}
            row_lineage[day] = {
                "date": day,
                "cached_row_sha256": cache_row_set_sha256(
                    [projection], symbol=symbol, adjustment=adjust,
                ),
                "status": "UNLINKED",
                "receipts": [],
                "conflicting_receipts": [],
            }

        receipt_fields = (
            "provider_id", "provider_contract_id", "adapter_version", "upstream",
            "symbol", "instrument_id", "begin_date", "end_date", "adjustment",
            "request_digest", "outcome", "acquired_at_start", "acquired_at_end",
            "evidence_kind", "evidence_sha256", "http_status", "source_available_at",
            "source_available_at_status", "source_revision_id", "source_revision_status",
            "rights_status",
        )
        has_observation_replay = False
        for record in records:
            receipt = record["receipt"]
            is_observation_replay = receipt.get("schema_id") == OBSERVATION_REPLAY_SCHEMA
            if observation_replay != is_observation_replay:
                continue
            if receipt.get("symbol") != symbol or receipt.get("adjustment") != adjust:
                continue
            receipt_summary = {key: receipt.get(key) for key in receipt_fields}
            if is_observation_replay:
                has_observation_replay = True
                receipt_summary = {
                    key: receipt.get(key)
                    for key in (
                        "schema_id", "replay_identity", "evidence_class", "provider_id",
                        "provider_contract_id", "upstream", "symbol", "instrument_id",
                        "begin_date", "end_date", "source_adjustment", "adjustment",
                        "adjustment_mapping", "interval", "request_digest", "outcome",
                        "acquisition_status", "attempts_started", "dispatch_method",
                        "dispatch_host", "dispatch_path", "dispatched_at", "retrieved_at",
                        "acquisition_started_at_local", "response_received_at_local",
                        "evidence_kind", "evidence_sha256", "provider_response_sha256",
                        "canonical_bars_sha256", "research_payload_sha256",
                        "source_artifact_files", "http_status", "source_available_at",
                        "source_available_at_status", "publisher_available_at_status",
                        "source_revision_id", "source_revision_status",
                        "daily_bar_finality_status", "rights_status",
                        "local_retrieval_times_are_publisher_available_at",
                        "amount_status", "raw_row_sha256_status", "paper_data_eligible",
                        "display_only", "execution_evidence",
                    )
                }
            for link in record["row_links"]:
                day = link.get("date")
                target = row_lineage.get(day)
                if target is None:
                    continue
                if link.get("stored_row_sha256") != target["cached_row_sha256"]:
                    # The full chain verifier above should make this impossible.
                    raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_LINEAGE_ROW_INVALID")
                item = {
                    "record_kind": receipt.get("schema_id"),
                    "receipt_sequence": record["sequence"],
                    "receipt_digest": record["receipt_digest"],
                    "chain_digest": record["chain_digest"],
                    "evidence_locator": {
                        "receipt_sequence": record["sequence"],
                        "receipt_digest": record["receipt_digest"],
                        "evidence_sha256": receipt.get("evidence_sha256"),
                    },
                    "receipt": receipt_summary,
                    "row_link": {
                        "index": link["index"],
                        "source_row_sha256": link["source_row_sha256"],
                        "incoming_row_sha256": link["incoming_row_sha256"],
                        "stored_row_sha256": link["stored_row_sha256"],
                        "cache_disposition": link["cache_disposition"],
                    },
                }
                disposition = link["cache_disposition"]
                if is_observation_replay:
                    target["replay_identity"] = "OBSERVATION/REPLAY"
                    target["evidence_class"] = "SOURCE_RESEARCH_INPUT_ONLY"
                    target["paper_data_eligible"] = False
                    target["limitations"] = {
                        "rights_status": "UNKNOWN",
                        "publisher_available_at_status": "UNKNOWN",
                        "source_available_at_status": "UNKNOWN",
                        "source_revision_status": "UNKNOWN",
                        "daily_bar_finality_status": "UNKNOWN",
                        "amount_status": "NOT_PROVIDED",
                        "raw_row_sha256_status": "NOT_PROVIDED",
                        "paper_data_eligible": False,
                    }
                    item["original_hashes"] = {
                        "source_row_sha256": link["source_row_sha256"],
                        "canonical_bars_sha256": receipt.get("canonical_bars_sha256"),
                        "provider_response_sha256": receipt.get("provider_response_sha256"),
                        "research_payload_sha256": receipt.get("research_payload_sha256"),
                    }
                if (
                    disposition in {"INSERTED", "IDENTICAL_EXISTING"}
                    and link["incoming_row_sha256"] == link["stored_row_sha256"]
                ):
                    target["receipts"].append(item)
                elif disposition == "CONFLICT_IGNORED":
                    target["conflicting_receipts"].append(item)
                else:
                    raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_LINEAGE_ROW_INVALID")

        for target in row_lineage.values():
            if target["receipts"]:
                target["status"] = "LINKED"
            elif target["conflicting_receipts"]:
                target["status"] = "CONFLICT_ONLY"

        result = {
            "schema_id": "AQN-HISTORICAL-REPLAY-LINEAGE/1",
            "receipt_chain": chain,
            "qualification_status": "NOT_ESTABLISHED",
            "scope": {
                "symbol": symbol,
                "adjustment": adjust,
                "begin_date": begin,
                "end_date": end,
            },
            "rows": list(row_lineage.values()),
        }
        if has_observation_replay or observation_replay:
            result["replay_identity"] = "OBSERVATION/REPLAY"
            result["evidence_class"] = "SOURCE_RESEARCH_INPUT_ONLY"
            result["paper_data_eligible"] = False
        return result

    def write_observation_replay(
        self,
        observation: Mapping[str, Any],
        source_rows: Iterable[Mapping[str, Any]],
        evidence_bytes: bytes,
    ) -> dict[str, Any]:
        """Persist a non-qualified observation in the original cache and receipt chain.

        This dedicated path accepts only the explicit HITHINK observation
        identity. It does not widen the original EFinance/AkShare fetch receipt
        type or the ordinary daily-bar writer.
        """
        if self.read_only:
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_CACHE_READ_ONLY")
        if not isinstance(observation, Mapping) or not isinstance(evidence_bytes, bytes):
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_OBSERVATION_REPLAY_INVALID")
        body = dict(observation)
        source_list = list(source_rows)
        if any(not isinstance(row, Mapping) for row in source_list):
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_OBSERVATION_REPLAY_ROW_INVALID")
        rows = [dict(row) for row in source_list]
        body.update({
            "schema_id": OBSERVATION_REPLAY_SCHEMA,
            "row_count": len(rows),
            "row_dates": [row.get("time") for row in rows],
            "source_rows": rows,
            "source_row_hash_kind": "CANONICAL_JSON_SHA256",
            "source_row_sha256": [
                hashlib.sha256(canonical_json_bytes(row)).hexdigest()
                for row in rows
            ],
            "evidence_kind": "RAW_PROVIDER_RESPONSE",
            "evidence_sha256": hashlib.sha256(evidence_bytes).hexdigest(),
            "outcome": "SUCCESS",
        })
        normalized_rows = self._verify_observation_replay_body(body, evidence_bytes)
        symbol = _validate_symbol(body.get("symbol"))
        adjustment = _validate_adjust(body.get("adjustment"))
        receipt_json = canonical_json_bytes(body).decode("utf-8")
        receipt_digest = hashlib.sha256(receipt_json.encode("utf-8")).hexdigest()
        with self._lock, self._connection(write=True) as (conn, ready):
            if not ready or not self._source_receipt_table_ready(conn):
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_CACHE_SCHEMA_MISSING")
            self._verify_source_receipt_chain(conn)
            existing = conn.execute(
                "SELECT sequence, chain_digest FROM historical_source_receipts WHERE receipt_digest=?",
                (receipt_digest,),
            ).fetchone()
            if existing is not None:
                conn.commit()
                return {
                    "receipt_digest": receipt_digest,
                    "receipt_sequence": int(existing[0]),
                    "chain_digest": existing[1],
                    "idempotent": True,
                    "write": {
                        "written": 0,
                        "duplicates": len(normalized_rows),
                        "rejected": [],
                        "total": len(normalized_rows),
                    },
                }
            previous = conn.execute(
                "SELECT chain_digest FROM historical_source_receipts ORDER BY sequence DESC LIMIT 1"
            ).fetchone()
            previous_digest = previous[0] if previous else None
            row_links: list[dict[str, Any]] = []
            written = duplicates = 0
            last_provider: str | None = None
            for index, record in enumerate(normalized_rows):
                cursor = conn.execute(
                    "INSERT OR IGNORE INTO daily_bars "
                    "(symbol, date, adjust, open, high, low, close, volume, amount, provider_id, fetched_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (symbol, record["date"], adjustment, record["open"], record["high"],
                     record["low"], record["close"], record["volume"], record["amount"],
                     record["provider_id"], record["fetched_at"]),
                )
                if cursor.rowcount == 1:
                    written += 1
                    last_provider = record["provider_id"]
                else:
                    duplicates += 1
                stored = conn.execute(
                    "SELECT date, open, high, low, close, volume, amount, provider_id, fetched_at "
                    "FROM daily_bars WHERE symbol=? AND date=? AND adjust=?",
                    (symbol, record["date"], adjustment),
                ).fetchone()
                if stored is None:
                    raise BacktestHistoryCacheError("BACKTEST_HISTORY_CACHE_ROW_LOST")
                stored_projection = dict(zip(
                    ("date", "open", "high", "low", "close", "volume", "amount"),
                    stored[:7],
                ))
                incoming_projection = {
                    key: record[key]
                    for key in ("date", "open", "high", "low", "close", "volume", "amount")
                }
                incoming_hash = cache_row_set_sha256(
                    [incoming_projection], symbol=symbol, adjustment=adjustment,
                )
                stored_hash = cache_row_set_sha256(
                    [stored_projection], symbol=symbol, adjustment=adjustment,
                )
                same_source = (
                    stored[7] == OBSERVATION_PROVIDER_ID
                    and stored[8] == body["retrieved_at"]
                )
                disposition = (
                    "INSERTED" if cursor.rowcount == 1
                    else "IDENTICAL_EXISTING"
                    if incoming_hash == stored_hash and same_source
                    else "CONFLICT_IGNORED"
                )
                row_links.append({
                    "index": index,
                    "symbol": symbol,
                    "date": record["date"],
                    "adjustment": adjustment,
                    "source_row_sha256": body["source_row_sha256"][index],
                    "incoming_row": incoming_projection,
                    "incoming_row_sha256": incoming_hash,
                    "cache_disposition": disposition,
                    "stored_row_sha256": stored_hash,
                    "stored_provider_id": stored[7],
                    "stored_fetched_at": stored[8],
                })
            row_links_json = canonical_json_bytes(row_links).decode("utf-8")
            sequence = int(conn.execute(
                "SELECT COALESCE(MAX(sequence), 0) + 1 FROM historical_source_receipts"
            ).fetchone()[0])
            envelope = {
                "schema_id": "AQN-HISTORICAL-SOURCE-RECEIPT-CHAIN/1",
                "sequence": sequence,
                "previous_digest": previous_digest,
                "receipt": body,
                "row_links": row_links,
            }
            chain_digest = hashlib.sha256(canonical_json_bytes(envelope)).hexdigest()
            conn.execute(
                "INSERT INTO historical_source_receipts "
                "(sequence, receipt_digest, previous_digest, chain_digest, receipt_json, evidence, evidence_sha256, row_links_json) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (sequence, receipt_digest, previous_digest, chain_digest, receipt_json,
                 evidence_bytes, body["evidence_sha256"], row_links_json),
            )
            self._verify_source_receipt_chain(conn)
            conn.commit()
        return {
            "receipt_digest": receipt_digest,
            "receipt_sequence": sequence,
            "chain_digest": chain_digest,
            "idempotent": False,
            "write": {
                "written": written,
                "duplicates": duplicates,
                "rejected": [],
                "total": len(normalized_rows),
            },
        }

    def write_historical_fetch(
        self,
        receipt: HistoricalSourceFetchReceipt,
        rows: Iterable[Mapping[str, Any]] = (),
    ) -> dict[str, Any]:
        """Append one receipt and merge its successful bars in one transaction.

        Receipt records are content-addressed and append-only. Existing daily
        successes continue to win; each link records whether a fetched bar was
        inserted, identical, or ignored because the cache already held a
        different successful value.
        """
        if self.read_only:
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_CACHE_READ_ONLY")
        if not isinstance(receipt, HistoricalSourceFetchReceipt):
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_INVALID")
        try:
            # TuShare verifies the original body together with the incoming
            # projection below, before this method opens a write transaction.
            if receipt.provider_id != "TUSHARE":
                receipt.verify()
        except HistoricalSourceReceiptError as exc:
            raise BacktestHistoryCacheError(exc.code) from exc
        symbol = _validate_symbol(receipt.symbol)
        if receipt.provider_id == "IFIND" and self._provider_id not in (None, "IFIND"):
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_SOURCE_MISMATCH")
        if "TICKFLOW" in (receipt.provider_id, self._provider_id) and receipt.provider_id != self._provider_id:
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_SOURCE_MISMATCH")
        adjustment = _validate_adjust(receipt.adjustment)
        begin, end = _validate_range(receipt.begin_date, receipt.end_date)
        normalized_rows: list[dict[str, Any]] = []
        for row in rows:
            record, reason = _validate_row(row)
            if record is None:
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_ROW_INVALID", str(reason))
            if not begin <= record["date"] <= end:
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_ROW_OUT_OF_RANGE")
            if record["provider_id"] != receipt.provider_id:
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_SOURCE_MISMATCH")
            normalized_rows.append(record)
        if receipt.provider_id == "TUSHARE":
            if self._provider_id not in (None, "TUSHARE"):
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_SOURCE_MISMATCH")
            try:
                validate_tushare_daily_receipt(receipt, normalized_rows)
            except HistoricalSourceReceiptError as exc:
                raise BacktestHistoryCacheError(exc.code) from exc
        if receipt.outcome == "SUCCESS":
            dates = tuple(row["date"] for row in normalized_rows)
            if dates != receipt.row_dates or len(set(dates)) != len(dates):
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_SCOPE_MISMATCH")
            if cache_row_set_sha256(
                normalized_rows, symbol=symbol, adjustment=adjustment,
            ) != receipt.normalized_row_set_sha256:
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_ROW_HASH_INVALID")
        elif normalized_rows:
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_SOURCE_RECEIPT_OUTCOME_MISMATCH")
        receipt_json = canonical_json_bytes(receipt.as_dict()).decode("utf-8")
        receipt_digest = receipt.content_digest
        with self._lock, self._connection(write=True) as (conn, ready):
            if not ready or not self._source_receipt_table_ready(conn):
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_CACHE_SCHEMA_MISSING")
            self._verify_source_receipt_chain(conn)
            existing = conn.execute(
                "SELECT sequence, chain_digest FROM historical_source_receipts WHERE receipt_digest=?",
                (receipt_digest,),
            ).fetchone()
            if existing is not None:
                conn.commit()
                return {
                    "receipt_digest": receipt_digest,
                    "receipt_sequence": int(existing[0]),
                    "chain_digest": existing[1],
                    "idempotent": True,
                    "write": {"written": 0, "duplicates": len(normalized_rows), "rejected": [], "total": len(normalized_rows)},
                }
            previous = conn.execute(
                "SELECT chain_digest FROM historical_source_receipts ORDER BY sequence DESC LIMIT 1"
            ).fetchone()
            previous_digest = previous[0] if previous else None
            row_links: list[dict[str, Any]] = []
            written = duplicates = 0
            last_provider: str | None = None
            for index, record in enumerate(normalized_rows):
                cursor = conn.execute(
                    "INSERT OR IGNORE INTO daily_bars "
                    "(symbol, date, adjust, open, high, low, close, volume, amount, provider_id, fetched_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (symbol, record["date"], adjustment, record["open"], record["high"],
                     record["low"], record["close"], record["volume"], record["amount"],
                     record["provider_id"], record["fetched_at"]),
                )
                if cursor.rowcount == 1:
                    disposition = "INSERTED"
                    written += 1
                    last_provider = record["provider_id"]
                else:
                    disposition = "IDENTICAL_EXISTING"
                    duplicates += 1
                stored = conn.execute(
                    "SELECT date, open, high, low, close, volume, amount FROM daily_bars "
                    "WHERE symbol=? AND date=? AND adjust=?",
                    (symbol, record["date"], adjustment),
                ).fetchone()
                if stored is None:
                    raise BacktestHistoryCacheError("BACKTEST_HISTORY_CACHE_ROW_LOST")
                stored_projection = dict(zip(
                    ("date", "open", "high", "low", "close", "volume", "amount"), stored
                ))
                incoming_projection = {
                    key: record[key] for key in ("date", "open", "high", "low", "close", "volume", "amount")
                }
                incoming_hash = cache_row_set_sha256([incoming_projection], symbol=symbol, adjustment=adjustment)
                stored_hash = cache_row_set_sha256([stored_projection], symbol=symbol, adjustment=adjustment)
                if disposition == "IDENTICAL_EXISTING" and incoming_hash != stored_hash:
                    disposition = "CONFLICT_IGNORED"
                row_links.append({
                    "index": index,
                    "symbol": symbol,
                    "date": record["date"],
                    "adjustment": adjustment,
                    "source_row_sha256": receipt.source_row_sha256[index],
                    "incoming_row": incoming_projection,
                    "incoming_row_sha256": incoming_hash,
                    "cache_disposition": disposition,
                    "stored_row_sha256": stored_hash,
                })
            if normalized_rows:
                self._refresh_coverage(conn, symbol, last_provider)
            row_links_json = canonical_json_bytes(row_links).decode("utf-8")
            sequence_row = conn.execute(
                "SELECT COALESCE(MAX(sequence), 0) + 1 FROM historical_source_receipts"
            ).fetchone()
            sequence = int(sequence_row[0])
            envelope = {
                "schema_id": "AQN-HISTORICAL-SOURCE-RECEIPT-CHAIN/1",
                "sequence": sequence,
                "previous_digest": previous_digest,
                "receipt": receipt.as_dict(),
                "row_links": row_links,
            }
            chain_digest = hashlib.sha256(canonical_json_bytes(envelope)).hexdigest()
            conn.execute(
                "INSERT INTO historical_source_receipts "
                "(sequence, receipt_digest, previous_digest, chain_digest, receipt_json, evidence, evidence_sha256, row_links_json) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (sequence, receipt_digest, previous_digest, chain_digest, receipt_json,
                 receipt.evidence_bytes, receipt.evidence_sha256, row_links_json),
            )
            conn.commit()
        return {
            "receipt_digest": receipt_digest,
            "receipt_sequence": sequence,
            "chain_digest": chain_digest,
            "idempotent": False,
            "write": {"written": written, "duplicates": duplicates, "rejected": [], "total": len(normalized_rows)},
        }

    # -- writing -------------------------------------------------------------

    def write_adjustment_factors(
        self, symbol: str, rows: Iterable[Mapping[str, Any]],
    ) -> dict[str, Any]:
        """Append immutable raw TuShare factor observations for one symbol."""
        if self.read_only:
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_CACHE_READ_ONLY")
        if self._provider_id != "TUSHARE":
            raise BacktestHistoryCacheError(
                "BACKTEST_HISTORY_ADJUSTMENT_FACTOR_PROVIDER_INVALID"
            )
        symbol = _validate_symbol(symbol)
        normalized: list[dict[str, Any]] = []
        seen: set[str] = set()
        for row in rows:
            record = _adjustment_factor_record(row)
            if record["date"] in seen:
                raise BacktestHistoryCacheError(
                    "BACKTEST_HISTORY_ADJUSTMENT_FACTOR_DUPLICATE"
                )
            seen.add(record["date"])
            normalized.append(record)

        written = 0
        duplicates = 0
        with self._lock, self._connection(write=True) as (conn, ready):
            if not ready:
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_CACHE_SCHEMA_MISSING")
            exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='adjustment_factors'"
            ).fetchone()
            if exists is None:
                raise BacktestHistoryCacheError(
                    "BACKTEST_HISTORY_ADJUSTMENT_FACTOR_SCHEMA_MISSING"
                )
            existing: dict[str, tuple[Any, ...]] = {}
            for record in normalized:
                found = conn.execute(
                    "SELECT adj_factor, provider_id, upstream, api_name, contract_id, "
                    "provider_contract_id FROM adjustment_factors "
                    "WHERE symbol = ? AND date = ?",
                    (symbol, record["date"]),
                ).fetchone()
                if found is not None:
                    identity = (
                        record["provider_id"], record["upstream"], record["api_name"],
                        record["contract_id"], record["provider_contract_id"],
                    )
                    if found[1:] != identity or Decimal(found[0]) != Decimal(record["adj_factor"]):
                        raise BacktestHistoryCacheError(
                            "BACKTEST_HISTORY_ADJUSTMENT_FACTOR_CONFLICT"
                        )
                    existing[record["date"]] = found
            for record in normalized:
                if record["date"] in existing:
                    duplicates += 1
                    continue
                conn.execute(
                    "INSERT INTO adjustment_factors "
                    "(symbol, date, adj_factor, provider_id, fetched_at, upstream, "
                    "api_name, contract_id, provider_contract_id, retrieved_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        symbol, record["date"], record["adj_factor"],
                        record["provider_id"], record["fetched_at"],
                        record["upstream"], record["api_name"], record["contract_id"],
                        record["provider_contract_id"], record["retrieved_at"],
                    ),
                )
                written += 1
            conn.commit()
        return {
            "written": written, "duplicates": duplicates,
            "rejected": [], "total": len(normalized),
        }

    def read_adjustment_factors(
        self, symbol: str, begin_date: str, end_date: str,
    ) -> tuple[dict[str, Any], ...]:
        """Read the raw immutable TuShare factors without deriving qfq rows."""
        if self._provider_id != "TUSHARE":
            raise BacktestHistoryCacheError(
                "BACKTEST_HISTORY_ADJUSTMENT_FACTOR_PROVIDER_INVALID"
            )
        symbol = _validate_symbol(symbol)
        begin, end = _validate_range(begin_date, end_date)
        with self._connection() as (conn, ready):
            if not ready:
                return ()
            exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='adjustment_factors'"
            ).fetchone()
            if exists is None:
                return ()
            values = conn.execute(
                "SELECT " + ", ".join(_ADJUSTMENT_FACTOR_COLUMNS)
                + " FROM adjustment_factors WHERE symbol = ? AND date >= ? AND date <= ? "
                "ORDER BY date",
                (symbol, begin, end),
            ).fetchall()
        normalized: list[dict[str, Any]] = []
        seen: set[str] = set()
        for values_row in values:
            record = dict(zip(_ADJUSTMENT_FACTOR_COLUMNS, values_row))
            if record["symbol"] != symbol:
                raise BacktestHistoryCacheError(
                    "BACKTEST_HISTORY_ADJUSTMENT_FACTOR_SYMBOL_INVALID"
                )
            normalized_record = _adjustment_factor_record(record)
            if normalized_record["date"] in seen:
                raise BacktestHistoryCacheError(
                    "BACKTEST_HISTORY_ADJUSTMENT_FACTOR_DUPLICATE"
                )
            seen.add(normalized_record["date"])
            normalized.append({"symbol": symbol, **normalized_record})
        return tuple(normalized)

    def write_daily_bars(
        self, symbol: str, adjust: str, rows: Iterable[Mapping[str, Any]]
    ) -> dict[str, Any]:
        """Append/merge provider rows; existing successful rows are kept.

        Returns a summary with per-batch counters: written (new rows),
        duplicates (keys already present -- the earlier successful row wins),
        rejected (one explicit reason per bad row; bad rows never block good
        rows of the same batch and are never written) and total.
        """
        if self.read_only:
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_CACHE_READ_ONLY")
        symbol = _validate_symbol(symbol)
        adjust = _validate_adjust(adjust)
        written = 0
        duplicates = 0
        rejected: list[dict[str, Any]] = []
        normalized: list[tuple[int, dict[str, Any]]] = []
        total = 0
        for index, row in enumerate(rows):
            total += 1
            record, reason = _validate_row(row)
            if record is None:
                rejected.append({"index": index, "reason": reason})
            else:
                normalized.append((index, record))
        last_provider: str | None = None
        with self._lock, self._connection(write=True) as (conn, ready):
            if not ready:
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_CACHE_SCHEMA_MISSING")
            try:
                for _index, record in normalized:
                    if (
                        "TICKFLOW" in (record["provider_id"], self._provider_id)
                        or (self._provider_id is not None
                            and record["provider_id"] != self._provider_id)
                    ):
                        rejected.append({
                            "index": _index,
                            "reason": "PROVIDER_ID_DOES_NOT_MATCH_CACHE",
                        })
                        continue
                    cursor = conn.execute(
                        "INSERT OR IGNORE INTO daily_bars "
                        "(symbol, date, adjust, open, high, low, close, "
                        " volume, amount, provider_id, fetched_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            symbol, record["date"], adjust,
                            record["open"], record["high"], record["low"],
                            record["close"], record["volume"], record["amount"],
                            record["provider_id"], record["fetched_at"],
                        ),
                    )
                    if cursor.rowcount == 1:
                        written += 1
                        last_provider = record["provider_id"]
                    else:
                        # Key already present: the earlier successful row wins.
                        duplicates += 1
            except TypeError as exc:
                raise BacktestHistoryCacheError(
                    "BACKTEST_HISTORY_CACHE_ROWS_INVALID", str(exc)
                ) from exc
            self._refresh_coverage(conn, symbol, last_provider)
            conn.commit()
        return {
            "written": written,
            "duplicates": duplicates,
            "rejected": rejected,
            "total": total,
        }

    def _refresh_coverage(
        self, conn: sqlite3.Connection, symbol: str, provider_id: str | None
    ) -> None:
        observation_keys = self._observation_row_keys(conn)
        rows = conn.execute(
            "SELECT date, adjust, provider_id FROM daily_bars WHERE symbol = ? ORDER BY date",
            (symbol,),
        ).fetchall()
        visible_rows = [
            row for row in rows
            if (symbol, row[0], row[1]) not in observation_keys
            and row[2] != OBSERVATION_PROVIDER_ID
        ]
        visible_dates = {row[0] for row in visible_rows}
        first_date = min(visible_dates) if visible_dates else None
        last_date = max(visible_dates) if visible_dates else None
        stored = conn.execute(
            "SELECT missing_dates, provider_id FROM coverage WHERE symbol = ?",
            (symbol,),
        ).fetchone()
        missing: list[str] = []
        if stored is not None and stored[0]:
            try:
                missing = [str(day) for day in json.loads(stored[0])]
            except (ValueError, TypeError):
                missing = []
        observation_dates = {
            day for row_symbol, day, _adjust in observation_keys
            if row_symbol == symbol
        }
        missing = sorted((set(missing) | observation_dates) - visible_dates)
        stored_provider = stored[1] if stored else None
        if stored_provider == OBSERVATION_PROVIDER_ID:
            stored_provider = None
        if provider_id == OBSERVATION_PROVIDER_ID:
            provider_id = None
        effective_provider = (
            provider_id or stored_provider
            or (visible_rows[-1][2] if visible_rows else None) or ""
        )
        conn.execute(
            "INSERT INTO coverage (symbol, first_date, last_date, missing_dates, provider_id) "
            "VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(symbol) DO UPDATE SET first_date=excluded.first_date, "
            "last_date=excluded.last_date, missing_dates=excluded.missing_dates, "
            "provider_id=excluded.provider_id",
            (symbol, first_date, last_date, json.dumps(missing), effective_provider),
        )

    def update_coverage(
        self,
        symbol: str,
        *,
        expected_dates: Iterable[str] | None = None,
        provider_id: str | None = None,
    ) -> dict[str, Any]:
        """Recompute missing_dates for one symbol from expected trading days.

        "expected_dates" are the trading days the caller (B2, via
        TradingCalendar) expects within the requested range; days absent
        from the cache are recorded in the contract coverage table's
        missing_dates JSON array.
        """
        symbol = _validate_symbol(symbol)
        expected: list[str] = []
        if expected_dates is not None:
            expected = sorted(
                {
                    _validate_date_value(day, "expected_date")
                    for day in expected_dates
                }
            )
        if self.read_only:
            raise BacktestHistoryCacheError("BACKTEST_HISTORY_CACHE_READ_ONLY")
        with self._lock, self._connection(write=True) as (conn, ready):
            if not ready:
                raise BacktestHistoryCacheError("BACKTEST_HISTORY_CACHE_SCHEMA_MISSING")
            observation_keys = self._observation_row_keys(conn)
            visible_rows = conn.execute(
                "SELECT date, adjust, provider_id FROM daily_bars WHERE symbol = ? ORDER BY date",
                (symbol,),
            ).fetchall()
            visible_rows = [
                row for row in visible_rows
                if (symbol, row[0], row[1]) not in observation_keys
                and row[2] != OBSERVATION_PROVIDER_ID
            ]
            present = {row[0] for row in visible_rows}
            missing = sorted(day for day in expected if day not in present)
            row = conn.execute(
                "SELECT first_date, last_date, provider_id FROM coverage "
                "WHERE symbol = ?",
                (symbol,),
            ).fetchone()
            first_date = min(present) if present else None
            last_date = max(present) if present else None
            stored_provider = row[2] if row else None
            if stored_provider == OBSERVATION_PROVIDER_ID:
                stored_provider = None
            if provider_id == OBSERVATION_PROVIDER_ID:
                provider_id = None
            effective_provider = (
                provider_id or stored_provider
                or (visible_rows[-1][2] if visible_rows else None) or ""
            )
            conn.execute(
                "INSERT INTO coverage (symbol, first_date, last_date, missing_dates, provider_id) "
                "VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT(symbol) DO UPDATE SET first_date=excluded.first_date, "
                "last_date=excluded.last_date, missing_dates=excluded.missing_dates, "
                "provider_id=excluded.provider_id",
                (symbol, first_date, last_date, json.dumps(missing), effective_provider),
            )
            conn.commit()
        return {"symbol": symbol, "missing_dates": missing}

    # -- reading -------------------------------------------------------------

    def read_daily_bars(
        self, symbol: str, begin_date: str, end_date: str, adjust: str
    ) -> tuple[dict[str, Any], ...]:
        """Read ordinary cache rows; observation-only rows are excluded."""
        return self._read_daily_bars(
            symbol, begin_date, end_date, adjust, observation_replay=False,
        )

    def read_observation_replay_daily_bars(
        self, symbol: str, begin_date: str, end_date: str, adjust: str,
    ) -> tuple[dict[str, Any], ...]:
        """Explicitly read rows linked to the non-qualified observation chain."""
        return self._read_daily_bars(
            symbol, begin_date, end_date, adjust, observation_replay=True,
        )

    def _read_daily_bars(
        self,
        symbol: str,
        begin_date: str,
        end_date: str,
        adjust: str,
        *,
        observation_replay: bool,
    ) -> tuple[dict[str, Any], ...]:
        symbol = _validate_symbol(symbol)
        adjust = _validate_adjust(adjust)
        begin, end = _validate_range(begin_date, end_date)
        with self._connection() as (conn, ready):
            if not ready:
                return ()
            observation_keys = self._observation_row_keys(conn)
            rows = conn.execute(
                "SELECT " + ", ".join(_BAR_COLUMNS) + " FROM daily_bars "
                "WHERE symbol = ? AND adjust = ? AND date >= ? AND date <= ? "
                "ORDER BY date",
                (symbol, adjust, begin, end),
            ).fetchall()
        selected = []
        for values in rows:
            row = dict(zip(_BAR_COLUMNS, values))
            key = (row["symbol"], row["date"], row["adjust"])
            is_verified_observation = key in observation_keys
            if (
                is_verified_observation
                if observation_replay
                else not is_verified_observation
                and row["provider_id"] != OBSERVATION_PROVIDER_ID
            ):
                selected.append(row)
        return tuple(selected)

    def daily_bar_count(
        self, symbol: str | None = None, adjust: str | None = None
    ) -> int:
        """Number of ordinary stored bars, excluding observation-only rows."""
        return self._daily_bar_count(symbol, adjust, observation_replay=False)

    def observation_replay_bar_count(
        self, symbol: str | None = None, adjust: str | None = None,
    ) -> int:
        """Number of verified observation rows for the explicit replay path."""
        return self._daily_bar_count(symbol, adjust, observation_replay=True)

    def _daily_bar_count(
        self,
        symbol: str | None,
        adjust: str | None,
        *,
        observation_replay: bool,
    ) -> int:
        if adjust is not None:
            adjust = _validate_adjust(adjust)
        clauses: list[str] = []
        params: list[Any] = []
        if symbol is not None:
            clauses.append("symbol = ?")
            params.append(_validate_symbol(symbol))
        if adjust is not None:
            clauses.append("adjust = ?")
            params.append(adjust)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        with self._connection() as (conn, ready):
            if not ready:
                return 0
            observation_keys = self._observation_row_keys(conn)
            row = conn.execute(
                "SELECT symbol, date, adjust, provider_id FROM daily_bars" + where, params
            ).fetchall()
        return sum(
            1 for item in row
            if (
                (item[0], item[1], item[2]) in observation_keys
                if observation_replay
                else (item[0], item[1], item[2]) not in observation_keys
                and item[3] != OBSERVATION_PROVIDER_ID
            )
        )

    def _span_first(
        self, symbol: str, adjust: str, *, observation_replay: bool = False,
    ) -> str | None:
        with self._connection() as (conn, ready):
            if not ready:
                return None
            observation_keys = self._observation_row_keys(conn)
            row = conn.execute(
                "SELECT date, provider_id FROM daily_bars WHERE symbol = ? AND adjust = ? ORDER BY date",
                (symbol, adjust),
            ).fetchall()
        values = [
            item[0] for item in row
            if (
                (symbol, item[0], adjust) in observation_keys
                if observation_replay
                else (symbol, item[0], adjust) not in observation_keys
                and item[1] != OBSERVATION_PROVIDER_ID
            )
        ]
        return values[0] if values else None

    def _span_last(
        self, symbol: str, adjust: str, *, observation_replay: bool = False,
    ) -> str | None:
        with self._connection() as (conn, ready):
            if not ready:
                return None
            observation_keys = self._observation_row_keys(conn)
            row = conn.execute(
                "SELECT date, provider_id FROM daily_bars WHERE symbol = ? AND adjust = ? ORDER BY date DESC",
                (symbol, adjust),
            ).fetchall()
        values = [
            item[0] for item in row
            if (
                (symbol, item[0], adjust) in observation_keys
                if observation_replay
                else (symbol, item[0], adjust) not in observation_keys
                and item[1] != OBSERVATION_PROVIDER_ID
            )
        ]
        return values[0] if values else None

    def read_view(
        self,
        symbol: str,
        begin_date: str,
        end_date: str,
        adjust: str,
        *,
        expected_dates: Iterable[str] | None = None,
        fallback: bool = False,
    ) -> dict[str, Any]:
        """Read the ordinary cache plus its data-gap annotation structure."""
        return self._read_view(
            symbol, begin_date, end_date, adjust,
            expected_dates=expected_dates, fallback=fallback,
            observation_replay=False,
        )

    def read_observation_replay_view(
        self,
        symbol: str,
        begin_date: str,
        end_date: str,
        adjust: str = "raw",
        *,
        expected_dates: Iterable[str] | None = None,
    ) -> dict[str, Any]:
        """Read only verified observation rows for an explicit research replay."""
        return self._read_view(
            symbol, begin_date, end_date, adjust,
            expected_dates=expected_dates, fallback=False,
            observation_replay=True,
        )

    def _read_view(
        self,
        symbol: str,
        begin_date: str,
        end_date: str,
        adjust: str,
        *,
        expected_dates: Iterable[str] | None,
        fallback: bool,
        observation_replay: bool,
    ) -> dict[str, Any]:
        """Build a regular or explicitly observation-only cache view.

        "expected_dates" (optional) are the trading days the caller expects
        in the range; every expected day without a stored bar becomes one
        gaps entry shaped like the C1 data_gap items ({"symbol", "date",
        "reason"}).  "fallback=True" marks the read as an offline cache
        fallback (reason CACHE_FALLBACK for holes inside the cached
        coverage span).  "cache_empty" is True when the cache holds no bar
        at all for (symbol, adjust) -- the decidable condition the upper
        layer combines with "no rows in range" to raise BACKTEST_DATA_GAP.
        """
        symbol = _validate_symbol(symbol)
        adjust = _validate_adjust(adjust)
        begin, end = _validate_range(begin_date, end_date)
        if observation_replay:
            rows = self.read_observation_replay_daily_bars(symbol, begin, end, adjust)
            total_for_key = self.observation_replay_bar_count(symbol, adjust)
        else:
            rows = self.read_daily_bars(symbol, begin, end, adjust)
            total_for_key = self.daily_bar_count(symbol, adjust)
        gaps: list[dict[str, str]] = []
        if expected_dates is not None:
            cached_dates = {row["date"] for row in rows}
            expected = sorted(
                {
                    _validate_date_value(day, "expected_date")
                    for day in expected_dates
                }
            )
            if total_for_key == 0:
                # Whole segment missing: UNCOVERED for every expected day.
                gaps = [
                    {"symbol": symbol, "date": day, "reason": "UNCOVERED"}
                    for day in expected
                    if begin <= day <= end
                ]
            else:
                span_first = self._span_first(
                    symbol, adjust, observation_replay=observation_replay,
                )
                span_last = self._span_last(
                    symbol, adjust, observation_replay=observation_replay,
                )
                for day in expected:
                    if day in cached_dates or not (begin <= day <= end):
                        continue
                    inside = (
                        span_first is not None
                        and span_first <= day <= (span_last or "")
                    )
                    if inside:
                        reason = "CACHE_FALLBACK" if fallback else "NO_EVENT_CANDIDATE"
                    else:
                        reason = "UNCOVERED"
                    gaps.append({"symbol": symbol, "date": day, "reason": reason})
        return {
            "symbol": symbol,
            "adjust": adjust,
            "begin_date": begin,
            "end_date": end,
            "rows": list(rows),
            "gaps": gaps,
            "covered": bool(rows),
            "cache_empty": total_for_key == 0,
        }

    def get_coverage(self, symbol: str) -> dict[str, Any] | None:
        """Ordinary cache coverage, with observation-only dates treated as absent."""
        symbol = _validate_symbol(symbol)
        with self._connection() as (conn, ready):
            if not ready:
                return None
            observation_keys = self._observation_row_keys(conn)
            visible_rows = conn.execute(
                "SELECT date, adjust, provider_id FROM daily_bars WHERE symbol = ? ORDER BY date",
                (symbol,),
            ).fetchall()
            visible_rows = [
                item for item in visible_rows
                if (symbol, item[0], item[1]) not in observation_keys
                and item[2] != OBSERVATION_PROVIDER_ID
            ]
            row = conn.execute(
                "SELECT first_date, last_date, missing_dates, provider_id "
                "FROM coverage WHERE symbol = ?",
                (symbol,),
            ).fetchone()
        if row is None:
            return None
        try:
            missing = [str(day) for day in json.loads(row[2])] if row[2] else []
        except (ValueError, TypeError):
            missing = []
        observation_dates = {
            day for row_symbol, day, _adjust in observation_keys
            if row_symbol == symbol
        }
        visible_dates = {item[0] for item in visible_rows}
        missing = sorted((set(missing) | observation_dates) - visible_dates)
        first_date = min(visible_dates) if visible_dates else None
        last_date = max(visible_dates) if visible_dates else None
        provider_id = row[3]
        if provider_id == OBSERVATION_PROVIDER_ID:
            provider_id = None
        if provider_id is None and visible_rows:
            provider_id = visible_rows[-1][2]
        return {
            "symbol": symbol,
            "first_date": first_date,
            "last_date": last_date,
            "missing_dates": missing,
            "provider_id": provider_id,
        }

    def meta(self) -> dict[str, str]:
        """Contract meta table as a plain dict (empty when degraded)."""
        with self._connection() as (conn, ready):
            if not ready:
                return {}
            return {
                str(row[0]): str(row[1])
                for row in conn.execute("SELECT k, v FROM meta")
            }

    # -- lifecycle -----------------------------------------------------------

    def close(self) -> None:
        # Connections are scoped to each lease operation and are already closed.
        return None

    def __enter__(self) -> "BacktestHistoryCache":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()


__all__ = [
    "ADJUST_VALUES",
    "BacktestHistoryCache",
    "BacktestHistoryCacheError",
    "FETCH_POLICY",
    "GAP_REASONS",
    "PROVIDER_IDS",
    "SCHEMA_VERSION",
]
