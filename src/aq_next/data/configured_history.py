"""Protected, bounded Tushare/iFinD/HiThink daily-history fetches.

These adapters provide research-only raw daily OHLCV. Their result is kept in
the original BacktestHistoryCache, partitioned by provider, and never grants
Paper or execution eligibility. HiThink manual reads are the current
exception: they return rows only and are refused by the cache writer until a
later task enables caching for that source.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from contextlib import contextmanager, nullcontext
from decimal import Decimal
import importlib
import json
import math
from pathlib import Path
import re
from typing import Any, Callable, Mapping

from aq_next.data.backtest_history_cache import (
    BacktestHistoryCache,
    BacktestHistoryCacheError,
    _valid_iso8601,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.data.free_market_data import HITHINK_FINANCE_PROVIDER_CONTRACT_ID
from aq_next.data.source_settings import DataSourceSettings, _FIELDS
from aq_next.data.historical_source_receipts import (
    HistoricalSourceFetchReceipt,
    HistoricalSourceReceiptError,
    cache_row_set_sha256,
    validate_tushare_daily_receipt,
    validate_ifind_daily_receipt,
)


CONFIGURED_HISTORY_PROVIDERS = ("TUSHARE", "IFIND", "HITHINK_FINANCE_API")
MAX_RANGE_DAYS = 366
MAX_ROWS = 1000
INTERNAL_MAX_SEGMENTS = 6
_SYMBOL = re.compile(r"^(?P<code>[0-9]{6})(?:\.(?P<exchange>SH|SZ|BJ))?$", re.IGNORECASE)
_SAFE_PROVIDER_ERROR = re.compile(r"^(?:TUSHARE|IFIND|HITHINK)_[A-Z0-9_]{1,80}$")

_PROVIDER_CONTRACTS = {
    "TUSHARE": {
        "module": "aq_next.data.tushare_history",
        "adapter_names": ("TushareHistoryAdapter",),
        "base_url": "https://api.tushare.pro",
        "auth_modes": {"token"},
        "upstream": "TUSHARE_PRO",
        "contract_id": "tushare_daily_history",
    },
    "IFIND": {
        "module": "aq_next.data.ifind_history",
        "adapter_names": ("IfindHistoryAdapter", "IFindHistoryAdapter"),
        "base_url": "https://quantapi.51ifind.com/api/v1",
        "auth_modes": {"access_token", "refresh_token"},
        "upstream": "IFIND_QUANTAPI",
        "contract_id": "ifind_daily_history",
    },
    "HITHINK_FINANCE_API": {
        "module": "aq_next.data.configured_hithink",
        "adapter_names": ("ConfiguredHithinkAdapter",),
        "base_url": "https://fuyao.aicubes.cn",
        "auth_modes": {"api_key_header"},
        "upstream": "HITHINK_FUYAO",
        "contract_id": HITHINK_FINANCE_PROVIDER_CONTRACT_ID,
    },
}


class ConfiguredHistoryError(ValueError):
    """Stable public error code that never carries adapter error text."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def configured_history_cache_path(profile_root: str | Path, provider_id: str) -> Path:
    """Return the original profile's cache file isolated to one provider."""
    if provider_id not in CONFIGURED_HISTORY_PROVIDERS:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROVIDER_INVALID")
    if provider_id == "HITHINK_FINANCE_API":
        # Manual HiThink reads stay read-only until a later task enables caching.
        raise ConfiguredHistoryError("HITHINK_CACHE_NOT_ENABLED")
    return (
        Path(profile_root) / "data" / "backtest" / "source-cache"
        / provider_id / "history-cache.sqlite3"
    )


def _canonical_symbol(value: Any) -> tuple[str, str]:
    if type(value) is not str or value != value.strip():
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_SYMBOL_INVALID")
    match = _SYMBOL.fullmatch(value)
    if match is None:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_SYMBOL_INVALID")
    code = match.group("code")
    exchange = match.group("exchange")
    if exchange is None:
        exchange = (
            "BJ" if code.startswith(("4", "8", "920"))
            else "SH" if code.startswith(("5", "6", "9"))
            else "SZ"
        )
    return code + "." + exchange.upper(), code


def _date(value: Any) -> date:
    if type(value) is not str:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_DATE_RANGE_INVALID")
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_DATE_RANGE_INVALID") from None
    if parsed.isoformat() != value:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_DATE_RANGE_INVALID")
    return parsed


def _now(clock: Callable[[], Any] | None) -> str:
    value = clock() if clock is not None else datetime.now(timezone.utc)
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_CLOCK_INVALID")
        return value.isoformat()
    if type(value) is str and _valid_iso8601(value):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is not None and parsed.utcoffset() is not None:
            return parsed.isoformat()
    raise ConfiguredHistoryError("CONFIGURED_HISTORY_CLOCK_INVALID")


def _number(value: Any, field: str, *, positive: bool) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float, str, Decimal)):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    try:
        parsed = float(str(value).strip())
    except (TypeError, ValueError):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID") from None
    if not math.isfinite(parsed) or (parsed <= 0 if positive else parsed < 0):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    return parsed


def _safe_adapter_error(provider_id: str, exc: Exception) -> ConfiguredHistoryError:
    code = getattr(exc, "code", None)
    if type(code) is str and _SAFE_PROVIDER_ERROR.fullmatch(code):
        return ConfiguredHistoryError(code)
    return ConfiguredHistoryError(provider_id + "_REQUEST_FAILED")


def _response_evidence_summary(receipts, rows) -> dict[str, Any]:
    covered = {day for receipt in receipts for day in receipt.row_dates}
    dates = {row["date"] for row in rows}
    status = (
        "RAW_RESPONSE_RENORMALIZED" if receipts and covered == dates
        else "PARTIAL_RAW_RESPONSE" if receipts
        else "RAW_RESPONSE_UNAVAILABLE"
    )
    if receipts and all(receipt.provider_id == "IFIND" for receipt in receipts):
        status = "OHLC_RESPONSE_REPARSED_UNITS_UNVERIFIED" if rows else "EMPTY_RESPONSE_REPARSED"
    return {
        "status": status, "receipt_count": len(receipts),
        "rights_status": "RIGHTS_UNKNOWN", "source_authenticity": "UNVERIFIED",
    }


def _validated_source_fetch_receipts(response, rows, *, canonical, cache_symbol, first, last,
                                     provider_id="TUSHARE", ifind_contract=None):
    """Keep private originals only after exact original-request/row checks."""
    if "_source_fetch_receipts" not in response:
        return ()  # Existing injected/legacy adapters make no raw-body claim.
    receipts = response["_source_fetch_receipts"]
    if type(receipts) is not tuple or not 0 < len(receipts) <= INTERNAL_MAX_SEGMENTS:
        raise ConfiguredHistoryError(provider_id + "_SOURCE_EVIDENCE_INVALID")
    validator = validate_ifind_daily_receipt if provider_id == "IFIND" else validate_tushare_daily_receipt
    by_date = {row["date"]: row for row in rows}
    covered = set()
    next_start = first
    try:
        for receipt in receipts:
            if (type(receipt) is not HistoricalSourceFetchReceipt
                    or receipt.provider_id != provider_id or receipt.symbol != cache_symbol
                    or receipt.instrument_id != "CN." + canonical[-2:] + "." + cache_symbol
                    or receipt.adjustment != "raw"
                    or receipt.begin_date != next_start.isoformat()
                    or not receipt.begin_date <= receipt.end_date <= last.isoformat()):
                raise ValueError("scope")
            if ifind_contract is not None and any(
                getattr(receipt, field) != ifind_contract[field]
                for field in ("provider_contract_id", "adapter_version", "upstream")
            ):
                raise ValueError("protocol")
            receipt.verify()
            if any(day not in by_date or day in covered for day in receipt.row_dates):
                raise ValueError("rows")
            selected = [by_date[day] for day in receipt.row_dates]
            validator(receipt, selected)
            covered.update(receipt.row_dates)
            next_start = date.fromisoformat(receipt.end_date) + timedelta(days=1)
        if covered != set(by_date) or next_start != last + timedelta(days=1):
            raise ValueError("coverage")
    except (HistoricalSourceReceiptError, ValueError, TypeError, KeyError):
        raise ConfiguredHistoryError(provider_id + "_SOURCE_EVIDENCE_INVALID") from None
    return receipts


def _receipt_for_cache_symbol(receipt, rows, symbol):
    if receipt.symbol == symbol:
        return receipt
    # The service's existing key is bare code; Runner also accepts explicit
    # exchange suffixes. Preserve the caller's original cache namespace while
    # retaining the same observed request, response and acquisition context.
    return HistoricalSourceFetchReceipt.create(
        provider_id=receipt.provider_id, provider_contract_id=receipt.provider_contract_id,
        adapter_version=receipt.adapter_version, upstream=receipt.upstream,
        symbol=symbol, instrument_id=receipt.instrument_id,
        begin_date=receipt.begin_date, end_date=receipt.end_date,
        adjustment=receipt.adjustment, query=json.loads(receipt.query_json),
        outcome=receipt.outcome, acquired_at_start=receipt.acquired_at_start,
        acquired_at_end=receipt.acquired_at_end, evidence_kind=receipt.evidence_kind,
        evidence_bytes=receipt.evidence_bytes, http_status=receipt.http_status,
        source_available_at=receipt.source_available_at,
        source_revision_id=receipt.source_revision_id,
        row_dates=receipt.row_dates, source_row_sha256=receipt.source_row_sha256,
        normalized_row_set_sha256=(cache_row_set_sha256(rows, symbol=symbol, adjustment=receipt.adjustment)
                                   if receipt.outcome == "SUCCESS" else None),
        rights_status=receipt.rights_status, error_code=receipt.error_code, error_type=receipt.error_type,
    )


def write_configured_history_result(
    cache: BacktestHistoryCache, result: Mapping[str, Any], *, cache_symbol: str | None = None,
) -> dict[str, Any]:
    """Use the existing receipt transaction for captured configured rows.

    Old row-only adapters retain their original write path. Every supplied
    receipt and all row assignments are checked before the first cache write.
    """
    rows = result["rows"]
    provider_id = result["provider_id"]
    if provider_id == "HITHINK_FINANCE_API":
        # HiThink manual reads never reach the configured source cache.
        raise ConfiguredHistoryError("HITHINK_CACHE_NOT_ENABLED")
    evidence_error = provider_id + "_SOURCE_EVIDENCE_INVALID"
    validator = validate_ifind_daily_receipt if provider_id == "IFIND" else validate_tushare_daily_receipt
    target_symbol = result["cache_symbol"] if cache_symbol is None else cache_symbol
    if _canonical_symbol(target_symbol)[0] != result["symbol"]:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
    receipts = result.get("_source_fetch_receipts", ())
    if type(receipts) is not tuple or len(receipts) > INTERNAL_MAX_SEGMENTS * INTERNAL_MAX_SEGMENTS:
        raise ConfiguredHistoryError(evidence_error)
    if not receipts:
        if provider_id == "IFIND":
            if any(row.get("volume") is not None or row.get("amount") is not None for row in rows):
                raise ConfiguredHistoryError("IFIND_VOLUME_AMOUNT_UNVERIFIED")
            return {"write": {"written": 0, "duplicates": 0, "rejected": [], "total": 0},
                    "source_receipts": []}
        return {"write": cache.write_daily_bars(target_symbol, result["adjust"], rows),
                "source_receipts": []}
    if provider_id not in {"TUSHARE", "IFIND"} or result["adjust"] != "raw":
        raise ConfiguredHistoryError(evidence_error)
    by_date = {row["date"]: row for row in rows}
    if len(by_date) != len(rows):
        raise ConfiguredHistoryError(evidence_error)
    covered, assignments = set(), []
    try:
        for receipt in receipts:
            if (type(receipt) is not HistoricalSourceFetchReceipt
                    or receipt.provider_id != provider_id or receipt.symbol != result["cache_symbol"]
                    or receipt.adjustment != "raw"
                    or any(day not in by_date or day in covered for day in receipt.row_dates)):
                raise ValueError("scope")
            receipt.verify()
            selected = [by_date[day] for day in receipt.row_dates]
            validator(receipt, selected)
            receipt = _receipt_for_cache_symbol(receipt, selected, target_symbol)
            receipt.verify()
            validator(receipt, selected)
            assignments.append((receipt, [] if provider_id == "IFIND" else selected))
            covered.update(receipt.row_dates)
    except (HistoricalSourceReceiptError, ValueError, TypeError, KeyError):
        raise ConfiguredHistoryError(evidence_error) from None
    if provider_id == "IFIND" and covered != set(by_date):
        raise ConfiguredHistoryError(evidence_error)
    writes, summaries = [], []
    for receipt, selected in assignments:
        stored = cache.write_historical_fetch(receipt, selected)
        writes.append(stored["write"])
        summaries.append({key: stored[key] for key in (
            "receipt_digest", "receipt_sequence", "chain_digest", "idempotent",
        )})
    uncovered = [row for row in rows if row["date"] not in covered]
    if uncovered:
        writes.append(cache.write_daily_bars(target_symbol, result["adjust"], uncovered))
    return {
        "write": {
            "written": sum(item["written"] for item in writes),
            "duplicates": sum(item["duplicates"] for item in writes),
            "rejected": [entry for item in writes for entry in item["rejected"]],
            "total": sum(item["total"] for item in writes),
        },
        "source_receipts": summaries,
    }


def _internal_limits(provider_id: str) -> tuple[int, int, int]:
    if provider_id not in CONFIGURED_HISTORY_PROVIDERS:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROVIDER_INVALID")
    contract = _PROVIDER_CONTRACTS[provider_id]
    try:
        owner = importlib.import_module(contract["module"])
    except (ImportError, ModuleNotFoundError):
        owner = None
    if provider_id == "TUSHARE":
        owner_range = getattr(owner, "MAX_RANGE_DAYS", 30 * MAX_RANGE_DAYS)
        owner_segments = getattr(owner, "MAX_SEGMENTS", INTERNAL_MAX_SEGMENTS)
        owner_rows = getattr(owner, "MAX_TOTAL_ROWS", MAX_ROWS * INTERNAL_MAX_SEGMENTS)
    else:
        owner_range = getattr(owner, "MAX_DATE_SPAN_DAYS", 20_000) + 1
        owner_segments = INTERNAL_MAX_SEGMENTS
        owner_rows = getattr(owner, "MAX_ROWS", MAX_ROWS * INTERNAL_MAX_SEGMENTS)
    if any(type(value) is not int or value <= 0 for value in (owner_range, owner_segments, owner_rows)):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_LIMIT_INVALID")
    segment_limit = min(INTERNAL_MAX_SEGMENTS, owner_segments)
    total_range_limit = min(owner_range, MAX_RANGE_DAYS * segment_limit)
    total_row_limit = min(owner_rows, MAX_ROWS * segment_limit)
    return total_range_limit, segment_limit, total_row_limit


def _internal_date_segments(
    provider_id: str, first: date, last: date,
) -> tuple[tuple[date, date], ...]:
    """Split Runner-only ranges into bounded, contiguous, non-overlapping spans."""
    if first > last:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_DATE_RANGE_INVALID")
    total_range_limit, segment_limit, _total_row_limit = _internal_limits(provider_id)
    inclusive_days = (last - first).days + 1
    if inclusive_days > total_range_limit:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_DATE_RANGE_INVALID")
    segments: list[tuple[date, date]] = []
    current = first
    while current <= last:
        segment_end = min(last, current + timedelta(days=MAX_RANGE_DAYS - 1))
        segments.append((current, segment_end))
        current = segment_end + timedelta(days=1)
    if len(segments) > segment_limit:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_DATE_RANGE_INVALID")
    return tuple(segments)


def _default_adapter_factory(provider_id: str, config: Mapping[str, Any], credentials: Mapping[str, str]):
    contract = _PROVIDER_CONTRACTS[provider_id]
    try:
        module = importlib.import_module(contract["module"])
    except (ImportError, ModuleNotFoundError):
        raise ConfiguredHistoryError(provider_id + "_ADAPTER_UNAVAILABLE") from None
    adapter_type = next(
        (getattr(module, name, None) for name in contract["adapter_names"]
         if callable(getattr(module, name, None))),
        None,
    )
    if adapter_type is None:
        raise ConfiguredHistoryError(provider_id + "_ADAPTER_UNAVAILABLE")
    try:
        return adapter_type(dict(config), dict(credentials))
    except Exception as exc:  # adapter constructor text may contain secrets
        raise ConfiguredHistoryError(provider_id + "_CONFIG_INVALID") from None


def _load_binding(
    provider_id: str,
    settings: DataSourceSettings,
) -> tuple[dict[str, Any], dict[str, str]]:
    try:
        binding = settings.protected_history_binding(provider_id)
    except Exception:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_CONFIGURATION_UNAVAILABLE") from None
    if type(binding) is not dict:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_CONFIGURATION_UNAVAILABLE")
    config, credentials = binding.get("config"), binding.get("credentials")
    contract = _PROVIDER_CONTRACTS[provider_id]
    if type(config) is not dict or type(credentials) is not dict:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_CONFIGURATION_INVALID")
    if (
        config.get("provider_id") != provider_id
        or config.get("connection_mode") != "http"
        or config.get("base_url", "").rstrip("/") != contract["base_url"]
        or config.get("auth_mode") not in contract["auth_modes"]
        or type(config.get("timeout")) not in (int, float)
        or not 1 <= config["timeout"] <= 60
    ):
        raise ConfiguredHistoryError(provider_id + "_CONFIG_INVALID")
    if provider_id == "IFIND":
        _ifind_protocol_metadata(config)
    # Exactly one required credential field per configured auth mode: the
    # existing TUSHARE token / iFinD access_token binding and the HiThink
    # X-api-key binding (``api_key``) all resolve through the same store map.
    required = _FIELDS[config["auth_mode"]][0]
    credential = credentials.get(required)
    if type(credential) is not str or not credential.strip():
        raise ConfiguredHistoryError(provider_id + "_CREDENTIALS_MISSING")
    return dict(config), dict(credentials)


@contextmanager
def _ifind_local_revision_scope(settings, binding_revision, *, provider_id="IFIND"):
    # The original settings mutation lock serializes only the final local
    # recheck/write with configuration saves. Follow the original store decorator
    # order: Lease scope, Windows path gate, then settings lock. The path gate
    # is reentrant for nested revision reads and minute-store commits.
    # Provider I/O is already over.
    from .source_settings import _LOCK as source_settings_lock
    try:
        with (settings._profile_lease.operation(),
              settings._profile_lease.store_path_scope(settings._profile_store_target),
              source_settings_lock):
            if settings.revision(provider_id) != binding_revision:
                raise ConfiguredHistoryError(provider_id + "_SOURCE_REVISION_CHANGED")
            yield
    except ProfileLeaseError as exc:
        raise ConfiguredHistoryError(exc.code) from None


def _ifind_binding_revision(config, expected=None, *, provider_id="IFIND"):
    revision = config.get("source_revision")
    status = config.get("source_revision_status", "LEGACY_UNTRACKED")
    invalid = provider_id + "_SOURCE_REVISION_INVALID"
    changed = provider_id + "_SOURCE_REVISION_CHANGED"
    if status not in {"TRACKED", "LEGACY_UNTRACKED", "UNSAVED", "EXTERNAL_ENV_UNTRACKED", "STORAGE_INVALID"}:
        raise ConfiguredHistoryError(invalid)
    if ((status == "TRACKED" and (type(revision) is not str or re.fullmatch(r"dsr_[0-9a-f]{32}", revision) is None))
            or (status != "TRACKED" and revision is not None)):
        raise ConfiguredHistoryError(invalid)
    if expected is not None:
        if type(expected) is not str or re.fullmatch(r"dsr_[0-9a-f]{32}", expected) is None:
            raise ConfiguredHistoryError(invalid)
        if status != "TRACKED" or revision != expected:
            raise ConfiguredHistoryError(changed)
    return {"source_revision": revision, "source_revision_status": status}


def _ifind_protocol_metadata(config: Mapping[str, Any]) -> dict[str, Any]:
    from .ifind_history import IfindHistoryError, history_protocol_contract
    try:
        return history_protocol_contract(config.get("history_protocol", "cmd_history_quotation"))
    except IfindHistoryError as exc:
        raise ConfiguredHistoryError(exc.code) from None


def fetch_configured_history_rows(
    *,
    provider_id: str,
    symbol: str,
    start: str,
    end: str,
    adjust: str = "raw",
    settings: DataSourceSettings,
    adapter_factory: Callable[[str, Mapping[str, Any], Mapping[str, str]], Any] | None = None,
    clock: Callable[[], Any] | None = None,
    expected_source_revision: str | None = None,
) -> dict[str, Any]:
    """Fetch and strictly normalize one owner-adapter daily response.

    Provider imports are deferred until a fetch is requested. The function
    reads configuration and credentials through the original protected store,
    releases that short read scope, and only then performs adapter I/O.
    """
    if provider_id not in CONFIGURED_HISTORY_PROVIDERS:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROVIDER_INVALID")
    canonical, cache_symbol = _canonical_symbol(symbol)
    first, last = _date(start), _date(end)
    if first > last or (last - first).days >= MAX_RANGE_DAYS:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_DATE_RANGE_INVALID")
    if adjust != "raw":
        raise ConfiguredHistoryError(provider_id + "_ADJUST_UNSUPPORTED")
    if type(settings) is not DataSourceSettings:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_SETTINGS_REQUIRED")
    config, credentials = _load_binding(provider_id, settings)
    binding_revision = (
        _ifind_binding_revision(config, expected_source_revision, provider_id=provider_id)
        if provider_id in {"IFIND", "HITHINK_FINANCE_API"} else {}
    )
    contract = _PROVIDER_CONTRACTS[provider_id]
    ifind_contract = _ifind_protocol_metadata(config) if provider_id == "IFIND" else None
    factory = adapter_factory or _default_adapter_factory
    lifecycle = None
    if provider_id == "HITHINK_FINANCE_API":
        # One short scope snapshots the saved revision and the account Lease
        # lifecycle before dispatch; no Lease is held across provider I/O.
        with _ifind_local_revision_scope(settings, binding_revision, provider_id=provider_id):
            lifecycle = settings._profile_lease.observe_lifecycle()
    try:
        adapter = factory(provider_id, config, credentials)
        response = adapter.fetch_daily(canonical, start, end, adjust="raw")
    except ConfiguredHistoryError:
        raise
    except Exception as exc:
        raise _safe_adapter_error(provider_id, exc) from None
    if lifecycle is not None:
        # A response that arrives after a configuration save or a lifecycle
        # change is rejected instead of being published as a current read.
        with _ifind_local_revision_scope(settings, binding_revision, provider_id=provider_id):
            settings._profile_lease.revalidate_lifecycle(lifecycle)
    if not isinstance(response, Mapping):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    raw_rows = response.get("rows")
    raw_source = response.get("source")
    raw_missing = response.get("missing")
    if not isinstance(raw_rows, list) or not isinstance(raw_source, Mapping) or not isinstance(raw_missing, (list, tuple)):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    if len(raw_rows) > MAX_ROWS:
        raise ConfiguredHistoryError(provider_id + "_ROW_LIMIT_EXCEEDED")
    source_provider = raw_source.get("provider_id")
    if source_provider is not None and source_provider != provider_id:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
    source_symbol = raw_source.get("symbol")
    if source_symbol is not None and source_symbol != canonical:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
    for field, requested in (("requested_start", first), ("requested_end", last)):
        source_date = raw_source.get(field)
        if source_date is not None:
            try:
                parsed_source_date = _date(source_date)
            except ConfiguredHistoryError:
                raise ConfiguredHistoryError(
                    "CONFIGURED_HISTORY_SOURCE_MISMATCH"
                ) from None
            if parsed_source_date != requested:
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
    if provider_id == "TUSHARE":
        if (
            raw_source.get("upstream", contract["upstream"]) != contract["upstream"]
            or raw_source.get(
                "provider_contract_id", contract["contract_id"],
            ) != contract["contract_id"]
            or raw_source.get("api_name", "daily") != "daily"
        ):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
    if provider_id == "HITHINK_FINANCE_API":
        if (
            raw_source.get("upstream", contract["upstream"]) != contract["upstream"]
            or raw_source.get("contract_id", contract["contract_id"]) != contract["contract_id"]
            or raw_source.get("interval", "1d") != "1d"
            or raw_source.get("adjust", "raw") != "raw"
        ):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
    if ifind_contract is not None:
        # New protocol selection cannot silently use an injected legacy adapter.
        # Old row-only adapters may omit metadata, but any stated identity must
        # agree with their original protocol.
        required = ifind_contract["history_protocol"] == "history_data"
        for field, expected in {**ifind_contract, "adjust": "raw"}.items():
            if (required or field in raw_source) and raw_source.get(field) != expected:
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
    fetched_now = _now(clock)
    normalized: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in raw_rows:
        if not isinstance(row, Mapping):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        try:
            day = _date(row.get("date"))
        except ConfiguredHistoryError:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID") from None
        day_text = day.isoformat()
        if not first <= day <= last or day_text in seen:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        row_symbol = row.get("symbol")
        if row_symbol is not None and row_symbol not in {canonical, cache_symbol}:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
        if row.get("provider_id") != provider_id:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
        fetched_at = row.get("fetched_at")
        if type(fetched_at) is not str or not _valid_iso8601(fetched_at):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        try:
            parsed_fetched = datetime.fromisoformat(fetched_at.replace("Z", "+00:00"))
        except ValueError:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID") from None
        if parsed_fetched.tzinfo is None or parsed_fetched.utcoffset() is None:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        values = {
            name: _number(row.get(name), name, positive=name in {"open", "high", "low", "close"})
            for name in ("open", "high", "low", "close")
        }
        for field in ("volume", "amount"):
            if provider_id == "IFIND":
                if row.get(field) is not None:
                    raise ConfiguredHistoryError("IFIND_VOLUME_AMOUNT_UNVERIFIED")
                values[field] = None
            else:
                values[field] = _number(row.get(field), field, positive=False)
        if (
            values["low"] > min(values["open"], values["close"])
            or values["high"] < max(values["open"], values["close"])
            or values["low"] > values["high"]
        ):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        normalized.append({
            "symbol": cache_symbol,
            "date": day_text,
            **values,
            "provider_id": provider_id,
            "fetched_at": parsed_fetched.isoformat(),
        })
        seen.add(day_text)
    missing: list[dict[str, Any]] = []
    for item in raw_missing:
        if isinstance(item, Mapping):
            missing_provider = item.get("provider_id", provider_id)
            code = item.get("code")
            if (
                missing_provider != provider_id
                or type(code) is not str
                or not _SAFE_PROVIDER_ERROR.fullmatch(code)
            ):
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
            entry: dict[str, Any] = {"provider_id": provider_id, "code": code}
            field = item.get("field")
            if field is not None:
                if field not in {"symbol", "date", "open", "high", "low", "close", "volume", "amount"}:
                    raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
                entry["field"] = field
            if item.get("date") is not None:
                try:
                    missing_day = _date(item["date"])
                except ConfiguredHistoryError:
                    raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID") from None
                if not first <= missing_day <= last:
                    raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
                entry["date"] = missing_day.isoformat()
            for numeric_field in ("http_status", "provider_error_code"):
                number = item.get(numeric_field)
                if number is not None:
                    if type(number) is not int or (number < 0 and not (
                            provider_id == "IFIND" and numeric_field == "provider_error_code")):
                        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
                    entry[numeric_field] = number
            missing.append(entry)
        else:
            try:
                day = _date(item)
            except ConfiguredHistoryError:
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID") from None
            if not first <= day <= last or day.isoformat() in seen:
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
            missing.append({"date": day.isoformat(), "code": "SOURCE_ROW_MISSING"})
    if not normalized and not missing:
        raise ConfiguredHistoryError(provider_id + "_DATA_EMPTY")
    normalized.sort(key=lambda item: item["date"])
    contract = _PROVIDER_CONTRACTS[provider_id]
    receipts = _validated_source_fetch_receipts(
        response, normalized, canonical=canonical, cache_symbol=cache_symbol,
        first=first, last=last, provider_id=provider_id,
        ifind_contract=ifind_contract,
    )
    return {
        "provider_id": provider_id,
        "symbol": canonical,
        "cache_symbol": cache_symbol,
        "adjust": "raw",
        "rows": normalized,
        "source": {
            "provider_id": provider_id,
            "upstream": contract["upstream"],
            "contract_id": contract["contract_id"],
            **({**ifind_contract, "contract_id": ifind_contract["provider_contract_id"],
                "adjust": "raw", "currency_parameter": "YSHB",
                "price_currency": "PROVIDER_ORIGINAL_CURRENCY"}
               if ifind_contract is not None else {}),
            **({"interval": "1d", "volume_unit": "股", "amount_unit": "原币",
                "currency": "CNY", "coverage": "UNKNOWN"}
               if provider_id == "HITHINK_FINANCE_API" else {}),
            "retrieved_at": fetched_now,
            **binding_revision,
            **({"response_evidence": _response_evidence_summary(receipts, normalized)}
               if provider_id in {"TUSHARE", "IFIND"} else {}),
            **({
                "status": raw_source["status"],
            } if type(raw_source.get("status")) is str
                and re.fullmatch(r"[A-Z0-9_]{1,80}", raw_source["status"]) else {}),
        },
        "missing": missing,
        "paper_data_eligible": False,
        "execution_authority": False,
        **({"model_input_authorized": False} if provider_id == "HITHINK_FINANCE_API" else {}),
        **({"_source_fetch_receipts": receipts} if receipts else {}),
    }


def fetch_configured_history_range_rows(
    *,
    provider_id: str,
    symbol: str,
    start: str,
    end: str,
    adjust: str = "raw",
    settings: DataSourceSettings,
    adapter_factory: Callable[[str, Mapping[str, Any], Mapping[str, str]], Any] | None = None,
    clock: Callable[[], Any] | None = None,
) -> dict[str, Any]:
    """Fetch a Runner range in complete, bounded, non-overlapping batches.

    Each owner call still receives the existing 366-day/1,000-row contract.
    The whole result is normalized and identity-checked before its caller can
    publish any rows to a cache.
    """
    if provider_id not in CONFIGURED_HISTORY_PROVIDERS:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROVIDER_INVALID")
    canonical, cache_symbol = _canonical_symbol(symbol)
    first, last = _date(start), _date(end)
    segments = _internal_date_segments(provider_id, first, last)
    total_row_limit = min(
        _internal_limits(provider_id)[2], MAX_ROWS * len(segments),
    )
    all_rows: list[dict[str, Any]] = []
    all_missing: list[dict[str, Any]] = []
    missing_seen: set[str] = set()
    row_dates: set[str] = set()
    identity: tuple[str, str, str] | None = None
    segment_sources: list[dict[str, Any]] = []
    statuses: list[str] = []
    all_receipts: list[HistoricalSourceFetchReceipt] = []
    protocol_metadata: dict[str, Any] = {}

    for segment_start, segment_end in segments:
        segment_begin, segment_finish = segment_start.isoformat(), segment_end.isoformat()
        try:
            result = fetch_configured_history_rows(
                provider_id=provider_id,
                symbol=canonical,
                start=segment_begin,
                end=segment_finish,
                adjust=adjust,
                settings=settings,
                adapter_factory=adapter_factory,
                clock=clock,
            )
        except ConfiguredHistoryError as exc:
            if provider_id == "TUSHARE" and exc.code == "TUSHARE_DATA_EMPTY":
                segment_sources.append({
                    "start": segment_begin,
                    "end": segment_finish,
                    "provider_id": provider_id,
                    "outcome": "NO_ROWS",
                    "row_count": 0,
                })
                continue
            raise
        source = result.get("source")
        rows = result.get("rows")
        missing = result.get("missing")
        all_receipts.extend(result.get("_source_fetch_receipts", ()))
        if (
            result.get("provider_id") != provider_id
            or result.get("symbol") != canonical
            or result.get("cache_symbol") != cache_symbol
            or result.get("adjust") != adjust
            or not isinstance(source, Mapping)
            or not isinstance(rows, list)
            or not isinstance(missing, list)
        ):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
        segment_identity = (
            source.get("provider_id"), source.get("upstream"), source.get("contract_id"),
        )
        if any(type(item) is not str or not item for item in segment_identity):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
        if identity is None:
            identity = segment_identity
            if provider_id == "IFIND":
                protocol_metadata = {
                    field: source[field]
                    for field in ("history_protocol", "endpoint", "provider_contract_id",
                                  "adapter_version", "adjust", "adjust_parameter",
                                  "currency_parameter", "price_currency")
                    if field in source
                }
        elif segment_identity != identity:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
        status = source.get("status")
        if status is not None:
            if type(status) is not str:
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
            statuses.append(status)
            if provider_id == "IFIND" and status.startswith("IFIND_"):
                raise ConfiguredHistoryError(status)
        for row in rows:
            if not isinstance(row, Mapping):
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
            day = row.get("date")
            try:
                parsed_day = _date(day)
            except ConfiguredHistoryError:
                raise ConfiguredHistoryError(
                    "CONFIGURED_HISTORY_RESPONSE_INVALID"
                ) from None
            day_text = parsed_day.isoformat()
            if (
                not segment_start <= parsed_day <= segment_end
                or day_text in row_dates
                or row.get("provider_id") != provider_id
                or row.get("symbol") not in (None, canonical, cache_symbol)
            ):
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
            row_dates.add(day_text)
            all_rows.append(dict(row))
            if len(all_rows) > total_row_limit:
                raise ConfiguredHistoryError(provider_id + "_ROW_LIMIT_EXCEEDED")
        for item in missing:
            if not isinstance(item, Mapping):
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
            missing_day = item.get("date")
            if missing_day is not None:
                try:
                    parsed_missing_day = _date(missing_day)
                except ConfiguredHistoryError:
                    raise ConfiguredHistoryError(
                        "CONFIGURED_HISTORY_RESPONSE_INVALID"
                    ) from None
                if not segment_start <= parsed_missing_day <= segment_end:
                    raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
            key = json.dumps(dict(item), sort_keys=True, separators=(",", ":"))
            if key not in missing_seen:
                all_missing.append(dict(item))
                missing_seen.add(key)
        segment_sources.append({
            "start": segment_begin,
            "end": segment_finish,
            "provider_id": provider_id,
            "upstream": segment_identity[1],
            "contract_id": segment_identity[2],
            "retrieved_at": source.get("retrieved_at"),
            "row_count": len(rows),
            "status": status,
        })

    if not all_rows and not all_missing:
        raise ConfiguredHistoryError(provider_id + "_DATA_EMPTY")
    all_rows.sort(key=lambda row: row["date"])
    if provider_id == "IFIND":
        if any(item.get("status") == "UNSUPPORTED_CODE_MAPPING" for item in segment_sources):
            aggregate_status = "UNSUPPORTED_CODE_MAPPING"
        elif all_rows:
            aggregate_status = "AVAILABLE"
        else:
            aggregate_status = statuses[-1] if statuses else "NO_DATA"
    else:
        aggregate_status = statuses[-1] if statuses and not all_rows else None
    output_source = {
        "provider_id": provider_id,
        "upstream": identity[1] if identity else _PROVIDER_CONTRACTS[provider_id]["upstream"],
        "contract_id": identity[2] if identity else _PROVIDER_CONTRACTS[provider_id]["contract_id"],
        **protocol_metadata,
        "retrieved_at": next(
            (item["retrieved_at"] for item in reversed(segment_sources)
             if item.get("retrieved_at")),
            _now(clock),
        ),
        "segments": segment_sources,
        "paper_data_eligible": False,
    }
    if aggregate_status is not None:
        output_source["status"] = aggregate_status
    if provider_id in {"TUSHARE", "IFIND"}:
        output_source["response_evidence"] = _response_evidence_summary(all_receipts, all_rows)
    return {
        "provider_id": provider_id,
        "symbol": canonical,
        "cache_symbol": cache_symbol,
        "adjust": adjust,
        "rows": all_rows,
        "source": output_source,
        "missing": all_missing,
        "paper_data_eligible": False,
        "execution_authority": False,
        **({"_source_fetch_receipts": tuple(all_receipts)} if all_receipts else {}),
    }


def fetch_configured_history_adjustment_factor_range(
    *,
    provider_id: str,
    symbol: str,
    start: str,
    end: str,
    settings: DataSourceSettings,
    adapter_factory: Callable[[str, Mapping[str, Any], Mapping[str, str]], Any] | None = None,
    clock: Callable[[], Any] | None = None,
) -> dict[str, Any]:
    """Fetch and validate a bounded batch of raw TuShare factor rows."""
    if provider_id != "TUSHARE":
        if provider_id in CONFIGURED_HISTORY_PROVIDERS:
            raise ConfiguredHistoryError(provider_id + "_ADJUSTMENT_FACTOR_UNSUPPORTED")
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROVIDER_INVALID")
    canonical, cache_symbol = _canonical_symbol(symbol)
    first, last = _date(start), _date(end)
    segments = _internal_date_segments(provider_id, first, last)
    total_row_limit = min(
        _internal_limits(provider_id)[2], MAX_ROWS * len(segments),
    )
    all_rows: list[dict[str, Any]] = []
    seen_dates: set[str] = set()
    identity: tuple[str, str, str, str, str] | None = None
    segment_sources: list[dict[str, Any]] = []

    for segment_start, segment_end in segments:
        segment_begin, segment_finish = segment_start.isoformat(), segment_end.isoformat()
        result = fetch_configured_history_adjustment_factors(
            provider_id=provider_id,
            symbol=canonical,
            start=segment_begin,
            end=segment_finish,
            settings=settings,
            adapter_factory=adapter_factory,
            clock=clock,
            _allow_empty_segment=True,
        )
        source = result.get("source")
        rows = result.get("rows")
        if (
            result.get("provider_id") != provider_id
            or result.get("symbol") != canonical
            or result.get("cache_symbol") != cache_symbol
            or not isinstance(source, Mapping)
            or not isinstance(rows, list)
            or result.get("missing") != []
        ):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
        segment_identity = tuple(
            source.get(field)
            for field in ("provider_id", "upstream", "api_name", "contract_id", "provider_contract_id")
        )
        if any(type(item) is not str or not item for item in segment_identity):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
        if identity is None:
            identity = segment_identity
        elif segment_identity != identity:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
        for row in rows:
            if not isinstance(row, Mapping):
                raise ConfiguredHistoryError(
                    "CONFIGURED_HISTORY_ADJUSTMENT_FACTOR_RESPONSE_INVALID"
                )
            try:
                parsed_day = _date(row.get("date"))
            except ConfiguredHistoryError:
                raise ConfiguredHistoryError(
                    "CONFIGURED_HISTORY_ADJUSTMENT_FACTOR_RESPONSE_INVALID"
                ) from None
            day_text = parsed_day.isoformat()
            row_identity = tuple(
                row.get(field)
                for field in ("provider_id", "upstream", "api_name", "contract_id", "provider_contract_id")
            )
            if (
                not segment_start <= parsed_day <= segment_end
                or day_text in seen_dates
                or row_identity != identity
                or not isinstance(row.get("adj_factor"), str)
            ):
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
            seen_dates.add(day_text)
            all_rows.append(dict(row))
            if len(all_rows) > total_row_limit:
                raise ConfiguredHistoryError("TUSHARE_ROW_LIMIT_EXCEEDED")
        segment_sources.append({
            "start": segment_begin,
            "end": segment_finish,
            "provider_id": identity[0] if identity else provider_id,
            "upstream": identity[1] if identity else None,
            "api_name": identity[2] if identity else None,
            "contract_id": identity[3] if identity else None,
            "provider_contract_id": identity[4] if identity else None,
            "retrieved_at": source.get("retrieved_at"),
            "row_count": len(rows),
        })
    if not all_rows:
        raise ConfiguredHistoryError("TUSHARE_ADJUSTMENT_FACTOR_MISSING")
    all_rows.sort(key=lambda row: row["date"])
    assert identity is not None
    output_source = {
        "provider_id": identity[0],
        "upstream": identity[1],
        "api_name": identity[2],
        "contract_id": identity[3],
        "provider_contract_id": identity[4],
        "retrieved_at": next(
            (item["retrieved_at"] for item in reversed(segment_sources)
             if item.get("retrieved_at")),
            _now(clock),
        ),
        "segments": segment_sources,
        "point_in_time_claim": False,
        "paper_data_eligible": False,
        "execution_authority": False,
    }
    return {
        "provider_id": provider_id,
        "symbol": canonical,
        "cache_symbol": cache_symbol,
        "rows": all_rows,
        "source": output_source,
        "missing": [],
    }


def fetch_configured_history_adjustment_factors(
    *,
    provider_id: str,
    symbol: str,
    start: str,
    end: str,
    settings: DataSourceSettings,
    adapter_factory: Callable[[str, Mapping[str, Any], Mapping[str, str]], Any] | None = None,
    clock: Callable[[], Any] | None = None,
    _allow_empty_segment: bool = False,
) -> dict[str, Any]:
    """Fetch raw TuShare factors for an original backtest replay snapshot.

    Factors stay in provider form. This helper never derives or persists a
    normalized qfq price series and does not establish provider PIT evidence.
    """
    if provider_id != "TUSHARE":
        if provider_id in CONFIGURED_HISTORY_PROVIDERS:
            raise ConfiguredHistoryError(provider_id + "_ADJUSTMENT_FACTOR_UNSUPPORTED")
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROVIDER_INVALID")
    canonical, cache_symbol = _canonical_symbol(symbol)
    first, last = _date(start), _date(end)
    if first > last or (last - first).days >= MAX_RANGE_DAYS:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_DATE_RANGE_INVALID")
    if type(settings) is not DataSourceSettings:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_SETTINGS_REQUIRED")
    config, credentials = _load_binding(provider_id, settings)
    factory = adapter_factory or _default_adapter_factory
    try:
        adapter = factory(provider_id, config, credentials)
        fetch = getattr(adapter, "fetch_adjustment_factors", None)
        if not callable(fetch):
            raise ConfiguredHistoryError("TUSHARE_ADJUSTMENT_FACTOR_UNAVAILABLE")
        response = fetch(canonical, start, end)
    except ConfiguredHistoryError:
        raise
    except Exception as exc:
        raise _safe_adapter_error(provider_id, exc) from None
    if not isinstance(response, Mapping):
        raise ConfiguredHistoryError(
            "CONFIGURED_HISTORY_ADJUSTMENT_FACTOR_RESPONSE_INVALID"
        )
    raw_rows = response.get("rows")
    raw_source = response.get("source")
    raw_missing = response.get("missing")
    if (
        not isinstance(raw_rows, list)
        or not isinstance(raw_source, Mapping)
        or not isinstance(raw_missing, list)
    ):
        raise ConfiguredHistoryError(
            "CONFIGURED_HISTORY_ADJUSTMENT_FACTOR_RESPONSE_INVALID"
        )
    if raw_missing:
        raise ConfiguredHistoryError("TUSHARE_ADJUSTMENT_FACTOR_MISSING")
    if len(raw_rows) > MAX_ROWS:
        raise ConfiguredHistoryError("TUSHARE_ROW_LIMIT_EXCEEDED")
    if raw_source.get("provider_id") != provider_id:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
    upstream = raw_source.get("upstream")
    api_name = raw_source.get("api_name")
    contract_id = raw_source.get("contract_id")
    provider_contract_id = raw_source.get("provider_contract_id", contract_id)
    retrieved_at = raw_source.get("retrieved_at")
    if any(
        type(value) is not str
        or re.fullmatch(r"[A-Za-z0-9_.:/-]{1,128}", value) is None
        for value in (upstream, api_name, contract_id, provider_contract_id)
    ):
        raise ConfiguredHistoryError(
            "CONFIGURED_HISTORY_ADJUSTMENT_FACTOR_RESPONSE_INVALID"
        )
    if (
        upstream != "TUSHARE_PRO"
        or api_name != "adj_factor"
        or contract_id != "tushare_adj_factor"
        or provider_contract_id != contract_id
    ):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
    if type(retrieved_at) is not str or not _valid_iso8601(retrieved_at):
        raise ConfiguredHistoryError(
            "CONFIGURED_HISTORY_ADJUSTMENT_FACTOR_RESPONSE_INVALID"
        )
    try:
        parsed_retrieved_at = datetime.fromisoformat(retrieved_at.replace("Z", "+00:00"))
    except ValueError:
        raise ConfiguredHistoryError(
            "CONFIGURED_HISTORY_ADJUSTMENT_FACTOR_RESPONSE_INVALID"
        ) from None
    if parsed_retrieved_at.tzinfo is None or parsed_retrieved_at.utcoffset() is None:
        raise ConfiguredHistoryError(
            "CONFIGURED_HISTORY_ADJUSTMENT_FACTOR_RESPONSE_INVALID"
        )
    retrieved_text = parsed_retrieved_at.isoformat()
    source_symbol = raw_source.get("symbol")
    if source_symbol is not None and source_symbol != canonical:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
    for field, requested in (("requested_start", first), ("requested_end", last)):
        source_date = raw_source.get(field)
        if source_date is not None:
            try:
                parsed_source_date = _date(source_date)
            except ConfiguredHistoryError:
                raise ConfiguredHistoryError(
                    "CONFIGURED_HISTORY_SOURCE_MISMATCH"
                ) from None
            if parsed_source_date != requested:
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
    normalized: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in raw_rows:
        if not isinstance(row, Mapping):
            raise ConfiguredHistoryError(
                "CONFIGURED_HISTORY_ADJUSTMENT_FACTOR_RESPONSE_INVALID"
            )
        try:
            day = _date(row.get("date"))
        except ConfiguredHistoryError:
            raise ConfiguredHistoryError(
                "CONFIGURED_HISTORY_ADJUSTMENT_FACTOR_RESPONSE_INVALID"
            ) from None
        day_text = day.isoformat()
        if not first <= day <= last:
            raise ConfiguredHistoryError(
                "CONFIGURED_HISTORY_ADJUSTMENT_FACTOR_RESPONSE_INVALID"
            )
        if day_text in seen:
            raise ConfiguredHistoryError("TUSHARE_ADJUSTMENT_FACTOR_DUPLICATE")
        row_symbol = row.get("symbol")
        if row_symbol is not None and row_symbol not in {canonical, cache_symbol}:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
        if row.get("provider_id") != provider_id:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
        value = row.get("adj_factor")
        if not isinstance(value, Decimal) or not value.is_finite() or value <= 0:
            raise ConfiguredHistoryError(
                "CONFIGURED_HISTORY_ADJUSTMENT_FACTOR_RESPONSE_INVALID"
            )
        fetched_at = row.get("fetched_at")
        if type(fetched_at) is not str or not _valid_iso8601(fetched_at):
            raise ConfiguredHistoryError(
                "CONFIGURED_HISTORY_ADJUSTMENT_FACTOR_RESPONSE_INVALID"
            )
        try:
            parsed_fetched_at = datetime.fromisoformat(fetched_at.replace("Z", "+00:00"))
        except ValueError:
            raise ConfiguredHistoryError(
                "CONFIGURED_HISTORY_ADJUSTMENT_FACTOR_RESPONSE_INVALID"
            ) from None
        if parsed_fetched_at.tzinfo is None or parsed_fetched_at.utcoffset() is None:
            raise ConfiguredHistoryError(
                "CONFIGURED_HISTORY_ADJUSTMENT_FACTOR_RESPONSE_INVALID"
            )
        normalized.append({
            "date": day_text,
            "adj_factor": str(value),
            "provider_id": provider_id,
            "fetched_at": parsed_fetched_at.isoformat(),
            "upstream": upstream,
            "api_name": api_name,
            "contract_id": contract_id,
            "provider_contract_id": provider_contract_id,
            "retrieved_at": retrieved_text,
        })
        seen.add(day_text)
    if not normalized and not _allow_empty_segment:
        raise ConfiguredHistoryError("TUSHARE_ADJUSTMENT_FACTOR_MISSING")
    normalized.sort(key=lambda item: item["date"])
    return {
        "provider_id": provider_id,
        "symbol": canonical,
        "cache_symbol": cache_symbol,
        "rows": normalized,
        "source": {
            "provider_id": provider_id,
            "upstream": upstream,
            "api_name": api_name,
            "contract_id": contract_id,
            "provider_contract_id": provider_contract_id,
            "retrieved_at": retrieved_text,
            "point_in_time_claim": False,
            "paper_data_eligible": False,
            "execution_authority": False,
        },
        "missing": [],
    }


def _configured_ifind_minutes(payload, *, settings, profile_root, profile_lease, adapter_factory=None, clock=None, retain_observation=True, expected_source_revision=None, security_query=None):
    from .ifind_history import _minute_time, _minute_session_time

    canonical, _ = _canonical_symbol(payload["symbol"])
    if security_query is not None:
        from .ifind_history import validate_security_query
        if retain_observation:
            raise ConfiguredHistoryError("MARKET_IFIND_SECURITY_QUERY_UNSUPPORTED")
        if payload["symbol"] != canonical:
            raise ConfiguredHistoryError("IFIND_SYMBOL_FORMAT_INVALID")
        try:
            validate_security_query(security_query)
        except Exception as exc:
            raise _safe_adapter_error("IFIND", exc) from None
    try:
        begin, finish = _minute_time(payload["start"]), _minute_time(payload["end"])
    except Exception as exc:
        raise _safe_adapter_error("IFIND", exc) from None
    if (begin.date() != finish.date() or begin > finish
            or not _minute_session_time(begin) or not _minute_session_time(finish)):
        raise ConfiguredHistoryError("IFIND_MINUTE_RANGE_INVALID")
    if payload["adjust"] != "raw":
        raise ConfiguredHistoryError("IFIND_ADJUST_UNSUPPORTED")
    config, credentials = _load_binding("IFIND", settings)
    binding_revision = _ifind_binding_revision(config, expected_source_revision)
    try:
        adapter = (adapter_factory or _default_adapter_factory)("IFIND", config, credentials)
        if security_query is None:
            response = adapter.fetch_minutes(canonical, payload["start"], payload["end"], adjust="raw")
        else:
            response = adapter.fetch_minutes_by_security(security_query, canonical, payload["start"], payload["end"],
                selection_guard=lambda: _ifind_assert_source_revision(settings, binding_revision))
    except Exception as exc:
        raise _safe_adapter_error("IFIND", exc) from None
    expected = {
        "provider_id": "IFIND", "provider_contract_id": "ifind_minute_ohlc",
        "adapter_version": "AQN-IFIND-MINUTE-OHLC/1", "upstream": "THS_QUANTAPI_HIGH_FREQUENCY",
        "endpoint": "/high_frequency", "symbol": canonical, "interval": "1m", "adjust": "raw",
        "adjust_parameter": {"CPS": "no"}, "timezone": "Asia/Shanghai",
        "requested_start": begin.isoformat(), "requested_end": finish.isoformat(),
        "volume_unit": "UNVERIFIED", "amount_unit": "UNVERIFIED",
        "paper_data_eligible": False, "execution_authority": False,
    }
    if not isinstance(response, Mapping) or not isinstance(response.get("source"), Mapping):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    security = None
    if security_query is not None:
        security = _validated_ifind_security(response.get("security"), security_query, canonical)
    raw_source = response["source"]
    if any(raw_source.get(key) != value for key, value in expected.items()):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
    raw_rows, raw_missing = response.get("rows"), response.get("missing")
    if type(raw_rows) is not list or len(raw_rows) > 1440 or type(raw_missing) is not list:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    rows, seen, missing = [], set(), []
    for row in raw_rows:
        if not isinstance(row, Mapping) or row.get("provider_id") != "IFIND":
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
        try:
            stamp = _minute_time(row.get("timestamp"))
        except Exception:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID") from None
        if (stamp in seen or not begin <= stamp <= finish or not _minute_session_time(stamp)
                or row.get("volume") is not None or row.get("amount") is not None
                or type(row.get("fetched_at")) is not str or not _valid_iso8601(row["fetched_at"])):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        seen.add(stamp)
        prices = {field: _number(row.get(field), field, positive=True)
                  for field in ("open", "high", "low", "close")}
        if prices["high"] < max(prices.values()) or prices["low"] > min(prices.values()):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        rows.append({"timestamp": stamp.isoformat(), **prices, "volume": None, "amount": None,
                     "provider_id": "IFIND", "fetched_at": row["fetched_at"]})
    price_gaps = set()
    seen_gap_fields = set()
    for item in raw_missing:
        if (not isinstance(item, Mapping) or item.get("provider_id") != "IFIND"
                or type(item.get("code")) is not str or not _SAFE_PROVIDER_ERROR.fullmatch(item["code"])):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        entry = {"provider_id": "IFIND", "code": item["code"]}
        if item.get("code") == "IFIND_MINUTE_PRICE_MISSING":
            if item.get("field") not in {"open", "high", "low", "close"}:
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
            try:
                gap_time = _minute_time(item.get("timestamp"))
            except Exception:
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID") from None
            gap_key = (gap_time, item["field"])
            if (not begin <= gap_time <= finish or not _minute_session_time(gap_time)
                    or gap_time in seen or gap_key in seen_gap_fields):
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
            seen_gap_fields.add(gap_key)
            price_gaps.add(gap_time)
            entry.update(field=item["field"], timestamp=gap_time.isoformat())
        elif item.get("field") in {"volume", "amount", "symbol"}:
            entry["field"] = item["field"]
        missing.append(entry)
    source = {**expected, "retrieved_at": _now(clock), **binding_revision,
              "price_gap_count": len(price_gaps), "price_completeness": "PARTIAL" if price_gaps else "UNATTESTED"}
    status = raw_source.get("status")
    if type(status) is not str or re.fullmatch(r"[A-Z0-9_]{1,80}", status) is None:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    source["status"] = status
    evidence = raw_source.get("response_evidence")
    if (isinstance(evidence, Mapping) and evidence.get("kind") == "HTTP_RESPONSE_BYTES"
            and type(evidence.get("sha256")) is str
            and re.fullmatch(r"[a-f0-9]{64}", evidence["sha256"])):
        source["response_evidence"] = {"kind": "HTTP_RESPONSE_BYTES", "sha256": evidence["sha256"]}
    result = {
        "provider_id": "IFIND", "symbol": canonical, "adjust": "raw", "interval": "1m",
        **({"security": security} if security_query is not None else {}),
        "rows": sorted(rows, key=lambda row: row["timestamp"]), "source": source, "missing": missing,
        "cache": {"written": 0, "duplicates": 0}, "cache_status": "NOT_STORED",
        "cache_reason_code": "IFIND_MINUTE_RESPONSE_EVIDENCE_UNAVAILABLE" if rows else "IFIND_MINUTE_NO_PRICES",
        "source_receipts": [],
        "paper_data_eligible": False, "execution_authority": False,
    }

    local_scope = _ifind_local_revision_scope(settings, binding_revision) if retain_observation else nullcontext()
    with local_scope:
        if not retain_observation:
            if security_query is not None:
                _ifind_assert_source_revision(settings, binding_revision)
            result["cache_reason_code"] = "IFIND_CHART_READ_ONLY"
            return result
        raw = response.get("_source_response_bytes")
        if rows and raw is not None:
            from .minute_replay_imports import MinuteReplayImportStore, MinuteReplayImportError
            try:
                observation = MinuteReplayImportStore(profile_root, profile_lease=profile_lease).store_ifind_price_observation(
                    raw_source, raw, result["rows"])
                result.update(price_observation=observation, cache_status="STORED_PRICE_ONLY",
                              cache_reason_code="IFIND_MINUTE_VOLUME_AMOUNT_UNVERIFIED")
            except MinuteReplayImportError as exc:
                result["cache_reason_code"] = exc.code
                result["missing"].append({"provider_id": "IFIND", "code": "IFIND_MINUTE_STORE_FAILED"})
        return result



def read_ifind_chart_history(symbol, *, interval, start, end, profile_root, profile_lease,
                             adapter_factory=None, clock=None, expected_source_revision=None,
                             source_mode="REMOTE", security_query=None):
    """Per-request protected price reader; never store chart refresh observations."""
    if interval not in {"1d", "1m"}:
        raise ConfiguredHistoryError("MARKET_IFIND_INTERVAL_UNSUPPORTED")
    if type(profile_lease) is not ProfileLease:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROFILE_LEASE_REQUIRED")
    if source_mode not in {"REMOTE", "LOCAL_HISTORY"}:
        raise ConfiguredHistoryError("MARKET_IFIND_HISTORY_MODE_INVALID")
    if security_query is not None and (source_mode != "REMOTE" or interval != "1m"):
        raise ConfiguredHistoryError("MARKET_IFIND_SECURITY_QUERY_UNSUPPORTED")
    if source_mode == "LOCAL_HISTORY":
        if interval != "1d":
            raise ConfiguredHistoryError("MARKET_IFIND_LOCAL_INTERVAL_UNSUPPORTED")
        canonical, plain = _canonical_symbol(symbol)
        first, last = _date(start), _date(end)
        if first > last or (last - first).days >= MAX_RANGE_DAYS:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_DATE_RANGE_INVALID")
        try:
            with profile_lease.operation():
                root = Path(profile_root).resolve(strict=True)
                if root != profile_lease.profile_root.resolve(strict=True):
                    raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROFILE_BINDING_INVALID")
                cache = BacktestHistoryCache(configured_history_cache_path(root, "IFIND"),
                    profile_lease=profile_lease, provider_id="IFIND", read_only=True)
                result = cache.read_ifind_price_history(plain, start, end,
                    instrument_id="CN." + canonical.split(".")[1] + "." + plain)
        except (BacktestHistoryCacheError, HistoricalSourceReceiptError, ProfileLeaseError) as exc:
            raise ConfiguredHistoryError(exc.code) from None
        return {**result, "provider_id": "IFIND", "symbol": canonical, "interval": "1d",
                "source_mode": "LOCAL_HISTORY", "paper_data_eligible": False,
                "execution_authority": False, "model_input_authorized": False,
                "cache_status": "STORED_PRICE_ONLY"}
    settings = DataSourceSettings(profile_root, profile_lease=profile_lease)
    if interval == "1m":
        result = _configured_ifind_minutes(
            {"provider_id": "IFIND", "symbol": symbol, "start": start, "end": end, "adjust": "raw"},
            settings=settings, profile_root=profile_root, profile_lease=profile_lease,
            adapter_factory=adapter_factory, clock=clock, retain_observation=False,
            expected_source_revision=expected_source_revision, security_query=security_query)
    else:
        result = fetch_configured_history_rows(provider_id="IFIND", symbol=symbol, start=start,
            end=end, adjust="raw", settings=settings, adapter_factory=adapter_factory, clock=clock,
            expected_source_revision=expected_source_revision)
    return {key: value for key, value in result.items() if not key.startswith("_") and key != "cache_symbol"} | {
        "interval": interval, "model_input_authorized": False,
        "cache_status": "NOT_STORED", "cache_reason_code": "IFIND_CHART_READ_ONLY"}


def _validated_ifind_security(security, query, symbol):
    if (type(security) is not dict or set(security) != {"query", "name", "symbol", "verification"}
            or security.get("query") != query or security.get("symbol") != symbol
            or security.get("verification") != "IFIND_GET_ENTITIES_RECHECKED"
            or type(security.get("name")) is not str or not 1 <= len(security["name"]) <= 128
            or security["name"] != security["name"].strip()
            or any(ord(char) < 0x20 or ord(char) == 0x7f for char in security["name"])):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
    return dict(security)


def _ifind_assert_source_revision(settings, binding_revision):
    try:
        if settings.revision("IFIND") != binding_revision:
            raise ConfiguredHistoryError("IFIND_SOURCE_REVISION_CHANGED")
    except ProfileLeaseError as exc:
        raise ConfiguredHistoryError(exc.code) from None


def close_saved_ifind_security_discovery(*, profile_lease, cursor=None):
    from .minute_replay_imports import close_ifind_saved_security_discoveries, MinuteReplayImportError
    try:
        return close_ifind_saved_security_discoveries(profile_lease=profile_lease,cursor=cursor)
    except MinuteReplayImportError as exc:
        raise ConfiguredHistoryError(exc.code) from None


def read_saved_ifind_security_query(symbol, *, profile_root, profile_lease, source_revision,
                                   knowledge_cutoff, not_before, cursor=None, scan_limit=256):
    """Local query discovery under the current original configuration revision."""
    from .minute_replay_imports import MinuteReplayImportStore, MinuteReplayImportError
    if type(profile_lease) is not ProfileLease:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROFILE_LEASE_REQUIRED")
    if type(source_revision) is not str or re.fullmatch(r"dsr_[a-f0-9]{32}",source_revision) is None:
        raise ConfiguredHistoryError("IFIND_ANALYSIS_TRACKED_SOURCE_REQUIRED")
    revision = {"source_revision":source_revision,"source_revision_status":"TRACKED"}
    result = None
    try:
        settings = DataSourceSettings(profile_root,profile_lease=profile_lease)
        # Capture only the short public revision read under the original
        # settings/path gate. Directory enumeration and dual-response cold
        # validation may wait on disk; they must not hold that global store
        # ordering gate or the source-settings mutation lock.
        with _ifind_local_revision_scope(settings,revision):
            lease_observation = profile_lease.observe_lifecycle()
            profile_lease.revalidate_lifecycle(lease_observation)
        result = MinuteReplayImportStore(profile_root,profile_lease=profile_lease).find_ifind_saved_security_query(
            symbol=symbol,source_revision=source_revision,knowledge_cutoff=knowledge_cutoff,not_before=not_before,
            cursor=cursor,scan_limit=scan_limit)
        with _ifind_local_revision_scope(settings,revision):
            profile_lease.revalidate_lifecycle(lease_observation)
        # A candidate is still only a hint. The acquiring caller must recheck
        # this exact revision and perform the original entity lookup again.
        return result
    except Exception as exc:
        pending = result.get("next_cursor") if type(result) is dict else cursor
        if pending is not None:
            try:
                close_saved_ifind_security_discovery(profile_lease=profile_lease,cursor=pending)
            except ConfiguredHistoryError:
                pass
        if isinstance(exc,(MinuteReplayImportError,ProfileLeaseError)):
            raise ConfiguredHistoryError(exc.code) from None
        raise


def _ifind_analysis_error(exc):
    code = getattr(exc, "code", None)
    if type(code) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code):
        return ConfiguredHistoryError(code)
    return ConfiguredHistoryError("IFIND_ANALYSIS_ACQUISITION_FAILED")


def collect_ifind_analysis_minute_observation(symbol, *, start, end, profile_root, profile_lease,
        attempt_guard, expected_source_revision=None, security_query=None):
    """Host-only acquisition; original guard owns settlement and source rights."""
    from .analysis_snapshot_acquisition import AnalysisSnapshotAttemptGuard
    from .ifind_history import _assert_ifind_analysis_network_unlocked, _minute_time
    if type(attempt_guard) is not AnalysisSnapshotAttemptGuard or attempt_guard.lease is not profile_lease:
        raise ConfiguredHistoryError("IFIND_ANALYSIS_ATTEMPT_OWNER_REQUIRED")
    canonical, _ = _canonical_symbol(symbol)
    code, market = canonical.split(".")
    instrument = "CN." + market + "." + code
    if instrument not in attempt_guard.instrument_ids:
        raise ConfiguredHistoryError("ANALYSIS_SOURCE_IFIND_SCOPE_INVALID")
    try:
        _assert_ifind_analysis_network_unlocked(attempt_guard)
        reading = attempt_guard.reading()
        if _minute_time(end) > reading.upper:
            raise ConfiguredHistoryError("IFIND_ANALYSIS_WINDOW_AFTER_CLOCK")
        return collect_ifind_minute_observation(canonical, start=start, end=end, profile_root=profile_root,
            profile_lease=profile_lease, expected_source_revision=expected_source_revision,
            security_query=security_query, _analysis_guard=attempt_guard)
    except Exception as exc:
        raise _ifind_analysis_error(exc) from None


def collect_ifind_minute_observation(symbol, *, start, end, profile_root, profile_lease,
                                     expected_source_revision=None, adapter_factory=None, security_query=None,
                                     _analysis_guard=None):
    """Acquire one provider response for the original local research owner."""
    from .ifind_history import _minute_time, _minute_session_time, parse_ifind_minute_observation_response
    from .minute_replay_imports import MinuteReplayImportStore, MinuteReplayImportError
    if type(profile_lease) is not ProfileLease:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROFILE_LEASE_REQUIRED")
    canonical, _ = _canonical_symbol(symbol)
    if canonical.endswith(".BJ") and security_query is None:
        raise ConfiguredHistoryError("IFIND_BEIJING_CODE_MAPPING_UNDOCUMENTED")
    try:
        begin, finish = _minute_time(start), _minute_time(end)
    except Exception as exc:
        raise _safe_adapter_error("IFIND", exc) from None
    if (begin.date() != finish.date() or begin > finish
            or not _minute_session_time(begin) or not _minute_session_time(finish)):
        raise ConfiguredHistoryError("IFIND_MINUTE_RANGE_INVALID")
    if security_query is not None:
        from .ifind_history import validate_security_query
        try:
            validate_security_query(security_query)
        except Exception as exc:
            raise _safe_adapter_error("IFIND", exc) from None
    settings = DataSourceSettings(profile_root, profile_lease=profile_lease)
    config, credentials = _load_binding("IFIND", settings)
    revision = _ifind_binding_revision(config, expected_source_revision)
    try:
        if _analysis_guard is not None:
            from .analysis_snapshot_acquisition import AnalysisSnapshotAttemptGuard
            from .ifind_history import IfindHistoryAdapter, _IfindAnalysisTransport, MAX_RESPONSE_BYTES
            if type(_analysis_guard) is not AnalysisSnapshotAttemptGuard or _analysis_guard.lease is not profile_lease or adapter_factory is not None:
                raise ConfiguredHistoryError("IFIND_ANALYSIS_ATTEMPT_OWNER_REQUIRED")
            if revision["source_revision_status"] != "TRACKED":
                raise ConfiguredHistoryError("IFIND_ANALYSIS_TRACKED_SOURCE_REQUIRED")
            code, market = canonical.split(".")
            scope = {"provider_id": "IFIND", "provider_contract_id": "ifind_minute_observation", "domain": "MARKET",
                "instrument_id": "CN." + market + "." + code, "price_basis": "RAW", "symbol": canonical,
                "start": begin.isoformat(), "end": finish.isoformat(), "interval": "1m", "security_query": security_query,
                "max_response_bytes": MAX_RESPONSE_BYTES, **revision}
            def assert_revision():
                try:
                    _ifind_assert_source_revision(settings, revision)
                except ConfiguredHistoryError as exc:
                    from .analysis_snapshot_acquisition import AnalysisSnapshotAcquisitionError
                    raise AnalysisSnapshotAcquisitionError(exc.code) from None
            adapter = IfindHistoryAdapter(config, credentials,
                transport=_IfindAnalysisTransport(guard=_analysis_guard, scope=scope, assert_revision=assert_revision),
                clock=lambda: _analysis_guard.reading().upper)
        else:
            adapter = (adapter_factory or _default_adapter_factory)("IFIND", config, credentials)
        if security_query is None:
            result = adapter.fetch_minute_observation(canonical, start, end)
        else:
            result = adapter.fetch_minute_observation_by_security(security_query, canonical, start, end,
                selection_guard=lambda: _ifind_assert_source_revision(settings, revision))
    except Exception as exc:
        raise (_ifind_analysis_error(exc) if _analysis_guard is not None else _safe_adapter_error("IFIND", exc)) from None
    with _ifind_local_revision_scope(settings, revision):
        if (type(result) is not dict or type(result.get("source")) is not dict
                or result["source"].get("symbol") != canonical
                or result["source"].get("requested_start") != begin.isoformat()
                or result["source"].get("requested_end") != finish.isoformat()):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
        source = {**result["source"], **revision}
        if source.get("status") != "AVAILABLE":
            code = source.get("status")
            if type(code) is not str or not (_SAFE_PROVIDER_ERROR.fullmatch(code) or (_analysis_guard is not None and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code))):
                code = "CONFIGURED_HISTORY_RESPONSE_INVALID"
            raise ConfiguredHistoryError("IFIND_MINUTE_NO_DATA" if code == "NO_DATA" else code)
        raw = result.get("_source_response_bytes")
        security_raw = result.get("_security_response_bytes")
        if security_query is not None:
            security = source.get("security")
            if type(security) is not dict or security.get("query") != security_query or security.get("symbol") != canonical or type(security_raw) is not bytes:
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
        elif source.get("security") is not None or security_raw is not None:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
        try:
            rows, missing = parse_ifind_minute_observation_response(raw, symbol=canonical, start=start, end=end,
                security_response=security_raw, security_query=security_query)
            if rows != result.get("rows") or missing != result.get("missing"):
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
            store = MinuteReplayImportStore(profile_root, profile_lease=profile_lease)
            if _analysis_guard is not None:
                _analysis_guard.assert_publishable()
            observation = store.store_ifind_minute_observation(source, raw, rows, security_raw=security_raw)
            return store.read_ifind_minute_observation(observation["observation_id"])
        except MinuteReplayImportError as exc:
            raise ConfiguredHistoryError(exc.code) from None


def _configured_ifind_raw_liquidity(payload, *, settings, adapter_factory=None):
    from .ifind_history import _minute_time, _minute_session_time, _raw_liquidity_value
    canonical, _ = _canonical_symbol(payload["symbol"])
    if canonical.endswith(".BJ"):
        raise ConfiguredHistoryError("IFIND_BEIJING_CODE_MAPPING_UNDOCUMENTED")
    try:
        begin, finish = _minute_time(payload["start"]), _minute_time(payload["end"])
    except Exception as exc:
        raise _safe_adapter_error("IFIND", exc) from None
    if (begin.date() != finish.date() or begin > finish
            or not _minute_session_time(begin) or not _minute_session_time(finish)):
        raise ConfiguredHistoryError("IFIND_MINUTE_RANGE_INVALID")
    config, credentials = _load_binding("IFIND", settings)
    revision = _ifind_binding_revision(config, payload.get("expected_source_revision"))
    try:
        adapter = (adapter_factory or _default_adapter_factory)("IFIND", config, credentials)
        response = adapter.fetch_minute_raw_liquidity(canonical, payload["start"], payload["end"])
    except Exception as exc:
        raise _safe_adapter_error("IFIND", exc) from None
    expected = {"provider_id": "IFIND", "provider_contract_id": "ifind_minute_raw_liquidity",
        "upstream": "THS_QUANTAPI_HIGH_FREQUENCY", "endpoint": "/high_frequency", "symbol": canonical,
        "requested_start": begin.isoformat(), "requested_end": finish.isoformat(),
        "volume_unit": "UNVERIFIED", "amount_unit": "UNVERIFIED", "rights_status": "UNKNOWN"}
    if not isinstance(response, Mapping) or not isinstance(response.get("source"), Mapping):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    source = response["source"]
    if (response.get("provider_id") != "IFIND" or response.get("operation") != "minute_raw_liquidity"
            or response.get("symbol") != canonical or response.get("interval") != "1m"
            or any(source.get(key) != value for key, value in expected.items())
            or any(response.get(key) is not False for key in ("paper_data_eligible", "model_input_authorized", "execution_authority"))
            or response.get("cache_status") != "NOT_STORED"):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
    rows, missing, error = response.get("rows"), response.get("missing"), response.get("error_code")
    status, retrieved = source.get("status"), source.get("retrieved_at")
    if (type(rows) is not list or len(rows) > 1440 or type(missing) is not list or len(missing) > 2880
            or status not in {"OK", "PARTIAL", "NO_DATA", "UNAVAILABLE"}
            or type(retrieved) is not str or not _valid_iso8601(retrieved)
            or (error is not None and (type(error) is not str or not _SAFE_PROVIDER_ERROR.fullmatch(error)))):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    normalized, expected_missing, previous = [], [], None
    for row in rows:
        if type(row) is not dict or set(row) != {"time", "volume_raw", "amount_raw"}:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        try:
            stamp = _minute_time(row["time"])
            if (row["time"] != stamp.isoformat() or not begin <= stamp <= finish
                    or not _minute_session_time(stamp) or (previous is not None and stamp <= previous)):
                raise ValueError()
            values = {}
            for field in ("volume_raw", "amount_raw"):
                if row[field] is not None and type(row[field]) is not str:
                    raise ValueError()
                values[field] = _raw_liquidity_value(row[field])
                if values[field] is None:
                    expected_missing.append({"field": field, "time": row["time"], "code": "IFIND_MINUTE_RAW_LIQUIDITY_MISSING"})
        except Exception:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID") from None
        previous = stamp
        normalized.append({"time": row["time"], **values})
    expected_missing.sort(key=lambda item: (item["time"], item["field"]))
    if (missing != expected_missing
            or (status == "UNAVAILABLE" and (rows or missing or error is None))
            or (status != "UNAVAILABLE" and error is not None)
            or (status == "NO_DATA" and rows)
            or (status == "OK" and (not rows or missing))
            or (status == "PARTIAL" and (not rows or not missing))):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    _ifind_assert_source_revision(settings, revision)
    return {"provider_id": "IFIND", "operation": "minute_raw_liquidity", "symbol": canonical,
        "interval": "1m", "rows": normalized, "source": {**expected, **revision, "status": status, "retrieved_at": retrieved},
        "missing": expected_missing, "error_code": error, "paper_data_eligible": False,
        "model_input_authorized": False, "execution_authority": False, "cache_status": "NOT_STORED"}


def _configured_ifind_search(payload, *, settings, adapter_factory=None):
    from .ifind_history import validate_security_query, _SYMBOL_RE, MAX_SECURITY_CANDIDATES, SECURITY_PATH
    try:
        query = validate_security_query(payload["query"])
    except ValueError:
        raise ConfiguredHistoryError("IFIND_SECURITY_QUERY_INVALID") from None
    config, credentials = _load_binding("IFIND", settings)
    revision = _ifind_binding_revision(config, payload.get("expected_source_revision"))
    try:
        adapter = (adapter_factory or _default_adapter_factory)("IFIND", config, credentials)
        response = adapter.search_security(query)
    except Exception as exc:
        raise _safe_adapter_error("IFIND", exc) from None
    expected = {"provider_id": "IFIND", "provider_contract_id": "ifind_security_search",
                "upstream": "THS_QUANTAPI_GET_ENTITIES", "endpoint": SECURITY_PATH,
                "market": "A股", "query": query, "rights_status": "UNKNOWN"}
    if not isinstance(response, Mapping) or not isinstance(response.get("source"), Mapping):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    source = response["source"]
    if (response.get("provider_id") != "IFIND" or response.get("operation") != "search_security"
            or response.get("query") != query or any(source.get(key) != value for key, value in expected.items())
            or any(response.get(key) is not False for key in ("paper_data_eligible", "model_input_authorized", "execution_authority"))
            or response.get("cache_status") != "NOT_STORED"):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
    candidates, error = response.get("candidates"), response.get("error_code")
    status, retrieved = source.get("status"), source.get("retrieved_at")
    if (type(candidates) is not list or len(candidates) > MAX_SECURITY_CANDIDATES
            or status not in {"OK", "NO_MATCH", "UNAVAILABLE"}
            or type(retrieved) is not str or not _valid_iso8601(retrieved)
            or (error is not None and (type(error) is not str or not _SAFE_PROVIDER_ERROR.fullmatch(error)))):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    seen, normalized = set(), []
    for row in candidates:
        if (type(row) is not dict or set(row) != {"name", "symbol"}
                or type(row["symbol"]) is not str or _SYMBOL_RE.fullmatch(row["symbol"]) is None
                or row["symbol"] in seen or type(row["name"]) is not str
                or row["name"] != row["name"].strip() or not 1 <= len(row["name"]) <= 128
                or any(ord(char) < 0x20 or ord(char) == 0x7f for char in row["name"])):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        seen.add(row["symbol"])
        normalized.append(dict(row))
    if ((status == "OK" and (not normalized or error is not None))
            or (status == "NO_MATCH" and (normalized or error is not None))
            or (status == "UNAVAILABLE" and (normalized or error is None))):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    _ifind_assert_source_revision(settings, revision)
    return {"provider_id": "IFIND", "operation": "search_security", "query": query,
            "candidates": normalized, "source": {**expected, **revision, "retrieved_at": retrieved, "status": status},
            "error_code": error, "paper_data_eligible": False, "model_input_authorized": False,
            "execution_authority": False, "cache_status": "NOT_STORED"}


def _configured_ifind_reports(payload, *, settings, profile_lease, adapter_factory=None):
    from .ifind_history import (
        report_query_request, report_query_result, _REPORT_FIELDS, _report_records,
        _safe_ifind_daily_response, IfindHistoryError,
    )
    symbol, start, end = payload["symbol"], payload["start"], payload["end"]
    report_type = payload.get("report_type")
    try:
        report_query_request(symbol, start, end, report_type=report_type)
    except IfindHistoryError as exc:
        raise ConfiguredHistoryError(exc.code) from None
    config, credentials = _load_binding("IFIND", settings)
    revision = _ifind_binding_revision(config, payload.get("expected_source_revision"))
    with _ifind_local_revision_scope(settings, revision):
        lifecycle = profile_lease.observe_lifecycle()

    def recheck():
        with _ifind_local_revision_scope(settings, revision):
            profile_lease.revalidate_lifecycle(lifecycle)

    try:
        adapter = (adapter_factory or _default_adapter_factory)("IFIND", config, credentials)
        recheck()
        response = adapter.fetch_reports(symbol, start, end, report_type=report_type, selection_guard=recheck)
        recheck()
    except Exception as exc:
        if isinstance(exc, ConfiguredHistoryError):
            raise
        raise _safe_adapter_error("IFIND", exc) from None
    if type(response) is not dict or type(response.get("source")) is not dict:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    source = response["source"]
    retrieved = source.get("retrieved_at")
    if type(retrieved) is not str or not _valid_iso8601(retrieved):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    expected = report_query_result(symbol, start, end, report_type=report_type, retrieved_at=retrieved)
    status = response.get("status")
    expected["source"]["status"] = status
    variable = {"records", "missing", "data_volume", "status", "error_code", "source"}
    if (set(response) != set(expected) or source != expected["source"]
            or any(response[key] != value or type(response[key]) is not type(value)
                   for key, value in expected.items() if key not in variable)):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
    records, missing, error, volume = (response[key] for key in ("records", "missing", "error_code", "data_volume"))
    if (type(records) is not list or len(records) > 200 or type(missing) is not list or len(missing) > 1000
            or (volume is not None and (type(volume) is not str or len(volume) > 128
                or re.fullmatch(r"(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]{1,4})?", volume) is None))):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    # Re-validate adapter output, including injected adapters, before projection.
    try:
        wire = []
        for row in records:
            if type(row) is not dict or set(row) != set(_REPORT_FIELDS.values()):
                raise ValueError()
            wire.append({original: row[field] for original, field in _REPORT_FIELDS.items()})
        normalized, gaps = _report_records(wire, symbol=symbol, start=start, end=end,
                                          forbidden_values=tuple(credentials.values()))
        if normalized != records:
            raise ValueError()
        wanted = {(item["row_index"], item["field"]) for item in gaps}
        found = set()
        for item in missing:
            if (type(item) is not dict or set(item) != {"row_index", "field", "code"}
                    or type(item["row_index"]) is not int or type(item["field"]) is not str
                    or not (item["code"] == "IFIND_REPORT_FIELD_MISSING"
                            or item["field"] == "pdf_url" and item["code"] == "IFIND_REPORT_LINK_WITHHELD")):
                raise ValueError()
            pair = (item["row_index"], item["field"])
            if pair not in wanted or pair in found:
                raise ValueError()
            found.add(pair)
        if found != wanted:
            raise ValueError()
        safe = {"records": [{key: value for key, value in row.items() if key != "pdf_url"} for row in records],
                "data_volume": volume, "error_code": error}
        _safe_ifind_daily_response(json.dumps(safe, ensure_ascii=False, allow_nan=False).encode("utf-8"),
                                  forbidden_values=tuple(credentials.values()))
    except (ValueError, TypeError, KeyError, RecursionError):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID") from None
    if status == "UNAVAILABLE":
        valid = not records and not missing and type(error) is str and _SAFE_PROVIDER_ERROR.fullmatch(error)
    else:
        wanted_status = "EMPTY_UNVERIFIED" if not records else "PARTIAL" if missing else "AVAILABLE"
        valid = status == wanted_status and error is None
    if not valid:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    recheck()
    return {**response, "records": normalized, "source": {**expected["source"], **revision}}


def _configured_ifind_quote(payload, *, settings, adapter_factory=None):
    selected = payload.get("operation") == "quote_by_security"
    canonical, _ = _canonical_symbol(payload["symbol"])
    if selected:
        from .ifind_history import validate_security_query
        if payload["symbol"] != canonical:
            raise ConfiguredHistoryError("IFIND_SYMBOL_FORMAT_INVALID")
        try:
            validate_security_query(payload["query"])
        except ValueError:
            raise ConfiguredHistoryError("IFIND_SECURITY_QUERY_INVALID") from None
    config, credentials = _load_binding("IFIND", settings)
    binding_revision = _ifind_binding_revision(config, payload.get("expected_source_revision"))
    try:
        adapter = (adapter_factory or _default_adapter_factory)("IFIND", config, credentials)
        response = (adapter.quote_by_security(payload["query"], canonical,
                    selection_guard=lambda: _ifind_assert_source_revision(settings, binding_revision))
                    if selected else adapter.fetch_quote(canonical))
    except Exception as exc:
        raise _safe_adapter_error("IFIND", exc) from None
    expected = {"provider_id": "IFIND", "provider_contract_id": "ifind_realtime_quote",
                "upstream": "THS_QUANTAPI_REAL_TIME_QUOTATION", "endpoint": "/real_time_quotation",
                "symbol": canonical, "freshness_status": "UNVERIFIED"}
    if not isinstance(response, Mapping) or not isinstance(response.get("source"), Mapping):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    raw_source = response["source"]
    if (any(raw_source.get(key) != value for key, value in expected.items())
            or response.get("provider_id") != "IFIND" or response.get("operation") != "quote"
            or response.get("symbol") != canonical
            or any(response.get(key) is not False for key in (
                "paper_data_eligible", "model_input_authorized", "execution_authority"))):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
    status = raw_source.get("status")
    retrieved = raw_source.get("retrieved_at")
    provider_time = raw_source.get("provider_time")
    if type(status) is not str or status not in {"OK", "PARTIAL", "UNAVAILABLE"} or type(retrieved) is not str or not _valid_iso8601(retrieved):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    if provider_time is not None:
        from .ifind_history import _quote_time
        try:
            if _quote_time(provider_time) != provider_time:
                raise ValueError()
        except ValueError:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID") from None
    raw_quote = response.get("quote")
    if not isinstance(raw_quote, Mapping) or set(raw_quote) != {"open", "high", "low", "latest"}:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    quote = {field: None if value is None else _number(value, field, positive=True)
             for field, value in raw_quote.items()}
    available = [value for value in quote.values() if value is not None]
    if ((status == "UNAVAILABLE" and available) or (status == "OK" and (len(available) != 4 or provider_time is None))
            or (quote["high"] is not None and quote["high"] < max(available))
            or (quote["low"] is not None and quote["low"] > min(available))):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    missing = response.get("missing")
    error = response.get("error_code")
    if (type(missing) is not list or len(missing) > 6
            or any(not isinstance(item, Mapping) or set(item) != {"field", "code"}
                   or item["field"] not in {*quote, "quote", "provider_time"}
                   or type(item["code"]) is not str or not _SAFE_PROVIDER_ERROR.fullmatch(item["code"])
                   for item in missing)
            or (error is not None and (type(error) is not str or not _SAFE_PROVIDER_ERROR.fullmatch(error)))):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    # Recheck after provider I/O in a fresh short local operation. Never label
    # an earlier request with a newly saved revision, or hold a Lease over I/O.
    try:
        current_revision = settings.revision("IFIND")
    except ProfileLeaseError as exc:
        raise ConfiguredHistoryError(exc.code) from None
    if current_revision != binding_revision:
        raise ConfiguredHistoryError("IFIND_SOURCE_REVISION_CHANGED")
    security = None
    if selected:
        security = response.get("security")
        if (type(security) is not dict or set(security) != {"query", "name", "symbol", "verification"}
                or security.get("query") != payload["query"] or security.get("symbol") != canonical
                or security.get("verification") != "IFIND_GET_ENTITIES_RECHECKED"
                or type(security.get("name")) is not str or not 1 <= len(security["name"]) <= 128
                or security["name"] != security["name"].strip()
                or any(ord(char) < 0x20 or ord(char) == 0x7f for char in security["name"])):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
    return {"provider_id": "IFIND", "operation": "quote", "symbol": canonical,
            **({"security": dict(security)} if selected else {}),
            "quote": quote, "source": {**expected, **binding_revision, "status": status, "provider_time": provider_time,
                                       "retrieved_at": retrieved},
            "missing": [dict(item) for item in missing], "error_code": error,
            "paper_data_eligible": False, "model_input_authorized": False,
            "execution_authority": False, "cache_status": "NOT_STORED"}


def configured_history_fetch(
    payload: Mapping[str, Any],
    *,
    profile_root: str | Path,
    profile_lease: ProfileLease,
    adapter_factory: Callable[[str, Mapping[str, Any], Mapping[str, str]], Any] | None = None,
    clock: Callable[[], Any] | None = None,
) -> dict[str, Any]:
    """Fetch daily bars or retain/read non-authorizing minute price observations."""
    if isinstance(payload, Mapping) and payload.get("provider_id") == "ZZSHARE":
        from .zzshare_minute_observations import collect_zzshare_minute_observation

        if type(profile_lease) is not ProfileLease:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROFILE_LEASE_REQUIRED")
        return collect_zzshare_minute_observation(payload, profile_lease)
    if isinstance(payload, Mapping) and payload.get("provider_id") == "TICKFLOW":
        from .tickflow_daily import configured_daily_observation

        return configured_daily_observation(payload, profile_root, profile_lease)
    if isinstance(payload, Mapping) and payload.get("operation") == "report_query":
        fields = {"provider_id", "operation", "symbol", "start", "end"}
        if not fields <= set(payload) <= fields | {"expected_source_revision", "report_type"} or payload["provider_id"] != "IFIND":
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_REQUEST_INVALID")
        if type(profile_lease) is not ProfileLease:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROFILE_LEASE_REQUIRED")
        settings = DataSourceSettings(profile_root, profile_lease=profile_lease)
        return _configured_ifind_reports(payload, settings=settings, profile_lease=profile_lease, adapter_factory=adapter_factory)
    if isinstance(payload, Mapping) and payload.get("operation") in {"minute_observation_list", "minute_observation_read"}:
        operation = payload["operation"]
        fields = {"provider_id", "operation"} | ({"symbol", "start", "end"} if operation == "minute_observation_list" else {"observation_id"})
        if set(payload) != fields or payload["provider_id"] != "IFIND":
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_REQUEST_INVALID")
        if type(profile_lease) is not ProfileLease:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROFILE_LEASE_REQUIRED")
        from .minute_replay_imports import MinuteReplayImportStore, MinuteReplayImportError
        try:
            with profile_lease.operation():
                store = MinuteReplayImportStore(profile_root, profile_lease=profile_lease)
                if operation == "minute_observation_read":
                    return store.read_ifind_minute_observation(payload["observation_id"])
                catalog = store.discover_ifind_minute_observations(symbol=payload["symbol"], start=payload["start"], end=payload["end"])
                return {"provider_id": "IFIND", "operation": operation, **catalog,
                    "paper_data_eligible": False, "model_input_authorized": False, "execution_authority": False}
        except (MinuteReplayImportError, ProfileLeaseError) as exc:
            raise ConfiguredHistoryError(exc.code) from None
    if isinstance(payload, Mapping) and payload.get("operation") == "minute_observation":
        fields = {"provider_id", "operation", "symbol", "start", "end"}
        if not fields <= set(payload) <= fields | {"expected_source_revision", "security_query"} or payload["provider_id"] != "IFIND":
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_REQUEST_INVALID")
        return collect_ifind_minute_observation(payload["symbol"], start=payload["start"], end=payload["end"],
            profile_root=profile_root, profile_lease=profile_lease, adapter_factory=adapter_factory,
            expected_source_revision=payload.get("expected_source_revision"), security_query=payload.get("security_query"))
    if isinstance(payload, Mapping) and payload.get("operation") == "minute_raw_liquidity":
        fields = {"provider_id", "operation", "symbol", "start", "end"}
        if set(payload) not in (fields, fields | {"expected_source_revision"}) or payload["provider_id"] != "IFIND":
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_REQUEST_INVALID")
        if type(profile_lease) is not ProfileLease:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROFILE_LEASE_REQUIRED")
        settings = DataSourceSettings(profile_root, profile_lease=profile_lease)
        return _configured_ifind_raw_liquidity(payload, settings=settings, adapter_factory=adapter_factory)
    if isinstance(payload, Mapping) and payload.get("operation") == "search_security":
        fields = {"provider_id", "operation", "query"}
        if set(payload) not in (fields, fields | {"expected_source_revision"}) or payload["provider_id"] != "IFIND":
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_REQUEST_INVALID")
        if type(profile_lease) is not ProfileLease:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROFILE_LEASE_REQUIRED")
        settings = DataSourceSettings(profile_root, profile_lease=profile_lease)
        return _configured_ifind_search(payload, settings=settings, adapter_factory=adapter_factory)
    if isinstance(payload, Mapping) and payload.get("operation") in {"quote", "quote_by_security"}:
        quote_fields = {"provider_id", "operation", "symbol"}
        if payload["operation"] == "quote_by_security":
            quote_fields.add("query")
        if set(payload) not in (quote_fields, quote_fields | {"expected_source_revision"}) or payload["provider_id"] != "IFIND":
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_REQUEST_INVALID")
        if type(profile_lease) is not ProfileLease:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROFILE_LEASE_REQUIRED")
        settings = DataSourceSettings(profile_root, profile_lease=profile_lease)
        return _configured_ifind_quote(payload, settings=settings, adapter_factory=adapter_factory)
    if isinstance(payload, Mapping) and "operation" in payload:
        base = {"provider_id", "interval", "operation"}
        operation = payload.get("operation")
        if (payload.get("provider_id") != "IFIND" or payload.get("interval") != "1m"
                or operation not in {"list", "read"}
                or set(payload) != (base if operation == "list" else base | {"observation_id"})):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_REQUEST_INVALID")
        if type(profile_lease) is not ProfileLease:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROFILE_LEASE_REQUIRED")
        from .minute_replay_imports import MinuteReplayImportStore, MinuteReplayImportError
        try:
            # The original fetch caller releases its broad Lease scope before
            # provider I/O. Cold local reads need their own short read scope.
            with profile_lease.operation():
                store = MinuteReplayImportStore(profile_root, profile_lease=profile_lease)
                if operation == "read":
                    return store.read_price_observation(payload["observation_id"])
                return {"provider_id": "IFIND", "interval": "1m", **store.list_price_observation_catalog(),
                        "paper_data_eligible": False, "execution_authority": False}
        except (MinuteReplayImportError, ProfileLeaseError) as exc:
            raise ConfiguredHistoryError(exc.code) from None
    required = {"provider_id", "symbol", "start", "end", "adjust"}
    allowed_shapes = (required, required | {"interval"})
    if isinstance(payload, Mapping) and payload.get("provider_id") == "IFIND":
        allowed_shapes += (required | {"expected_source_revision"}, required | {"interval", "expected_source_revision"})
    elif isinstance(payload, Mapping) and payload.get("provider_id") == "HITHINK_FINANCE_API":
        allowed_shapes += (required | {"expected_source_revision"},)
    elif isinstance(payload, Mapping) and payload.get("provider_id") in ("EFINANCE", "AKSHARE", "BAOSTOCK"):
        allowed_shapes += (required | {"expected_source_revision"},)
    if (not isinstance(payload, Mapping) or set(payload) not in allowed_shapes
            or ("interval" in payload and (payload["interval"] != "1m" or payload["provider_id"] != "IFIND"))):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_REQUEST_INVALID")
    if type(profile_lease) is not ProfileLease:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROFILE_LEASE_REQUIRED")
    provider_id = payload.get("provider_id")
    if provider_id in ("EFINANCE", "AKSHARE", "BAOSTOCK"):
        settings = DataSourceSettings(profile_root, profile_lease=profile_lease)
        # Manual free-daily reads are an explicit UI superset only.  They do
        # not join CONFIGURED_HISTORY_PROVIDERS, the Runner/cache identity,
        # or the original receipt/write path.
        from .configured_free_history import fetch_configured_free_history_rows

        return fetch_configured_free_history_rows(
            provider_id=provider_id,
            symbol=payload.get("symbol"),
            start=payload.get("start"),
            end=payload.get("end"),
            adjust=payload.get("adjust"),
            settings=settings,
            adapter_factory=adapter_factory,
            clock=clock,
            expected_source_revision=payload.get("expected_source_revision"),
        )
    if provider_id not in CONFIGURED_HISTORY_PROVIDERS:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROVIDER_INVALID")
    settings = DataSourceSettings(profile_root, profile_lease=profile_lease)
    if payload.get("interval") == "1m":
        return _configured_ifind_minutes(payload, settings=settings, profile_root=profile_root,
                                         profile_lease=profile_lease, adapter_factory=adapter_factory, clock=clock,
                                         expected_source_revision=payload.get("expected_source_revision"))
    result = fetch_configured_history_rows(
        provider_id=provider_id,
        symbol=payload.get("symbol"),
        start=payload.get("start"),
        end=payload.get("end"),
        adjust=payload.get("adjust"),
        settings=settings,
        adapter_factory=adapter_factory,
        clock=clock,
        expected_source_revision=payload.get("expected_source_revision"),
    )
    local_scope = (
        _ifind_local_revision_scope(
            settings,
            _ifind_binding_revision(result["source"], provider_id=provider_id),
            provider_id=provider_id,
        ) if provider_id in {"IFIND", "HITHINK_FINANCE_API"} else nullcontext()
    )
    with local_scope:
        incomplete_volume = any(
            row.get("volume") is None or row.get("amount") is None
            for row in result["rows"]
        )
        write = {"written": 0, "duplicates": 0}
        manual_read = provider_id == "HITHINK_FINANCE_API"
        cache_status = "NOT_STORED" if manual_read or incomplete_volume or not result["rows"] else "STORED"
        if manual_read:
            cache_reason = "HITHINK_MANUAL_READ_NOT_CACHED"
        elif incomplete_volume and provider_id == "IFIND":
            cache_reason = "IFIND_VOLUME_AMOUNT_UNVERIFIED"
        elif not result["rows"]:
            cache_reason = "NO_COMPLETE_DAILY_ROWS"
        else:
            cache_reason = None
        receipt_only = provider_id == "IFIND" and bool(result.get("_source_fetch_receipts"))
        source_receipts = []
        if cache_reason is None or receipt_only:
            cache = BacktestHistoryCache(
                configured_history_cache_path(profile_root, provider_id),
                profile_lease=profile_lease,
                provider_id=provider_id,
            )
            try:
                cache.initialize_storage()
                stored = write_configured_history_result(cache, result)
                write = stored["write"]
                source_receipts = stored["source_receipts"]
                if write["rejected"]:
                    raise ConfiguredHistoryError("CONFIGURED_HISTORY_CACHE_WRITE_INVALID")
                expected_dates = [row["date"] for row in result["rows"]]
                expected_dates.extend(
                    item["date"] for item in result["missing"]
                    if isinstance(item, Mapping) and type(item.get("date")) is str
                )
                if not receipt_only:
                    cache.update_coverage(
                        result["cache_symbol"], expected_dates=expected_dates,
                        provider_id=provider_id,
                    )
            except ConfiguredHistoryError:
                raise
            except BacktestHistoryCacheError as exc:
                code = exc.code if exc.code.startswith("BACKTEST_HISTORY_CACHE_") else "BACKTEST_HISTORY_CACHE_WRITE_FAILED"
                raise ConfiguredHistoryError(code) from None
            except Exception:
                raise ConfiguredHistoryError("BACKTEST_HISTORY_CACHE_WRITE_FAILED") from None
            finally:
                cache.close()
        return {
            key: value for key, value in result.items()
            if key not in {"cache_symbol", "_source_fetch_receipts"}
        } | {
            "cache": {"written": write["written"], "duplicates": write["duplicates"]},
            "cache_status": cache_status,
            "cache_reason_code": cache_reason,
            "source_receipts": source_receipts,
        }


__all__ = [
    "CONFIGURED_HISTORY_PROVIDERS",
    "ConfiguredHistoryError",
    "MAX_RANGE_DAYS",
    "MAX_ROWS",
    "configured_history_cache_path",
    "configured_history_fetch",
    "fetch_configured_history_rows",
    "fetch_configured_history_range_rows",
    "write_configured_history_result",
    "fetch_configured_history_adjustment_factors",
    "fetch_configured_history_adjustment_factor_range",
]
