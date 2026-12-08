"""Anonymous, display-only TickFlow daily bars for the fixed home watchlist."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import math
from time import monotonic
from zoneinfo import ZoneInfo


TICKFLOW_FREE_DAILY_URL = "https://free-api.tickflow.org/v1/klines"
TICKFLOW_FREE_DAILY_SYMBOLS = ("002023.SZ", "601899.SH", "603992.SH")
TICKFLOW_FREE_DAILY_REVISION = "tickflow-free-daily-klines-v1"
TICKFLOW_FREE_DAILY_TIMEOUT_SECONDS = 10
_MAX_RESPONSE_BYTES = 262_144
_SHANGHAI = ZoneInfo("Asia/Shanghai")


def _iso_utc(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _number(value, *, positive=False):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        return None
    if value <= 0 if positive else value < 0:
        return None
    return value


def _row(symbol: str, status: str, *, http_status=None, error_type=None, first_received=None,
         quote_time=None, source_date=None) -> dict:
    return {
        "account_id": None,
        "account_scope": "UNBOUND",
        "symbol": symbol,
        "source": "TICKFLOW_FREE_DAILY",
        "source_revision": TICKFLOW_FREE_DAILY_REVISION,
        "quote_time": quote_time,
        "source_date": source_date,
        "first_received": first_received,
        "first_received_clock_status": "LOCAL_CLOCK_UNVERIFIED",
        "adjustment_mode": "RAW",
        "close": None,
        "price_unit": "UNKNOWN",
        "volume": None,
        "volume_unit": "UNKNOWN",
        "amount": None,
        "amount_unit": "UNKNOWN",
        "market_session": "HISTORICAL_DAILY",
        "depth_availability": "NOT_INCLUDED",
        "purpose_authorization": "UNKNOWN",
        "model_use_authorization": "UNKNOWN",
        "status": status,
        "http_status": http_status,
        "error_type": error_type,
        "paper_data_eligible": False,
        "model_input_authorized": False,
        "execution_authority": False,
    }


def _timestamp(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        return None
    try:
        return datetime.fromtimestamp(value / 1000, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None


def _read_one(symbol: str) -> dict:
    import requests

    try:
        with requests.Session() as session:
            session.trust_env = False
            with session.request(
                "GET",
                TICKFLOW_FREE_DAILY_URL,
                params={"symbol": symbol, "period": "1d", "count": 1, "adjust": "none"},
                headers={"Accept": "application/json"},
                timeout=TICKFLOW_FREE_DAILY_TIMEOUT_SECONDS,
                verify=True,
                allow_redirects=False,
                stream=True,
            ) as response:
                status = int(response.status_code)
                received = _iso_utc(datetime.now(timezone.utc))
                if 300 <= status < 400:
                    return _row(symbol, "REDIRECT_BLOCKED", http_status=status, first_received=received)
                if status == 401:
                    return _row(symbol, "AUTH_REQUIRED", http_status=status, first_received=received)
                if status == 403:
                    return _row(symbol, "ACCESS_DENIED", http_status=status, first_received=received)
                if status == 429:
                    return _row(symbol, "RATE_LIMITED", http_status=status, first_received=received)
                if not 200 <= status < 300:
                    return _row(symbol, "HTTP_ERROR", http_status=status, first_received=received)

                raw = bytearray()
                for chunk in response.iter_content(16_384):
                    raw.extend(chunk)
                    if len(raw) > _MAX_RESPONSE_BYTES:
                        return _row(symbol, "RESPONSE_TOO_LARGE", http_status=status,
                                    first_received=received)
                received = _iso_utc(datetime.now(timezone.utc))
    except Exception as exc:
        return _row(symbol, "CONNECTION_FAILED", error_type=type(exc).__name__)

    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return _row(symbol, "PROVIDER_RESPONSE_INVALID", http_status=status, first_received=received)
    data = payload.get("data") if type(payload) is dict else None
    if type(data) is not dict:
        return _row(symbol, "PROVIDER_RESPONSE_INVALID", http_status=status, first_received=received)
    timestamps = data.get("timestamp")
    closes = data.get("close")
    if not isinstance(timestamps, list) or len(timestamps) != 1:
        return _row(symbol, "SOURCE_DATE_MISSING", http_status=status, first_received=received)
    stamp = _timestamp(timestamps[0])
    if stamp is None:
        return _row(symbol, "SOURCE_DATE_INVALID", http_status=status, first_received=received)
    source_date = stamp.astimezone(_SHANGHAI).date().isoformat()
    quote_time = _iso_utc(stamp)
    if not isinstance(closes, list) or len(closes) != 1:
        return _row(symbol, "CLOSE_MISSING", http_status=status, first_received=received,
                    quote_time=quote_time, source_date=source_date)
    close = _number(closes[0], positive=True)
    if close is None:
        return _row(symbol, "CLOSE_INVALID", http_status=status, first_received=received,
                    quote_time=quote_time, source_date=source_date)

    row = _row(symbol, "QUOTE_AVAILABLE", http_status=status)
    row.update({
        "quote_time": quote_time,
        "source_date": source_date,
        "first_received": received,
        "close": close,
        "volume": _number(data.get("volume", [None])[0]) if isinstance(data.get("volume"), list) and len(data["volume"]) == 1 else None,
        "amount": _number(data.get("amount", [None])[0]) if isinstance(data.get("amount"), list) and len(data["amount"]) == 1 else None,
    })
    return row


def query_tickflow_free_daily() -> dict:
    """Read one anonymous RAW daily bar per fixed symbol; never reads credentials."""
    started = monotonic()
    with ThreadPoolExecutor(max_workers=len(TICKFLOW_FREE_DAILY_SYMBOLS)) as pool:
        rows = list(pool.map(_read_one, TICKFLOW_FREE_DAILY_SYMBOLS))
    available = sum(row["status"] == "QUOTE_AVAILABLE" for row in rows)
    return {
        "status": "DATA_AVAILABLE" if available == len(rows) else "PARTIAL_DATA" if available else "NO_DATA",
        "source": "TICKFLOW_FREE_DAILY",
        "source_revision": TICKFLOW_FREE_DAILY_REVISION,
        "quotes": rows,
        "row_count": available,
        "latency_ms": int((monotonic() - started) * 1000),
        "purpose_authorization": "UNKNOWN",
        "model_input_authorized": False,
        "paper_data_eligible": False,
        "execution_authority": False,
        "matching_authority": False,
    }


def _daily_observation_rows(body):
    data = json.loads(body)["data"]
    fields = ("timestamp", "open", "high", "low", "close", "volume", "amount")
    columns = [data[field] for field in fields]
    if any(type(column) is not list for column in columns) or not 0 < len(columns[0]) <= 5:
        raise ValueError("TICKFLOW_HISTORY_RESPONSE_INVALID")
    return [dict(zip(fields, values)) for values in zip(*columns, strict=True)]


def daily_observation_timestamp_labels(body):
    """Recover the original bar labels by source row hash, independent of receipt time."""
    from .historical_source_receipts import canonical_source_rows_bytes
    from hashlib import sha256

    return {
        sha256(canonical_source_rows_bytes([row])).hexdigest(): row["timestamp"]
        for row in _daily_observation_rows(body)
    }


def _collect_daily_observation(symbol, begin, end, *, adjustment="raw"):
    import hashlib
    import requests

    from .historical_source_receipts import (
        HistoricalSourceFetchReceipt, cache_row_set_sha256, canonical_source_rows_bytes,
        tickflow_daily_observation_binding,
    )
    from .configured_history import ConfiguredHistoryError

    contract_id, query = tickflow_daily_observation_binding(symbol, adjustment)
    started = datetime.now(timezone.utc)
    try:
        with requests.Session() as session:
            session.trust_env = False
            with session.request(
                "GET", TICKFLOW_FREE_DAILY_URL, params=query["params"],
                headers={"Accept": "application/json"}, timeout=TICKFLOW_FREE_DAILY_TIMEOUT_SECONDS,
                verify=True, allow_redirects=False, stream=True,
            ) as response:
                status = response.status_code
                if status != 200:
                    raise ConfiguredHistoryError("TICKFLOW_HISTORY_HTTP_ERROR")
                body = bytearray()
                for chunk in response.iter_content(16_384):
                    body.extend(chunk)
                    if len(body) > _MAX_RESPONSE_BYTES:
                        raise ConfiguredHistoryError("TICKFLOW_HISTORY_RESPONSE_TOO_LARGE")
                received = datetime.now(timezone.utc)
    except requests.RequestException:
        raise ConfiguredHistoryError("TICKFLOW_HISTORY_CONNECTION_FAILED") from None
    try:
        rows, hashes = {}, {}
        price_fields = ("open", "high", "low", "close")
        for raw in _daily_observation_rows(body):
            stamp = _timestamp(raw["timestamp"])
            if stamp is None:
                raise ValueError
            day = stamp.astimezone(_SHANGHAI).date()
            if day >= received.astimezone(_SHANGHAI).date() or not begin <= day <= end:
                continue
            day = day.isoformat()
            prices = [raw[key] for key in price_fields]
            if (day in rows or any(_number(value, positive=True) is None for value in prices)
                    or not raw["low"] <= min(raw["open"], raw["close"])
                    <= max(raw["open"], raw["close"]) <= raw["high"]
                    or any(_number(raw[key]) is None for key in ("volume", "amount"))):
                raise ValueError
            hashes[day] = hashlib.sha256(canonical_source_rows_bytes([raw])).hexdigest()
            rows[day] = {key: float(raw[key]) for key in (*price_fields, "volume", "amount")} | {
                "date": day, "provider_id": "TICKFLOW", "fetched_at": received.isoformat(),
            }
    except (ValueError, TypeError, KeyError, OverflowError):
        raise ConfiguredHistoryError("TICKFLOW_HISTORY_RESPONSE_INVALID") from None

    dates = tuple(sorted(rows))
    bars = [rows[day] for day in dates]
    code, exchange = symbol.split(".")
    receipt = HistoricalSourceFetchReceipt.create(
        provider_id="TICKFLOW", provider_contract_id=contract_id,
        adapter_version=TICKFLOW_FREE_DAILY_REVISION, upstream=TICKFLOW_FREE_DAILY_URL,
        symbol=symbol, instrument_id=f"CN.{exchange}.{code}",
        begin_date=begin.isoformat(), end_date=end.isoformat(), adjustment=adjustment,
        query=query,
        outcome="SUCCESS" if bars else "EMPTY_RESPONSE",
        acquired_at_start=started.isoformat(), acquired_at_end=received.isoformat(),
        evidence_kind="HTTP_RESPONSE_BYTES", evidence_bytes=bytes(body), http_status=status,
        row_dates=dates, source_row_sha256=tuple(hashes[day] for day in dates),
        normalized_row_set_sha256=cache_row_set_sha256(bars, symbol=symbol, adjustment=adjustment) if bars else None,
    )
    return receipt, bars


def configured_daily_observation(payload, profile_root, profile_lease):
    from datetime import date
    from pathlib import Path

    from aq_next.persistence.profile_lease import ProfileLease
    from .backtest_history_cache import BacktestHistoryCache, BacktestHistoryCacheError
    from .configured_history import ConfiguredHistoryError
    from .historical_source_receipts import HistoricalSourceReceiptError, tickflow_daily_observation_binding

    operation = payload.get("operation")
    adjustment = payload.get("adjust", "raw")
    fields = {"provider_id", "operation", "symbol", "start", "end"}
    if operation == "daily_observation_read":
        fields.add("knowledge_cutoff")
    if (operation not in ("daily_observation_collect", "daily_observation_read")
            or not fields <= set(payload) <= fields | {"adjust"}
            or payload["symbol"] not in TICKFLOW_FREE_DAILY_SYMBOLS
            or adjustment not in ("raw", "qfq")):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_REQUEST_INVALID")
    if type(profile_lease) is not ProfileLease:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROFILE_LEASE_REQUIRED")
    try:
        begin, end = (date.fromisoformat(payload[key]) for key in ("start", "end"))
        if begin > end or [begin.isoformat(), end.isoformat()] != [payload["start"], payload["end"]]:
            raise ValueError
        if operation == "daily_observation_read":
            cutoff = datetime.fromisoformat(payload["knowledge_cutoff"])
            if cutoff.utcoffset() is None or cutoff > datetime.now(timezone.utc):
                raise ValueError
    except (TypeError, ValueError):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_REQUEST_INVALID") from None

    symbol = payload["symbol"]
    contract_id, query = tickflow_daily_observation_binding(symbol, adjustment)
    path = Path(profile_root) / "data" / "backtest" / "source-cache" / "TICKFLOW" / "history-cache.sqlite3"
    cache = BacktestHistoryCache(path, profile_lease=profile_lease, provider_id="TICKFLOW")
    try:
        if operation == "daily_observation_collect":
            receipt, bars = _collect_daily_observation(symbol, begin, end, adjustment=adjustment)
            cache.initialize_storage()
            stored = cache.write_historical_fetch(receipt, bars)
            result = {"status": "DAILY_OBSERVATION_RETAINED" if bars else "NO_MATCHING_DAILY_BARS",
                      "row_count": len(bars), "receipt": stored | {
                          "acquired_at_end": receipt.acquired_at_end,
                          "evidence_sha256": receipt.evidence_sha256,
                          "row_dates": receipt.row_dates,
                      }}
        else:
            view = cache.read_historical_rows_as_received(
                symbol, begin.isoformat(), end.isoformat(), adjustment,
                knowledge_cutoff=cutoff, provider_id="TICKFLOW",
            )
            result = dict(view)
            result["status"] = "DATA_AVAILABLE" if view["rows"] else "NO_DATA_VISIBLE_AT_CUTOFF"
    except BacktestHistoryCacheError as exc:
        if operation != "daily_observation_read" or exc.code != "BACKTEST_HISTORY_CACHE_MISSING":
            raise ConfiguredHistoryError(exc.code) from None
        result = {"status": "NO_DATA_VISIBLE_AT_CUTOFF", "rows": (),
                  "receipt_chain_status": "LEGACY_NO_RECEIPTS"}
    except HistoricalSourceReceiptError as exc:
        raise ConfiguredHistoryError(exc.code) from None
    finally:
        cache.close()
    return result | {
        "provider_id": "TICKFLOW", "symbol": symbol, "adjust": adjustment,
        "provider_contract_id": contract_id,
        "source_adjustment": query["params"]["adjust"],
        "observation_series": "TICKFLOW_RAW" if adjustment == "raw" else "TICKFLOW_FORWARD_ADDITIVE",
        "adjustment_equivalence": "UNVERIFIED" if adjustment == "qfq" else "RAW",
        "volume_unit": "UNKNOWN", "amount_unit": "UNKNOWN",
        "unit_evidence": "THREE_SYMBOL_SAMPLE_ONLY" if adjustment == "raw" else "UNVERIFIED",
        "rights_status": "RIGHTS_UNKNOWN", "paper_data_eligible": False,
        "model_input_authorized": False, "execution_authority": False,
        "matching_authority": False,
    }
