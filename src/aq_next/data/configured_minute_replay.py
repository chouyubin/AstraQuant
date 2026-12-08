"""Explicit local minute CSV input for isolated backtest replay.

This input carries user-declared file scope and column semantics only. It does
not qualify a source for natural Paper, establish exchange rights or publisher
availability, or claim executable queue capacity.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
import hashlib
import io
import json
from pathlib import Path
import re
from types import MappingProxyType
from typing import Mapping
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


_SCHEMA_ID = "AQN-CONFIGURED-MINUTE-REPLAY-INPUT/1"
_RECEIPT_SCHEMA_ID = "AQN-CONFIGURED-MINUTE-REPLAY-RECEIPT/1"
_DATASET_SCHEMA_ID = "AQN-CONFIGURED-MINUTE-REPLAY-DATASET/1"
_DATASET_RECEIPT_SCHEMA_ID = "AQN-CONFIGURED-MINUTE-REPLAY-DATASET-RECEIPT/1"
_EVIDENCE_CLASS = "USER_CONFIGURED_LOCAL_MINUTE_REPLAY"
_MAX_FILE_BYTES = 32_000_000
_MAX_ROWS = 100_000
_MAX_PRICE = Decimal("10000000")
_MAX_VOLUME = Decimal("1000000000000")
_REQUIRED_FIELDS = frozenset({"timestamp", "open", "high", "low", "close", "volume"})
_ALLOWED_FIELDS = _REQUIRED_FIELDS | {"amount"}
_SOURCE_ID = re.compile(r"USER_[A-Z0-9][A-Z0-9_.-]{0,58}\Z")
_SYMBOL = re.compile(r"[0-9]{6}\Z")
_EXCHANGE = {
    "SSE": ("SH", "CN.SH", "SSE"),
    "SZSE": ("SZ", "CN.SZ", "SZSE"),
    "BSE": ("BJ", "CN.BJ", "BSE"),
    "BJ": ("BJ", "CN.BJ", "BSE"),
}


class ConfiguredMinuteReplayError(ValueError):
    """Stable local-input refusal without echoing file contents or paths."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class ConfiguredMinuteReplayBar:
    bar_start: datetime
    bar_end: datetime
    open: str
    high: str
    low: str
    close: str
    volume_shares: int
    source_volume: str
    source_volume_unit: str
    amount: str | None
    raw_row_sha256: str


@dataclass(frozen=True)
class ConfiguredMinuteReplayInput:
    """Validated, immutable, one-symbol/one-session local minute input."""

    source_id: str
    symbol: str
    exchange: str
    trade_date: str
    timezone_name: str
    timestamp_basis: str
    volume_unit: str
    source_file_sha256: str
    bars: tuple[ConfiguredMinuteReplayBar, ...]

    @property
    def instrument_id(self) -> str:
        suffix, _prefix, _canonical_exchange = _EXCHANGE[self.exchange]
        return f"CN.{suffix}.{self.symbol[:6]}"

    def validate_symbols(self, symbols: tuple[str, ...] | list[str]) -> None:
        if (
            type(symbols) not in (tuple, list)
            or tuple(symbols) != (self.symbol,)
        ):
            raise ConfiguredMinuteReplayError("MINUTE_REPLAY_SYMBOL_SCOPE_MISMATCH")

    def validate_run_scope(
        self,
        *,
        symbols: tuple[str, ...] | list[str],
        trading_days: tuple[date, ...] | list[date],
    ) -> None:
        self.validate_symbols(symbols)
        if (
            type(trading_days) not in (tuple, list)
            or self.trade_date not in {
                item.isoformat() for item in trading_days if type(item) is date
            }
        ):
            raise ConfiguredMinuteReplayError("MINUTE_REPLAY_TRADE_DATE_OUT_OF_SCOPE")

    def visible_rows(
        self,
        symbols: tuple[str, ...] | list[str],
        now: datetime,
        *,
        minutes: int = 1,
    ) -> tuple[Mapping[str, object], ...]:
        """Expose completed bars through replay time, never future rows."""
        self.validate_symbols(symbols)
        if type(minutes) is not int or minutes != 1:
            raise ConfiguredMinuteReplayError("MINUTE_REPLAY_INTERVAL_UNSUPPORTED")
        if type(now) is not datetime or now.tzinfo is None or now.utcoffset() is None:
            raise ConfiguredMinuteReplayError("MINUTE_REPLAY_CLOCK_INVALID")
        zone = ZoneInfo(self.timezone_name)
        cutoff = now.astimezone(zone)
        if cutoff.date().isoformat() != self.trade_date:
            return ()
        return tuple(
            MappingProxyType(_bar_provider_row(self, bar))
            for bar in self.bars
            if bar.bar_end <= cutoff
        )

    def receipt(self) -> dict[str, object]:
        """Return non-qualifying provenance for the isolated replay run."""
        return {
            "schema_id": _RECEIPT_SCHEMA_ID,
            "evidence_class": _EVIDENCE_CLASS,
            "source_id": self.source_id,
            "source_file_sha256": self.source_file_sha256,
            "exchange": self.exchange,
            "symbol": self.symbol,
            "trade_date": self.trade_date,
            "timezone": self.timezone_name,
            "input_timestamp_basis": self.timestamp_basis,
            "source_volume_unit": self.volume_unit,
            "normalized_volume_unit": "SHARE",
            "bar_count": len(self.bars),
            "rights_status": "UNKNOWN",
            "publisher_available_at_status": "UNKNOWN",
            "queue_fill_evidence": False,
            "executable_capacity_evidence": False,
            "paper_data_eligible": False,
        }


def load_configured_minute_replay_csv(
    path: str | Path,
    *,
    source_id: str,
    symbol: str,
    exchange: str,
    trade_date: str,
    timezone_name: str,
    timestamp_basis: str,
    volume_unit: str,
    fields: Mapping[str, str],
) -> ConfiguredMinuteReplayInput:
    """Read one bounded local CSV and use the shared offline bytes parser."""
    try:
        source_path = Path(path)
        with source_path.open("rb") as source_file:
            raw_bytes = source_file.read(_MAX_FILE_BYTES + 1)
    except (OSError, TypeError, ValueError) as exc:
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_INPUT_UNREADABLE") from exc
    return load_configured_minute_replay_csv_bytes(
        raw_bytes,
        source_id=source_id, symbol=symbol, exchange=exchange,
        trade_date=trade_date, timezone_name=timezone_name,
        timestamp_basis=timestamp_basis, volume_unit=volume_unit, fields=fields,
    )


def load_configured_minute_replay_csv_bytes(
    raw_bytes: bytes,
    *,
    source_id: str,
    symbol: str,
    exchange: str,
    trade_date: str,
    timezone_name: str,
    timestamp_basis: str,
    volume_unit: str,
    fields: Mapping[str, str],
) -> ConfiguredMinuteReplayInput:
    """Validate captured CSV bytes without filesystem or network access.

    ``fields`` maps normalized keys (timestamp/open/high/low/close/volume and
    optional amount) to exact CSV header names. Timestamps are either START or
    END labels for one-minute bars; the provider emits the normalized bar end
    as its event time. Volume accepts only explicit SHARE or LOT_100 units.
    """
    if type(source_id) is not str or _SOURCE_ID.fullmatch(source_id) is None:
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_SOURCE_ID_INVALID")
    if type(exchange) is not str or exchange not in _EXCHANGE:
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_EXCHANGE_REQUIRED")
    if type(symbol) is not str or _SYMBOL.fullmatch(symbol) is None:
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_SYMBOL_REQUIRED")
    exchange_suffix, _exchange_prefix, canonical_exchange = _EXCHANGE[exchange]
    if _symbol_exchange_for_code(symbol) != canonical_exchange:
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_SYMBOL_EXCHANGE_MISMATCH")
    if type(trade_date) is not str:
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_TRADE_DATE_REQUIRED")
    try:
        parsed_date = date.fromisoformat(trade_date)
    except ValueError as exc:
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_TRADE_DATE_INVALID") from exc
    if parsed_date.isoformat() != trade_date:
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_TRADE_DATE_INVALID")
    if timezone_name != "Asia/Shanghai":
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_TIMEZONE_REQUIRED")
    try:
        zone = ZoneInfo(timezone_name)
    except (ZoneInfoNotFoundError, TypeError) as exc:
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_TIMEZONE_INVALID") from exc
    if timestamp_basis not in {"START", "END"}:
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_TIMESTAMP_BASIS_REQUIRED")
    if volume_unit not in {"SHARE", "LOT_100"}:
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_VOLUME_UNIT_REQUIRED")
    normalized_fields = _validate_field_mapping(fields)

    if type(raw_bytes) is not bytes or not raw_bytes or len(raw_bytes) > _MAX_FILE_BYTES:
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_INPUT_SIZE_INVALID")
    try:
        text = raw_bytes.decode("utf-8-sig", errors="strict")
        reader = csv.DictReader(io.StringIO(text, newline=""))
        headers = reader.fieldnames
        if (
            type(headers) is not list or not headers
            or any(type(header) is not str or not header.strip() for header in headers)
            or len(headers) != len(set(headers))
            or any(column not in headers for column in normalized_fields.values())
        ):
            raise ConfiguredMinuteReplayError("MINUTE_REPLAY_CSV_HEADER_INVALID")
        bars: list[ConfiguredMinuteReplayBar] = []
        seen_end_times: set[datetime] = set()
        for row_number, raw_row in enumerate(reader, start=2):
            if row_number > _MAX_ROWS + 1:
                raise ConfiguredMinuteReplayError("MINUTE_REPLAY_ROW_LIMIT_EXCEEDED")
            if None in raw_row:
                raise ConfiguredMinuteReplayError("MINUTE_REPLAY_CSV_ROW_INVALID")
            if not any(value and value.strip() for value in raw_row.values()):
                continue
            if any(raw_row.get(column) is None for column in normalized_fields.values()):
                raise ConfiguredMinuteReplayError("MINUTE_REPLAY_CSV_ROW_INVALID")
            bar = _parse_bar(
                raw_row,
                normalized_fields,
                trade_date=parsed_date,
                zone=zone,
                timestamp_basis=timestamp_basis,
                volume_unit=volume_unit,
            )
            if bar.bar_end in seen_end_times:
                raise ConfiguredMinuteReplayError("MINUTE_REPLAY_DUPLICATE_BAR")
            seen_end_times.add(bar.bar_end)
            bars.append(bar)
    except ConfiguredMinuteReplayError:
        raise
    except (csv.Error, UnicodeError, TypeError, ValueError) as exc:
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_CSV_PARSE_FAILED") from exc
    if not bars:
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_INPUT_EMPTY")
    bars.sort(key=lambda item: item.bar_end)
    return ConfiguredMinuteReplayInput(
        source_id=source_id,
        symbol=f"{symbol}.{exchange_suffix}",
        exchange=canonical_exchange,
        trade_date=trade_date,
        timezone_name=timezone_name,
        timestamp_basis=timestamp_basis,
        volume_unit=volume_unit,
        source_file_sha256=hashlib.sha256(raw_bytes).hexdigest(),
        bars=tuple(bars),
    )


def _validate_field_mapping(fields: Mapping[str, str]) -> dict[str, str]:
    if not isinstance(fields, Mapping):
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_FIELD_MAPPING_REQUIRED")
    mapping = dict(fields)
    if (
        not _REQUIRED_FIELDS.issubset(mapping)
        or set(mapping) - _ALLOWED_FIELDS
        or any(
            type(key) is not str or type(value) is not str or not value.strip()
            for key, value in mapping.items()
        )
        or len(set(mapping.values())) != len(mapping)
    ):
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_FIELD_MAPPING_INVALID")
    return mapping


def _symbol_exchange_for_code(symbol: str) -> str | None:
    """Return the declared Chinese exchange for supported A-share prefixes."""
    if symbol.startswith(("4", "8", "920")):
        return "BSE"
    if symbol.startswith(("60", "68")):
        return "SSE"
    if symbol.startswith(("00", "30")):
        return "SZSE"
    return None


@dataclass(frozen=True)
class ConfiguredMinuteReplayDataset:
    """A validated set of per-symbol, per-session minute inputs.

    Inputs remain separate and immutable. Every requested symbol/trading-day
    pair must have exactly one input before a replay can start; a missing date
    never falls back to a prior session.
    """

    inputs: tuple[ConfiguredMinuteReplayInput, ...]

    def __post_init__(self) -> None:
        if type(self.inputs) is not tuple or not self.inputs:
            raise ConfiguredMinuteReplayError("MINUTE_REPLAY_DATASET_INPUTS_REQUIRED")
        if any(type(item) is not ConfiguredMinuteReplayInput for item in self.inputs):
            raise ConfiguredMinuteReplayError("MINUTE_REPLAY_DATASET_INPUT_INVALID")
        keys = tuple((item.symbol, item.trade_date) for item in self.inputs)
        if len(set(keys)) != len(keys):
            raise ConfiguredMinuteReplayError("MINUTE_REPLAY_DATASET_DUPLICATE_SYMBOL_DATE")

    @property
    def symbols(self) -> tuple[str, ...]:
        return tuple(sorted({item.symbol for item in self.inputs}))

    @property
    def trading_dates(self) -> tuple[str, ...]:
        return tuple(sorted({item.trade_date for item in self.inputs}))

    def validate_symbols(self, symbols: tuple[str, ...] | list[str]) -> None:
        if (
            type(symbols) not in (tuple, list)
            or any(type(symbol) is not str for symbol in symbols)
            or len(set(symbols)) != len(symbols)
            or set(symbols) != set(self.symbols)
        ):
            raise ConfiguredMinuteReplayError("MINUTE_REPLAY_DATASET_SYMBOL_SCOPE_MISMATCH")

    def validate_run_scope(
        self,
        symbols: tuple[str, ...] | list[str],
        trading_days: tuple[date, ...] | list[date],
    ) -> None:
        self.validate_symbols(symbols)
        if (
            type(trading_days) not in (tuple, list)
            or not trading_days
            or any(type(day) is not date for day in trading_days)
            or len(set(trading_days)) != len(trading_days)
        ):
            raise ConfiguredMinuteReplayError("MINUTE_REPLAY_DATASET_TRADING_DAYS_INVALID")
        requested_pairs = {
            (symbol, day.isoformat())
            for symbol in symbols
            for day in trading_days
        }
        input_pairs = {(item.symbol, item.trade_date) for item in self.inputs}
        if input_pairs - requested_pairs:
            raise ConfiguredMinuteReplayError("MINUTE_REPLAY_DATASET_INPUT_OUT_OF_SCOPE")
        missing_pairs = requested_pairs - input_pairs
        if missing_pairs:
            missing_dates = {day for _symbol, day in missing_pairs}
            if any(
                all((symbol, day) in missing_pairs for symbol in symbols)
                for day in missing_dates
            ):
                raise ConfiguredMinuteReplayError("MINUTE_REPLAY_DATASET_TRADING_DAY_MISSING")
            raise ConfiguredMinuteReplayError("MINUTE_REPLAY_DATASET_SYMBOL_DATE_MISSING")

    def visible_rows(
        self,
        symbols: tuple[str, ...] | list[str],
        now: datetime,
        minutes: int = 1,
    ) -> tuple[Mapping[str, object], ...]:
        self.validate_symbols(symbols)
        if type(minutes) is not int or minutes != 1:
            raise ConfiguredMinuteReplayError("MINUTE_REPLAY_INTERVAL_UNSUPPORTED")
        if type(now) is not datetime or now.tzinfo is None or now.utcoffset() is None:
            raise ConfiguredMinuteReplayError("MINUTE_REPLAY_CLOCK_INVALID")
        cutoff = now.astimezone(ZoneInfo("Asia/Shanghai"))
        session_date = cutoff.date().isoformat()
        session_inputs = tuple(
            item for item in self.inputs if item.trade_date == session_date
        )
        if not session_inputs:
            raise ConfiguredMinuteReplayError("MINUTE_REPLAY_DATASET_TRADING_DAY_MISSING")
        session_symbols = {item.symbol for item in session_inputs}
        if session_symbols != set(self.symbols):
            raise ConfiguredMinuteReplayError("MINUTE_REPLAY_DATASET_SYMBOL_DATE_MISSING")
        rows = [
            row
            for item in session_inputs
            for row in item.visible_rows((item.symbol,), cutoff, minutes=minutes)
        ]
        return tuple(sorted(
            rows,
            key=lambda row: (str(row["bar_end"]), str(row["instrument_id"])),
        ))

    def receipt(self) -> dict[str, object]:
        ordered_inputs = sorted(
            self.inputs, key=lambda item: (item.trade_date, item.symbol),
        )
        return {
            "schema_id": _DATASET_RECEIPT_SCHEMA_ID,
            "dataset_schema_id": _DATASET_SCHEMA_ID,
            "evidence_class": _EVIDENCE_CLASS,
            "inputs": [item.receipt() for item in ordered_inputs],
            "symbols": list(self.symbols),
            "trading_dates": list(self.trading_dates),
            "input_count": len(self.inputs),
            "bar_count": sum(len(item.bars) for item in self.inputs),
            "rights_status": "UNKNOWN",
            "publisher_available_at_status": "UNKNOWN",
            "queue_fill_evidence": False,
            "executable_capacity_evidence": False,
            "paper_data_eligible": False,
        }


def _parse_bar(
    raw_row: Mapping[str, str],
    fields: Mapping[str, str],
    *,
    trade_date: date,
    zone: ZoneInfo,
    timestamp_basis: str,
    volume_unit: str,
) -> ConfiguredMinuteReplayBar:
    raw_timestamp = raw_row[fields["timestamp"]].strip()
    instant = _parse_timestamp(raw_timestamp, trade_date=trade_date, zone=zone)
    if timestamp_basis == "START":
        start, end = instant, instant + timedelta(minutes=1)
    else:
        end, start = instant, instant - timedelta(minutes=1)
    if (
        start.date() != trade_date or end.date() != trade_date
        or start.second != 0 or start.microsecond != 0
        or end.second != 0 or end.microsecond != 0
        or end - start != timedelta(minutes=1)
    ):
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_BAR_INTERVAL_INVALID")

    try:
        values = {
            key: _decimal(raw_row[fields[key]], code="MINUTE_REPLAY_PRICE_INVALID")
            for key in ("open", "high", "low", "close")
        }
        source_volume = _decimal(
            raw_row[fields["volume"]], code="MINUTE_REPLAY_VOLUME_INVALID",
        )
    except InvalidOperation as exc:
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_NUMERIC_VALUE_INVALID") from exc
    if (
        any(value <= 0 or value > _MAX_PRICE for value in values.values())
        or values["low"] > min(values["open"], values["close"])
        or values["high"] < max(values["open"], values["close"])
        or values["low"] > values["high"]
        or source_volume < 0 or source_volume > _MAX_VOLUME
    ):
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_BAR_VALUES_INVALID")
    if source_volume != source_volume.to_integral_value():
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_VOLUME_FRACTIONAL")
    multiplier = 100 if volume_unit == "LOT_100" else 1
    volume_shares = int(source_volume) * multiplier
    if volume_shares > int(_MAX_VOLUME):
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_VOLUME_INVALID")

    amount: str | None = None
    if "amount" in fields:
        amount_raw = raw_row[fields["amount"]].strip()
        if amount_raw:
            amount_value = _decimal(
                amount_raw, code="MINUTE_REPLAY_AMOUNT_INVALID",
            )
            if amount_value < 0:
                raise ConfiguredMinuteReplayError("MINUTE_REPLAY_AMOUNT_INVALID")
            amount = _decimal_text(amount_value)

    canonical_row = json.dumps(
        {str(key): raw_row[key] for key in sorted(raw_row)},
        sort_keys=True, ensure_ascii=False, separators=(",", ":"),
    ).encode("utf-8")
    return ConfiguredMinuteReplayBar(
        bar_start=start,
        bar_end=end,
        open=_decimal_text(values["open"]),
        high=_decimal_text(values["high"]),
        low=_decimal_text(values["low"]),
        close=_decimal_text(values["close"]),
        volume_shares=volume_shares,
        source_volume=_decimal_text(source_volume),
        source_volume_unit=volume_unit,
        amount=amount,
        raw_row_sha256=hashlib.sha256(canonical_row).hexdigest(),
    )


def _parse_timestamp(raw: str, *, trade_date: date, zone: ZoneInfo) -> datetime:
    if not raw:
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_TIMESTAMP_INVALID")
    try:
        try:
            value = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            clock_time = time.fromisoformat(raw)
            value = datetime.combine(trade_date, clock_time)
        if value.tzinfo is None or value.utcoffset() is None:
            value = value.replace(tzinfo=zone)
        else:
            value = value.astimezone(zone)
    except (TypeError, ValueError) as exc:
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_TIMESTAMP_INVALID") from exc
    if value.date() != trade_date:
        raise ConfiguredMinuteReplayError("MINUTE_REPLAY_TRADE_DATE_MISMATCH")
    return value


def _decimal(raw: str, *, code: str) -> Decimal:
    try:
        value = Decimal(str(raw).strip())
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ConfiguredMinuteReplayError(code) from exc
    if not value.is_finite():
        raise ConfiguredMinuteReplayError(code)
    return value


def _decimal_text(value: Decimal) -> str:
    return format(value.normalize(), "f")


def _bar_provider_row(
    source: ConfiguredMinuteReplayInput,
    bar: ConfiguredMinuteReplayBar,
) -> dict[str, object]:
    return {
        "instrument_id": source.instrument_id,
        "symbol": source.symbol,
        "event_time": bar.bar_end.isoformat(),
        "bar_start": bar.bar_start.isoformat(),
        "bar_end": bar.bar_end.isoformat(),
        "bar_timestamp_basis": "END",
        "input_timestamp_basis": source.timestamp_basis,
        "reference_interval_seconds": 60,
        "open": bar.open,
        "high": bar.high,
        "low": bar.low,
        "close": bar.close,
        "volume": bar.volume_shares,
        "source_volume": bar.volume_shares,
        "source_volume_unit": "SHARE",
        "input_volume": bar.source_volume,
        "input_volume_unit": bar.source_volume_unit,
        "amount": bar.amount,
        "source": source.source_id,
        "replay_source_id": source.source_id,
        "replay_source_file_sha256": source.source_file_sha256,
        "replay_row_sha256": bar.raw_row_sha256,
        "replay_evidence_class": _EVIDENCE_CLASS,
        "rights_status": "UNKNOWN",
        "publisher_available_at": None,
        "publisher_available_at_status": "UNKNOWN",
        "queue_fill_evidence": False,
        "executable_capacity_evidence": False,
        "paper_data_eligible": False,
    }


__all__ = [
    "ConfiguredMinuteReplayBar",
    "ConfiguredMinuteReplayDataset",
    "ConfiguredMinuteReplayError",
    "ConfiguredMinuteReplayInput",
    "load_configured_minute_replay_csv",
    "load_configured_minute_replay_csv_bytes",
]
