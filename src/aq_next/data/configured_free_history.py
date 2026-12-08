"""Credential-free manual 1d reads through the original EF/AK/BaoStock adapters.

This module is deliberately outside ``CONFIGURED_HISTORY_PROVIDERS``: the
legacy Runner/cache enum and receipt paths keep their original identity.  The
settings page may dispatch an explicit, read-only daily request here after the
same profile Lease and source-revision checks used by the protected route.
"""
from __future__ import annotations

from datetime import date
from decimal import Decimal
import json
import math
import re
from typing import Any, Callable, Mapping

from aq_next.data.configured_history import (
    ConfiguredHistoryError,
    MAX_RANGE_DAYS,
    MAX_ROWS,
    _canonical_symbol,
    _date,
    _ifind_binding_revision,
    _ifind_local_revision_scope,
    _now,
)
from aq_next.data.free_market_data import (
    EASTMONEY_SOURCE,
    EFINANCE_PROVIDER_ID,
    DailyQuote,
    EfinanceAshareProvider,
)
from aq_next.data.akshare_free_market_data import (
    AKSHARE_EASTMONEY_DAILY_CONTRACT_ID,
    AKSHARE_EASTMONEY_UPSTREAM,
    AKSHARE_PROVIDER_ID,
    AKSHARE_TENCENT_CONTRACT_ID,
    AKSHARE_TENCENT_UPSTREAM,
    AkshareAshareProvider,
)
from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.baostock_free_market_data import BAOSTOCK_CONTRACT_ID, BAOSTOCK_PROVIDER_ID

FREE_MANUAL_HISTORY_PROVIDERS = ("EFINANCE", "AKSHARE", "BAOSTOCK")
_SAFE_FREE_ERROR = re.compile(r"^(?:FREE_DATA|SECURITY|BAOSTOCK)_[A-Z0-9_]{1,80}$")
_SAFE_FREE_MISSING = re.compile(r"^(?:EFINANCE|AKSHARE|BAOSTOCK)_[A-Z0-9_]{1,80}$")
_ALLOWED_MISSING_FIELDS = {"symbol", "date", "open", "high", "low", "close", "volume", "amount"}

_FREE_BINDING_CONTRACTS = {
    "EFINANCE": {
        "connection_mode": "http",
        "auth_mode": "none",
        "base_url": "https://push2his.eastmoney.com",
        "adapter_provider_id": EFINANCE_PROVIDER_ID,
        "provider_contract_id": EFINANCE_PROVIDER_ID,
        "upstream": EASTMONEY_SOURCE,
        "raw_adjustment": "RAW_EFINANCE_FQT0",
    },
    "AKSHARE": {
        "connection_mode": "sdk",
        "auth_mode": "none",
        "base_url": "local://akshare",
        "adapter_provider_id": AKSHARE_PROVIDER_ID,
    },
    "BAOSTOCK": {
        "connection_mode": "sdk", "auth_mode": "none", "base_url": "local://baostock",
        "adapter_provider_id": BAOSTOCK_PROVIDER_ID, "provider_contract_id": BAOSTOCK_CONTRACT_ID,
        "upstream": "BAOSTOCK", "raw_adjustment": "RAW_BAOSTOCK_UNADJUSTED_3",
    },
}


def _safe_free_error(provider_id: str, exc: Exception) -> ConfiguredHistoryError:
    if isinstance(exc, ConfiguredHistoryError):
        return exc
    code = getattr(exc, "code", None)
    if type(code) is str and _SAFE_FREE_ERROR.fullmatch(code):
        return ConfiguredHistoryError(code)
    return ConfiguredHistoryError(provider_id + "_REQUEST_FAILED")


def _load_free_binding(provider_id: str, settings: DataSourceSettings):
    if provider_id not in FREE_MANUAL_HISTORY_PROVIDERS:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROVIDER_INVALID")
    if type(settings) is not DataSourceSettings:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_SETTINGS_REQUIRED")
    try:
        binding = settings.protected_history_binding(provider_id)
    except Exception:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_CONFIGURATION_UNAVAILABLE") from None
    if type(binding) is not dict:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_CONFIGURATION_UNAVAILABLE")
    config, credentials = binding.get("config"), binding.get("credentials")
    contract = _FREE_BINDING_CONTRACTS[provider_id]
    if type(config) is not dict or type(credentials) is not dict:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_CONFIGURATION_INVALID")
    if (
        config.get("provider_id") != provider_id
        or config.get("connection_mode") != contract["connection_mode"]
        or config.get("auth_mode") != contract["auth_mode"]
        or config.get("base_url", "").rstrip("/") != contract["base_url"]
        or type(config.get("timeout")) not in (int, float)
        or not 1 <= config["timeout"] <= 60
        or config.get("auth_env")
        or any(credentials.values())
    ):
        raise ConfiguredHistoryError(provider_id + "_CONFIG_INVALID")
    return dict(config), dict(credentials)


class _ConfiguredFreeAdapter:
    """Project already-normalized original DailyQuote rows into the manual DTO."""

    def __init__(self, provider_id: str, *, timeout: float | None = None) -> None:
        self.provider_id = provider_id
        if provider_id == "BAOSTOCK":
            self._provider = None
            self.effective_timeout_seconds = float(timeout if timeout is not None else 15)
            return
        self._provider = (
            EfinanceAshareProvider(timeout=timeout) if provider_id == "EFINANCE"
            else AkshareAshareProvider(timeout=timeout)
        )
        self.effective_timeout_seconds = self._provider._timeout_seconds

    def fetch_daily(self, symbol: str, start: str, end: str, *, adjust: str = "raw"):
        if adjust != "raw":
            raise ConfiguredHistoryError(self.provider_id + "_ADJUST_UNSUPPORTED")
        code = symbol.split(".", 1)[0]
        first = date.fromisoformat(start)
        last = date.fromisoformat(end)
        if self.provider_id == "BAOSTOCK":
            from aq_next.data.analysis_baostock_worker import fetch_baostock_daily_guarded

            quotes = fetch_baostock_daily_guarded(
                symbol, begin=start, end=end, timeout_seconds=self.effective_timeout_seconds,
            )
        else:
            quotes = self._provider.fetch_daily(
                (code,), begin=start.replace("-", ""), end=end.replace("-", ""), adjusted=False,
            )
        if not isinstance(quotes, (tuple, list)) or len(quotes) > MAX_ROWS:
            raise ConfiguredHistoryError(self.provider_id + "_ROW_LIMIT_EXCEEDED")
        rows = []
        missing = []
        contract = _FREE_BINDING_CONTRACTS[self.provider_id]
        expected_contract = contract.get("provider_contract_id")
        expected_upstream = contract.get("upstream")
        if self.provider_id == "AKSHARE":
            if symbol.endswith(".BJ"):
                expected_contract = AKSHARE_EASTMONEY_DAILY_CONTRACT_ID
                expected_upstream = AKSHARE_EASTMONEY_UPSTREAM
            else:
                expected_contract = AKSHARE_TENCENT_CONTRACT_ID
                expected_upstream = AKSHARE_TENCENT_UPSTREAM
        for quote in quotes:
            if not isinstance(quote, DailyQuote):
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
            if quote.symbol != code or quote.instrument_id != f"CN.{symbol.rsplit('.', 1)[-1]}.{code}":
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
            if not first <= quote.trade_date <= last:
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
            if self.provider_id == "AKSHARE":
                expected_adjustment = (
                    "RAW_AKSHARE_EM" if symbol.endswith(".BJ")
                    else "RAW_AKSHARE_TX"
                )
            else:
                expected_adjustment = contract["raw_adjustment"]
            quote_upstream = quote.upstream
            if self.provider_id == "BAOSTOCK":
                try:
                    metadata = json.loads(quote_upstream)
                except (TypeError, ValueError):
                    raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH") from None
                if (type(metadata) is not dict
                        or set(metadata) != {"provider", "tradestatus", "preclose", "adjustflag"}
                        or metadata["provider"] != BAOSTOCK_PROVIDER_ID or metadata["adjustflag"] != "3"):
                    raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
                quote_upstream = "BAOSTOCK"
            if (
                quote.provider_id != contract["adapter_provider_id"]
                or quote.provider_contract_id != expected_contract
                or quote_upstream != expected_upstream
                or quote.source != expected_upstream
                or quote.adjustment != expected_adjustment
            ):
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
            values = {}
            for field in ("open", "high", "low", "close"):
                value = getattr(quote, field)
                if not isinstance(value, Decimal) or not value.is_finite() or value <= 0:
                    raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
                values[field] = float(value)
            if not isinstance(quote.volume, int) or isinstance(quote.volume, bool) or quote.volume < 0:
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
            amount = quote.amount_cny
            if amount is not None and (
                not isinstance(amount, Decimal) or not amount.is_finite() or amount < 0
            ):
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
            if (
                values["low"] > min(values["open"], values["close"])
                or values["high"] < max(values["open"], values["close"])
                or values["low"] > values["high"]
            ):
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
            rows.append({
                "symbol": code,
                "date": quote.trade_date.isoformat(),
                **values,
                "volume": quote.volume,
                "amount": None if amount is None else float(amount),
                "provider_id": self.provider_id,
                "fetched_at": "",
            })
            if amount is None:
                missing.append({
                    "provider_id": self.provider_id,
                    "date": quote.trade_date.isoformat(),
                    "field": "amount",
                    "code": self.provider_id + "_AMOUNT_MISSING",
                })
        return {
            "rows": rows,
            "missing": missing,
            "source": {
                "provider_id": self.provider_id,
                "adapter_provider_id": contract["adapter_provider_id"],
                "provider_contract_id": expected_contract,
                "contract_id": expected_contract,
                "upstream": expected_upstream,
                "interval": "1d",
                "adjust": "raw",
                "price_basis": "RAW",
                "volume_unit": "股",
                "amount_unit": "元",
                "currency": "CNY",
                "coverage": "UNKNOWN",
                "source_available_at": None,
                "publication_status": "UNKNOWN",
                "read_mode": "MANUAL_FREE",
            },
        }


def _configured_free_timeout(provider_id: str, config: Mapping[str, Any]) -> float:
    timeout = config.get("timeout")
    if (
        type(timeout) not in (int, float)
        or not math.isfinite(timeout)
        or not 1 <= timeout <= 60
    ):
        raise ConfiguredHistoryError(provider_id + "_CONFIG_INVALID")
    return float(timeout)


def _default_free_adapter_factory(provider_id: str, config: Mapping[str, Any], credentials: Mapping[str, str]):
    if provider_id not in FREE_MANUAL_HISTORY_PROVIDERS:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROVIDER_INVALID")
    timeout = _configured_free_timeout(provider_id, config)
    try:
        return _ConfiguredFreeAdapter(provider_id, timeout=timeout)
    except ConfiguredHistoryError:
        raise
    except Exception as exc:
        raise _safe_free_error(provider_id, exc) from None


def _validate_free_response(
    provider_id: str,
    response: Any,
    *,
    canonical: str,
    code: str,
    first: date,
    last: date,
    fetched_at: str,
) -> dict[str, Any]:
    if not isinstance(response, Mapping):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    raw_rows = response.get("rows")
    raw_missing = response.get("missing")
    raw_source = response.get("source")
    if (
        not isinstance(raw_rows, list)
        or not isinstance(raw_missing, (list, tuple))
        or not isinstance(raw_source, Mapping)
    ):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
    if len(raw_rows) > MAX_ROWS:
        raise ConfiguredHistoryError(provider_id + "_ROW_LIMIT_EXCEEDED")
    contract = _FREE_BINDING_CONTRACTS[provider_id]
    expected_contract = contract.get("provider_contract_id")
    expected_upstream = contract.get("upstream")
    if provider_id == "AKSHARE":
        if canonical.endswith(".BJ"):
            expected_contract = AKSHARE_EASTMONEY_DAILY_CONTRACT_ID
            expected_upstream = AKSHARE_EASTMONEY_UPSTREAM
        else:
            expected_contract = AKSHARE_TENCENT_CONTRACT_ID
            expected_upstream = AKSHARE_TENCENT_UPSTREAM
    expected_source_keys = {
        "provider_id", "adapter_provider_id", "provider_contract_id",
        "contract_id", "upstream", "interval", "adjust", "price_basis",
        "volume_unit", "amount_unit", "currency", "coverage",
        "source_available_at", "publication_status", "read_mode",
    }
    if (
        set(raw_source) != expected_source_keys
        or raw_source.get("provider_id") != provider_id
        or raw_source.get("adapter_provider_id") != contract["adapter_provider_id"]
        or raw_source.get("provider_contract_id") != expected_contract
        or raw_source.get("contract_id") != expected_contract
        or raw_source.get("upstream") != expected_upstream
        or raw_source.get("interval") != "1d"
        or raw_source.get("adjust") != "raw"
        or raw_source.get("price_basis") != "RAW"
        or raw_source.get("volume_unit") != "股"
        or raw_source.get("amount_unit") != "元"
        or raw_source.get("currency") != "CNY"
        or raw_source.get("coverage") != "UNKNOWN"
        or raw_source.get("source_available_at") is not None
        or raw_source.get("publication_status") != "UNKNOWN"
        or raw_source.get("read_mode") != "MANUAL_FREE"
    ):
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")

    rows = []
    seen = set()
    amount_missing_dates = set()
    for raw in raw_rows:
        if not isinstance(raw, Mapping):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        try:
            day = _date(raw.get("date"))
        except ConfiguredHistoryError:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID") from None
        if not first <= day <= last or day.isoformat() in seen:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        if raw.get("provider_id") != provider_id:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
        if raw.get("symbol") not in {code, canonical}:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_SOURCE_MISMATCH")
        if set(raw) - {"symbol", "date", "open", "high", "low", "close",
                       "volume", "amount", "provider_id", "fetched_at"}:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        fetched = raw.get("fetched_at")
        if fetched not in {"", fetched_at}:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        values = {}
        for field in ("open", "high", "low", "close"):
            value = raw.get(field)
            if isinstance(value, bool) or not isinstance(value, (int, float, str, Decimal)):
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
            try:
                parsed = float(str(value).strip())
            except (TypeError, ValueError):
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID") from None
            if not math.isfinite(parsed) or parsed <= 0:
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
            values[field] = parsed
        volume = raw.get("volume")
        if isinstance(volume, bool) or not isinstance(volume, (int, float)) or not math.isfinite(float(volume)) or volume < 0:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        amount = raw.get("amount")
        if amount is None:
            amount_missing_dates.add(day.isoformat())
        else:
            if isinstance(amount, bool) or not isinstance(amount, (int, float, str, Decimal)):
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
            try:
                parsed_amount = float(str(amount).strip())
            except (TypeError, ValueError):
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID") from None
            if not math.isfinite(parsed_amount) or parsed_amount < 0:
                raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
            amount = parsed_amount
        if (
            values["low"] > min(values["open"], values["close"])
            or values["high"] < max(values["open"], values["close"])
            or values["low"] > values["high"]
        ):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        seen.add(day.isoformat())
        rows.append({
            "symbol": code,
            "date": day.isoformat(),
            **values,
            "volume": int(volume) if float(volume).is_integer() else float(volume),
            "amount": amount,
            "provider_id": provider_id,
            "fetched_at": fetched_at,
        })

    missing = []
    missing_fields = set()
    for raw in raw_missing:
        if not isinstance(raw, Mapping):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        code_text = raw.get("code")
        field = raw.get("field")
        if (
            set(raw) != {"provider_id", "date", "field", "code"}
            or raw.get("provider_id") != provider_id
            or type(code_text) is not str
            or not _SAFE_FREE_MISSING.fullmatch(code_text)
            or field not in _ALLOWED_MISSING_FIELDS
        ):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        try:
            day = _date(raw.get("date"))
        except ConfiguredHistoryError:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID") from None
        if not first <= day <= last:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        if field == "amount" and day.isoformat() not in amount_missing_dates:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        key = (day.isoformat(), field)
        if key in missing_fields:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_RESPONSE_INVALID")
        missing_fields.add(key)
        missing.append({
            "provider_id": provider_id,
            "date": day.isoformat(),
            "field": field,
            "code": code_text,
        })
    if not rows and not missing:
        raise ConfiguredHistoryError(provider_id + "_DATA_EMPTY")
    rows.sort(key=lambda item: item["date"])
    missing.sort(key=lambda item: (item["date"], item["field"], item["code"]))
    return {
        "provider_id": provider_id,
        "symbol": canonical,
        "adjust": "raw",
        "rows": rows,
        "missing": missing,
        "source": {
            **raw_source,
            "retrieved_at": fetched_at,
        },
        "paper_data_eligible": False,
        "model_input_authorized": False,
        "execution_authority": False,
        "cache_written": False,
        "cache": {"written": 0, "duplicates": 0},
        "cache_status": "NOT_STORED",
        "cache_reason_code": "FREE_MANUAL_READ_NOT_CACHED",
        "source_receipts": [],
    }


def fetch_configured_free_history_rows(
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
    """Read one bounded manual daily range without writing the Runner cache."""
    if provider_id not in FREE_MANUAL_HISTORY_PROVIDERS:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROVIDER_INVALID")
    canonical, _cache_symbol = _canonical_symbol(symbol)
    if provider_id == "BAOSTOCK" and not canonical.endswith((".SH", ".SZ")):
        raise ConfiguredHistoryError("BAOSTOCK_EXCHANGE_UNSUPPORTED")
    first, last = _date(start), _date(end)
    if first > last or (last - first).days >= MAX_RANGE_DAYS:
        raise ConfiguredHistoryError("CONFIGURED_HISTORY_DATE_RANGE_INVALID")
    if adjust != "raw":
        raise ConfiguredHistoryError(provider_id + "_ADJUST_UNSUPPORTED")
    config, credentials = _load_free_binding(provider_id, settings)
    binding_revision = _ifind_binding_revision(
        config, expected_source_revision, provider_id=provider_id,
    )
    factory = adapter_factory or _default_free_adapter_factory
    lifecycle = None
    with _ifind_local_revision_scope(settings, binding_revision, provider_id=provider_id):
        lifecycle = settings._profile_lease.observe_lifecycle()
    try:
        adapter = factory(provider_id, config, credentials)
        response = adapter.fetch_daily(canonical, start, end, adjust="raw")
    except ConfiguredHistoryError:
        raise
    except Exception as exc:
        raise _safe_free_error(provider_id, exc) from None
    with _ifind_local_revision_scope(settings, binding_revision, provider_id=provider_id):
        settings._profile_lease.revalidate_lifecycle(lifecycle)
    fetched_at = _now(clock)
    if isinstance(response, Mapping) and isinstance(response.get("rows"), list):
        for row in response["rows"]:
            if isinstance(row, dict) and row.get("fetched_at") == "":
                row["fetched_at"] = fetched_at
    result = _validate_free_response(
        provider_id,
        response,
        canonical=canonical,
        code=canonical.split(".", 1)[0],
        first=first,
        last=last,
        fetched_at=fetched_at,
    )
    result["source"].update(binding_revision)
    result["source"].update(
        configured_timeout_seconds=_configured_free_timeout(provider_id, config),
        effective_timeout_seconds=getattr(adapter, "effective_timeout_seconds", None),
    )
    # Recheck again after normalization so a save or Lease lifecycle change
    # during projection cannot publish a stale manual result.
    with _ifind_local_revision_scope(settings, binding_revision, provider_id=provider_id):
        settings._profile_lease.revalidate_lifecycle(lifecycle)
    return result


__all__ = [
    "FREE_MANUAL_HISTORY_PROVIDERS",
    "fetch_configured_free_history_rows",
]
