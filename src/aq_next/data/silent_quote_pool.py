"""Source-backed quote failover for the local simulation workspace."""

from collections.abc import Callable, Mapping
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from functools import partial
from typing import Any

from aq_next.data.freshness import assess_market_freshness


DEFAULT_SILENT_SOURCE_ORDER = ("PINGAN_AI_SKILL", "TENCENT_MINUTE", "EASTMONEY", "AKSHARE", "SINA")
_SHANGHAI = timezone(timedelta(hours=8))


def _positive_price(value):
    try:
        price = Decimal(str(value))
    except InvalidOperation:
        return None
    return str(price) if price.is_finite() and price > 0 else None


def _terminal_quote(terminal, provider, symbol):
    if terminal is None:
        from aq_next.market_terminal import MarketTerminal

        terminal = MarketTerminal()
    payload = terminal.read(symbol, interval="1m", limit=60, provider_id=provider)
    quote = payload["quote"]
    bars = payload.get("bars") or []
    meta = payload.get("data") or {}
    # MarketTerminal.previous_close is the preceding intraday bar, not yesterday's close.
    return {"price": quote["last"], "observed_at": quote["as_of"],
            "prev_close": quote.get("prev_close"), "bars": bars, "bar_interval": "1m",
            "upstream": meta.get("upstream")}


def _sina_quote(symbol):
    from aq_next.sandbox_execution_quote import _fetch_public_book, _public_quote_fields

    ticker = symbol[-2:].lower() + symbol[:6]
    fields = _public_quote_fields("SINA", ticker, _fetch_public_book("SINA", ticker))
    if not fields:
        return None
    timestamp = datetime.fromisoformat(f"{fields[30]}T{fields[31]}").replace(tzinfo=_SHANGHAI)
    return {"price": fields[3], "prev_close": fields[2], "observed_at": timestamp,
            "name": fields[0], "day_high": fields[4], "day_low": fields[5]}


def _pingan_quote(client, symbol):
    from aq_next.data.pingan_skill_contracts import to_pingan_symbol

    code = to_pingan_symbol(symbol)
    return next((row for row in client.query_quotes([symbol])["items"] if row.get("code") == code), None)


def _default_fetchers(terminal, pingan_client):
    fetchers = {
        "TENCENT_MINUTE": partial(_terminal_quote, terminal, "TENCENT_MINUTE"),
        "EASTMONEY": partial(_terminal_quote, terminal, "EFINANCE"),
        "AKSHARE": partial(_terminal_quote, terminal, "AKSHARE"),
        "SINA": _sina_quote,
    }
    if pingan_client is not None:
        fetchers["PINGAN_AI_SKILL"] = partial(_pingan_quote, pingan_client)
    return fetchers


def fetch_quote_silent_failover(
    symbol: str, *, source_order=None,
    fetchers: Mapping[str, Callable[[str], Mapping[str, Any] | None]] | None = None,
    now: datetime | None = None, allow_network: bool = True,
    source_settings=None, terminal=None, pingan_client=None, accept=None,
) -> dict[str, Any]:
    """Return the first valid price. Injected adapters can supply offline evidence."""
    from aq_next.local_sandbox_paper import LocalSandboxError, normalize_ashare_symbol

    trace = []
    try:
        symbol = normalize_ashare_symbol(symbol)
    except LocalSandboxError:
        trace.append({"status": "INVALID_SYMBOL"})
        return {"ok": False, "error_code": "ALL_SOURCES_UNAVAILABLE", "symbol": symbol,
                "price": None, "failover_trace": trace}
    if source_order is None:
        if isinstance(source_settings, Mapping):
            source_order = source_settings.get("silent_source_order")
        else:
            saved_order = getattr(source_settings, "silent_source_order", None)
            if callable(saved_order):
                try:
                    source_order = saved_order()
                except (OSError, ValueError):
                    pass
    order = DEFAULT_SILENT_SOURCE_ORDER if source_order is None else source_order
    if fetchers is None:
        fetchers = _default_fetchers(terminal, pingan_client) if allow_network else {}
    for source in dict.fromkeys(order):
        attempt = {"source": source}
        trace.append(attempt)
        fetch = fetchers.get(source)
        if fetch is None:
            attempt["status"] = "UNAVAILABLE"
            continue
        try:
            raw = fetch(symbol)
            price = (_positive_price(raw.get("price")) if isinstance(raw, Mapping)
                     and raw.get("ok") is not False and raw.get("symbol", symbol) == symbol else None)
        except Exception as exc:
            # Exception messages can contain upstream URLs or credentials.
            attempt.update(status="FAILED", error_type=type(exc).__name__)
            status = getattr(exc, "status", None) or getattr(exc, "code", None)
            if type(status) is int:
                attempt["http_status"] = status
            continue
        if price is None:
            attempt["status"] = "NO_VALID_PRICE"
            continue
        freshness = assess_market_freshness(
            source=source, observed_at=raw.get("observed_at") or raw.get("as_of"),
            now=now, max_age_seconds=120,
        )
        result = {"ok": True, "symbol": symbol, "price": price, "source": source,
                  "prev_close": _positive_price(raw.get("prev_close")),
                  "observed_at": freshness["observed_at"], "freshness": freshness,
                  "failover_trace": trace, "paper_only": True}
        result.update({key: raw[key] for key in ("name", "bars", "bar_interval", "upstream", "security_status",
                                                "limit_up_price", "limit_down_price") if raw.get(key) is not None})
        for key, alias in (("day_high", "high"), ("day_low", "low")):
            if value := _positive_price(raw.get(key) or raw.get(alias)):
                result[key] = value
        if accept is None or accept(result):
            attempt["status"] = "SELECTED"
            return result
        attempt["status"] = "REJECTED"
    return {"ok": False, "error_code": "ALL_SOURCES_UNAVAILABLE", "symbol": symbol,
            "price": None, "failover_trace": trace}
