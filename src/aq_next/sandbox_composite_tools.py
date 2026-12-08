"""Read-only research composites assembled from the already scoped callbacks."""
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor, wait
from contextvars import copy_context
from decimal import Decimal, InvalidOperation
import re

from aq_next.sandbox_tool_middleware import canonical_research_symbol

_SOURCE_TIMEOUT = 3


def _data(value):
    if isinstance(value, Mapping):
        if value.get("ok") is False or value.get("error_code"):
            return None
        if value.get("ok") is True and "data" in value:
            return value["data"]
    return value


def _number(value, *, positive=False):
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    return number if number.is_finite() and (not positive or number > 0) else None


def _parallel_sources(sources):
    executor = ThreadPoolExecutor(max_workers=len(sources), thread_name_prefix="stock-brief")
    jobs = {name: executor.submit(copy_context().run, load) for name, load in sources.items()}
    try:
        done, _ = wait(jobs.values(), timeout=_SOURCE_TIMEOUT)
        for name, job in jobs.items():
            if job not in done:
                yield name, None, "TOOL_TIMEOUT"
                continue
            try:
                data = _data(job.result())
            except Exception:
                yield name, None, "SOURCE_UNAVAILABLE"
                continue
            yield name, data, None if data else "NO_DATA"
    finally:
        executor.shutdown(wait=False, cancel_futures=True)


def _items(value):
    return (value.get("items") or value.get("bars") or ()) if isinstance(value, Mapping) else (
        value if isinstance(value, list) else ())


def _fields(value, names):
    return {name: value[name] for name in names if isinstance(value.get(name), (str, int, float, bool))}


def build_research_composites(callbacks, pingan):
    resolver = callbacks.get("resolve_ashare_symbol")
    overview = callbacks.get("get_account_overview")
    watchlist = callbacks.get("screen_watchlist_quotes")
    intraday = callbacks.get("get_intraday_kline")

    def brief(query, include_news=True):
        if not re.fullmatch(r"[\u3400-\u9fffA-Za-z0-9.． ]{1,24}", query):
            return {"ok": False, "error_code": "INVALID_ARGUMENT", "message": "请只填写证券简称或代码。"}
        raw = resolver(query=query) if resolver else None
        match = raw.get("match") if isinstance(raw, Mapping) else None
        if not isinstance(match, Mapping) or not (symbol := canonical_research_symbol(match.get("symbol"))):
            return {"ok": False, "error_code": "SANDBOX_SYMBOL_INVALID", "message": "未能唯一核验证券。"}
        sources = {}
        if overview:
            sources["positions"] = overview
        if intraday:
            sources["intraday"] = lambda: intraday(symbol=symbol, limit=24)
        if callable(getattr(pingan, "query_quotes", None)):
            sources["quote"] = lambda: pingan.query_quotes(symbols=[symbol])
        if callable(getattr(pingan, "query_kline", None)):
            sources["daily"] = lambda: pingan.query_kline(symbol=symbol, last_n=5)
        if include_news and callable(getattr(pingan, "search_news", None)):
            sources["news"] = lambda: pingan.search_news(query=symbol, top_k=3)
        result = {
            "symbol": symbol, "name": str(match.get("name") or symbol)[:40],
            "authority": "RESEARCH_INPUT_ONLY", "execution_evidence": False, "gaps": {},
        }
        wanted = ("positions", "intraday", "quote", "daily", "news") if include_news else ("positions", "intraday", "quote", "daily")
        result["gaps"].update({name: "SOURCE_UNAVAILABLE" for name in wanted if name not in sources})
        for name, data, error in _parallel_sources(sources) if sources else ():
            if error:
                result["gaps"][name] = error
            elif name == "positions" and isinstance(data, Mapping):
                held = [row for row in data.get("positions", ()) if row == symbol or
                        isinstance(row, Mapping) and row.get("symbol") == symbol]
                result["position"] = {"held": bool(held), "values_redacted": data.get("account_values_redacted") is True}
                if held and isinstance(held[0], Mapping) and not result["position"]["values_redacted"]:
                    result["position"].update(_fields(held[0], ("quantity", "unrealized_pnl", "position_pct")))
            elif name == "intraday" and isinstance(data, Mapping):
                result[name] = _fields(data, ("symbol", "price", "minute_source", "as_of", "vwap", "return_5m_pct",
                                                  "return_15m_pct", "latest_volume_ratio"))
            else:
                keys, limit = {
                    "quote": (("symbol", "code", "price", "last_price", "as_of", "observed_at", "source", "upper_limit", "lower_limit"), 1),
                    "daily": (("date", "trade_date", "time", "open", "close", "volume", "source"), 5),
                    "news": (("title", "date", "published_at", "source", "url"), 3),
                }.get(name, ((), 0))
                rows = [_fields(row, keys) for row in _items(data) if isinstance(row, Mapping)]
                if name == "quote":
                    rows = [row for row in rows if canonical_research_symbol(row.get("symbol") or row.get("code")) == symbol]
                if rows:
                    result[name] = [{k: (v[:250] if isinstance(v, str) else v) for k, v in row.items()} for row in rows[:limit]]
                else:
                    result["gaps"][name] = "NO_DATA"
        return result

    def screen(style="momentum", limit=12):
        data = _data(watchlist(limit=min(limit, 12)))
        rows = []
        seen = set()
        for row in _items(data):
            if not isinstance(row, Mapping) or not (symbol := canonical_research_symbol(row.get("symbol"))):
                continue
            price = _number(row.get("price"), positive=True)
            change = _number(row.get("change_pct"))
            if symbol in seen or price is None or change is None or "ST" in str(row.get("name", "")).upper():
                continue
            seen.add(symbol)
            rows.append((_fields(row, ("name", "as_of", "minute_source", "quote_source")) |
                         {"symbol": symbol, "price": str(price), "change_pct": str(change)}, change))
        rows.sort(key=lambda item: (-item[1], item[0]["symbol"]))
        return {"items": [row for row, _ in rows[:limit]], "scope": "WATCHLIST_AND_POSITIONS", "style": style,
                "authority": "RESEARCH_INPUT_ONLY", "execution_evidence": False,
                "gap": None if rows else "NO_VERIFIED_PRICE_AND_CHANGE"}

    return ({"get_stock_decision_brief": brief} if resolver else {}) | (
        {"screen_short_term_candidates": screen} if watchlist else {})
