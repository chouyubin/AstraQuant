"""Source-backed level-one evidence for the isolated A-share sandbox."""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from http.client import HTTPException
import json
from pathlib import Path
import re
from typing import Callable, Mapping
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from aq_next.execution.ashare_market_rules import board_daily_price_band
from aq_next.execution.lot_rules import price_tick_for, quantity_rule_for
from aq_next.persistence.ledger import LedgerError
from aq_next.sandbox_calendar import trading_day
from aq_next.data.personal_research_policy import TENCENT_QUOTE_ENDPOINT


_SHANGHAI = ZoneInfo("Asia/Shanghai")
_MAX_QUOTE_AGE = timedelta(seconds=60)
_MAX_BRIDGE_FILE_BYTES = 8192
_SOURCE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}")
_SYMBOL = re.compile(r"[0-9]{6}\.(?:SH|SZ|BJ)")
PRACTICE_MODE = "PRACTICE_PUBLIC_L1"
STRICT_MODE = "STRICT_AUTHORIZED_BRIDGE_ONLY"
PRACTICE_LABEL = "公开参考盘口模拟成交，非交易所撮合"
_PUBLIC_SOURCES = {"PUBLIC_L1_PRACTICE_TENCENT", "PUBLIC_L1_PRACTICE_SINA"}
_DISPLAY_ONLY_SOURCES = {
    "AUTOPILOT_OBSERVED", "CURRENT_OBSERVATION", "HOME_CHART_SNAPSHOT", "LOCAL_RETAINED_DAILY",
    "MARKET_TERMINAL", "NONE", "NO_LIVE_QUOTE", "OBSERVED_FREE", "SANDBOX_LAST_MARK", "TEAM_PROPOSAL",
    "UNAVAILABLE", "UNKNOWN", "UNVERIFIED", "USER_LIMIT_PRICE",
}


@dataclass(frozen=True)
class SandboxExecutionLevel:
    price: Decimal
    available_quantity: int


@dataclass(frozen=True)
class SandboxExecutionQuote:
    symbol: str
    source: str
    as_of: datetime
    trade_date: date
    session: str
    observation_id: str
    bid: SandboxExecutionLevel | None = None
    ask: SandboxExecutionLevel | None = None
    practice_public_l1: bool = False
    quote_tier: str = "LOCAL_BRIDGE"
    bids: tuple[SandboxExecutionLevel, ...] = ()
    asks: tuple[SandboxExecutionLevel, ...] = ()
    prev_close: Decimal | None = None
    limit_up_price: Decimal | None = None
    limit_down_price: Decimal | None = None
    day_high: Decimal | None = None
    day_low: Decimal | None = None
    security_status: str | None = None
    auction_match: SandboxExecutionLevel | None = None

    def book(self, side: str) -> tuple[SandboxExecutionLevel, ...]:
        if self.auction_match is not None:
            return (self.auction_match,)
        levels, top = (self.asks, self.ask) if side == "BUY" else (self.bids, self.bid)
        return levels or ((top,) if top is not None else ())


class _SilentPoolExecutionQuote(SandboxExecutionQuote):
    """Local practice capacity at the last trade price."""


def _aware(moment: object) -> bool:
    return isinstance(moment, datetime) and moment.utcoffset() is not None


def _continuous_session(local: datetime) -> str | None:
    """Level-one snapshots are eligible only during continuous trading."""
    clock = local.time()
    if time(9, 30) <= clock < time(11, 30):
        return "CONTINUOUS_AM"
    if time(13, 0) <= clock < time(14, 57):
        return "CONTINUOUS_PM"
    return None


def _execution_session(local: datetime) -> str | None:
    clock = local.time()
    if time(9, 25) <= clock < time(9, 26):
        return "OPENING_AUCTION"
    if time(15) <= clock < time(15, 1):
        return "CLOSING_AUCTION"
    return _continuous_session(local)


def exchange_session_open(now: datetime, profile_root=None) -> bool:
    if not _aware(now):
        return False
    local = now.astimezone(_SHANGHAI)
    return _execution_session(local) is not None and trading_day(local.date(), profile_root) is True


def _valid_price(value: object, symbol: str = "") -> bool:
    tick = price_tick_for(symbol)
    return (isinstance(value, Decimal) and value.is_finite() and tick <= value <= 1_000_000
            and value == value.quantize(tick))


def _valid_level(level: object, symbol: str) -> bool:
    return (isinstance(level, SandboxExecutionLevel) and _valid_price(level.price, symbol)
            and type(level.available_quantity) is int and 0 < level.available_quantity <= 1_000_000_000)


def _valid_quote(quote: SandboxExecutionQuote) -> bool:
    reference = isinstance(quote, _SilentPoolExecutionQuote)
    if not (
        isinstance(quote.symbol, str) and _SYMBOL.fullmatch(quote.symbol) is not None
        and isinstance(quote.source, str) and _SOURCE.fullmatch(quote.source) is not None
        and (reference or quote.source.upper() not in _DISPLAY_ONLY_SOURCES)
        and quote.practice_public_l1 == (reference or quote.source in _PUBLIC_SOURCES)
        and quote.practice_public_l1 == (quote.quote_tier == "PUBLIC_L1_PRACTICE")
        and _aware(quote.as_of) and type(quote.trade_date) is date
        and isinstance(quote.observation_id, str) and 0 < len(quote.observation_id) <= 160
        and quote.observation_id == quote.observation_id.strip() and quote.observation_id.isprintable()
        and quote.security_status in (None, "NORMAL", "ST", "DELISTING_RISK")
    ):
        return False
    for price in (quote.prev_close, quote.limit_up_price, quote.limit_down_price, quote.day_high, quote.day_low):
        if price is not None and not _valid_price(price, quote.symbol):
            return False
    if quote.limit_down_price is not None and quote.limit_up_price is not None:
        if quote.limit_down_price >= quote.limit_up_price:
            return False
    if quote.day_low is not None and quote.day_high is not None and quote.day_low > quote.day_high:
        return False
    if quote.session in ("OPENING_AUCTION", "CLOSING_AUCTION"):
        return not quote.practice_public_l1 and _valid_level(quote.auction_match, quote.symbol)
    if quote.session not in ("CONTINUOUS_AM", "CONTINUOUS_PM") or quote.auction_match is not None:
        return False
    bids, asks = quote.book("SELL"), quote.book("BUY")
    for levels, top, ascending in ((bids, quote.bid, False), (asks, quote.ask, True)):
        if (not isinstance(levels, tuple) or len(levels) > 5
                or any(not _valid_level(level, quote.symbol) for level in levels)):
            return False
        if top is not None and (not levels or top != levels[0]):
            return False
        if any((left.price >= right.price if ascending else left.price <= right.price)
               for left, right in zip(levels, levels[1:])):
            return False
    return bool(bids or asks) and (not bids or not asks or bids[0].price < asks[0].price
                                  or reference and bids[0] == asks[0])


def quote_from_silent_pool(symbol: str, pool_result: Mapping, *, now: datetime | None = None) -> SandboxExecutionQuote | None:
    """Project a last trade into one simulated lot per available side."""
    if (pool_result.get("ok") is not True or not _SYMBOL.fullmatch(symbol)
            or pool_result.get("symbol", symbol) != symbol):
        return None
    try:
        price = Decimal(str(pool_result.get("price")))
        observed = pool_result.get("observed_at")
        as_of = observed if isinstance(observed, datetime) else datetime.fromisoformat(observed)
    except (TypeError, ValueError, InvalidOperation):
        return None
    if not _aware(as_of) or not _valid_price(price, symbol):
        return None
    as_of = as_of.astimezone(_SHANGHAI)
    session = _continuous_session(as_of)
    if session is None or (now is not None and (not _aware(now)
                           or not timedelta(0) <= now - as_of <= _MAX_QUOTE_AGE
                           or _continuous_session(now.astimezone(_SHANGHAI)) != session)):
        return None
    prices = {}
    for key in ("prev_close", "limit_up_price", "limit_down_price", "day_high", "day_low"):
        try:
            value = Decimal(str(pool_result[key])) if pool_result.get(key) is not None else None
        except InvalidOperation:
            return None
        if value is not None:
            if not _valid_price(value, symbol):
                return None
            prices[key] = value
    name = str(pool_result.get("name") or "").strip().upper()
    status = pool_result.get("security_status")
    if status is None:
        status = "DELISTING_RISK" if name.startswith("*ST") else "ST" if name.startswith("ST") else None
    if status not in (None, "NORMAL", "ST", "DELISTING_RISK"):
        return None
    try:
        rule = quantity_rule_for(symbol, as_of.date().isoformat(), sandbox=True)
    except LedgerError:
        return None
    band = (board_daily_price_band(prices["prev_close"], rule.board, as_of.date().isoformat(),
                                   status or "NORMAL", tick=price_tick_for(symbol)) if "prev_close" in prices else None)
    lower = prices.get("limit_down_price", band.minimum if band else None)
    upper = prices.get("limit_up_price", band.maximum if band else None)
    if (lower is not None and price < lower) or (upper is not None and price > upper):
        return None
    level = SandboxExecutionLevel(price, rule.buy_minimum)
    quote = _SilentPoolExecutionQuote(
        symbol, pool_result.get("source"), as_of, as_of.date(), session, f"last:{as_of.isoformat()}",
        bid=level if price != lower else None, ask=level if price != upper else None,
        practice_public_l1=True, quote_tier="PUBLIC_L1_PRACTICE", security_status=status, **prices,
    )
    return quote if _valid_quote(quote) else None


def _read_level(raw: object, symbol: str) -> SandboxExecutionLevel | None:
    if not isinstance(raw, Mapping):
        return None
    price, quantity = raw.get("price"), raw.get("available_quantity")
    if isinstance(price, bool) or not isinstance(price, (str, int, float)):
        return None
    try:
        level = SandboxExecutionLevel(Decimal(str(price)), quantity)
    except InvalidOperation:
        return None
    return level if _valid_level(level, symbol) else None


def read_execution_quote(payload: Mapping) -> SandboxExecutionQuote | None:
    """Read only a trusted server-side adapter response with sandbox usage approval."""
    data, raw = payload.get("data"), payload.get("execution_quote")
    if (not isinstance(data, Mapping) or data.get("display_only") is True
            or data.get("execution_evidence") is not True
            or data.get("sandbox_execution_authorized") is not True
            or data.get("execution_authority") is False or not isinstance(raw, Mapping)):
        return None
    if (raw.get("kind") != "ORDER_BOOK" or raw.get("quantity_unit") != "SHARE"
            or raw.get("price_unit") != "CNY" or raw.get("adjustment_mode") != "RAW"):
        return None
    symbol = raw.get("symbol")
    if not isinstance(symbol, str) or _SYMBOL.fullmatch(symbol) is None:
        return None

    def read_level(name):
        value = raw.get(name)
        level = _read_level(value, symbol)
        if value is not None and level is None:
            raise ValueError(name)
        return level

    def read_book(name):
        levels = raw.get(name, ())
        if not isinstance(levels, (tuple, list)) or len(levels) > 5:
            raise ValueError(name)
        return tuple(_read_level(value, symbol) for value in levels)

    try:
        bids, asks = read_book("bids"), read_book("asks")
        bid, ask = read_level("bid"), read_level("ask")
        prices = {name: Decimal(str(raw[name])) for name in
                  ("prev_close", "limit_up_price", "limit_down_price", "day_high", "day_low")
                  if raw.get(name) is not None}
        quote = SandboxExecutionQuote(
            symbol=symbol, source=raw.get("source"),
            as_of=datetime.fromisoformat(raw.get("as_of")), trade_date=date.fromisoformat(raw.get("trade_date")),
            session=raw.get("session"), observation_id=raw.get("observation_id"),
            bid=bid or next(iter(bids), None), ask=ask or next(iter(asks), None), bids=bids, asks=asks,
            security_status=raw.get("security_status"), auction_match=read_level("auction_match"), **prices,
        )
    except (TypeError, ValueError, InvalidOperation):
        return None
    return quote if _valid_quote(quote) else None


def _read_bridge_json(path: Path) -> dict | None:
    try:
        with path.open("rb") as stream:
            raw = stream.read(_MAX_BRIDGE_FILE_BYTES + 1)
        if len(raw) > _MAX_BRIDGE_FILE_BYTES:
            return None
        value = json.loads(raw.decode("utf-8"))
    except (OSError, ValueError, RecursionError):
        return None
    return value if isinstance(value, dict) else None


def profile_execution_quote_authorization(profile_root: Path) -> dict | None:
    directory = profile_root / "local-sandbox-paper" / "execution-quotes"
    config = _read_bridge_json(directory / "authorization.json")
    if (config is None or type(config.get("version")) is not int or config["version"] != 1
            or config.get("sandbox_execution_authorized") is not True):
        return None
    source = config.get("source")
    if (not isinstance(source, str) or _SOURCE.fullmatch(source) is None
            or source.upper() in _DISPLAY_ONLY_SOURCES):
        return None
    if "publisher_id" in config and (not isinstance(config["publisher_id"], str) or not config["publisher_id"]):
        return None
    return config


def read_profile_execution_quote(profile_root: Path, symbol: str) -> dict | None:
    """Load the latest local order-book packet for a profile-approved provider."""
    if not isinstance(symbol, str) or _SYMBOL.fullmatch(symbol) is None:
        return None
    directory = profile_root / "local-sandbox-paper" / "execution-quotes"
    config = profile_execution_quote_authorization(profile_root)
    if config is None:
        return None
    source = config["source"]
    raw = _read_bridge_json(directory / "snapshots" / f"{symbol}.json")
    if raw is None or raw.get("symbol") != symbol or raw.get("source") != source:
        return None
    if "publisher_id" in config and raw.get("publisher_id") != config["publisher_id"]:
        return None
    payload = {
        "data": {"execution_evidence": True, "sandbox_execution_authorized": True},
        "execution_quote": raw,
    }
    return payload if read_execution_quote(payload) is not None else None


def execution_quote_status(
    quote: SandboxExecutionQuote | None, *, symbol: str, now: datetime, profile_root=None,
) -> str:
    if not exchange_session_open(now, profile_root):
        return "OUTSIDE_EXECUTION_SESSION"
    if quote is None:
        return "NO_QUALIFIED_COUNTERPARTY_QUOTE"
    if not isinstance(quote, SandboxExecutionQuote) or not _valid_quote(quote) or quote.symbol != symbol:
        return "INVALID_EXECUTION_QUOTE"
    local_now, quote_time = now.astimezone(_SHANGHAI), quote.as_of.astimezone(_SHANGHAI)
    if (quote.trade_date != local_now.date() or quote_time.date() != quote.trade_date
            or quote.session != _execution_session(quote_time) or quote.session != _execution_session(local_now)):
        return "EXECUTION_QUOTE_OUTSIDE_CURRENT_SESSION"
    if not timedelta(0) <= local_now - quote_time <= _MAX_QUOTE_AGE:
        return "EXECUTION_QUOTE_NOT_FRESH"
    return "EXECUTION_QUOTE_AVAILABLE"


def _fetch_public_book(provider: str, ticker: str) -> str:
    url = (f"{TENCENT_QUOTE_ENDPOINT}?q={ticker}" if provider == "TENCENT"
           else f"https://hq.sinajs.cn/list={ticker}")
    request = Request(url, headers={"Referer": "https://finance.sina.com.cn/"} if provider == "SINA" else {})
    with urlopen(request, timeout=3) as response:
        raw = response.read(_MAX_BRIDGE_FILE_BYTES + 1)
    if len(raw) > _MAX_BRIDGE_FILE_BYTES:
        raise ValueError("盘口快照超长")
    return raw.decode("gb18030")


def _public_quote_fields(provider: str, ticker: str, body: str) -> list[str] | None:
    assignment = ("v_" if provider == "TENCENT" else r"var\s+hq_str_") + ticker
    match = re.fullmatch(rf'\s*{assignment}="([^"\r\n]+)";?\s*', body)
    return match[1].split("~" if provider == "TENCENT" else ",") if match else None


def _public_quote(provider: str, symbol: str, ticker: str, body: str) -> SandboxExecutionQuote | None:
    fields = _public_quote_fields(provider, ticker, body)
    if not fields:
        return None
    if provider == "TENCENT":
        if fields[2] != symbol[:6]:
            return None
        moment = datetime.strptime(fields[30], "%Y%m%d%H%M%S")
        bid_pairs = [fields[i:i + 2] for i in range(9, 19, 2)]
        ask_pairs = [fields[i:i + 2] for i in range(19, 29, 2)]
        price_indices = {"prev_close": 4, "day_high": 33, "day_low": 34,
                         "limit_up_price": 47, "limit_down_price": 48}
        name = fields[1]
        multiplier = 100
    else:
        moment = datetime.strptime(f"{fields[30]} {fields[31]}", "%Y-%m-%d %H:%M:%S")
        bid_pairs = [(fields[i + 1], fields[i]) for i in range(10, 20, 2)]
        ask_pairs = [(fields[i + 1], fields[i]) for i in range(20, 30, 2)]
        price_indices = {"prev_close": 2, "day_high": 4, "day_low": 5}
        name = fields[0]
        multiplier = 1  # Sina publishes the visible quantity in shares.
    moment = moment.replace(tzinfo=_SHANGHAI)

    def level(pair):
        if len(pair) < 2 or not pair[0] or not pair[1]:
            return None
        price, quantity = Decimal(pair[0]), int(pair[1]) * multiplier
        return None if price == 0 and quantity == 0 else SandboxExecutionLevel(price, quantity)

    bids = tuple(item for pair in bid_pairs if (item := level(pair)) is not None)
    asks = tuple(item for pair in ask_pairs if (item := level(pair)) is not None)
    prices = {}
    for key, index in price_indices.items():
        if index < len(fields) and fields[index] not in ("", "-"):
            value = Decimal(fields[index])
            if value > 0:
                prices[key] = value
    name = name.lstrip(" Nn").upper()
    status = "DELISTING_RISK" if name.startswith("*ST") else "ST" if name.startswith("ST") else None
    return SandboxExecutionQuote(
        symbol, f"PUBLIC_L1_PRACTICE_{provider}", moment, moment.date(), _continuous_session(moment),
        moment.isoformat(), next(iter(bids), None), next(iter(asks), None),
        practice_public_l1=True, quote_tier="PUBLIC_L1_PRACTICE", bids=bids, asks=asks,
        security_status=status, **prices,
    )


def select_execution_quote(
    profile_root: Path, symbol: str, *, now: datetime, mode: str, allow_network: bool,
    bridge_fetcher: Callable | None = None, commercial_fetcher: Callable | None = None,
    commercial_snapshot: SandboxExecutionQuote | None = None, public_fetcher: Callable | None = None,
    clock: Callable[[], datetime] | None = None, silent_quote_fetcher: Callable | None = None,
) -> SandboxExecutionQuote | None:
    """Use the first fresh profile bridge, entitled adapter, or sandbox practice book."""
    if not _SYMBOL.fullmatch(symbol) or not exchange_session_open(now, profile_root):
        return None

    def eligible(quote):
        return execution_quote_status(quote, symbol=symbol, now=clock() if clock else now,
                                      profile_root=profile_root) == "EXECUTION_QUOTE_AVAILABLE"

    def packet(fetcher):
        try:
            raw = fetcher(symbol)
        except (OSError, HTTPException, ValueError):
            return None
        return read_execution_quote(raw) if isinstance(raw, Mapping) else None

    local = packet(bridge_fetcher or (lambda sym: read_profile_execution_quote(profile_root, sym)))
    if eligible(local):
        return local
    commercial = packet(commercial_fetcher) if commercial_fetcher and allow_network else None
    for quote in (commercial, commercial_snapshot):
        if quote is not None and not quote.practice_public_l1 and eligible(quote):
            return replace(quote, quote_tier="COMMERCIAL_API")
    if mode != PRACTICE_MODE or not allow_network:
        return None
    ticker = symbol[-2:].lower() + symbol[:6]
    fetch = public_fetcher or _fetch_public_book
    for provider in ("TENCENT", "SINA"):
        try:
            quote = _public_quote(provider, symbol, ticker, fetch(provider, ticker))
            if eligible(quote):
                return quote
        except (OSError, HTTPException, ValueError, InvalidOperation, IndexError):
            continue
    if silent_quote_fetcher is not None:
        def usable(result):
            return eligible(quote_from_silent_pool(symbol, result))

        quote = quote_from_silent_pool(symbol, silent_quote_fetcher(symbol, accept=usable))
        if eligible(quote):
            return quote
    return None


def qualify_execution_quote(
    quote: SandboxExecutionQuote | None, *, symbol: str, side: str, limit_price: Decimal, now: datetime,
    profile_root=None,
) -> SandboxExecutionLevel | None:
    """Return the opposite-side price and shares only when the order limit crosses it."""
    if execution_quote_status(quote, symbol=symbol, now=now, profile_root=profile_root) != "EXECUTION_QUOTE_AVAILABLE":
        return None
    if not _valid_price(limit_price, symbol) or side not in {"BUY", "SELL"}:
        return None
    levels = quote.book(side)
    if not levels:
        return None
    first = levels[0]
    if (side == "BUY" and first.price <= limit_price) or (side == "SELL" and first.price >= limit_price):
        return first
    return None
