"""Place and fill a test order using a distinct, later executable book event."""
from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

from aq_next.local_sandbox_paper import normalize_ashare_symbol
from aq_next.sandbox_execution_quote import SandboxExecutionLevel, SandboxExecutionQuote

BOOK_SESSION = datetime(2026, 12, 4, 10, tzinfo=ZoneInfo("Asia/Shanghai"))


def fill_at_book(store, payload, *, price, at=None):
    if at is None:
        at = datetime.fromisoformat(store.status()["sandbox_day"] + "T10:00:00+08:00")
    accepted = store.submit_order(payload, now_dt=at)
    order = accepted["order"]
    target = order["target_trade_date"]
    if at.date().isoformat() != target:
        at = datetime.fromisoformat(target + "T10:00:00+08:00")
    event_time = at + timedelta(seconds=1)
    symbol = normalize_ashare_symbol(order["symbol"])
    level = SandboxExecutionLevel(Decimal(str(price)), order["quantity"])
    quote = SandboxExecutionQuote(
        symbol, "TEST_BOOK", event_time, event_time.date(),
        "CONTINUOUS_AM" if event_time.hour < 12 else "CONTINUOUS_PM",
        "BOOK-" + order["order_id"], bid=level if order["side"] == "SELL" else None,
        ask=level if order["side"] == "BUY" else None,
    )
    store.update_price_and_match(symbol=symbol, execution_quote=quote, now_dt=event_time)
    receipt = store.order_receipt(order["order_id"], now_dt=event_time)
    assert receipt["status"] == "FILLED", receipt["order"]
    return {**receipt, "cached": False, "sandbox": store.status(now_dt=event_time)}
