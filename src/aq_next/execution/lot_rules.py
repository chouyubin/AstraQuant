"""Exchange lot rules for A-share order quantities, per board.

Why this exists
---------------
The paper policy used one uniform lot for every instrument: ``buy_step = 100``
and a per-order cap of 100 shares.  That is right for the Shanghai and Shenzhen
main boards and for ChiNext, and wrong for the STAR market, whose minimum
single order is **200 shares**.  A STAR order of 100 shares is not something an
exchange would accept, so the simulation could propose -- and "fill" -- an order
that could never have been placed.

The rules, and where they come from
-----------------------------------
Shanghai Stock Exchange Trading Rules (2023 revision, carried into the 2026
revision), article 3.3.8:

    通过竞价交易买入证券的，申报数量应当为100股（份）或其整数倍。
    卖出证券时，余额不足100股（份）的部分，应当一次性申报卖出。

Shenzhen Stock Exchange Trading Rules (2023 revision), article 3.3.8: the same
100-share-or-integer-multiple rule for buying, and the same odd-lot rule for
selling.  ChiNext keeps that lot; its difference is the price limit and the
maximum order size, not the lot.

Shanghai Stock Exchange Trading Rules, article 6.1.7 (STAR market):

    通过限价申报买卖科创板股票的，单笔申报数量应当不小于200股，且不超过10万股；
    ... 卖出时，余额不足200股的部分，应当一次性申报卖出。

Beijing Stock Exchange Trading Rules (2026 revision), articles 3.3.8 and 3.3.9:
a single auction order must be **at least 100 shares**, a final sell balance
below 100 shares must be sold in one order, and the order maximum is 1,000,000
shares. The rule does not require multiples of 100, so the increment is one.

What is deliberately not modelled
---------------------------------
* The **1-share increment above the minimum** in the legacy paper policy. Its
  one-lot risk cap hides that increment; the dated quantity contract below
  exposes it when a larger cap is selected.
* **Maximum** order sizes (100万股 on the main boards, 10万股 on STAR).  The
  policy's caps are far below them.
* The **odd-lot sell rule**.  Selling is not bound by the 100-share multiple --
  any quantity up to the sellable balance may be sold -- and the only way to
  break the odd-lot rule is to split a sub-100 remainder across two orders.
  The policy derives sell quantities itself (all of the position for EXIT, half
  for REDUCE), so it does not split remainders, and no quantity it produces is
  itself illegal.
* **Funds and bonds**, which have their own lots.  The paper policy trades
  ``A_SHARE_EQUITY`` only.

An unrecognised code fails closed rather than guessing a lot: refusing a symbol
is recoverable, placing an order the exchange would reject is not.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from decimal import Decimal

from aq_next.persistence.ledger import LedgerError

# The first six-digit run in an identifier.  Accepts both the configuration form
# (``600000.SH``) and the canonical market-data form (``CN.SH.600000``).
_CODE = re.compile(r"(?<!\d)(\d{6})(?!\d)")


@dataclass(frozen=True)
class BoardLot:
    board: str
    min_quantity: int
    step: int
    source: str


SH_MAIN = BoardLot(
    "SH_MAIN", 100, 100,
    "上交所交易规则 3.3.8：买入申报数量应当为100股或其整数倍",
)
SZ_MAIN = BoardLot(
    "SZ_MAIN", 100, 100,
    "深交所交易规则 3.3.8：买入申报数量应当为100股或其整数倍",
)
CHINEXT = BoardLot(
    "CHINEXT", 100, 100,
    "创业板沿用 100 股或其整数倍（其差异在涨跌幅与单笔上限，不在申报单位）",
)
STAR = BoardLot(
    "STAR", 200, 1,
    "上交所交易规则 6.1.7：科创板单笔申报数量应当不小于200股",
)
ETF = BoardLot("ETF", 100, 100, "沪深场内 ETF 竞价申报单位为 100 份")
BSE = BoardLot(
    "BSE", 100, 1,
    "北交所交易规则 3.3.8/3.3.9：单笔至少100股，卖出不足100股余额须一次性申报，单笔上限100万股",
)

# Ordered: the first matching prefix wins.  ``68`` is split so that only the
# STAR prefixes match; anything else beginning with 68 falls through to the
# fail-closed path rather than being guessed.
_PREFIXES: tuple[tuple[tuple[str, ...], BoardLot], ...] = (
    (("688", "689"), STAR),
    (("600", "601", "603", "605", "606"), SH_MAIN),
    (("000", "001", "002", "003"), SZ_MAIN),
    (("300", "301", "302"), CHINEXT),
    (("43", "83", "87", "88", "92"), BSE),
)


def instrument_code(instrument_id: object) -> str | None:
    """The six-digit code inside either identifier form, or ``None``."""
    if not isinstance(instrument_id, str):
        return None
    match = _CODE.search(instrument_id.strip().upper())
    return match.group(1) if match else None


def board_lot_for(instrument_id: object) -> BoardLot:
    """The lot rule for this instrument.

    Raises ``INSTRUMENT_BOARD_UNKNOWN`` when the code does not identify a board
    this policy knows.  Guessing would be worse than refusing: the wrong lot
    produces an order the exchange rejects, which the simulation would then
    record as a fill.
    """
    code = instrument_code(instrument_id)
    if code is None:
        raise LedgerError("INSTRUMENT_BOARD_UNKNOWN")
    for prefixes, lot in _PREFIXES:
        if code.startswith(prefixes):
            return lot
    raise LedgerError("INSTRUMENT_BOARD_UNKNOWN")


# This dated contract is opt-in. board_lot_for and old policy manifests keep
# their original semantics and byte identities for accepted-order recovery.
A_SHARE_QUANTITY_CONTRACT = "aqn-a-share-quantity/1"
EXCHANGE_RULE_VERSION = "CN-A-SHARE-2026-07-06"
_EXPLICIT_ID = re.compile(r"(?:CN\.(SH|SZ|BJ)\.(\d{6})|(\d{6})\.(SH|SZ|BJ))\Z")
_RULE_FROM = date(2026, 7, 6)
_QUANTITY_SOURCES = {
    "SH": "https://www.sse.com.cn/lawandrules/sselawsrules2025/fund/trading/c/c_20260424_10817739.shtml",
    "SZ": "https://docs.static.szse.cn/www/lawrules/rule/trade/W020260424690713155663.pdf",
    "BJ": "https://www.bse.cn/jygl_list/200028217.html",
}


@dataclass(frozen=True)
class QuantityRule:
    contract_id: str
    rule_version: str
    effective_from: str
    board: str
    buy_minimum: int
    buy_step: int
    sell_minimum: int
    maximum: int
    source: str


def is_exchange_traded_fund(instrument_id: object) -> bool:
    match = _EXPLICIT_ID.fullmatch(instrument_id.upper()) if isinstance(instrument_id, str) else None
    if match is None:
        return False
    exchange, code = match[1] or match[4], match[2] or match[3]
    return ((exchange == "SH" and code.startswith(("51", "56", "58")))
            or (exchange == "SZ" and code.startswith("159")))


def price_tick_for(instrument_id: object) -> Decimal:
    return Decimal("0.001") if is_exchange_traded_fund(instrument_id) else Decimal("0.01")


def quantity_rule_for(
    instrument_id: object, target_date: str, *, order_kind: str = "LIMIT",
    sandbox: bool = False, allow_history: bool = False,
) -> QuantityRule:
    """The certified dated quantity rule, independent of the risk order cap.

    2026 SSE 3.3.8/3.3.9/6.7, SZSE 3.3.8/3.3.9/3.6.7, and BSE
    3.3.8/3.3.9 (effective 2026-07-06).
    The historical LIMIT rule is available from the 2023 registration reform.
    Sandbox also recognizes the ETF and Beijing symbol ranges used in its order form.
    CLOSING_PRICE does not establish phase, price or capacity qualification.
    """
    if type(target_date) is not str or re.fullmatch(r"\d{4}-\d{2}-\d{2}", target_date) is None:
        raise LedgerError("EXCHANGE_RULE_DATE_INVALID")
    try:
        day = date.fromisoformat(target_date)
    except ValueError:
        raise LedgerError("EXCHANGE_RULE_DATE_INVALID") from None
    historical = day < _RULE_FROM
    if historical and (not (sandbox or allow_history) or day < date(2023, 4, 10) or order_kind != "LIMIT"):
        raise LedgerError("EXCHANGE_RULE_VERSION_NOT_CERTIFIED")
    if order_kind not in {"LIMIT", "CLOSING_PRICE"}:
        raise LedgerError("ORDER_KIND_NOT_SUPPORTED")
    match = _EXPLICIT_ID.fullmatch(instrument_id.upper()) if type(instrument_id) is str else None
    if match is None:
        raise LedgerError("INSTRUMENT_MARKET_NOT_SUPPORTED")
    exchange = match[1] or match[4]
    code = match[2] or match[3]
    if sandbox and is_exchange_traded_fund(instrument_id) and order_kind == "LIMIT":
        lot = ETF
    elif sandbox and exchange == "BJ" and code.startswith(("4", "8", "92")):
        lot = BSE
    else:
        lot = board_lot_for(f"{code}.{exchange}")
    expected_exchange = {
        "SH_MAIN": "SH", "STAR": "SH", "SZ_MAIN": "SZ",
        "CHINEXT": "SZ", "BSE": "BJ",
    }.get(lot.board)
    if lot is not ETF and (expected_exchange is None or exchange != expected_exchange):
        raise LedgerError("INSTRUMENT_MARKET_NOT_SUPPORTED")
    # BSE rule 3.7.1–3.7.10 (including after-hours fixed-price orders) is
    # deferred until a separate implementation notice. Keep this contract to
    # auction LIMIT orders until that notice takes effect.
    if lot.board == "BSE" and order_kind != "LIMIT":
        raise LedgerError("ORDER_KIND_NOT_SUPPORTED")
    maximum = 1_000_000
    if order_kind == "LIMIT":
        if lot.board == "STAR":
            maximum = 100_000
        elif lot.board == "CHINEXT":
            maximum = 300_000
    if historical:
        source = {
            "SH": "https://www.sse.com.cn/lawandrules/sselawsrules2025/repeal/rules/c/c_20250612_10824490.shtml",
            "SZ": "https://docs.static.szse.cn/www/disclosure/notice/general/W020230201595730281095.pdf",
            "BJ": "https://www.bse.cn/uploads/6/file/public/202509/20250916143055_4sxt0kkec4.pdf#page=6",
        }[exchange]
        return QuantityRule(A_SHARE_QUANTITY_CONTRACT, "CN-A-SHARE-2023-04-10",
                            "2023-04-10", lot.board, lot.min_quantity, lot.step,
                            lot.min_quantity, maximum, source)
    return QuantityRule(A_SHARE_QUANTITY_CONTRACT, EXCHANGE_RULE_VERSION,
                        _RULE_FROM.isoformat(), lot.board, lot.min_quantity,
                        lot.step, lot.min_quantity, maximum, _QUANTITY_SOURCES[exchange])


__all__ = [
    "BSE",
    "CHINEXT",
    "SH_MAIN",
    "STAR",
    "SZ_MAIN",
    "BoardLot",
    "QuantityRule",
    "A_SHARE_QUANTITY_CONTRACT",
    "EXCHANGE_RULE_VERSION",
    "board_lot_for",
    "instrument_code",
    "quantity_rule_for",
]
