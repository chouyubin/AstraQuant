"""PaperRiskGate —— Paper 账户下单前确定性风控评估引擎（任务 T02）。

产出 R1–R15 规则族的全量阻断原因（多规则同时违反时 reasons 全列，不只报第一条）。
实现锚点：team PLAN.md「内部接口（PaperRiskGate 协议）」「错误码词表 v2（44 码）」
「RiskLockStore / RoundQuotaLedger / rules 子字段表」；组件注册
PLAN.md 组件表 PaperRiskGate 行（src/aq_next/execution/paper_risk_gate.py）。

设计纪律（逐条来源）：
- 缺配置 = 不启用（rules 中缺键即该规则关闭，omitted stays omitted）；必要数据缺失
  时 fail-closed（不静默放行）——失败一律变成拒绝性 Decision 或 ValueError，绝不放行。
- 错误码逐字采用 PLAN「错误码词表」44 码 v2；T02 简报中的别名码在
  CODE_ALIASES 中给出到词表现码的映射（词表全局单源，gate 只出口词表现码）。
- gate 为无状态实例、可重入（fix SEC-5）：同一实例并发服务调度 runner 线程与
  HTTP handler 线程；自身不共享可变状态，全部评估数据经 evaluate 局部变量持有。
- 委托金额 = 数量 x 限价，不含费用（H2）；数量一律整数股（H7）。
- 撤单（source=CANCEL）仅校验锁状态后放行、不核额度（PLAN cancel_order 行、B15：
  合法撤销/成交回报/记账收尾继续）。

评估顺序（固定；逐条收集 reasons，不提前返回）：
  1. CANCEL 放行（额度不计）
  2. mode 门（RESEARCH_ONLY / REDUCE_ONLY）
  3. 交易时间窗（calendar 判交易日 + HH:MM 窗）
  4. 订单冷却（last_order_at_provider）
  5. 单笔数量（per_order_max_qty）
  6. 单笔/每轮金额（max_order_amount / round_max_amount；无限价时经 quote_provider
     取参考价，无价 fail-closed DATA_STALE）
  7. 轮额度（quota_checker 回查已用；R3/R4/R5/R8 四类独立不抵消）
  8. 仓位族（R9 单只 PCT/LOTS、R10 合计市值占比与现金下限、R15 证券种类）
  9-11. 风控锁（R1 净值保护 / R2 盈利达标 / R11 当日亏损 / R12 最大回撤）
  12. 数据时效（R14 三阈值，freshness_provider 判定）

依赖全部构造注入（存储实现可替换、测试用假件）：
  nav_provider() -> Decimal|str|float|Mapping{nav,cash,market_value}
  position_provider(instrument_id) -> Mapping{qty:int, sellable:int, market_value:str}
  calendar       -> 有 is_trading_day(day)->bool|None 的对象（None=覆盖外未知）
  quota_checker(round_key) -> Mapping{bought_qty,sold_qty,total_qty,orders_used,buy_amount}|None
  lock_checker(rule) -> bool        # rule 取 "R1"/"R2"/"R11"/"R12" 或语义名
  clock() -> datetime|str           # 可信时钟（DEC-018），naive 视为 Asia/Shanghai
  last_order_at_provider(instrument_id) -> datetime|str|None
  quote_provider(instrument_id) -> Decimal|str|float|None
  freshness_provider(kind) -> bool  # kind in {"quote","snapshot","conclusion"}；True=新鲜
  holdings_provider() -> list[str]  # 一份 RiskOrderContext 中去重后的持仓/有效买单代码

Decision 形状：
  allow  -> {"allowed": True}
  reject -> {"allowed": False, "code": <首位原因码>, "reasons": [{"code", "message"}, ...]}
结构非法的 order_request/context 抛 ValueError（调用方编程错误，绝不静默放行）；
运行期数据问题（行情/净值/额度/锁态/时效不可得）一律 fail-closed 拒绝性 Decision。
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json

import math
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Mapping
from zoneinfo import ZoneInfo

__all__ = [
    "PaperRiskGate",
    "CODE_ALIASES",
    "LOCK_RULE_IDS",
    "RISK_EVALUATED_PAYLOAD_KEYS",
    "risk_evaluated_payload",
]

#: 本地时区：沪深 A 股现货现金 Paper 的可信本地时区（R13 交易时间窗锚）。
try:  # pragma: no cover - tzdata 为声明依赖，常规环境恒可用
    _LOCAL_TZ = ZoneInfo("Asia/Shanghai")
except Exception:  # pragma: no cover - 退化保底，不得因时区库缺失而崩溃
    _LOCAL_TZ = timezone(timedelta(hours=8))

#: T02 简报码名 -> PLAN 错误码词表 v2 现码（词表全局单源，gate 只出口右列）。
CODE_ALIASES: dict[str, str] = {
    # RISK_MODE_RESEARCH_ONLY（简报）-> 词表 #8
    "RISK_MODE_RESEARCH_ONLY": "STRICT_RESEARCH_ONLY_ACTIVE",
    # RISK_MODE_REDUCE_ONLY（简报）-> 词表 #9
    "RISK_MODE_REDUCE_ONLY": "REDUCE_ONLY_LIMIT_EXCEEDED",
    # QUOTA_EXCEEDED_ORDER_AMOUNT / QUOTA_EXCEEDED_ROUND_AMOUNT（简报）-> 词表 #14
    "QUOTA_EXCEEDED_ORDER_AMOUNT": "QUOTA_EXCEEDED_AMOUNT",
    "QUOTA_EXCEEDED_ROUND_AMOUNT": "QUOTA_EXCEEDED_AMOUNT",
    # QUOTA_EXCEEDED_ROUND_ORDERS（简报）-> 词表 #15
    "QUOTA_EXCEEDED_ROUND_ORDERS": "QUOTA_EXCEEDED_ORDER_COUNT",
    # MIN_CASH_FLOOR_EXCEEDED（简报）-> 词表 #17（对外统一码，映射形态同既有约定）
    "MIN_CASH_FLOOR_EXCEEDED": "CASH_FLOOR_LIMIT",
    # DATA_STALE_MARK_PRICE（简报）-> 词表 #25（无法估值 fail-closed）
    "DATA_STALE_MARK_PRICE": "DATA_STALE",
    # 时效族：词表 #22-24 现码（简报写作 DATA_STALE_*；按词表逐字采用）
    "DATA_STALE_QUOTE": "STALE_QUOTE",
    "DATA_STALE_SNAPSHOT": "STALE_SNAPSHOT",
    "DATA_STALE_RESEARCH": "STALE_CONCLUSION",
}

#: 锁规则 -> (词表规则 id, 语义别名元组, 中文规则名)。lock_checker 两种键都认。
LOCK_RULE_IDS: tuple[tuple[str, tuple[str, ...], str], ...] = (
    ("R1", ("NET_WORTH_FLOOR",), "净值保护"),
    ("R2", ("PROFIT_TARGET",), "盈利达标"),
    ("R11", ("DAILY_MAX_LOSS",), "当日亏损"),
    ("R12", ("MAX_DRAWDOWN",), "最大回撤"),
)

#: RISK_EVALUATED 事件 payload 白名单（PLAN payload 白名单节；键收口于本组件）。
RISK_EVALUATED_PAYLOAD_KEYS = ("decision_id", "order_key", "risk_policy_version", "outcome", "codes")

_SOURCES = ("AUTO", "MANUAL", "REPLACE", "CANCEL")
_SIDES = ("BUY", "SELL")
DAILY_CLOSE_NAV_CONTRACT_ID = "AQN-PAPER-DAILY-CLOSE-NAV/1"
DAILY_CLOSE_VALUATION_PURPOSE = "DAILY_CLOSE_NAV"
_PER_ORDER_KEYS = ("bought_qty", "sold_qty", "total_qty", "orders_used", "buy_amount")


def _to_decimal(value: Any) -> Decimal | None:
    """宽口径转 Decimal；不可解析/非有限/布尔一律 None（fail-closed 由调用方落码）。"""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, Decimal):
        number = value
    elif isinstance(value, int):
        number = Decimal(value)
    elif isinstance(value, float):
        number = Decimal(str(value))
    elif isinstance(value, str):
        try:
            number = Decimal(value.strip())
        except (InvalidOperation, ValueError):
            return None
    else:
        return None
    if not number.is_finite():
        return None
    return number


def _to_int(value: Any) -> int | None:
    """严格整数（排除 bool）；其余 None。数量/秒数/笔数上限走这里。"""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _pending_buy_remaining(order: Mapping[str, Any]) -> int:
    """Read an open buy's unfilled commitment, never its already-owned fills."""
    terms = order.get("terms")
    quantity = terms.get("quantity") if isinstance(terms, Mapping) else None
    if type(quantity) is not int or quantity <= 0:
        raise ValueError("DATA_STALE")
    progress = order.get("fill_progress")
    if progress is None:
        if terms.get("fill_policy_id") is not None or order.get("state") == "PARTIALLY_FILLED":
            raise ValueError("DATA_STALE")
        return quantity  # legacy all-or-nothing orders have no partial projection
    if type(progress) is not dict:
        raise ValueError("DATA_STALE")
    filled, remaining, cancelled = (
        progress.get(key) for key in ("filled_quantity", "remaining_quantity", "cancelled_quantity")
    )
    if (type(filled) is not int or filled < 0
            or type(remaining) is not int or remaining <= 0
            or type(cancelled) is not int or cancelled < 0
            or filled + remaining + cancelled != quantity):
        raise ValueError("DATA_STALE")
    return remaining


def _holding_instrument_ids(snapshot: Mapping[str, Any], *, excluded_order_id=None) -> list[str]:
    """Project occupied securities from one validated Ledger snapshot.

    Positive lots and open BUY orders form a set.  An open order with missing
    acceptance, reservation, or remainder facts makes the projection unknown;
    it must never silently reduce the number of occupied slots.
    """
    from aq_next.persistence.ledger import TERMINAL, canonical_instrument_identity

    symbols: set[str] = set()
    lots = snapshot.get("lots")
    orders = snapshot.get("orders")
    if type(lots) is not list or type(orders) is not dict:
        raise ValueError("DATA_STALE")
    for lot in lots:
        if type(lot) is not dict:
            raise ValueError("DATA_STALE")
        instrument_id = lot.get("instrument_id")
        quantity = lot.get("quantity")
        if type(instrument_id) is not str or not instrument_id or type(quantity) is not int or quantity < 0:
            raise ValueError("DATA_STALE")
        if quantity > 0:
            symbols.add(canonical_instrument_identity(instrument_id))

    active_states = {"ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED"}
    for order_id, order in orders.items():
        if order_id == excluded_order_id:
            continue
        if type(order) is not dict:
            raise ValueError("DATA_STALE")
        state = order.get("state")
        if type(state) is not str:
            raise ValueError("DATA_STALE")
        if state in TERMINAL:
            continue
        if state not in active_states:
            raise ValueError("DATA_STALE")
        terms = order.get("terms")
        if type(terms) is not dict:
            raise ValueError("DATA_STALE")
        side = terms.get("side")
        if side not in {"BUY", "SELL"}:
            raise ValueError("DATA_STALE")
        if side != "BUY":
            continue

        instrument_id = terms.get("instrument_id")
        quantity = terms.get("quantity")
        accepted_at = order.get("accepted_at")
        reserved_cash = _to_decimal(order.get("reserved_cash"))
        if (type(instrument_id) is not str or not instrument_id or type(quantity) is not int or quantity <= 0
                or type(accepted_at) is not str or _to_datetime(accepted_at) is None
                or reserved_cash is None or reserved_cash <= 0):
            raise ValueError("DATA_STALE")

        _pending_buy_remaining(order)
        symbols.add(canonical_instrument_identity(instrument_id))
    return sorted(symbols)


def _to_datetime(value: Any) -> datetime | None:
    """datetime 或 ISO8601 字符串 -> 带时区 datetime（本地时区）；不可解析 None。"""
    if isinstance(value, datetime):
        moment = value
    elif isinstance(value, str):
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            moment = datetime.fromisoformat(text)
        except ValueError:
            return None
    else:
        return None
    if moment.tzinfo is None:
        return moment.replace(tzinfo=_LOCAL_TZ)
    return moment.astimezone(_LOCAL_TZ)


@dataclass(frozen=True)
class RiskOrderContext:
    """One immutable Ledger/clock/qualified-valuation observation for an order.

    Canonical JSON owns all nested data; providers below project this observation,
    never resample a different Ledger version or turn missing values into zero.
    Display quote caches are not accepted as valuation capability.
    """

    body: str
    phase_valuation: object | None = None

    @property
    def digest(self) -> str:
        return hashlib.sha256(self.body.encode()).hexdigest()

    def facts(self) -> dict:
        return json.loads(self.body)

    @classmethod
    def capture_daily_close(cls, snapshot, reading, *, policy_version, valuation=None, trading_day=None):
        """Capture a daily closing baseline with its actual receipt/record clocks.

        The runtime's qualified source owner must supply the complete RAW daily
        marks. This consumer checks their day/receipt/ledger binding and reuses
        the original Decimal arithmetic; it grants no source or model rights.
        Historical replay source-clock assembly remains a separate caller task.
        """
        from datetime import date, time
        from aq_next.execution.daily_data_time import DAILY_COMPLETION_TIME
        from aq_next.persistence.ledger import canonical, instant, TERMINAL

        if any(bound.tzinfo is None or bound.utcoffset() is None
               for bound in (reading.lower, reading.upper)) or reading.lower > reading.upper:
            raise ValueError("RISK_CLOCK_INVALID")
        lower, upper = (bound.astimezone(_LOCAL_TZ) for bound in (reading.lower, reading.upper))
        if lower.date() != upper.date():
            raise ValueError("RISK_CLOCK_WINDOW_INVALID")
        day = lower.date().isoformat() if trading_day is None else trading_day
        try:
            selected_day = date.fromisoformat(day)
            if selected_day.isoformat() != day:
                raise ValueError
        except (TypeError, ValueError) as exc:
            raise ValueError("DAILY_CLOSE_TRADING_DAY_INVALID") from exc
        complete_at = datetime.combine(selected_day, DAILY_COMPLETION_TIME, tzinfo=_LOCAL_TZ)
        if lower < complete_at:
            raise ValueError("DAILY_CLOSE_NOT_READY")
        state = json.loads(canonical(snapshot))
        if (state.get("hard_lock") or state.get("timing_pending")
                or state.get("pending_commit") or state.get("pending_changes")
                or state.get("execution_status") == "RECOVERY_REQUIRED"):
            raise ValueError("DAILY_CLOSE_LEDGER_NOT_SETTLED")
        confirmed_times = []
        for order in state["orders"].values():
            if (order["terms"]["target_date"] <= day
                    and order["state"] not in TERMINAL):
                raise ValueError("DAILY_CLOSE_UNSETTLED_ORDERS")
            progress = order.get("fill_progress")
            if isinstance(progress, Mapping):
                fills = progress.get("fills")
                if type(fills) is not list:
                    raise ValueError("DAILY_CLOSE_CONFIRMATION_TIME_UNKNOWN")
            elif order["state"] == "FILLED":
                fills = [order.get("result", {})]
            else:
                fills = []
            # Current cash/lots cannot stand in for an earlier close after a
            # later trading day's financial fill. Keep that baseline unknown.
            if fills and order["terms"]["target_date"] > day:
                raise ValueError("DAILY_CLOSE_HISTORICAL_LEDGER_UNAVAILABLE")
            for fill in fills:
                stamp = fill.get("confirmed_at") if isinstance(fill, Mapping) else None
                if type(stamp) is not str:
                    raise ValueError("DAILY_CLOSE_CONFIRMATION_TIME_UNKNOWN")
                confirmed = instant(stamp)
                if confirmed > reading.upper:
                    raise ValueError("DAILY_CLOSE_CONFIRMATION_TIME_INVALID")
                confirmed_times.append(confirmed)

        received = {}
        if valuation is not None:
            if (type(valuation) is not dict
                    or valuation.get("valuation_purpose") != DAILY_CLOSE_VALUATION_PURPOSE
                    or valuation.get("daily_close_contract_id") != DAILY_CLOSE_NAV_CONTRACT_ID
                    or type(valuation.get("marks")) is not list):
                raise ValueError("DAILY_CLOSE_SOURCE_INVALID")
            for mark in valuation["marks"]:
                if (type(mark) is not dict or mark.get("bar_interval") != "1d"
                        or mark.get("daily_bar_complete") is not True
                        or type(mark.get("received_at")) is not str
                        or type(mark.get("provider_contract_id")) is not str
                        or not 1 <= len(mark["provider_contract_id"]) <= 256):
                    raise ValueError("DAILY_CLOSE_SOURCE_INVALID")
                event_time = instant(mark["event_time"]).astimezone(_LOCAL_TZ)
                received_at = instant(mark["received_at"])
                if (event_time.date() != selected_day
                        or event_time.time().replace(tzinfo=None) != time(15, 0)
                        or received_at < complete_at
                        or received_at > reading.lower):
                    raise ValueError("DAILY_CLOSE_SOURCE_INVALID")
                received[mark["instrument_id"]] = mark["received_at"]
        elif any(lot["quantity"] > 0 for lot in state["lots"]):
            raise ValueError("DAILY_CLOSE_SOURCE_REQUIRED")

        closing = datetime.combine(selected_day, time(15, 0), tzinfo=_LOCAL_TZ)
        context = cls.capture(
            state, reading, policy_version=policy_version, valuation=valuation,
            quote_max_age_s=max(300, (reading.upper - closing).total_seconds()),
            daily_close_trading_day=day,
        )
        facts = context.facts()
        facts["daily_close"] = {
            "contract_id": DAILY_CLOSE_NAV_CONTRACT_ID,
            "trading_day": day,
            "recorded_at": reading.upper.isoformat(),
            "source_received_at": dict(sorted(received.items())),
            "latest_confirmation_at": max(confirmed_times).isoformat() if confirmed_times else None,
        }
        return cls(canonical(facts))

    @staticmethod
    def _daily_account_reference(state, valuation, reading):
        from aq_next.data.paper_daily_risk_observation import validate_daily_risk_observation_marks
        from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
        from aq_next.persistence.ledger import canonical_instrument_identity
        try:
            policy_id, calendar_id = valuation["policy_id"], valuation["calendar_id"]
            policy = paper_default_policy_from_manifest(json.loads(state["policy_bindings"][policy_id]))
            days = tuple(state["calendar_bindings"][calendar_id])
            symbols = tuple(sorted({canonical_instrument_identity(lot["instrument_id"])
                                    for lot in state["lots"] if lot["quantity"] > 0}))
            validate_daily_risk_observation_marks(
                valuation, account_id=state["account_id"], ledger_version=state["version"],
                instrument_ids=symbols, calendar_id=calendar_id, trading_days=days,
                policy=policy, reading=reading,
            )
            return {
                "contract_id": valuation["daily_observation_contract_id"],
                "policy_id": policy_id, "calendar_id": calendar_id, "trading_days": list(days),
                "market_input_day": valuation["market_input_day"],
                "reference_valid_until": valuation["reference_valid_until"],
            }
        except Exception as exc:
            raise ValueError("DAILY_RISK_OBSERVATION_INVALID") from exc

    @classmethod
    def capture_daily_observation(cls, snapshot, reading, *, policy_version, valuation):
        context = cls.capture(snapshot, reading, policy_version=policy_version, valuation=valuation)
        if context.facts().get("daily_observation") is None:
            raise ValueError("DAILY_RISK_OBSERVATION_INVALID")
        return context

    def at_clock(self, reading, *, quote_max_age_s=300):
        """Recheck the same observation at commit time without renewing its data."""
        from aq_next.persistence.ledger import canonical, instant
        facts = self.facts()
        if (reading.lower > reading.upper or reading.origin != facts["clock_origin"]
                or reading.lower < instant(facts["clock_lower"])
                or reading.upper < instant(facts["clock_upper"])):
            raise ValueError("RISK_CLOCK_INVALID")
        if facts.get("daily_close") is not None:
            checked = type(self).capture_daily_close(
                facts["snapshot"], reading, policy_version=facts["risk_policy_version"],
                valuation=facts["valuation"], trading_day=facts["daily_close"]["trading_day"],
            ).facts()
            facts["daily_close"] = checked["daily_close"]
            facts["clock_lower"], facts["clock_upper"] = reading.lower.isoformat(), reading.upper.isoformat()
            return type(self)(canonical(facts))
        daily = facts.get("daily_decision") is not None
        account_daily = facts.get("daily_observation") is not None
        if account_daily and self._daily_account_reference(facts["snapshot"], facts["valuation"], reading) != facts["daily_observation"]:
            raise ValueError("DAILY_RISK_OBSERVATION_INVALID")
        if daily:
            from aq_next.execution.daily_decision_valuation import validate_daily_risk_reference
            expected = validate_daily_risk_reference(facts["snapshot"], facts["terms"], facts["valuation"], reading)
            if expected != facts["daily_decision"]:
                raise ValueError("DAILY_DECISION_VALUATION_INVALID")
        elif any(bound.astimezone(_LOCAL_TZ).date().isoformat() != facts["trading_day"]
                 for bound in (reading.lower, reading.upper)):
            raise ValueError("RISK_CLOCK_WINDOW_INVALID")
        valuation = facts.get("valuation")
        if valuation is not None and valuation.get("schema") == "AQN-PAPER-PHASE-VALUATION/1":
            from aq_next.data.paper_phase_valuation import validate_issued_valuation
            validate_issued_valuation(self.phase_valuation, reading, valuation=valuation, max_age_seconds=quote_max_age_s)
        elif valuation is not None and not (daily or account_daily) and any(
                not 0 <= (reading.upper-instant(row["event_time"])).total_seconds() <= quote_max_age_s
                for row in valuation["marks"]):
            raise ValueError("STALE_QUOTE")
        facts["clock_lower"], facts["clock_upper"] = reading.lower.isoformat(), reading.upper.isoformat()
        # snapshot_at, quote_at, conclusion_at and all RAW source events stay original.
        return type(self)(canonical(facts), self.phase_valuation)

    @classmethod
    def capture(cls, snapshot, reading, *, request=None, policy_version, valuation=None, conclusion_at=None, quota=None, cash_required=None, quote_max_age_s=300, phase_valuation=None, include_holdings=False, daily_close_trading_day=None):
        from aq_next.persistence.ledger import canonical, canonical_instrument_identity, instant, TERMINAL, DAILY_NEXT_OPEN_TIMING
        from aq_next.portfolio_view import indicative_portfolio
        state = json.loads(canonical(snapshot))
        terms = request["terms"] if request is not None else None
        daily = terms is not None and terms.get("timing_policy_id") == DAILY_NEXT_OPEN_TIMING
        daily_reference = None
        daily_observation = None
        if isinstance(valuation, Mapping) and valuation.get("valuation_purpose") == "DAILY_RISK_OBSERVATION":
            if terms is not None or daily_close_trading_day is not None:
                raise ValueError("DAILY_RISK_OBSERVATION_INVALID")
            daily_observation = cls._daily_account_reference(state, valuation, reading)
        symbol = canonical_instrument_identity(terms["instrument_id"]) if terms is not None else None
        day = terms["target_date"] if terms is not None else reading.lower.astimezone(_LOCAL_TZ).date().isoformat()
        closing_reference = daily_close_trading_day is not None
        if closing_reference:
            from datetime import date, time
            from aq_next.execution.daily_data_time import DAILY_COMPLETION_TIME
            if (request is not None or phase_valuation is not None
                    or type(daily_close_trading_day) is not str):
                raise ValueError("DAILY_CLOSE_SOURCE_INVALID")
            selected_day = date.fromisoformat(daily_close_trading_day)
            if (selected_day.isoformat() != daily_close_trading_day
                    or reading.lower < datetime.combine(selected_day, DAILY_COMPLETION_TIME, tzinfo=_LOCAL_TZ)
                    or valuation is not None and (
                        valuation.get("valuation_purpose") != DAILY_CLOSE_VALUATION_PURPOSE
                        or valuation.get("daily_close_contract_id") != DAILY_CLOSE_NAV_CONTRACT_ID
                        or valuation.get("target_date") != daily_close_trading_day)):
                raise ValueError("DAILY_CLOSE_SOURCE_INVALID")
            day = daily_close_trading_day
        if request is not None and state["version"] != request["expected_version"]:
            raise ValueError("VERSION_CONFLICT")
        if reading.lower > reading.upper:
            raise ValueError("RISK_CLOCK_INVALID")
        if daily:
            from aq_next.execution.daily_decision_valuation import validate_daily_risk_reference
            daily_reference = validate_daily_risk_reference(state, terms, valuation, reading)
        elif not closing_reference and (day != reading.lower.astimezone(_LOCAL_TZ).date().isoformat() or day != reading.upper.astimezone(_LOCAL_TZ).date().isoformat()):
            raise ValueError("RISK_CLOCK_WINDOW_INVALID")
        marks = {}
        quote_time = None
        reference_phase = valuation is not None and valuation.get("schema") == "AQN-PAPER-PHASE-VALUATION/1"
        if reference_phase:
            from aq_next.data.paper_phase_valuation import validate_issued_valuation
            validate_issued_valuation(phase_valuation, reading, valuation=valuation, max_age_seconds=quote_max_age_s)
            if (terms is None or terms.get("phase_id") != valuation.get("phase_id")
                    or terms["instrument_id"] not in valuation.get("instrument_ids", ())):
                raise ValueError("PHASE_VALUATION_BINDING_MISMATCH")
        elif phase_valuation is not None:
            raise ValueError("PHASE_VALUATION_BINDING_MISMATCH")
        if valuation is not None:
            unsigned = {k: v for k, v in valuation.items() if k != "digest"}
            if (valuation.get("schema") != ("AQN-PAPER-PHASE-VALUATION/1" if reference_phase else "AQN-PAPER-VALUATION-MARKS/1")
                    or valuation.get("account_id") != state["account_id"]
                    or valuation.get("ledger_version") != state["version"]
                    or valuation.get("target_date") != day
                    or valuation.get("clock_origin") != reading.origin
                    or valuation.get("digest") != hashlib.sha256(canonical(unsigned).encode()).hexdigest()):
                raise ValueError("PAPER_VALUATION_MARK_SET_INVALID")
            source_instruments = []
            for row in valuation["marks"]:
                event_time = instant(row["event_time"])
                price = _to_decimal(row["price"])
                source_instruments.append(row["instrument_id"])
                instrument = canonical_instrument_identity(row["instrument_id"])
                if (instrument in marks or price is None or price <= 0
                        or row.get("price_basis") != "RAW" or event_time > reading.lower
                        or row.get("provider_id") != valuation.get("provider_id")
                        or type(row.get("raw_row_digest")) is not str
                        or len(row["raw_row_digest"]) != 64
                        or any(c not in "0123456789abcdef" for c in row["raw_row_digest"])
                        or not (reference_phase or daily or daily_observation is not None) and event_time.astimezone(_LOCAL_TZ).date().isoformat() != day):
                    raise ValueError("PAPER_VALUATION_MARK_INVALID")
                if not (reference_phase or daily or daily_observation is not None) and not 0 <= (reading.upper-event_time).total_seconds() <= quote_max_age_s:
                    raise ValueError("STALE_QUOTE")
                marks[instrument] = dict(instrument_id=instrument, price=str(price), as_of=row["event_time"],
                                         provider=row["provider_id"], display_only=True, execution_evidence=False,
                                         cache_age_seconds=0)
                if instrument == symbol:
                    quote_time = row["event_time"]
            if (valuation.get("instrument_ids") != sorted(source_instruments)
                    or not {canonical_instrument_identity(l["instrument_id"])
                            for l in state["lots"] if l["quantity"] > 0} <= set(marks)):
                raise ValueError("PAPER_VALUATION_MARK_SET_INVALID")
        # Reuse the existing Decimal valuation arithmetic with qualified source
        # marks; this read model never issues execution eligibility by itself.
        portfolio = indicative_portfolio(state, marks, now=reading.lower)
        positions = {row["instrument_id"]: row for row in portfolio["positions"]}
        held = sum(l["quantity"] for l in state["lots"]
                   if canonical_instrument_identity(l["instrument_id"]) == symbol)
        sellable = sum(l["quantity"] for l in state["lots"]
                       if canonical_instrument_identity(l["instrument_id"]) == symbol and l["sellable_date"] <= day)
        pending_buy = 0
        pending_value = Decimal(0)
        total_pending_value = Decimal(0)
        excluded = request.get("exclude_order_id") if request is not None else None
        available_cash = Decimal(state["available_cash"])
        if excluded is not None:
            old = state["orders"].get(excluded)
            if old is None or old["state"] in TERMINAL:
                raise ValueError("ORDER_NOT_REPLACEABLE")
            # Ledger.replace releases the old reservation before admitting its
            # successor in the same transaction. Project exactly that cash;
            # filled cash and other orders' reservations remain authoritative.
            available_cash += Decimal(old["reserved_cash"])
        last_at = None
        for order_id, order in state["orders"].items():
            t = order["terms"]
            same_symbol = canonical_instrument_identity(t["instrument_id"]) == symbol
            if same_symbol and order.get("accepted_at"):
                stamp = instant(order["accepted_at"])
                if last_at is None or stamp > instant(last_at):
                    last_at = order["accepted_at"]
            if order_id == excluded or order["state"] in TERMINAL:
                continue
            if t["side"] == "BUY":
                value = _to_decimal(t.get("limit_price"))
                if value is None or value <= 0:
                    raise ValueError("DATA_STALE")
                remaining = _pending_buy_remaining(order)
                value *= remaining
                total_pending_value += value
                if same_symbol:
                    pending_buy += remaining
                    pending_value += value
            elif same_symbol:
                sellable -= sum(a["quantity"] for a in order["lot_allocations"])
        row = positions.get(symbol)
        mv = Decimal(row["market_value_estimate"]) if row and row["market_value_estimate"] is not None else (Decimal(0) if held == 0 else None)
        total_mv = _to_decimal(portfolio["market_value_estimate"])
        nav = portfolio["net_asset_estimate"]
        holding_instrument_ids = None
        if include_holdings and terms is not None and terms.get("side") == "BUY":
            holding_instrument_ids = _holding_instrument_ids(
                state, excluded_order_id=request.get("exclude_order_id"),
            )
        facts = dict(account_id=state["account_id"], ledger_version=state["version"],
                     risk_policy_version=policy_version, round_key=request["round_key"] if request is not None else None, trading_day=day,
                     clock_lower=reading.lower.isoformat(), clock_upper=reading.upper.isoformat(), clock_origin=reading.origin,
                     snapshot=state, valuation=valuation, terms=terms,
                     quote_at=quote_time, snapshot_at=reading.lower.isoformat(), conclusion_at=conclusion_at,
                     last_order_at=last_at, quota=quota, cash_required=cash_required,
                     position=dict(qty=held + pending_buy, held_qty=held, sellable=max(0, sellable),
                                   market_value=str(mv + pending_value) if mv is not None else None),
                     nav=dict(nav=nav, cash=str(available_cash),
                              market_value=str(total_mv + total_pending_value) if total_mv is not None else None))
        if holding_instrument_ids is not None:
            facts["holding_instrument_ids"] = holding_instrument_ids
        if daily_reference is not None:
            facts["daily_decision"] = daily_reference
        if daily_observation is not None:
            facts["daily_observation"] = daily_observation
        return cls(canonical(facts), phase_valuation)

    def gate(self, template, rules):
        facts = self.facts()
        lower, upper = _to_datetime(facts["clock_lower"]), _to_datetime(facts["clock_upper"])
        def fresh(kind):
            if kind == "quote" and facts.get("daily_decision") is not None:
                from aq_next.execution.daily_decision_valuation import validate_daily_risk_reference
                from aq_next.persistence.ledger import ClockReading
                try:
                    return facts["daily_decision"] == validate_daily_risk_reference(
                        facts["snapshot"], facts["terms"], facts["valuation"],
                        ClockReading(lower, upper, facts["clock_origin"]),
                    )
                except (ValueError, TypeError):
                    return False
            if kind == "quote" and (facts.get("valuation") or {}).get("schema") == "AQN-PAPER-PHASE-VALUATION/1":
                from aq_next.data.paper_phase_valuation import validate_issued_valuation
                from aq_next.persistence.ledger import ClockReading
                try:
                    validate_issued_valuation(self.phase_valuation,
                                              ClockReading(lower, upper, facts["clock_origin"]),
                                              valuation=facts["valuation"], max_age_seconds=rules.get("max_quote_age_s"))
                    return True
                except (ValueError, TypeError):
                    return False
            field, threshold = {"quote": ("quote_at", "max_quote_age_s"),
                                "snapshot": ("snapshot_at", "max_snapshot_age_s"),
                                "conclusion": ("conclusion_at", "max_conclusion_age_s")}[kind]
            stamp = _to_datetime(facts[field])
            maximum = rules.get(threshold)
            return stamp is not None and type(maximum) is int and stamp <= lower and 0 <= (upper-stamp).total_seconds() <= maximum
        return PaperRiskGate(nav_provider=lambda: facts["nav"], position_provider=lambda _: facts["position"],
                             calendar=template.calendar, quota_checker=lambda _: facts["quota"],
                             lock_checker=template.lock_checker, clock=lambda: lower,
                             last_order_at_provider=lambda _: facts["last_order_at"],
                             holdings_provider=lambda: facts.get("holding_instrument_ids"),
                             quote_provider=lambda _: facts["terms"].get("limit_price"), freshness_provider=fresh,
                             trading_window_at_provider=(
                                 (lambda: facts["daily_decision"]["execution_at"])
                                 if facts.get("daily_decision") is not None else None
                             ))


class PaperRiskGate:
    """无状态、可重入的 Paper 下单前风控门（fix SEC-5）。"""

    def __init__(
        self,
        *,
        nav_provider: Callable[[], Any] | None = None,
        position_provider: Callable[[str], Any] | None = None,
        calendar: Any | None = None,
        quota_checker: Callable[[str], Any] | None = None,
        lock_checker: Callable[[str], bool] | None = None,
        clock: Callable[[], Any] | None = None,
        last_order_at_provider: Callable[[str], Any] | None = None,
        quote_provider: Callable[[str], Any] | None = None,
        freshness_provider: Callable[[str], bool] | None = None,
        holdings_provider: Callable[[], Any] | None = None,
        trading_window_at_provider: Callable[[], Any] | None = None,
    ) -> None:
        self.nav_provider = nav_provider
        self.position_provider = position_provider
        self.calendar = calendar
        self.quota_checker = quota_checker
        self.lock_checker = lock_checker
        self._clock = clock if clock is not None else self._system_clock
        self.last_order_at_provider = last_order_at_provider
        self.quote_provider = quote_provider
        self.freshness_provider = freshness_provider
        self.holdings_provider = holdings_provider
        self.trading_window_at_provider = trading_window_at_provider

    # ------------------------------------------------------------------
    # 基础工具
    # ------------------------------------------------------------------

    @staticmethod
    def _system_clock() -> datetime:  # pragma: no cover - 仅缺省装配路径
        return datetime.now(_LOCAL_TZ)

    @staticmethod
    def _now() -> datetime:
        return datetime.now(_LOCAL_TZ)

    @staticmethod
    def _reject(reasons: list[dict[str, str]]) -> dict[str, Any]:
        return {"allowed": False, "code": reasons[0]["code"], "reasons": reasons}

    @staticmethod
    def _rules(context: Mapping[str, Any]) -> Mapping[str, Any]:
        rules = context.get("rules")
        if rules is None:
            return {}
        if not isinstance(rules, Mapping):
            raise ValueError("context rules 必须为 Mapping")
        return rules

    # ------------------------------------------------------------------
    # 入口
    # ------------------------------------------------------------------

    def evaluate(self, order_request: Mapping[str, Any], context: Mapping[str, Any]) -> dict[str, Any]:
        """评估一笔订单请求，返回 Decision（见模块 docstring 形状）。"""
        if not isinstance(order_request, Mapping):
            raise ValueError("order_request 必须为 Mapping")
        if not isinstance(context, Mapping):
            raise ValueError("context 必须为 Mapping")
        inputs = context.get("risk_inputs")
        if inputs is not None:
            if type(inputs) is not RiskOrderContext:
                raise ValueError("RISK_CONTEXT_INVALID")
            rules = self._rules(context)
            worker = inputs.gate(self, rules)
            bound = {k: v for k, v in context.items() if k != "risk_inputs"}
            bound["cash_required"] = inputs.facts()["cash_required"]
            decision = worker.evaluate(order_request, bound)
            reasons = list(decision.get("reasons", []))
            worker._trading_window(rules, worker._window_time(inputs.facts()["clock_upper"]), reasons)
            return self._reject(reasons) if reasons else {"allowed": True}
        source = order_request.get("source")
        if source not in _SOURCES:
            raise ValueError("order_request.source 非法")
        side = order_request.get("side")
        instrument_id = order_request.get("instrument_id")
        quantity = order_request.get("quantity")
        limit_price = order_request.get("limit_price")
        round_key = order_request.get("round_key")

        if source == "CANCEL":
            # B15：撤单仅校验锁状态后放行，额度不计（合法撤销继续）。
            # 既有委托按现行合同收尾，本门不产生拒绝原因。
            return {"allowed": True}

        # 结构校验（编程错误 -> ValueError；绝不静默放行）。
        if not isinstance(instrument_id, str) or not instrument_id:
            raise ValueError("order_request.instrument_id 必须为非空字符串")
        if side not in _SIDES:
            raise ValueError("order_request.side 必须为 BUY/SELL")
        if isinstance(quantity, bool) or not isinstance(quantity, int) or quantity <= 0:
            raise ValueError("order_request.quantity 必须为正整数（整数股，H7）")
        if limit_price is not None and not isinstance(limit_price, str):
            raise ValueError("order_request.limit_price 必须为字符串 Decimal 或 None")
        if not isinstance(round_key, str) or not round_key:
            raise ValueError("order_request.round_key 必须为非空字符串")

        rules = self._rules(context)
        reasons: list[dict[str, str]] = []
        now = _to_datetime(self._clock())
        if now is None:
            # 可信时钟不可得：时间窗与冷却都无法判定，fail-closed。
            reasons.append({"code": "TRADING_WINDOW_CLOSED", "message": "可信时钟不可得，fail-closed 拒绝"})
            reasons.append({"code": "ORDER_COOLDOWN_ACTIVE", "message": "可信时钟不可得，fail-closed 拒绝"})
            now = None

        self._mode_gate(mode=context.get("mode"), order=(instrument_id, side, quantity), reasons=reasons)
        if now is not None:
            self._trading_window(rules, self._window_time(now), reasons)
            self._cooldown(rules, instrument_id, now, reasons)
        self._per_order_qty_rule(rules, quantity, reasons)
        amount, amount_error = self._resolve_amount(rules, side, quantity, limit_price, instrument_id, reasons)
        used = self._round_usage(rules, round_key, reasons)
        if used is not None:
            self._round_quota_rules(rules, side, quantity, used, reasons)
            self._round_amount_rule(rules, side, amount, used, reasons)
        self._amount_rule(rules, amount, reasons)
        self._position_rules(
            rules, side, quantity, instrument_id, amount, amount_error, reasons, context.get("cash_required")
        )
        self._lock_rules(reasons)
        self._freshness_rules(rules, reasons)

        if not reasons:
            return {"allowed": True}
        return self._reject(reasons)

    # ------------------------------------------------------------------
    # 规则 2：mode 门
    # ------------------------------------------------------------------

    def _mode_gate(
        self,
        *,
        mode: Any,
        order: tuple[str, str, int],
        reasons: list[dict[str, str]],
    ) -> None:
        instrument_id, side, quantity = order
        if mode is None or mode == "NORMAL":
            return
        if mode == "RESEARCH_ONLY":
            reasons.append(
                {
                    "code": "STRICT_RESEARCH_ONLY_ACTIVE",
                    "message": "严格只研究模式生效中，拒绝新的买入与卖出委托（B13）",
                }
            )
            return
        if mode == "REDUCE_ONLY":
            if side == "BUY":
                reasons.append(
                    {"code": "REDUCE_ONLY_LIMIT_EXCEEDED", "message": "只减仓模式生效中，拒绝买入委托"}
                )
                return
            sellable = self._sellable(instrument_id)
            if sellable is None:
                reasons.append(
                    {
                        "code": "REDUCE_ONLY_LIMIT_EXCEEDED",
                        "message": "只减仓模式：可卖数量不可得，fail-closed 拒绝卖出",
                    }
                )
            elif quantity > sellable:
                reasons.append(
                    {
                        "code": "REDUCE_ONLY_LIMIT_EXCEEDED",
                        "message": f"只减仓模式：卖出 {quantity} 股超过可卖数量 {sellable} 股",
                    }
                )
            return
        # 未知 mode：配置不可识别 -> 按最严格 fail-closed（视同只研究）。
        reasons.append(
            {
                "code": "STRICT_RESEARCH_ONLY_ACTIVE",
                "message": "风控模式配置不可识别，按严格只研究 fail-closed 拒绝新的买卖委托",
            }
        )

    def _sellable(self, instrument_id: str) -> int | None:
        provider = self.position_provider
        if provider is None:
            return None
        try:
            position = provider(instrument_id)
        except Exception:
            return None
        if not isinstance(position, Mapping):
            return None
        value = position.get("sellable")
        sellable = _to_int(value)
        if sellable is None or sellable < 0:
            return None
        return sellable

    # ------------------------------------------------------------------
    # 规则 3：交易时间窗（R13 trading_window）
    # ------------------------------------------------------------------

    def _window_time(self, actual):
        """D-014 changes only the risk window clock, never cooldown/freshness."""
        try:
            provider = getattr(self, "trading_window_at_provider", None)
            return _to_datetime(provider()) if callable(provider) else _to_datetime(actual)
        except Exception:
            return None

    def _trading_window(self, rules: Mapping[str, Any], now: datetime, reasons: list[dict[str, str]]) -> None:
        window = rules.get("trading_window")
        if window is None:
            return

        def closed(message: str) -> None:
            reasons.append({"code": "TRADING_WINDOW_CLOSED", "message": message})

        if now is None:
            closed("交易时间窗时刻不可得，fail-closed 关闭")
            return

        if not isinstance(window, Mapping) or set(window.keys()) != {"start", "end"}:
            closed("交易时间窗配置不完整（缺 start/end），fail-closed 关闭")
            return
        start = self._hhmm(window.get("start"))
        end = self._hhmm(window.get("end"))
        if start is None or end is None:
            closed("交易时间窗配置格式非法，fail-closed 关闭")
            return
        if start >= end:
            closed("交易时间窗配置非法（start 不早于 end），fail-closed 关闭")
            return
        calendar = self.calendar
        if calendar is None:
            closed("交易日历不可得（未注入 calendar），fail-closed 关闭")
            return
        try:
            is_trading_day = calendar.is_trading_day(now.date())
        except Exception:
            closed("交易日历判定失败，fail-closed 关闭")
            return
        if is_trading_day is not True:
            if is_trading_day is False:
                closed("今日非交易日，交易时间窗关闭")
            else:
                closed("交易日历覆盖不足（未知是否交易日），fail-closed 关闭")
            return
        minutes = now.hour * 60 + now.minute
        if not (start <= minutes < end):
            closed(f"当前时间 {now:%H:%M} 不在交易时间窗 {window['start']}-{window['end']} 内")

    @staticmethod
    def _hhmm(value: Any) -> int | None:
        if not isinstance(value, str) or len(value) != 5 or value[2] != ":":
            return None
        hh, mm = value[:2], value[3:]
        if not (hh.isdigit() and mm.isdigit()):
            return None
        hour, minute = int(hh), int(mm)
        if hour > 23 or minute > 59:
            return None
        return hour * 60 + minute

    # ------------------------------------------------------------------
    # 规则 4：订单冷却（R13 order_cooldown_seconds）
    # ------------------------------------------------------------------

    def _cooldown(
        self,
        rules: Mapping[str, Any],
        instrument_id: str,
        now: datetime,
        reasons: list[dict[str, str]],
    ) -> None:
        seconds = _to_int(rules.get("order_cooldown_seconds"))
        if seconds is None:
            return
        if seconds <= 0:
            reasons.append(
                {"code": "ORDER_COOLDOWN_ACTIVE", "message": "订单冷却配置非法（非正数），fail-closed 拒绝"}
            )
            return
        provider = self.last_order_at_provider
        if provider is None:
            reasons.append(
                {"code": "ORDER_COOLDOWN_ACTIVE", "message": "上一笔订单时间不可得（未注入 provider），fail-closed 拒绝"}
            )
            return
        try:
            last = provider(instrument_id)
        except Exception:
            reasons.append(
                {"code": "ORDER_COOLDOWN_ACTIVE", "message": "上一笔订单时间查询失败，fail-closed 拒绝"}
            )
            return
        if last is None:
            return
        last_at = _to_datetime(last)
        if last_at is None:
            reasons.append(
                {"code": "ORDER_COOLDOWN_ACTIVE", "message": "上一笔订单时间不可解析，fail-closed 拒绝"}
            )
            return
        elapsed = (now - last_at).total_seconds()
        if elapsed < 0:
            reasons.append(
                {"code": "ORDER_COOLDOWN_ACTIVE", "message": "上一笔订单时间晚于当前可信时钟，fail-closed 拒绝"}
            )
            return
        if elapsed < seconds:
            remaining = math.ceil(seconds - elapsed)
            reasons.append(
                {"code": "ORDER_COOLDOWN_ACTIVE", "message": f"同标的订单冷却未过，还需等待 {remaining} 秒"}
            )

    # ------------------------------------------------------------------
    # 规则 5：单笔数量（R6 per_order_max_qty）
    # ------------------------------------------------------------------

    @staticmethod
    def _per_order_qty_rule(rules: Mapping[str, Any], quantity: int, reasons: list[dict[str, str]]) -> None:
        cap = _to_int(rules.get("per_order_max_qty"))
        if cap is None:
            return
        if cap <= 0 or quantity > cap:
            reasons.append(
                {"code": "QUOTA_EXCEEDED_PER_ORDER", "message": f"单笔数量 {quantity} 股超过单笔上限 {cap} 股"}
            )

    # ------------------------------------------------------------------
    # 规则 6：单笔/每轮金额（R7）——金额 = 数量 x 价格（H2 不含费用）
    # ------------------------------------------------------------------

    def _resolve_amount(
        self,
        rules: Mapping[str, Any],
        side: str,
        quantity: int,
        limit_price: str | None,
        instrument_id: str,
        reasons: list[dict[str, str]],
    ) -> tuple[Decimal | None, bool]:
        """惰性计算委托金额；无法估值时落一条 DATA_STALE 并返回 (None, True)。"""
        needed = self._amount_needed(rules, side)
        if not needed:
            return None, False
        price = self._resolve_price(limit_price, instrument_id)
        if price is None:
            reasons.append(
                {"code": "DATA_STALE", "message": "订单参考价不可得（限价缺失或行情不可估值），fail-closed 拒绝"}
            )
            return None, True
        return Decimal(quantity) * price, False

    @staticmethod
    def _amount_needed(rules: Mapping[str, Any], side: str) -> bool:
        if rules.get("max_order_amount") is not None:
            return True
        if side == "BUY" and rules.get("round_max_amount") is not None:
            return True
        if side == "BUY" and (
            rules.get("max_total_position_pct") is not None or rules.get("min_cash") is not None
        ):
            return True
        if side == "BUY" and rules.get("max_position_basis") == "PCT":
            return True
        return False

    def _resolve_price(self, limit_price: str | None, instrument_id: str) -> Decimal | None:
        if limit_price is not None:
            price = _to_decimal(limit_price)
            if price is None or price <= 0:
                return None
            return price
        provider = self.quote_provider
        if provider is None:
            return None
        try:
            raw = provider(instrument_id)
        except Exception:
            return None
        price = _to_decimal(raw)
        if price is None or price <= 0:
            return None
        return price

    def _amount_rule(
        self, rules: Mapping[str, Any], amount: Decimal | None, reasons: list[dict[str, str]]
    ) -> None:
        cap = rules.get("max_order_amount")
        if cap is None:
            return
        limit = _to_decimal(cap)
        if limit is None or limit <= 0:
            reasons.append(
                {"code": "QUOTA_EXCEEDED_AMOUNT", "message": "单笔金额上限配置非法，fail-closed 拒绝"}
            )
            return
        if amount is None:
            return  # DATA_STALE 已由 _resolve_amount 落码。
        if amount > limit:
            reasons.append(
                {
                    "code": "QUOTA_EXCEEDED_AMOUNT",
                    "message": f"单笔委托金额 {amount} 元超过上限 {limit} 元",
                }
            )

    # ------------------------------------------------------------------
    # 规则 7：轮额度（R3/R4/R5/R8，四类独立不抵消）+ 每轮金额
    # ------------------------------------------------------------------

    def _round_usage(
        self, rules: Mapping[str, Any], round_key: str, reasons: list[dict[str, str]]
    ) -> Mapping[str, Any] | None:
        wanted = (
            rules.get("round_max_buy_qty"),
            rules.get("round_max_sell_qty"),
            rules.get("round_max_total_qty"),
            rules.get("round_max_orders"),
            rules.get("round_max_amount"),
        )
        if all(value is None for value in wanted):
            return None
        checker = self.quota_checker
        if checker is None:
            reasons.append(
                {"code": "DATA_STALE", "message": "轮额度账不可得（未注入 quota_checker），fail-closed 拒绝"}
            )
            return None
        try:
            used = checker(round_key)
        except Exception:
            reasons.append({"code": "DATA_STALE", "message": "轮额度查询失败，fail-closed 拒绝"})
            return None
        if used is None:
            reasons.append({"code": "DATA_STALE", "message": "当前无活动轮次额度账，fail-closed 拒绝"})
            return None
        if not isinstance(used, Mapping) or any(key not in used for key in _PER_ORDER_KEYS):
            reasons.append({"code": "DATA_STALE", "message": "轮额度数据不完整，fail-closed 拒绝"})
            return None
        return used

    @staticmethod
    def _round_int(used: Mapping[str, Any], key: str) -> int | None:
        value = _to_int(used.get(key))
        if value is None or value < 0:
            return None
        return value

    def _round_quota_rules(
        self,
        rules: Mapping[str, Any],
        side: str,
        quantity: int,
        used: Mapping[str, Any],
        reasons: list[dict[str, str]],
    ) -> None:
        checks = (
            ("round_max_buy_qty", "bought_qty", side == "BUY", "QUOTA_EXCEEDED_ROUND_BUY", "每轮买入数量"),
            ("round_max_sell_qty", "sold_qty", side == "SELL", "QUOTA_EXCEEDED_ROUND_SELL", "每轮卖出数量"),
            ("round_max_total_qty", "total_qty", True, "QUOTA_EXCEEDED_ROUND_TOTAL", "每轮合计数量"),
            ("round_max_orders", "orders_used", True, "QUOTA_EXCEEDED_ORDER_COUNT", "每轮订单笔数"),
        )
        for rule_key, used_key, applies, code, label in checks:
            cap = _to_int(rules.get(rule_key))
            if cap is None or not applies:
                continue
            if cap <= 0:
                reasons.append({"code": code, "message": f"{label}上限配置非法，fail-closed 拒绝"})
                continue
            if code == "QUOTA_EXCEEDED_ORDER_COUNT":
                projected = (self._round_int(used, used_key) or 0) + 1
                unit = "笔"
            else:
                projected = (self._round_int(used, used_key) or 0) + quantity
                unit = "股"
            if projected > cap:
                reasons.append({"code": code, "message": f"{label}累计 {projected} {unit} 超过上限 {cap} {unit}"})

    def _round_amount_rule(
        self,
        rules: Mapping[str, Any],
        side: str,
        amount: Decimal | None,
        used: Mapping[str, Any],
        reasons: list[dict[str, str]],
    ) -> None:
        if side != "BUY":
            return  # 轮金额账只累计买入（ledger buy_amount），卖出不占用金额额度。
        cap = rules.get("round_max_amount")
        if cap is None:
            return
        limit = _to_decimal(cap)
        if limit is None or limit <= 0:
            reasons.append(
                {"code": "QUOTA_EXCEEDED_AMOUNT", "message": "每轮金额上限配置非法，fail-closed 拒绝"}
            )
            return
        if amount is None:
            return  # DATA_STALE 已落码。
        used_amount = _to_decimal(used.get("buy_amount"))
        if used_amount is None or used_amount < 0:
            reasons.append({"code": "DATA_STALE", "message": "轮额度已用金额不可解析，fail-closed 拒绝"})
            return
        projected = used_amount + amount
        if projected > limit:
            reasons.append(
                {
                    "code": "QUOTA_EXCEEDED_AMOUNT",
                    "message": f"每轮买入金额累计 {projected} 元超过上限 {limit} 元",
                }
            )

    # ------------------------------------------------------------------
    # 规则 8：仓位族（R9 单只 / R10 合计与现金下限）
    # ------------------------------------------------------------------

    def _position_rules(
        self,
        rules: Mapping[str, Any],
        side: str,
        quantity: int,
        instrument_id: str,
        amount: Decimal | None,
        amount_error: bool,
        reasons: list[dict[str, str]],
        cash_required=None,
    ) -> None:
        if side != "BUY":
            return  # 减仓只会收缩敞口，仓位族仅约束买入。
        self._max_holdings_rule(rules, instrument_id, reasons)
        single = rules.get("max_position_basis")
        total_pct = rules.get("max_total_position_pct")
        min_cash = rules.get("min_cash")
        if single is None and total_pct is None and min_cash is None:
            return
        position = self._position(instrument_id)
        nav_pack = self._nav(reasons)

        # R9 单只仓位
        if single is not None:
            if single == "LOTS":
                lots = _to_int(rules.get("max_position_lots"))
                if lots is None or lots <= 0:
                    reasons.append(
                        {"code": "POSITION_LIMIT_EXCEEDED", "message": "单只仓位手数上限配置非法，fail-closed 拒绝"}
                    )
                elif position is None:
                    reasons.append(
                        {"code": "DATA_STALE", "message": "单只持仓数据不可得，fail-closed 拒绝"}
                    )
                else:
                    held = _to_int(position.get("qty"))
                    if held is None or held < 0:
                        reasons.append(
                            {"code": "DATA_STALE", "message": "单只持仓数量不可得，fail-closed 拒绝"}
                        )
                    elif held + quantity > lots * 100:
                        reasons.append(
                            {
                                "code": "POSITION_LIMIT_EXCEEDED",
                                "message": f"单只持仓买入后 {held + quantity} 股超过上限 {lots * 100} 股（{lots} 手）",
                            }
                        )
            elif single == "PCT":
                pct = _to_decimal(rules.get("max_position_pct"))
                if pct is None or pct <= 0 or pct > 1:
                    reasons.append(
                        {"code": "POSITION_LIMIT_EXCEEDED", "message": "单只仓位比例上限配置非法，fail-closed 拒绝"}
                    )
                elif position is None:
                    reasons.append(
                        {"code": "DATA_STALE", "message": "单只持仓数据不可得，fail-closed 拒绝"}
                    )
                elif nav_pack is None or nav_pack["nav"] is None:
                    reasons.append(
                        {"code": "DATA_STALE", "message": "账户净值不可得，无法判定单只仓位占比，fail-closed 拒绝"}
                    )
                elif amount is not None:
                    nav = nav_pack["nav"]
                    market_value = _to_decimal(position.get("market_value"))
                    if market_value is None or market_value < 0:
                        reasons.append(
                            {"code": "DATA_STALE", "message": "单只持仓市值不可得，fail-closed 拒绝"}
                        )
                    elif market_value + amount > pct * nav:
                        reasons.append(
                            {
                                "code": "POSITION_LIMIT_EXCEEDED",
                                "message": f"单只持仓市值占净值比例将超过上限 {pct}",
                            }
                        )
            else:
                reasons.append(
                    {"code": "POSITION_LIMIT_EXCEEDED", "message": "单只仓位基准配置不可识别，fail-closed 拒绝"}
                )

        # R10 合计持仓市值占比 + 现金下限
        if total_pct is not None:
            pct = _to_decimal(total_pct)
            if pct is None or pct <= 0 or pct > 1:
                reasons.append(
                    {"code": "POSITION_LIMIT_EXCEEDED", "message": "合计仓位比例上限配置非法，fail-closed 拒绝"}
                )
            elif nav_pack is None or nav_pack["nav"] is None:
                reasons.append(
                    {"code": "DATA_STALE", "message": "账户净值不可得，无法判定合计仓位占比，fail-closed 拒绝"}
                )
            elif amount is not None:
                total_mv = nav_pack.get("market_value")
                if total_mv is None:
                    reasons.append(
                        {"code": "DATA_STALE", "message": "合计持仓市值不可得（净值数据缺 market_value），fail-closed 拒绝"}
                    )
                elif total_mv + amount > pct * nav_pack["nav"]:
                    reasons.append(
                        {
                            "code": "POSITION_LIMIT_EXCEEDED",
                            "message": f"合计持仓市值占净值比例将超过上限 {pct}",
                        }
                    )
        if min_cash is not None:
            floor = _to_decimal(min_cash)
            if floor is None or floor < 0:
                reasons.append(
                    {"code": "CASH_FLOOR_LIMIT", "message": "现金下限配置非法，fail-closed 拒绝"}
                )
            elif nav_pack is None:
                reasons.append(
                    {"code": "CASH_FLOOR_LIMIT", "message": "账户现金数据不可得，无法核对现金下限，fail-closed 拒绝"}
                )
            elif amount is not None:
                cash = nav_pack.get("cash")
                if cash is None:
                    reasons.append(
                        {"code": "CASH_FLOOR_LIMIT", "message": "可用现金不可得（净值数据缺 cash），fail-closed 拒绝"}
                    )
                elif cash - (_to_decimal(cash_required) if cash_required is not None else amount) < floor:
                    reasons.append(
                        {
                            "code": "CASH_FLOOR_LIMIT",
                            "message": "买入后可用现金（含费用预留）将低于配置下限",
                        }
                    )
        # amount_error 时上方金额类比较全部跳过（DATA_STALE 已在 _resolve_amount 落码一次）。
        _ = amount_error

    def _max_holdings_rule(
        self, rules: Mapping[str, Any], instrument_id: str, reasons: list[dict[str, str]],
    ) -> None:
        if "max_holdings" not in rules:
            return
        setting = rules.get("max_holdings")
        if not isinstance(setting, Mapping) or type(setting.get("enabled")) is not bool:
            reasons.append({"code": "POSITION_LIMIT_EXCEEDED", "message": "证券种类上限配置非法，fail-closed 拒绝"})
            return
        if setting["enabled"] is not True:
            return
        limit = _to_int(setting.get("limit"))
        if limit is None or limit <= 0:
            reasons.append({"code": "POSITION_LIMIT_EXCEEDED", "message": "证券种类上限配置非法，fail-closed 拒绝"})
            return
        if self.holdings_provider is None:
            reasons.append({"code": "DATA_STALE", "message": "当前持有证券种类不可得，fail-closed 拒绝"})
            return
        try:
            raw = self.holdings_provider()
        except Exception:
            raw = None
        if (type(raw) is not list
                or any(type(symbol) is not str or not symbol for symbol in raw)
                or len(set(raw)) != len(raw)):
            reasons.append({"code": "DATA_STALE", "message": "当前持有证券种类事实不完整，fail-closed 拒绝"})
            return
        from aq_next.persistence.ledger import canonical_instrument_identity
        occupied = {canonical_instrument_identity(symbol) for symbol in raw}
        if canonical_instrument_identity(instrument_id) not in occupied and len(occupied) >= limit:
            reasons.append({
                "code": "POSITION_LIMIT_EXCEEDED",
                "message": f"新增证券将使持有证券种类达到 {len(occupied) + 1} 种，超过上限 {limit} 种",
            })

    def _position(self, instrument_id: str) -> Mapping[str, Any] | None:
        provider = self.position_provider
        if provider is None:
            return None
        try:
            position = provider(instrument_id)
        except Exception:
            return None
        if not isinstance(position, Mapping):
            return None
        return position

    def _nav(self, reasons: list[dict[str, str]]) -> Mapping[str, Any] | None:
        """净值包：{nav: Decimal, cash: Decimal|None, market_value: Decimal|None}。

        nav_provider 可返回标量（仅净值）或 Mapping{nav,cash,market_value}；
        取不到/不可解析 -> 落一条 DATA_STALE（fail-closed）并返回 None。
        """
        provider = self.nav_provider
        if provider is None:
            return None
        try:
            raw = provider()
        except Exception:
            return None
        if isinstance(raw, Mapping):
            nav = _to_decimal(raw.get("nav"))
            cash = _to_decimal(raw.get("cash")) if raw.get("cash") is not None else None
            market_value = _to_decimal(raw.get("market_value")) if raw.get("market_value") is not None else None
        else:
            nav = _to_decimal(raw)
            cash = None
            market_value = None
        if nav is None or nav <= 0:
            nav = None
        if cash is not None and cash < 0:
            cash = None
        if market_value is not None and market_value < 0:
            market_value = None
        if nav is None and cash is None:
            return None
        return {"nav": nav, "cash": cash, "market_value": market_value}

    # ------------------------------------------------------------------
    # 规则 9-11：风控锁（R1/R2/R11/R12）
    # ------------------------------------------------------------------

    def _lock_rules(self, reasons: list[dict[str, str]]) -> None:
        checker = self.lock_checker
        if checker is None:
            return
        for rule_id, aliases, label in LOCK_RULE_IDS:
            active = self._lock_active(checker, (rule_id,) + aliases)
            if active is True:
                reasons.append(
                    {"code": "RISK_LOCK_ACTIVE", "message": f"{label}风控锁（{rule_id}）生效中，拒绝新的买卖委托"}
                )
            elif active is None:
                reasons.append(
                    {"code": "RISK_LOCK_ACTIVE", "message": f"{label}风控锁（{rule_id}）状态不可判定，fail-closed 拒绝"}
                )

    @staticmethod
    def _lock_active(checker: Callable[[str], bool], keys: tuple[str, ...]) -> bool | None:
        """只有全部键明确返回 False 才可判定未锁定。"""
        unknown = False
        for key in keys:
            try:
                result = checker(key)
            except Exception:
                unknown = True
                continue
            if result is True:
                return True
            if result is not False:
                unknown = True
        return None if unknown else False

    # ------------------------------------------------------------------
    # 规则 12：数据时效（R14）
    # ------------------------------------------------------------------

    def _freshness_rules(self, rules: Mapping[str, Any], reasons: list[dict[str, str]]) -> None:
        checks = (
            ("max_quote_age_s", "quote", "STALE_QUOTE", "行情"),
            ("max_snapshot_age_s", "snapshot", "STALE_SNAPSHOT", "账户快照"),
            ("max_conclusion_age_s", "conclusion", "STALE_CONCLUSION", "研究结论"),
        )
        for rule_key, kind, code, label in checks:
            threshold = _to_int(rules.get(rule_key))
            if threshold is None:
                continue
            if threshold <= 0:
                reasons.append({"code": code, "message": f"{label}时效阈值配置非法，fail-closed 拒绝"})
                continue
            provider = self.freshness_provider
            if provider is None:
                reasons.append(
                    {"code": code, "message": f"{label}时效不可判定（未注入 freshness_provider），fail-closed 拒绝"}
                )
                continue
            try:
                fresh = provider(kind)
            except Exception:
                fresh = None
            if fresh is not True:
                if fresh is False:
                    reasons.append({"code": code, "message": f"{label}数据超龄，fail-closed 拒绝"})
                else:
                    reasons.append({"code": code, "message": f"{label}时效判定失败，fail-closed 拒绝"})


def risk_evaluated_payload(
    *,
    risk_policy_version: int,
    outcome: str,
    codes: list[str] | tuple[str, ...],
    decision_id: str | None = None,
    order_key: str | None = None,
) -> dict[str, Any]:
    """构造 RISK_EVALUATED 事件 payload（白名单键收口于本组件，禁止自由字段）。"""
    if outcome not in ("PASS", "REJECT", "LOCK"):
        raise ValueError("outcome 必须为 PASS/REJECT/LOCK")
    payload: dict[str, Any] = {
        "risk_policy_version": int(risk_policy_version),
        "outcome": outcome,
        "codes": [str(code) for code in codes],
    }
    if decision_id is not None:
        payload["decision_id"] = str(decision_id)
    if order_key is not None:
        payload["order_key"] = str(order_key)
    return payload
