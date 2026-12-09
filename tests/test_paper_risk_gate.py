"""PaperRiskGate（T02）测试：每规则 allow+reject 双向、fail-closed、多规则全列。

锚点：tests 命名沿用 tests/test_risk_* 系列；verify 命令
.venv/Scripts/python.exe -m pytest tests/test_paper_risk_gate.py -o addopts="" -q
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from aq_next.execution.paper_risk_gate import (
    CODE_ALIASES,
    PaperRiskGate,
    risk_evaluated_payload,
)

TZ = ZoneInfo("Asia/Shanghai")
NOW = datetime(2026, 9, 30, 10, 0, 0, tzinfo=TZ)

#: PLAN.md 错误码词表 v2 全集（44 码逐字）——断言 gate 只出口词表现码。
VOCAB = frozenset(
    {
        "FORBIDDEN_LEDGER_WRITE", "FABRICATED_EVIDENCE_REJECTED", "UNAUTHORIZED_ACCOUNT",
        "UNAUTHENTICATED_SESSION", "CSRF_TOKEN_INVALID", "FORBIDDEN_ORIGIN",
        "RISK_LOCK_ACTIVE", "STRICT_RESEARCH_ONLY_ACTIVE", "REDUCE_ONLY_LIMIT_EXCEEDED",
        "QUOTA_EXCEEDED_ROUND_BUY", "QUOTA_EXCEEDED_ROUND_SELL", "QUOTA_EXCEEDED_ROUND_TOTAL",
        "QUOTA_EXCEEDED_PER_ORDER", "QUOTA_EXCEEDED_AMOUNT", "QUOTA_EXCEEDED_ORDER_COUNT",
        "POSITION_LIMIT_EXCEEDED", "CASH_FLOOR_LIMIT", "QUOTA_POLICY_SHRUNK",
        "TRADING_WINDOW_CLOSED", "ORDER_COOLDOWN_ACTIVE", "ROUND_COOLDOWN_ACTIVE",
        "STALE_QUOTE", "STALE_SNAPSHOT", "STALE_CONCLUSION", "DATA_STALE",
        "RISK_POLICY_VERSION_CONFLICT", "STRATEGY_VERSION_CONFLICT",
        "STRATEGY_PARAM_EXCEEDS_HARD_LIMIT", "FORBIDDEN_RISK_WRITE", "RISK_CHECK_REQUIRED",
        "RISK_UNLOCK_CONDITIONS_UNMET", "RISK_POLICY_FIELD_INVALID",
        "QUOTA_RESERVATION_NOT_FOUND", "SELL_QUANTITY_EXCEEDS_AVAILABLE",
        "SELL_LOT_CONSTRAINT", "INSUFFICIENT_SELLABLE", "INSUFFICIENT_ALLOCATED_LOT",
        "IDEMPOTENCY_CONFLICT", "DUPLICATE_EVENT", "TEST_CONFIG_NOT_ALLOWED",
        "ACCOUNT_NOT_READY", "INSTRUMENT_UNKNOWN", "RISK_PROMPT_INJECTION_BLOCKED",
        "RISK_POLICY_VALUE_INVALID",
    }
)


# ----------------------------------------------------------------------
# 夹具：全绿默认依赖，测试只覆写关心的通道
# ----------------------------------------------------------------------

class _AlwaysTradingDay:
    def is_trading_day(self, day):
        return True


def _used(bought=0, sold=0, total=0, orders=0, buy_amount="0"):
    return {
        "bought_qty": bought,
        "sold_qty": sold,
        "total_qty": total,
        "orders_used": orders,
        "buy_amount": buy_amount,
    }


def make_gate(**over):
    """默认全放行/数据齐全的 gate；kwarg 覆写任一注入依赖。"""
    parts = {
        "nav_provider": lambda: {"nav": "100000", "cash": "50000", "market_value": "50000"},
        "position_provider": lambda instrument_id: {"qty": 0, "sellable": 0, "market_value": "0"},
        "calendar": _AlwaysTradingDay(),
        "quota_checker": lambda round_key: _used(),
        "lock_checker": lambda rule: False,
        "clock": lambda: NOW,
        "last_order_at_provider": lambda instrument_id: None,
        "quote_provider": lambda instrument_id: "10.00",
        "freshness_provider": lambda kind: True,
    }
    parts.update(over)
    return PaperRiskGate(**parts)


def req(**over):
    base = {
        "instrument_id": "600000.SH",
        "side": "BUY",
        "quantity": 100,
        "limit_price": "10.00",
        "round_key": "task-r1",
        "source": "AUTO",
    }
    base.update(over)
    return base


def ctx(**over):
    base = {"mode": None, "rules": {}}
    for key, value in over.items():
        if key == "rules" and isinstance(value, dict) and isinstance(base["rules"], dict):
            merged = dict(base["rules"])
            merged.update(value)
            base["rules"] = merged
        else:
            base[key] = value
    return base


def codes_of(decision):
    return [reason["code"] for reason in decision["reasons"]]


def reject_with(gate, request, context, *expected_codes):
    decision = gate.evaluate(request, context)
    assert decision["allowed"] is False
    got = codes_of(decision)
    for code in expected_codes:
        assert code in got, f"missing {code} in {got}"
    assert decision["code"] == decision["reasons"][0]["code"]
    assert all(reason["message"].strip() for reason in decision["reasons"])
    return decision


# ----------------------------------------------------------------------
# 结构校验：编程错误 ValueError，绝不静默放行
# ----------------------------------------------------------------------

@pytest.mark.parametrize(
    "over",
    [
        {"source": "SCAN"},
        {"side": "LONG"},
        {"quantity": 0},
        {"quantity": -100},
        {"quantity": "100"},
        {"quantity": True},
        {"limit_price": 10.0},
        {"round_key": ""},
        {"instrument_id": ""},
    ],
)
def test_structural_errors_raise(over):
    with pytest.raises(ValueError):
        make_gate().evaluate(req(**over), ctx())


# ----------------------------------------------------------------------
# 规则 1：CANCEL 仅校验锁状态后放行，额度不计（B15）
# ----------------------------------------------------------------------

def test_cancel_passes_despite_hostile_state():
    gate = make_gate(
        lock_checker=lambda rule: True,
        quota_checker=lambda round_key: (_ for _ in ()).throw(AssertionError("CANCEL 不应查额度")),
    )
    decision = gate.evaluate(
        req(source="CANCEL"),
        ctx(mode="RESEARCH_ONLY", rules={"trading_window": {"start": "09:30", "end": "10:00"}}),
    )
    assert decision == {"allowed": True}


# ----------------------------------------------------------------------
# 规则 2：mode 门三态
# ----------------------------------------------------------------------

def test_mode_normal_and_unset_allow():
    assert make_gate().evaluate(req(), ctx(mode="NORMAL")) == {"allowed": True}
    assert make_gate().evaluate(req(), ctx()) == {"allowed": True}


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_research_only_rejects_both_sides(side):
    reject_with(make_gate(), req(side=side), ctx(mode="RESEARCH_ONLY"), "STRICT_RESEARCH_ONLY_ACTIVE")


def test_unknown_mode_fails_closed():
    reject_with(make_gate(), req(), ctx(mode="AGGRESSIVE"), "STRICT_RESEARCH_ONLY_ACTIVE")


def test_reduce_only_rejects_buy():
    reject_with(make_gate(), req(side="BUY"), ctx(mode="REDUCE_ONLY"), "REDUCE_ONLY_LIMIT_EXCEEDED")


@pytest.mark.parametrize(
    "sellable, quantity, allowed",
    [(0, 100, False), (100, 100, True), (99, 100, False), (500, 100, True)],
)
def test_reduce_only_sell_quantity_cap(sellable, quantity, allowed):
    gate = make_gate(position_provider=lambda instrument_id: {"qty": sellable, "sellable": sellable, "market_value": "0"})
    decision = gate.evaluate(req(side="SELL", quantity=quantity), ctx(mode="REDUCE_ONLY"))
    assert decision["allowed"] is allowed
    if not allowed:
        assert "REDUCE_ONLY_LIMIT_EXCEEDED" in codes_of(decision)


def test_reduce_only_sellable_unavailable_fails_closed():
    def boom(instrument_id):
        raise RuntimeError("pos down")

    reject_with(
        make_gate(position_provider=boom),
        req(side="SELL"),
        ctx(mode="REDUCE_ONLY"),
        "REDUCE_ONLY_LIMIT_EXCEEDED",
    )


# ----------------------------------------------------------------------
# 规则 3：交易时间窗（经 calendar 注入判定）
# ----------------------------------------------------------------------

def test_window_inside_allow():
    gate = make_gate(clock=lambda: datetime(2026, 9, 30, 10, 0, tzinfo=TZ))
    assert gate.evaluate(req(), ctx(rules={"trading_window": {"start": "09:30", "end": "15:00"}})) == {"allowed": True}


@pytest.mark.parametrize(
    "hour_minute, allowed",
    [
        ((9, 30), True),   # start 含端点
        ((14, 59), True),
        ((15, 0), False),  # end 排端点
        ((9, 29), False),
        ((11, 30), True),
    ],
)
def test_window_boundaries(hour_minute, allowed):
    hour, minute = hour_minute
    gate = make_gate(clock=lambda: datetime(2026, 9, 30, hour, minute, tzinfo=TZ))
    decision = gate.evaluate(req(), ctx(rules={"trading_window": {"start": "09:30", "end": "15:00"}}))
    assert decision["allowed"] is allowed
    if not allowed:
        assert "TRADING_WINDOW_CLOSED" in codes_of(decision)


class _OffDay:
    def is_trading_day(self, day):
        return False


class _UnknownCoverage:
    def is_trading_day(self, day):
        return None


@pytest.mark.parametrize(
    "calendar_obj, description",
    [
        (_OffDay(), "non-trading-day"),
        (_UnknownCoverage(), "calendar-unknown-coverage"),
    ],
)
def test_window_fail_variants(calendar_obj, description):
    gate = make_gate(calendar=calendar_obj)
    reject_with(
        gate,
        req(),
        ctx(rules={"trading_window": {"start": "09:30", "end": "15:00"}}),
        "TRADING_WINDOW_CLOSED",
    )


def test_window_missing_calendar_fails_closed():
    gate = make_gate(calendar=None)
    reject_with(
        gate,
        req(),
        ctx(rules={"trading_window": {"start": "09:30", "end": "15:00"}}),
        "TRADING_WINDOW_CLOSED",
    )


def test_calendar_raises_fails_closed():
    class _Boom:
        def is_trading_day(self, day):
            raise RuntimeError("cal down")

    gate = make_gate(calendar=_Boom())
    reject_with(
        gate,
        req(),
        ctx(rules={"trading_window": {"start": "09:30", "end": "15:00"}}),
        "TRADING_WINDOW_CLOSED",
    )


@pytest.mark.parametrize(
    "window",
    [{"start": "09:30"}, {"end": "15:00"}, {"start": "9:30", "end": "15:00"}, {"start": "15:00", "end": "09:30"}],
)
def test_window_malformed_config_fails_closed(window):
    reject_with(make_gate(), req(), ctx(rules={"trading_window": window}), "TRADING_WINDOW_CLOSED")


def test_window_unconfigured_allows_without_calendar():
    assert make_gate(calendar=None).evaluate(req(), ctx()) == {"allowed": True}


# ----------------------------------------------------------------------
# 规则 4：订单冷却
# ----------------------------------------------------------------------

def test_cooldown_active_rejects():
    gate = make_gate(last_order_at_provider=lambda instrument_id: datetime(2026, 9, 30, 9, 59, 30, tzinfo=TZ))
    reject_with(gate, req(), ctx(rules={"order_cooldown_seconds": 60}), "ORDER_COOLDOWN_ACTIVE")


def test_cooldown_elapsed_allows():
    gate = make_gate(last_order_at_provider=lambda instrument_id: datetime(2026, 9, 30, 9, 58, 59, tzinfo=TZ))
    assert gate.evaluate(req(), ctx(rules={"order_cooldown_seconds": 60})) == {"allowed": True}


def test_cooldown_no_history_allows():
    assert make_gate().evaluate(req(), ctx(rules={"order_cooldown_seconds": 60})) == {"allowed": True}


@pytest.mark.parametrize(
    "last",
    [
        "not-a-time",                 # 不可解析
        datetime(2026, 9, 30, 10, 1, tzinfo=TZ),  # 晚于可信时钟
    ],
)
def test_cooldown_bad_history_fails_closed(last):
    gate = make_gate(last_order_at_provider=lambda instrument_id: last)
    reject_with(gate, req(), ctx(rules={"order_cooldown_seconds": 60}), "ORDER_COOLDOWN_ACTIVE")


def test_cooldown_provider_missing_fails_closed():
    gate = make_gate(last_order_at_provider=None)
    reject_with(gate, req(), ctx(rules={"order_cooldown_seconds": 60}), "ORDER_COOLDOWN_ACTIVE")


def test_cooldown_provider_raises_fails_closed():
    def boom(instrument_id):
        raise RuntimeError("db down")

    reject_with(make_gate(last_order_at_provider=boom), req(), ctx(rules={"order_cooldown_seconds": 60}), "ORDER_COOLDOWN_ACTIVE")


@pytest.mark.parametrize("bad", [0, -30])
def test_cooldown_nonpositive_config_fails_closed(bad):
    reject_with(make_gate(), req(), ctx(rules={"order_cooldown_seconds": bad}), "ORDER_COOLDOWN_ACTIVE")


# ----------------------------------------------------------------------
# 规则 5：单笔数量
# ----------------------------------------------------------------------

@pytest.mark.parametrize(
    "cap, quantity, allowed",
    [(100, 100, True), (100, 101, False), (0, 1, False)],
)
def test_per_order_qty(cap, quantity, allowed):
    decision = make_gate().evaluate(req(quantity=quantity), ctx(rules={"per_order_max_qty": cap}))
    assert decision["allowed"] is allowed
    if not allowed:
        assert "QUOTA_EXCEEDED_PER_ORDER" in codes_of(decision)


# ----------------------------------------------------------------------
# 规则 6：单笔/每轮金额（限价缺失走 quote_provider，无价 fail-closed）
# ----------------------------------------------------------------------

def test_order_amount_within_and_over():
    ok = make_gate().evaluate(req(), ctx(rules={"max_order_amount": "1000"}))  # 100*10.00
    assert ok == {"allowed": True}
    reject_with(make_gate(), req(), ctx(rules={"max_order_amount": "999"}), "QUOTA_EXCEEDED_AMOUNT")


def test_order_amount_via_quote_when_no_limit_price():
    ok = make_gate().evaluate(req(limit_price=None), ctx(rules={"max_order_amount": "1000"}))
    assert ok == {"allowed": True}
    reject_with(make_gate(), req(limit_price=None), ctx(rules={"max_order_amount": "999"}), "QUOTA_EXCEEDED_AMOUNT")


@pytest.mark.parametrize(
    "quote_mode, description",
    [("none", "no-price"), ("raise", "provider-raises"), ("missing", "provider-missing")],
)
def test_amount_unpriceable_fails_closed(quote_mode, description):
    if quote_mode == "raise":
        def boom(instrument_id):
            raise RuntimeError("quote down")
        gate = make_gate(quote_provider=boom)
    elif quote_mode == "missing":
        gate = make_gate(quote_provider=None)
    else:
        gate = make_gate(quote_provider=lambda instrument_id: None)
    decision = reject_with(
        gate,
        req(limit_price=None),
        ctx(rules={"max_order_amount": "1000"}),
        "DATA_STALE",
    )
    assert "无法估值" in decision["reasons"][0]["message"] or "fail-closed" in decision["reasons"][0]["message"]


def test_round_amount_over_rejects():
    gate = make_gate(quota_checker=lambda round_key: _used(buy_amount="900"))
    reject_with(gate, req(), ctx(rules={"round_max_amount": "1000"}), "QUOTA_EXCEEDED_AMOUNT")


def test_round_amount_within_allows():
    gate = make_gate(quota_checker=lambda round_key: _used(buy_amount="900"))
    assert gate.evaluate(req(quantity=10), ctx(rules={"round_max_amount": "1000"})) == {"allowed": True}


def test_round_amount_sell_not_counted():
    gate = make_gate(quota_checker=lambda round_key: _used(buy_amount="999999"))
    assert gate.evaluate(req(side="SELL"), ctx(rules={"round_max_amount": "1000"})) == {"allowed": True}


# ----------------------------------------------------------------------
# 规则 7：轮额度（R3/R4/R5/R8 独立不抵消）
# ----------------------------------------------------------------------

@pytest.mark.parametrize(
    "cap, used_bought, quantity, allowed",
    [(100, 50, 50, True), (100, 50, 51, False), (100, 100, 1, False)],
)
def test_round_buy_qty(cap, used_bought, quantity, allowed):
    gate = make_gate(quota_checker=lambda round_key: _used(bought=used_bought, total=used_bought))
    decision = gate.evaluate(req(quantity=quantity), ctx(rules={"round_max_buy_qty": cap}))
    assert decision["allowed"] is allowed
    if not allowed:
        assert "QUOTA_EXCEEDED_ROUND_BUY" in codes_of(decision)


@pytest.mark.parametrize(
    "cap, used_sold, quantity, allowed",
    [(200, 150, 50, True), (200, 150, 51, False)],
)
def test_round_sell_qty(cap, used_sold, quantity, allowed):
    gate = make_gate(quota_checker=lambda round_key: _used(sold=used_sold, total=used_sold))
    decision = gate.evaluate(req(side="SELL", quantity=quantity), ctx(rules={"round_max_sell_qty": cap}))
    assert decision["allowed"] is allowed
    if not allowed:
        assert "QUOTA_EXCEEDED_ROUND_SELL" in codes_of(decision)


def test_round_sell_rule_not_applied_to_buy():
    gate = make_gate(quota_checker=lambda round_key: _used(sold=9999, total=9999))
    assert gate.evaluate(req(side="BUY"), ctx(rules={"round_max_sell_qty": 100})) == {"allowed": True}


def test_round_total_counts_gross_not_net():
    # 已用 50 买 + 40 卖（净 10），R5 上限 100：再买 20 -> 合计 110 > 100 拒。
    gate = make_gate(quota_checker=lambda round_key: _used(bought=50, sold=40, total=90))
    decision = reject_with(
        gate,
        req(quantity=20),
        ctx(rules={"round_max_buy_qty": 1000, "round_max_total_qty": 100}),
        "QUOTA_EXCEEDED_ROUND_TOTAL",
    )
    assert codes_of(decision) == ["QUOTA_EXCEEDED_ROUND_TOTAL"]


@pytest.mark.parametrize(
    "used_orders, cap, allowed",
    [(9, 10, True), (10, 10, False), (0, 1, True)],
)
def test_round_orders(used_orders, cap, allowed):
    gate = make_gate(quota_checker=lambda round_key: _used(orders=used_orders))
    decision = gate.evaluate(req(), ctx(rules={"round_max_orders": cap}))
    assert decision["allowed"] is allowed
    if not allowed:
        assert "QUOTA_EXCEEDED_ORDER_COUNT" in codes_of(decision)


@pytest.mark.parametrize(
    "checker, description",
    [
        (lambda round_key: None, "no-active-round"),
        (lambda round_key: {"bought_qty": 0}, "incomplete-shape"),
        ("raise", "checker-raises"),
        ("missing", "checker-missing"),
    ],
)
def test_round_quota_unavailable_fails_closed(checker, description):
    if checker == "raise":
        def checker_fn(round_key):
            raise RuntimeError("quota down")
    elif checker == "missing":
        checker_fn = None
    else:
        checker_fn = checker
    reject_with(
        make_gate(quota_checker=checker_fn),
        req(),
        ctx(rules={"round_max_total_qty": 100}),
        "DATA_STALE",
    )


def test_no_round_rules_allows_without_quota_checker():
    assert make_gate(quota_checker=None).evaluate(req(), ctx()) == {"allowed": True}


# ----------------------------------------------------------------------
# 规则 8：仓位族（R9 单只 / R10 合计 + 现金下限）
# ----------------------------------------------------------------------

@pytest.mark.parametrize(
    "lots, held, quantity, allowed",
    [(10, 500, 500, True), (10, 500, 501, False), (10, 1000, 1, False)],
)
def test_position_lots(lots, held, quantity, allowed):
    gate = make_gate(
        position_provider=lambda instrument_id: {"qty": held, "sellable": held, "market_value": str(held * 10)},
    )
    decision = gate.evaluate(req(quantity=quantity), ctx(rules={"max_position_basis": "LOTS", "max_position_lots": lots}))
    assert decision["allowed"] is allowed
    if not allowed:
        assert "POSITION_LIMIT_EXCEEDED" in codes_of(decision)


def test_position_lots_holding_unavailable_fails_closed():
    reject_with(
        make_gate(position_provider=None),
        req(),
        ctx(rules={"max_position_basis": "LOTS", "max_position_lots": 10}),
        "DATA_STALE",
    )


def test_position_pct():
    # 净值 100000，已持 40000，pct 0.5 -> 50000 上限：再买 11000 拒、9000 过。
    gate = make_gate(
        position_provider=lambda instrument_id: {"qty": 4000, "sellable": 4000, "market_value": "40000"},
    )
    rules = {"max_position_basis": "PCT", "max_position_pct": "0.5"}
    assert gate.evaluate(req(quantity=900, limit_price="10.00"), ctx(rules=rules)) == {"allowed": True}
    reject_with(gate, req(quantity=1100, limit_price="10.00"), ctx(rules=rules), "POSITION_LIMIT_EXCEEDED")


def test_position_pct_nav_unavailable_fails_closed():
    gate = make_gate(nav_provider=lambda: None)
    reject_with(
        gate,
        req(),
        ctx(rules={"max_position_basis": "PCT", "max_position_pct": "0.5"}),
        "DATA_STALE",
    )


def test_position_unknown_basis_fails_closed():
    reject_with(
        make_gate(),
        req(),
        ctx(rules={"max_position_basis": "LOTS_VALUE"}),
        "POSITION_LIMIT_EXCEEDED",
    )


@pytest.mark.parametrize(
    "pct, market_value, quantity, allowed",
    [("0.6", "50000", 900, True), ("0.6", "50000", 1100, False)],
)
def test_total_position_pct(pct, market_value, quantity, allowed):
    gate = make_gate(nav_provider=lambda: {"nav": "100000", "cash": "50000", "market_value": market_value})
    decision = gate.evaluate(req(quantity=quantity), ctx(rules={"max_total_position_pct": pct}))
    assert decision["allowed"] is allowed
    if not allowed:
        assert "POSITION_LIMIT_EXCEEDED" in codes_of(decision)


def test_total_position_pct_missing_market_value_fails_closed():
    gate = make_gate(nav_provider=lambda: {"nav": "100000", "cash": "50000"})
    reject_with(gate, req(), ctx(rules={"max_total_position_pct": "0.6"}), "DATA_STALE")


def test_total_position_pct_nav_unavailable_fails_closed():
    reject_with(
        make_gate(nav_provider=None),
        req(),
        ctx(rules={"max_total_position_pct": "0.6"}),
        "DATA_STALE",
    )


@pytest.mark.parametrize(
    "floor, cash, quantity, allowed",
    [("45000", "50000", 500, True), ("45000", "50000", 501, False)],
)
def test_min_cash_floor(floor, cash, quantity, allowed):
    gate = make_gate(nav_provider=lambda: {"nav": "100000", "cash": cash, "market_value": "50000"})
    decision = gate.evaluate(req(quantity=quantity), ctx(rules={"min_cash": floor}))
    assert decision["allowed"] is allowed
    if not allowed:
        assert "CASH_FLOOR_LIMIT" in codes_of(decision)


def test_min_cash_missing_cash_fails_closed():
    gate = make_gate(nav_provider=lambda: {"nav": "100000", "market_value": "50000"})
    reject_with(gate, req(), ctx(rules={"min_cash": "45000"}), "CASH_FLOOR_LIMIT")


def test_min_cash_nav_unavailable_fails_closed():
    reject_with(make_gate(nav_provider=None), req(), ctx(rules={"min_cash": "45000"}), "CASH_FLOOR_LIMIT")


def test_sell_skips_position_family():
    # 减仓收缩敞口：卖出不受仓位族约束（即便持量为 0 也放行，交由其他规则裁决）。
    gate = make_gate(
        position_provider=lambda instrument_id: {"qty": 0, "sellable": 0, "market_value": "0"},
        nav_provider=lambda: None,
    )
    assert gate.evaluate(req(side="SELL"), ctx(rules={"max_position_basis": "LOTS", "max_position_lots": 1, "min_cash": "999999"})) == {"allowed": True}


# ----------------------------------------------------------------------
# 规则 9-11：风控锁（R1/R2/R11/R12，规则名 + 语义别名双键）
# ----------------------------------------------------------------------

@pytest.mark.parametrize(
    "key, label",
    [
        ("R1", "净值保护"),
        ("R2", "盈利达标"),
        ("R11", "当日亏损"),
        ("R12", "最大回撤"),
        ("NET_WORTH_FLOOR", "净值保护"),
        ("PROFIT_TARGET", "盈利达标"),
        ("DAILY_MAX_LOSS", "当日亏损"),
        ("MAX_DRAWDOWN", "最大回撤"),
    ],
)
def test_lock_active_rejects_with_rule_name(key, label):
    gate = make_gate(lock_checker=lambda rule: rule == key)
    decision = reject_with(gate, req(), ctx(), "RISK_LOCK_ACTIVE")
    lock_reasons = [r for r in decision["reasons"] if r["code"] == "RISK_LOCK_ACTIVE"]
    assert len(lock_reasons) == 1
    assert label in lock_reasons[0]["message"]


def test_all_locks_inactive_allows():
    assert make_gate().evaluate(req(), ctx()) == {"allowed": True}


def test_lock_checker_raises_fails_closed():
    def boom(rule):
        raise RuntimeError("lock store down")

    decision = reject_with(make_gate(lock_checker=boom), req(), ctx(), "RISK_LOCK_ACTIVE")
    assert len([r for r in decision["reasons"] if r["code"] == "RISK_LOCK_ACTIVE"]) == 4


def test_non_boolean_lock_result_is_not_clear():
    reject_with(make_gate(lock_checker=lambda rule: None if rule == "R1" else False),
                req(), ctx(), "RISK_LOCK_ACTIVE")


def test_multiple_locks_all_reported():
    gate = make_gate(lock_checker=lambda rule: rule in ("R1", "R12"))
    decision = reject_with(gate, req(), ctx(), "RISK_LOCK_ACTIVE")
    assert len([r for r in decision["reasons"] if r["code"] == "RISK_LOCK_ACTIVE"]) == 2


# ----------------------------------------------------------------------
# 规则 12：数据时效（R14 三阈值）
# ----------------------------------------------------------------------

@pytest.mark.parametrize(
    "rule_key, kind, code",
    [
        ("max_quote_age_s", "quote", "STALE_QUOTE"),
        ("max_snapshot_age_s", "snapshot", "STALE_SNAPSHOT"),
        ("max_conclusion_age_s", "conclusion", "STALE_CONCLUSION"),
    ],
)
def test_freshness_allow_and_reject(rule_key, kind, code):
    fresh_gate = make_gate(freshness_provider=lambda k: True)
    assert fresh_gate.evaluate(req(), ctx(rules={rule_key: 30})) == {"allowed": True}

    seen = []
    gate = make_gate(freshness_provider=lambda k: seen.append(k) or (k == kind and False))
    decision = reject_with(gate, req(), ctx(rules={rule_key: 30}), code)
    assert seen == [kind]


@pytest.mark.parametrize(
    "provider, description",
    [
        (lambda k: None, "unjudgeable"),
        ("raise", "provider-raises"),
        ("missing", "provider-missing"),
        (lambda k: 0, "zero-threshold-shape"),
    ],
)
def test_freshness_fail_closed_variants(provider, description):
    if provider == "raise":
        def provider_fn(kind):
            raise RuntimeError("fresh down")
    elif provider == "missing":
        provider_fn = None
    else:
        provider_fn = provider
    gate = make_gate(freshness_provider=provider_fn)
    if description == "zero-threshold-shape":
        # 阈值 0 为非法配置：fail-closed 且不调用 provider。
        decision = reject_with(gate, req(), ctx(rules={"max_quote_age_s": 0}), "STALE_QUOTE")
    else:
        decision = reject_with(gate, req(), ctx(rules={"max_quote_age_s": 30}), "STALE_QUOTE")
    assert codes_of(decision).count("STALE_QUOTE") == 1


def test_no_freshness_rules_allows_without_provider():
    assert make_gate(freshness_provider=None).evaluate(req(), ctx()) == {"allowed": True}


# ----------------------------------------------------------------------
# 多规则同时违反：reasons 全列、顺序即评估顺序
# ----------------------------------------------------------------------

def test_multi_rule_all_reasons_reported_in_order():
    gate = make_gate(
        lock_checker=lambda rule: rule in ("R1", "R2"),
        last_order_at_provider=lambda instrument_id: NOW,
        quote_provider=lambda instrument_id: None,
        quota_checker=lambda round_key: _used(bought=500, total=500, orders=10),
    )
    context = ctx(
        mode="RESEARCH_ONLY",
        rules={
            "trading_window": {"start": "09:30", "end": "10:00"},  # NOW=10:00 -> 关闭
            "order_cooldown_seconds": 60,
            "per_order_max_qty": 50,
            "round_max_buy_qty": 100,
            "max_order_amount": "500",
        },
    )
    decision = gate.evaluate(req(quantity=100, limit_price=None), context)
    assert decision["allowed"] is False
    got = codes_of(decision)
    assert got == [
        "STRICT_RESEARCH_ONLY_ACTIVE",
        "TRADING_WINDOW_CLOSED",
        "ORDER_COOLDOWN_ACTIVE",
        "QUOTA_EXCEEDED_PER_ORDER",
        "DATA_STALE",
        "QUOTA_EXCEEDED_ROUND_BUY",
        "RISK_LOCK_ACTIVE",
        "RISK_LOCK_ACTIVE",
    ]
    assert decision["code"] == "STRICT_RESEARCH_ONLY_ACTIVE"
    # 两个锁规则各报一条 RISK_LOCK_ACTIVE：同名码合法重复，其余码各至多一条。
    for code in set(got):
        expected_count = 2 if code == "RISK_LOCK_ACTIVE" else 1
        assert got.count(code) == expected_count
    assert all(isinstance(r["message"], str) and r["message"] for r in decision["reasons"])


def test_gate_emits_only_vocabulary_codes():
    gate = make_gate(
        lock_checker=lambda rule: True,
        quota_checker=lambda round_key: None,
        quote_provider=lambda instrument_id: None,
        freshness_provider=lambda kind: False,
    )
    context = ctx(
        mode="RESEARCH_ONLY",
        rules={
            "trading_window": {"start": "09:30", "end": "09:40"},
            "order_cooldown_seconds": 60,
            "per_order_max_qty": 1,
            "round_max_buy_qty": 1,
            "round_max_total_qty": 1,
            "round_max_orders": 0,
            "max_order_amount": "1",
            "round_max_amount": "1",
            "max_position_basis": "LOTS",
            "max_position_lots": 1,
            "max_total_position_pct": "0.5",
            "min_cash": "999999",
            "max_quote_age_s": 1,
            "max_snapshot_age_s": 1,
            "max_conclusion_age_s": 1,
        },
    )
    for request in (req(), req(side="SELL", quantity=1)):
        decision = gate.evaluate(request, context)
        assert decision["allowed"] is False
        assert set(codes_of(decision)) <= VOCAB


def test_code_aliases_target_vocabulary():
    assert set(CODE_ALIASES.values()) <= VOCAB


def test_stateless_reentrant_same_instance():
    state = {"last": None}
    gate = make_gate(last_order_at_provider=lambda instrument_id: state["last"])
    rules = {"order_cooldown_seconds": 60}
    state["last"] = None
    assert gate.evaluate(req(), ctx(rules=rules)) == {"allowed": True}
    state["last"] = NOW
    assert gate.evaluate(req(), ctx(rules=rules))["allowed"] is False
    state["last"] = None
    assert gate.evaluate(req(), ctx(rules=rules)) == {"allowed": True}


def test_risk_evaluated_payload_whitelist():
    payload = risk_evaluated_payload(
        risk_policy_version=7, outcome="REJECT", codes=["A", "B"], decision_id="d1"
    )
    assert set(payload) <= {"decision_id", "order_key", "risk_policy_version", "outcome", "codes"}
    assert payload["risk_policy_version"] == 7 and payload["outcome"] == "REJECT"
    with pytest.raises(ValueError):
        risk_evaluated_payload(risk_policy_version=1, outcome="MAYBE", codes=[])


def test_max_holdings_counts_only_a_new_security_and_sells_still_pass():
    rules = {"max_holdings": {"enabled": True, "limit": 1}}
    gate = make_gate(holdings_provider=lambda: ["600000.SH"])
    assert gate.evaluate(req(instrument_id="600000.SH"), ctx(rules=rules)) == {"allowed": True}
    reject_with(gate, req(instrument_id="600001.SH"), ctx(rules=rules), "POSITION_LIMIT_EXCEEDED")

    sell_gate = make_gate(holdings_provider=None)
    assert sell_gate.evaluate(
        req(side="SELL", instrument_id="600001.SH"), ctx(rules=rules),
    ) == {"allowed": True}


@pytest.mark.parametrize("provider", [None, "raise", "malformed"])
def test_max_holdings_unknown_occupancy_fails_closed(provider):
    if provider == "raise":
        def holdings_provider():
            raise RuntimeError("ledger projection unavailable")
    elif provider == "malformed":
        holdings_provider = lambda: ["600000.SH", "600000.SH"]
    else:
        holdings_provider = None
    reject_with(
        make_gate(holdings_provider=holdings_provider), req(),
        ctx(rules={"max_holdings": {"enabled": True, "limit": 2}}), "DATA_STALE",
    )
