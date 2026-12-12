"""Opt-in local sandbox simulated trading engine (A-share, no broker / no live capital).

This module is strictly isolated from the strict verified Paper engine
(PaperApplication / Ledger / Coordinator / PaperRuntimeQualification).
It exists solely for local practice when a user explicitly enables Local Sandbox
Mode without external commercial market-data entitlements or NTP clock servers.
"""

from __future__ import annotations

import base64
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import date, datetime, time
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import json
import math
import os
from pathlib import Path
import re
import secrets
from threading import RLock
from typing import Any, Mapping
from zoneinfo import ZoneInfo

from aq_next.ashare_symbol_resolver import AshareSymbolResolver
from aq_next.execution.ashare_market_rules import board_daily_price_band
from aq_next.execution.fee_schedule import sandbox_order_fees
from aq_next.execution.lot_rules import is_exchange_traded_fund, price_tick_for, quantity_rule_for
from aq_next.persistence.ledger import LedgerError
from aq_next.sandbox_calendar import adjacent_trading_day, calendar_coverage_warning, calendar_source, next_trading_day, trading_day
from aq_next.sandbox_execution_quote import (
    PRACTICE_LABEL, SandboxExecutionLevel, SandboxExecutionQuote, exchange_session_open, execution_quote_status,
    profile_execution_quote_authorization, read_execution_quote, read_profile_execution_quote,
)


SCHEMA = "AQN-LOCAL-SANDBOX-PAPER/1"
RESEARCH_SCHEMA = "AQN-LOCAL-SANDBOX-RESEARCH/1"
CLOCK_BASIS = "LOCAL_SANDBOX_SYSTEM_CLOCK"
DEFAULT_INITIAL_CASH = Decimal("100000.00")
MIN_INITIAL_CASH = Decimal("1000.00")
MAX_INITIAL_CASH = Decimal("100000000.00")
CENT = Decimal("0.01")
_SHANGHAI = ZoneInfo("Asia/Shanghai")
_CHAT_PROJECTION = ContextVar("sandbox_chat_projection", default=False)


@contextmanager
def chat_projection():
    """Project due settlements in memory while answering a chat or preparing a card."""
    token = _CHAT_PROJECTION.set(True)
    try:
        yield
    finally:
        _CHAT_PROJECTION.reset(token)

_SAFE_ACCOUNT_RE = re.compile(r"^[A-Za-z0-9._-]{1,96}$")
_CANONICAL_SYMBOL_RE = re.compile(r"^(\d{6})\.(SH|SZ|BJ)$")
_CN_PREFIX_SYMBOL_RE = re.compile(r"^CN\.(SH|SZ|BJ)\.(\d{6})$")
_BARE_SYMBOL_RE = re.compile(r"^(\d{6})$")

_STORE_LOCKS: dict[str, RLock] = {}
_STORE_LOCKS_GUARD = RLock()


class LocalSandboxError(ValueError):
    """Structured error raised by the local sandbox simulated trading engine."""

    def __init__(self, code: str, message: str | None = None):
        super().__init__(message or code)
        self.code = code


def _lock_for(path: Path) -> RLock:
    key = os.path.normcase(os.path.abspath(str(path)))
    with _STORE_LOCKS_GUARD:
        lock = _STORE_LOCKS.get(key)
        if lock is None:
            lock = RLock()
            _STORE_LOCKS[key] = lock
        return lock


def _now_iso() -> str:
    return datetime.now(_SHANGHAI).isoformat()


def _today_str() -> str:
    return datetime.now(_SHANGHAI).date().isoformat()


def _q2(value: Decimal) -> Decimal:
    return value.quantize(CENT, rounding=ROUND_HALF_UP)


def _money_str(value: Decimal) -> str:
    return f"{_q2(value):.2f}"


def _parse_decimal(raw: Any, *, code: str, min_value: Decimal | None = None, max_value: Decimal | None = None) -> Decimal:
    if raw is None or isinstance(raw, bool):
        raise LocalSandboxError(code)
    text = str(raw).strip()
    if not text:
        raise LocalSandboxError(code)
    try:
        value = Decimal(text)
    except InvalidOperation as exc:
        raise LocalSandboxError(code) from exc
    if not value.is_finite():
        raise LocalSandboxError(code)
    if min_value is not None and value < min_value:
        raise LocalSandboxError(code)
    if max_value is not None and value > max_value:
        raise LocalSandboxError(code)
    return value


def normalize_ashare_symbol(raw: Any) -> str:
    """Normalize A-share ticker formats (002023.SZ / CN.SZ.002023 / 002023) to XXXXXX.(SH|SZ|BJ)."""
    if not isinstance(raw, str):
        raise LocalSandboxError("SANDBOX_SYMBOL_INVALID")
    text = raw.strip().upper()
    m = _CANONICAL_SYMBOL_RE.fullmatch(text)
    if m:
        return f"{m.group(1)}.{m.group(2)}"
    m = _CN_PREFIX_SYMBOL_RE.fullmatch(text)
    if m:
        return f"{m.group(2)}.{m.group(1)}"
    m = _BARE_SYMBOL_RE.fullmatch(text)
    if m:
        code = m.group(1)
        if code.startswith(("60", "68", "90", "51", "56", "58")):
            return f"{code}.SH"
        if code.startswith(("00", "30", "20", "159")):
            return f"{code}.SZ"
        if code.startswith(("4", "8", "92")):
            return f"{code}.BJ"
    raise LocalSandboxError("SANDBOX_SYMBOL_INVALID")


def estimate_ashare_fees(
    side: str, notional: Decimal, *, symbol: str | None = None, target_date: str | None = None,
) -> dict[str, Decimal]:
    return sandbox_order_fees(side, notional, symbol=symbol, target_date=target_date)


def _price_str(value: Decimal, symbol: str) -> str:
    return format(value.quantize(price_tick_for(symbol), rounding=ROUND_HALF_UP), "f")


@dataclass(frozen=True)
class _MatchPlan:
    legs: tuple[tuple[str, SandboxExecutionLevel, int], ...]

    @property
    def quantity(self) -> int:
        return sum(quantity for _, _, quantity in self.legs)

    @property
    def gross(self) -> Decimal:
        return sum((level.price * quantity for _, level, quantity in self.legs), Decimal(0))

    @property
    def price(self) -> Decimal:
        return self.gross / self.quantity


def _remaining(order: Mapping[str, Any]) -> int:
    return order["quantity"] - order.get("filled_quantity", 0)


def project_sandbox_order(order: Mapping[str, Any]) -> dict[str, Any]:
    display_state = order["state"]
    if display_state == "PENDING" and order.get("filled_quantity", 0) > 0:
        display_state = "PARTIAL_FILLED"
    return {"remaining_quantity": _remaining(order), **order, "display_state": display_state,
            "external_order_id": None, "transport_status": "ACKNOWLEDGED"}


def _fees_dict(fees: Mapping[str, Decimal]) -> dict[str, str]:
    return {key: _money_str(value) for key, value in fees.items()}


def _buy_reserve(
    limit: Decimal, quantity: int, filled_gross: Decimal = Decimal("0"),
    *, symbol: str | None = None, target_date: str | None = None,
) -> Decimal:
    prior_notional = _q2(filled_gross)
    total_notional = _q2(filled_gross + limit * quantity)
    incremental_fees = (
        estimate_ashare_fees("BUY", total_notional, symbol=symbol, target_date=target_date)["total"]
        - estimate_ashare_fees("BUY", prior_notional, symbol=symbol, target_date=target_date)["total"]
    )
    return total_notional - prior_notional + incremental_fees


def _rule_commitments(state):
    """Settled costs and open commitments, from the complete account ledger."""
    totals = {}
    orders = {row["order_id"]: row for row in state["orders"]}
    for fill in state["fills"]:
        rule_id = (orders[fill["order_id"]].get("price_rule") or {}).get("rule_id")
        if rule_id:
            cost = Decimal(fill["notional"]) + Decimal(fill["fees"]["total"])
            totals[rule_id] = totals.get(rule_id, Decimal("0")) + cost
    for order in orders.values():
        rule_id = (order.get("price_rule") or {}).get("rule_id")
        if rule_id and order["state"] == "PENDING":
            reserved = Decimal(order["reserved_cash"]) if order["side"] == "BUY" else _q2(
                Decimal(order["limit_price"]) * _remaining(order)
            )
            totals[rule_id] = totals.get(rule_id, Decimal("0")) + reserved
    return totals


def _market_now(now_dt: datetime | None = None) -> datetime:
    # The server's clock is the default; the explicit clock is for internal patrol/replay.
    moment = now_dt or datetime.fromisoformat(_now_iso())
    return moment.replace(tzinfo=_SHANGHAI) if moment.utcoffset() is None else moment.astimezone(_SHANGHAI)


def _required_money(raw: Any, *, nonnegative: bool = True) -> Decimal:
    if not isinstance(raw, (str, int, float)) or isinstance(raw, bool):
        raise ValueError("invalid ledger amount")
    value = Decimal(str(raw))
    if not value.is_finite() or (nonnegative and value < 0):
        raise ValueError("invalid ledger amount")
    return value


def _required_int(raw: Any, *, minimum: int = 0) -> int:
    if type(raw) is not int or raw < minimum:
        raise ValueError("invalid ledger quantity")
    return raw


def _safe_account_key(account_id: str | None) -> str:
    if isinstance(account_id, str) and _SAFE_ACCOUNT_RE.fullmatch(account_id.strip()):
        return account_id.strip()
    return "sandbox-default"


class LocalSandboxStore:
    """Per-account atomic JSON store for local sandbox simulated paper trading."""

    def __init__(self, profile_root: str | Path, account_id: str | None = None, *, default_initial_cash: Any = None):
        self.profile_root = Path(profile_root)
        self.account_id = _safe_account_key(account_id)
        self.storage_dir = self.profile_root / "local-sandbox-paper"
        self.path = self.storage_dir / f"{self.account_id}.json"
        self._lock = _lock_for(self.path)
        self._symbol_resolver = AshareSymbolResolver(self.profile_root, allow_network=False)
        self._default_initial_cash = self._resolve_default_cash(default_initial_cash)

    @staticmethod
    def _resolve_default_cash(raw: Any) -> Decimal:
        try:
            return _q2(_parse_decimal(raw, code="SANDBOX_INITIAL_CASH_INVALID", min_value=MIN_INITIAL_CASH, max_value=MAX_INITIAL_CASH))
        except LocalSandboxError:
            return DEFAULT_INITIAL_CASH

    def _default_state(self, *, status: str = "DISABLED", initial_cash: Decimal | None = None, t_plus_one: bool = True) -> dict[str, Any]:
        cash = _q2(initial_cash if initial_cash is not None else self._default_initial_cash)
        today = _today_str()
        now = _now_iso()
        return {
            "schema": SCHEMA,
            "account_id": self.account_id,
            "ledger_generation": 1,
            "status": status,
            "t_plus_one": bool(t_plus_one),
            "sandbox_day": today,
            "day_offset": 0,
            "version": 1,
            "initial_cash": _money_str(cash),
            "net_cash_flows": "0.00",
            "cash": _money_str(cash),
            "reserved_cash": "0.00",
            "realized_pnl": "0.00",
            "total_fees": "0.00",
            "positions": {},
            "orders": [],
            "fills": [],
            "events": [
                {"at": now, "kind": "INITIALIZED", "summary": f"初始化本地沙盒模拟账户，起始资金 ¥{_money_str(cash)}"}
            ],
            "command_receipts": {},
            "close_command_receipts": {},
            "order_command_index": {},
            "execution_observations": {},
            "last_research": None,
            "updated_at": now,
        }

    def _load_unlocked(self) -> dict[str, Any] | None:
        try:
            raw = self.path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise LocalSandboxError(
                "SANDBOX_LEDGER_RECOVERY_REQUIRED",
                f"无法读取本地沙盒账本。请保留原文件，检查访问权限或从已核验的备份恢复：{exc}",
            ) from exc
        except UnicodeError as exc:
            raise self._ledger_corrupt(exc) from exc
        try:
            data = json.loads(raw)
            self._validate_loaded_ledger(data)
        except (ValueError, KeyError, TypeError, InvalidOperation) as exc:
            raise self._ledger_corrupt(exc) from exc
        return data

    @staticmethod
    def _ledger_corrupt(exc: Exception) -> LocalSandboxError:
        return LocalSandboxError(
            "SANDBOX_LEDGER_RECOVERY_REQUIRED",
            f"本地沙盒账本损坏。请保留原文件并从已核验的备份恢复后重试：{exc}",
        )

    def _validate_loaded_ledger(self, data: Any) -> None:
        if not isinstance(data, dict) or data.get("schema") != SCHEMA or data.get("account_id") != self.account_id:
            raise ValueError("invalid ledger schema or account")
        if data.get("status") not in {"ACTIVE", "PAUSED", "DISABLED"}:
            raise ValueError("invalid ledger status")
        date.fromisoformat(data["sandbox_day"])
        _required_int(data["version"], minimum=1)
        _required_int(data.get("ledger_generation", 1), minimum=1)
        _required_int(data.get("day_offset", 0))
        for name in ("initial_cash", "cash", "reserved_cash", "total_fees"):
            _required_money(data[name])
        for name in ("net_cash_flows", "realized_pnl"):
            _required_money(data.get(name, "0.00"), nonnegative=False)
        for name in ("positions", "command_receipts", "close_command_receipts",
                     "cash_adjustment_receipts", "order_command_index", "execution_observations"):
            rows = data["positions"] if name == "positions" else data.get(name, {})
            if not isinstance(rows, dict) or any(not isinstance(row, dict) for row in rows.values()):
                raise ValueError(f"invalid {name} map")
        for name in ("orders", "fills", "events"):
            if not isinstance(data[name], list) or any(not isinstance(row, dict) for row in data[name]):
                raise ValueError(f"invalid {name} list")

        turnover_flags = data.get("t_plus_zero_symbols", {})
        if not isinstance(turnover_flags, dict) or any(
            not is_exchange_traded_fund(symbol) or type(enabled) is not bool
            for symbol, enabled in turnover_flags.items()
        ):
            raise ValueError("invalid ETF turnover flags")

        order_ids = set()
        pending_sell: dict[str, int] = {}
        frozen_cash = Decimal("0")
        for order in data["orders"]:
            order_id = order["order_id"]
            symbol = order["symbol"]
            if not isinstance(order_id, str) or not order_id or order_id in order_ids:
                raise ValueError("invalid or duplicate order id")
            if normalize_ashare_symbol(symbol) != symbol or order["side"] not in {"BUY", "SELL"}:
                raise ValueError("invalid stored order")
            if order["state"] not in {"PENDING", "FILLED", "CANCELLED", "PARTIAL_CANCELLED", "EXPIRED"}:
                raise ValueError("invalid stored order status")
            _required_int(order["quantity"], minimum=1)
            _required_int(order["filled_quantity"])
            remaining = _remaining(order)
            if remaining < 0 or (remaining == 0) != (order["state"] == "FILLED"):
                raise ValueError("invalid stored order quantity")
            if _required_money(order["limit_price"]) <= 0:
                raise ValueError("invalid stored limit")
            date.fromisoformat(order["sandbox_day"])
            if not isinstance(order.get("created_at"), str):
                raise ValueError("invalid order acceptance time")
            datetime.fromisoformat(order["created_at"])
            if order.get("target_trade_date") is not None:
                date.fromisoformat(order["target_trade_date"])
            order_ids.add(order_id)
            if order["state"] == "PENDING":
                if order["side"] == "BUY":
                    frozen_cash += _required_money(order["reserved_cash"])
                else:
                    pending_sell[symbol] = pending_sell.get(symbol, 0) + remaining

        if frozen_cash != _required_money(data["reserved_cash"]):
            raise ValueError("cash reservations do not match pending orders")
        for symbol, pos in data["positions"].items():
            if normalize_ashare_symbol(symbol) != symbol:
                raise ValueError("invalid stored position")
            quantity = _required_int(pos["quantity"], minimum=1)
            available = _required_int(pos["available_quantity"])
            reserved = _required_int(pos.get("reserved_quantity", 0))
            if available + reserved > quantity or reserved != pending_sell.pop(symbol, 0):
                raise ValueError("share reservations do not match pending orders")
            _required_money(pos["avg_cost"])
            for name in ("last_price", "cost_basis"):
                if pos.get(name) is not None:
                    _required_money(pos[name])
        if pending_sell:
            raise ValueError("pending sell order lacks a position")

        fill_ids = set()
        filled_quantities: dict[str, int] = {}
        decision_orders = {r["order_id"]: (r["trusted_decision_ref"], r["symbol"], r["side"])
                           for r in data["orders"] if r.get("trusted_decision_ref")}
        for fill in data["fills"]:
            fill_id, order_id = fill["fill_id"], fill["order_id"]
            if not isinstance(fill_id, str) or not fill_id or fill_id in fill_ids or order_id not in order_ids:
                raise ValueError("invalid stored fill identity")
            if fill.get("trusted_decision_ref") or order_id in decision_orders:
                if decision_orders.get(order_id) != (fill.get("trusted_decision_ref"), fill["symbol"], fill["side"]):
                    raise ValueError("fill decision binding differs from order")
            fill_ids.add(fill_id)
            filled_quantities[order_id] = filled_quantities.get(order_id, 0) + _required_int(fill["quantity"], minimum=1)
            _required_money(fill["notional"])
            _required_money(fill["fees"]["total"])
        if any(row["filled_quantity"] != filled_quantities.get(row["order_id"], 0) for row in data["orders"]):
            raise ValueError("fill quantities do not match orders")
        for name in ("command_receipts", "close_command_receipts"):
            for entry in data.get(name, {}).values():
                if entry["order"]["order_id"] not in order_ids:
                    raise ValueError("invalid legacy order command")
        for entry in data.get("cash_adjustment_receipts", {}).values():
            if entry["action"] not in {"deposit", "withdraw", "set_available"}:
                raise ValueError("invalid cash adjustment command")
            _required_money(entry["amount"])
        for entry in data.get("execution_observations", {}).values():
            if _required_int(entry["consumed"]) > _required_int(entry["available_quantity"], minimum=1):
                raise ValueError("execution observation consumed beyond available quantity")
            _required_money(entry["price"])
            datetime.fromisoformat(entry["as_of"])
        for entry in data.get("order_command_index", {}).values():
            if entry["order_id"] not in order_ids or not isinstance(entry["terms"], dict):
                raise ValueError("invalid stored order command")

    def _save_unlocked(self, state: dict[str, Any]) -> None:
        from aq_next.sandbox_analytics import record_nav

        record_nav(state)
        self.storage_dir.mkdir(parents=True, exist_ok=True)
        state["updated_at"] = _now_iso()
        tmp_path = self.storage_dir / f".{self.account_id}.{secrets.token_hex(6)}.tmp"
        encoded = (json.dumps(state, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
        try:
            with tmp_path.open("wb") as handle:
                handle.write(encoded)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, self.path)
        finally:
            if tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass

    def _append_event(self, state: dict[str, Any], kind: str, summary: str, **details: Any) -> None:
        events = state.setdefault("events", [])
        events.append({"at": _now_iso(), "kind": kind, "summary": summary, **details})
        if len(events) > 200:
            del events[:-200]

    def _project(self, state: dict[str, Any] | None, *, now_dt: datetime | None = None) -> dict[str, Any]:
        day = _market_now(now_dt).date()
        calendar = {"calendar_source": calendar_source(day, self.profile_root),
                    "calendar_coverage_warning": calendar_coverage_warning(day, self.profile_root)}
        status = str(state["status"]) if state is not None else "DISABLED"
        mode = {"account_mode": "PAPER", "ledger_authority": "LOCAL_SANDBOX", "broker_locked": True,
                "pause_semantics": {"ACTIVE": "RUNNING", "PAUSED": "PAUSED_KEEP_OPEN_ORDERS"}.get(status, status)}
        if state is None:
            initial = self._default_initial_cash
            return {
                **calendar,
                **mode,
                "schema": SCHEMA,
                "account_id": self.account_id,
                "enabled": False,
                "active": False,
                "status": "DISABLED",
                "sandbox_only": True,
                "strict_paper_untouched": True,
                "broker_enabled": False,
                "live_enabled": False,
                "clock_basis": CLOCK_BASIS,
                "t_plus_one": True,
                "sandbox_day": _today_str(),
                "day_offset": 0,
                "version": 0,
                "initial_cash": _money_str(initial),
                "net_cash_flows": "0.00",
                "contributed_capital": _money_str(initial),
                "available_cash": _money_str(initial),
                "reserved_cash": "0.00",
                "market_value": "0.00",
                "total_equity": _money_str(initial),
                "realized_pnl": "0.00",
                "unrealized_pnl": "0.00",
                "cumulative_pnl": "0.00",
                "total_fees": "0.00",
                "position_count": 0,
                "pending_order_count": 0,
                "pending_order_symbols": [],
                "positions": [],
                "orders": [],
                "fills": [],
                "events": [],
                "last_research": None,
                "updated_at": None,
            }

        initial_cash = Decimal(state["initial_cash"])
        net_cash_flows = Decimal(state.get("net_cash_flows", "0.00"))
        contributed_capital = initial_cash + net_cash_flows
        cash = Decimal(state["cash"])
        reserved_cash = Decimal(state.get("reserved_cash", "0.00"))
        realized_pnl = Decimal(state.get("realized_pnl", "0.00"))
        total_fees = Decimal(state.get("total_fees", "0.00"))

        positions_out: list[dict[str, Any]] = []
        total_market_value = Decimal("0.00")
        total_unrealized_pnl = Decimal("0.00")
        orders = state.get("orders", [])
        order_names = {row["symbol"]: row["name"] for row in orders
                       if row.get("name") and row["name"] != row["symbol"]}

        for symbol in sorted(state.get("positions", {})):
            pos = state["positions"][symbol]
            qty = int(pos.get("quantity", 0))
            if qty <= 0:
                continue
            avail = int(pos.get("available_quantity", 0))
            reserved_qty = int(pos.get("reserved_quantity", 0))
            avg_cost = Decimal(pos["avg_cost"])
            last_price = Decimal(pos.get("last_price") or pos["avg_cost"])
            mv = _q2(last_price * qty)
            cost_basis = _q2(Decimal(pos["cost_basis"])) if pos.get("cost_basis") is not None else _q2(avg_cost * qty)
            upnl = _q2(mv - cost_basis)
            pnl_pct = _q2((upnl / cost_basis) * Decimal("100")) if cost_basis > 0 else Decimal("0.00")
            total_market_value += mv
            total_unrealized_pnl += upnl
            positions_out.append({
                "symbol": symbol,
                "name": pos.get("name") or order_names.get(symbol) or self._symbol_resolver.lookup_name(symbol),
                "quantity": qty,
                "available_quantity": avail,
                "reserved_quantity": reserved_qty,
                "t1_locked_quantity": max(0, qty - avail - reserved_qty),
                "avg_cost": _money_str(avg_cost),
                "last_price": _money_str(last_price),
                "market_value": _money_str(mv),
                "unrealized_pnl": _money_str(upnl),
                "unrealized_pnl_pct": _money_str(pnl_pct),
                "acquired_day": pos.get("acquired_day"),
                "quote_source": pos.get("quote_source", "USER_LIMIT_PRICE"),
            })

        total_equity = _q2(cash + reserved_cash + total_market_value)
        cumulative_pnl = _q2(total_equity - contributed_capital)
        pending_count = sum(1 for row in orders if row.get("state") == "PENDING")
        return {
            **calendar,
            **mode,
            "schema": SCHEMA,
            "account_id": state.get("account_id", self.account_id),
            "ledger_generation": state.get("ledger_generation", 1),
            "generation_reset_day": state.get("generation_reset_day"),
            "enabled": status in {"ACTIVE", "PAUSED"},
            "active": status == "ACTIVE",
            "status": status,
            "sandbox_only": True,
            "strict_paper_untouched": True,
            "broker_enabled": False,
            "live_enabled": False,
            "clock_basis": CLOCK_BASIS,
            "t_plus_one": bool(state.get("t_plus_one", True)),
            "sandbox_day": state.get("sandbox_day", _today_str()),
            "day_offset": int(state.get("day_offset", 0)),
            "version": int(state.get("version", 1)),
            "initial_cash": _money_str(initial_cash),
            "net_cash_flows": _money_str(net_cash_flows),
            "contributed_capital": _money_str(contributed_capital),
            "available_cash": _money_str(cash),
            "reserved_cash": _money_str(reserved_cash),
            "market_value": _money_str(total_market_value),
            "total_equity": _money_str(total_equity),
            "realized_pnl": _money_str(realized_pnl),
            "unrealized_pnl": _money_str(total_unrealized_pnl),
            "cumulative_pnl": _money_str(cumulative_pnl),
            "total_fees": _money_str(total_fees),
            "fill_count": len(state["fills"]),
            "corporate_action_ids": sorted(state.get("corporate_actions", {})),
            "cash_adjustment_ids": sorted(state.get("cash_adjustment_receipts", {})),
            "position_count": len(positions_out),
            "pending_order_count": pending_count,
            "pending_order_symbols": list(dict.fromkeys(row["symbol"] for row in orders if row["state"] == "PENDING")),
            "positions": positions_out,
            "orders": [project_sandbox_order(order) for order in orders[-100:]],
            "price_rule_commitments": {key: _money_str(value) for key, value in _rule_commitments(state).items()},
            "fills": list(state.get("fills", []))[-100:],
            "events": list(state.get("events", []))[-40:],
            "last_research": state.get("last_research"),
            "updated_at": state.get("updated_at"),
        }

    def status(self, *, now_dt: datetime | None = None) -> dict[str, Any]:
        with self._lock:
            state = self._load_unlocked()
            moment = _market_now(now_dt)
            self._refresh_unlocked(state, moment)
            return self._project(state, now_dt=moment)

    def pending_order_symbols(self, *, now_dt: datetime | None = None) -> list[str]:
        return self.status(now_dt=now_dt)["pending_order_symbols"]

    def fills_since(self, last_fill_id: str | None) -> list[dict[str, Any]]:
        """Return ledger-order fills after a bridge cursor, regardless of UI pagination."""
        with self._lock:
            state = self._load_unlocked()
            fills = state["fills"] if state else []
            if last_fill_id is not None:
                for index in range(len(fills) - 1, -1, -1):
                    if fills[index]["fill_id"] == last_fill_id:
                        return fills[index + 1:]
            return fills

    def attribution_snapshot(self, moment):
        """Read the full fill journal and marks at one ledger revision."""
        with self._lock:
            ledger = self._load_unlocked()
            self._refresh_unlocked(ledger, moment)
            snapshot = self._project(ledger, now_dt=moment)
            ledger = ledger or {}
            return snapshot, ledger.get("fills", []), ledger.get("corporate_actions", {}), ledger.get("cash_adjustment_receipts", {})

    def pending_orders(self) -> list[dict[str, Any]]:
        with self._lock:
            state = self._load_unlocked()
            self._refresh_unlocked(state, _market_now())
            return [order for order in state["orders"] if order["state"] == "PENDING"] if state else []

    def history_page(
        self, *, kind: str, limit: int = 30, cursor: str | None = None,
        symbol: str | None = None, side: str | None = None,
    ) -> dict[str, Any]:
        """Read a keyset page of full sandbox order or fill history."""
        if not isinstance(kind, str) or kind not in {"orders", "fills"}:
            raise LocalSandboxError("SANDBOX_HISTORY_KIND_INVALID")
        if type(limit) is not int or not 1 <= limit <= 100:
            raise LocalSandboxError("SANDBOX_HISTORY_LIMIT_INVALID")
        if symbol is not None and not isinstance(symbol, str):
            raise LocalSandboxError("SANDBOX_HISTORY_SYMBOL_INVALID")
        normalized_symbol = normalize_ashare_symbol(symbol) if symbol else None
        normalized_side = str(side or "").upper() or None
        if normalized_side not in {None, "BUY", "SELL"}:
            raise LocalSandboxError("SANDBOX_HISTORY_SIDE_INVALID")

        cursor_data = None
        if cursor is not None:
            try:
                token = str(cursor)
                if len(token) > 4096:
                    raise ValueError("cursor too large")
                padded = token + "=" * (-len(token) % 4)
                cursor_data = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")))
            except (ValueError, UnicodeError, json.JSONDecodeError):
                raise LocalSandboxError("SANDBOX_HISTORY_CURSOR_INVALID") from None
            if (not isinstance(cursor_data, dict)
                    or cursor_data.get("schema") != "AQN-SANDBOX-HISTORY-CURSOR/1"
                    or cursor_data.get("account_id") != self.account_id
                    or cursor_data.get("kind") != kind
                    or cursor_data.get("symbol") != normalized_symbol
                    or cursor_data.get("side") != normalized_side
                    or cursor_data.get("direction") not in {"OLDER", "NEWER"}
                    or not isinstance(cursor_data.get("anchor"), list)
                    or len(cursor_data["anchor"]) != 2
                    or not isinstance(cursor_data["anchor"][0], (int, float))
                    or not math.isfinite(cursor_data["anchor"][0])
                    or not isinstance(cursor_data["anchor"][1], str)):
                raise LocalSandboxError("SANDBOX_HISTORY_CURSOR_INVALID")

        with self._lock:
            state = self._load_unlocked()
            self._refresh_unlocked(state, _market_now())
            records = list((state or {}).get(kind, []))
        rows = []
        for record in records:
            if not isinstance(record, dict):
                continue
            if normalized_symbol and record.get("symbol") != normalized_symbol:
                continue
            if normalized_side and str(record.get("side") or "").upper() != normalized_side:
                continue
            stamp = record.get("filled_at") if kind == "fills" else (record.get("filled_at") or record.get("created_at"))
            identifier = record.get("fill_id") if kind == "fills" else record.get("order_id")
            if not isinstance(stamp, str) or not isinstance(identifier, str):
                continue
            try:
                epoch = datetime.fromisoformat(stamp).timestamp()
            except ValueError:
                continue
            rows.append(((epoch, identifier), record))
        rows.sort(key=lambda item: item[0], reverse=True)
        total_count = len(rows)
        direction = cursor_data.get("direction") if cursor_data else "LATEST"
        anchor = tuple(cursor_data["anchor"]) if cursor_data else None
        if direction == "OLDER":
            candidates = [item for item in rows if item[0] < anchor]
        elif direction == "NEWER":
            candidates = [item for item in rows if item[0] > anchor]
        else:
            candidates = rows
        page = candidates[:limit]
        page_keys = [item[0] for item in page]

        def make_cursor(anchor_key, cursor_direction):
            value = {
                "schema": "AQN-SANDBOX-HISTORY-CURSOR/1", "account_id": self.account_id,
                "kind": kind, "limit": limit, "symbol": normalized_symbol, "side": normalized_side,
                "direction": cursor_direction, "anchor": [anchor_key[0], anchor_key[1]],
            }
            raw = json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode("utf-8")
            return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")

        has_older = bool(page_keys and any(item[0] < page_keys[-1] for item in rows))
        has_newer = bool(page_keys and any(item[0] > page_keys[0] for item in rows))
        return {
            "kind": kind, "items": [dict(item[1]) for item in page],
            "limit": limit, "total_count": total_count,
            "has_older": has_older, "has_newer": has_newer,
            "older_cursor": make_cursor(page_keys[-1], "OLDER") if has_older else None,
            "newer_cursor": make_cursor(page_keys[0], "NEWER") if has_newer else None,
            "filters": {"symbol": normalized_symbol, "side": normalized_side},
            "account_id": self.account_id,
            "read_only": True,
        }

    def adjust_cash(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        action = payload.get("action")
        labels = {"deposit": "追加资金", "withdraw": "提取资金", "set_available": "调整可用资金"}
        if not isinstance(action, str) or action not in labels:
            raise LocalSandboxError("SANDBOX_CASH_ACTION_INVALID", "请选择追加、提取或调整可用资金。")
        command_key = payload.get("command_key")
        if not isinstance(command_key, str) or not command_key.strip() or len(command_key.strip()) > 128:
            raise LocalSandboxError("SANDBOX_CASH_COMMAND_KEY_INVALID", "资金调整需要有效的操作编号。")
        command_key = command_key.strip()
        amount_code = "SANDBOX_CASH_AMOUNT_INVALID"
        amount = _parse_decimal(
            payload.get("amount"), code=amount_code,
            min_value=Decimal("0.00") if action == "set_available" else CENT, max_value=MAX_INITIAL_CASH,
        )
        if amount != _q2(amount):
            raise LocalSandboxError(amount_code, "资金金额精确到分。")
        amount_text = _money_str(abs(amount))

        with self._lock:
            state = self._load_unlocked()
            if state is None or state.get("status") not in {"ACTIVE", "PAUSED"}:
                raise LocalSandboxError("SANDBOX_NOT_ENABLED", "请先开启本地沙盒模拟模式。")
            self._refresh_unlocked(state, _market_now())
            receipts = state.setdefault("cash_adjustment_receipts", {})
            receipt = receipts.get(command_key)
            if receipt is not None:
                if receipt["action"] != action or receipt["amount"] != amount_text:
                    raise LocalSandboxError("SANDBOX_CASH_COMMAND_CONFLICT", "该操作编号已用于另一笔资金调整。")
                return {"status": "ADJUSTED", "adjustment": receipt, "sandbox": self._project(state), "replayed": True}

            available = Decimal(state["cash"])
            if action == "set_available":
                delta = amount - available
            elif action == "deposit":
                delta = amount
            else:
                delta = -amount
            if available + delta < 0:
                raise LocalSandboxError("SANDBOX_INSUFFICIENT_CASH", "可用资金不足，挂单冻结资金不能提取。")
            from aq_next.sandbox_analytics import rebase_cash_flow

            rebase_cash_flow(state, delta)
            state["cash"] = _money_str(available + delta)
            state["net_cash_flows"] = _money_str(Decimal(state.get("net_cash_flows", "0.00")) + delta)
            state["version"] = int(state.get("version", 1)) + 1
            receipt = {"command_key": command_key, "action": action, "amount": amount_text,
                       "delta": _money_str(delta), "available_cash": state["cash"], "sandbox_day": state["sandbox_day"]}
            receipts[command_key] = receipt
            self._append_event(
                state, "CASH_ADJUSTED",
                f"{labels[action]}，资金变动 ¥{receipt['delta']}，可用资金 ¥{state['cash']}",
                **receipt,
            )
            self._save_unlocked(state)
            return {"status": "ADJUSTED", "adjustment": receipt, "sandbox": self._project(state), "replayed": False}

    def enable(self, *, initial_cash: Any = None, t_plus_one: bool | None = None) -> dict[str, Any]:
        with self._lock:
            state = self._load_unlocked()
            if state is None:
                seed = (
                    _q2(_parse_decimal(initial_cash, code="SANDBOX_INITIAL_CASH_INVALID", min_value=MIN_INITIAL_CASH, max_value=MAX_INITIAL_CASH))
                    if initial_cash is not None
                    else self._default_initial_cash
                )
                state = self._default_state(status="ACTIVE", initial_cash=seed, t_plus_one=True if t_plus_one is None else bool(t_plus_one))
                self._append_event(state, "ENABLED", "已开启并启动本地沙盒模拟模式（无券商/无实盘连接）")
            else:
                if t_plus_one is not None:
                    state["t_plus_one"] = bool(t_plus_one)
                if state.get("status") != "ACTIVE":
                    state["status"] = "ACTIVE"
                    state["version"] = int(state.get("version", 1)) + 1
                    self._append_event(state, "ENABLED", "已恢复并启动本地沙盒模拟模式")
            self._save_unlocked(state)
            return self._project(state)

    def pause(self) -> dict[str, Any]:
        with self._lock:
            state = self._load_unlocked()
            if state is None or state.get("status") == "DISABLED":
                raise LocalSandboxError("SANDBOX_NOT_ENABLED")
            if state.get("status") != "PAUSED":
                state["status"] = "PAUSED"
                state["version"] = int(state.get("version", 1)) + 1
                self._append_event(state, "PAUSED", "已暂停本地沙盒模拟下单（现有持仓与挂单保留）")
                self._save_unlocked(state)
            return self._project(state)

    def resume(self) -> dict[str, Any]:
        with self._lock:
            state = self._load_unlocked()
            if state is None or state.get("status") == "DISABLED":
                return self.enable()
            if state.get("status") != "ACTIVE":
                state["status"] = "ACTIVE"
                state["version"] = int(state.get("version", 1)) + 1
                self._append_event(state, "RESUMED", "已恢复本地沙盒模拟运行")
                self._save_unlocked(state)
            return self._project(state)

    def disable(self) -> dict[str, Any]:
        with self._lock:
            state = self._load_unlocked()
            if state is None:
                return self._project(None)
            if state.get("status") != "DISABLED":
                state["status"] = "DISABLED"
                state["version"] = int(state.get("version", 1)) + 1
                self._append_event(state, "DISABLED", "已退出本地沙盒模拟模式，返回严格模式视角（沙盒记录保留）")
                self._save_unlocked(state)
            return self._project(state)

    def reset(self, *, initial_cash: Any = None, t_plus_one: bool | None = None) -> dict[str, Any]:
        with self._lock:
            existing = self._load_unlocked()
            if initial_cash is not None:
                seed = _q2(_parse_decimal(initial_cash, code="SANDBOX_INITIAL_CASH_INVALID", min_value=MIN_INITIAL_CASH, max_value=MAX_INITIAL_CASH))
            elif existing is not None:
                seed = Decimal(existing["initial_cash"])
            else:
                seed = self._default_initial_cash
            keep_t1 = bool(existing.get("t_plus_one", True)) if (t_plus_one is None and existing is not None) else (True if t_plus_one is None else bool(t_plus_one))
            state = self._default_state(status="ACTIVE", initial_cash=seed, t_plus_one=keep_t1)
            if existing is not None:
                state["version"] = int(existing.get("version", 1)) + 1
                state["ledger_generation"] = existing.get("ledger_generation", 1) + 1
                if existing["sandbox_day"] == state["sandbox_day"]:
                    state["generation_reset_day"] = state["sandbox_day"]
            self._append_event(state, "RESET", f"已重置本地沙盒模拟账户，资金恢复为 ¥{_money_str(seed)}")
            self._save_unlocked(state)
            return self._project(state)

    def _target_trade_date(self, moment: datetime, sandbox_day: date) -> date | None:
        today = moment.date()
        from_day = max(today, sandbox_day)
        trading = trading_day(from_day, self.profile_root)
        if trading is None:
            return None
        if trading and (from_day > today or moment.time() < time(15)):
            return from_day
        return next_trading_day(from_day, self.profile_root)

    def _release_remainder(self, state: dict[str, Any], order: dict[str, Any], moment: datetime, *, status: str) -> None:
        if order["side"] == "BUY":
            reserve = Decimal(order["reserved_cash"])
            state["reserved_cash"] = _money_str(Decimal(state["reserved_cash"]) - reserve)
            state["cash"] = _money_str(Decimal(state["cash"]) + reserve)
            order["reserved_cash"] = "0.00"
        else:
            pos = state["positions"][order["symbol"]]
            qty = _remaining(order)
            pos["reserved_quantity"] -= qty
            pos["available_quantity"] += qty
        order["state"] = status
        order["pending_reason"] = None
        order["remaining_quantity"] = _remaining(order)
        when_key = "expired_at" if status == "EXPIRED" else "cancelled_at"
        order[when_key] = moment.isoformat(timespec="seconds")

    def _expire_day_orders(
        self, state: dict[str, Any], moment: datetime, *, advance_to: date | None = None,
        closing_quote: SandboxExecutionQuote | None = None,
    ) -> bool:
        changed = False
        in_closing_window = time(15) <= moment.time() < time(15, 1)
        authorized_bridge = in_closing_window and profile_execution_quote_authorization(self.profile_root) is not None
        closing_symbol = None
        if in_closing_window and isinstance(closing_quote, SandboxExecutionQuote) and closing_quote.session == "CLOSING_AUCTION":
            if execution_quote_status(closing_quote, symbol=closing_quote.symbol, now=moment,
                                      profile_root=self.profile_root) == "EXECUTION_QUOTE_AVAILABLE":
                closing_symbol = closing_quote.symbol
        for order in state["orders"]:
            if order["state"] != "PENDING":
                continue
            target_text = order.get("target_trade_date")
            if target_text is None:
                # Earlier files saved the sandbox day and acceptance timestamp without a DAY target.
                accepted = datetime.fromisoformat(order["created_at"]).astimezone(_SHANGHAI)
                target = self._target_trade_date(accepted, date.fromisoformat(order["sandbox_day"]))
                if target is None:
                    continue
                target_text = target.isoformat()
                order["target_trade_date"] = target_text
                order["time_in_force"] = "DAY"
                order["remaining_quantity"] = _remaining(order)
                changed = True
            target = date.fromisoformat(target_text)
            waits_for_auction = authorized_bridge or closing_symbol == order["symbol"]
            expiry_time = time(15, 1) if waits_for_auction else time(15)
            expired = (target < moment.date() or (target == moment.date() and moment.time() >= expiry_time)
                       or (advance_to is not None and target < advance_to))
            if expired:
                self._release_remainder(state, order, moment, status="EXPIRED")
                order_id = order["order_id"]
                self._append_event(state, "ORDER_EXPIRED", f"DAY 委托 {order_id} 已到期，未成交部分的冻结已释放。", order_id=order_id)
                changed = True
        return changed

    def _roll_day(self, state: dict[str, Any], next_day: date, *, manual: bool) -> None:
        from aq_next.sandbox_analytics import record_nav

        record_nav(state)
        state["sandbox_day"] = next_day.isoformat()
        state["day_offset"] += 1
        unlocked: list[str] = []
        for symbol, pos in state["positions"].items():
            target_avail = pos["quantity"] - pos.get("reserved_quantity", 0)
            if pos["available_quantity"] < target_avail:
                pos["available_quantity"] = target_avail
                unlocked.append(symbol)
        prefix = "模拟推进至下一交易日" if manual else "自然交易日已切换至"
        note = f"，已解锁 T+1 可卖持仓：{'、'.join(unlocked)}" if unlocked else ""
        self._append_event(state, "ADVANCE_DAY" if manual else "AUTO_ROLL_DAY", f"{prefix} {next_day.isoformat()}{note}")

    def _refresh_unlocked(
        self, state: dict[str, Any] | None, moment: datetime, *,
        closing_quote: SandboxExecutionQuote | None = None,
    ) -> bool:
        if state is None:
            return False
        changed = self._expire_day_orders(state, moment, closing_quote=closing_quote)
        if state["status"] != "DISABLED":
            target = moment.date()
            open_day = trading_day(target, self.profile_root)
            if open_day is False:
                target = adjacent_trading_day(target, -1, self.profile_root)
            if open_day is not None and target is not None and target.isoformat() > state["sandbox_day"]:
                self._roll_day(state, target, manual=False)
                changed = True
        if changed:
            state["version"] += 1
            if not _CHAT_PROJECTION.get():
                self._save_unlocked(state)
        return changed

    def auto_roll_day(self, *, today: str | None = None, now_dt: datetime | None = None) -> dict[str, Any] | None:
        """Settle expired DAY orders and unlock T+1 only across a known trading date."""
        moment = _market_now(now_dt)
        if today is not None and now_dt is None:
            requested = date.fromisoformat(today)
            if requested != moment.date():
                moment = datetime.combine(requested, time(0), _SHANGHAI)
        with self._lock:
            state = self._load_unlocked()
            if self._refresh_unlocked(state, moment):
                return self._project(state)
            return None

    def advance_day(self, *, now_dt: datetime | None = None) -> dict[str, Any]:
        with self._lock:
            state = self._load_unlocked()
            if state is None or state["status"] == "DISABLED":
                raise LocalSandboxError("SANDBOX_NOT_ENABLED")
            moment = _market_now(now_dt)
            self._refresh_unlocked(state, moment)
            next_date = next_trading_day(date.fromisoformat(state["sandbox_day"]), self.profile_root)
            if next_date is None:
                raise LocalSandboxError("SANDBOX_CALENDAR_UNAVAILABLE", "下一交易日超出已核验日历范围，持仓保持原可卖数量。")
            self._expire_day_orders(state, moment, advance_to=next_date)
            self._roll_day(state, next_date, manual=True)
            state["version"] += 1
            self._save_unlocked(state)
            return self._project(state)

    @staticmethod
    def _command_key(payload: Mapping[str, Any]) -> str:
        raw = payload.get("command_key")
        if raw is None or raw == "":
            return ""
        if not isinstance(raw, str) or not raw.strip() or len(raw.strip()) > 128:
            raise LocalSandboxError("SANDBOX_ORDER_COMMAND_KEY_INVALID", "委托操作编号须为 1 至 128 个字符。")
        return raw.strip()

    @staticmethod
    def _requested_price(raw: Any, symbol: str = "", *, strict_tick: bool = False) -> str | None:
        if raw in (None, ""):
            return None
        tick = price_tick_for(symbol)
        price = _parse_decimal(raw, code="SANDBOX_PRICE_INVALID", min_value=tick, max_value=Decimal("1000000.00"))
        formatted = _price_str(price, symbol)
        if strict_tick and Decimal(formatted) != price:
            raise LocalSandboxError("SANDBOX_PRICE_TICK_INVALID", f"委托价格最小变动单位为 ¥{tick}。")
        return formatted

    def _order_terms(self, payload: Mapping[str, Any], *, price_rule: Mapping[str, Any] | None = None) -> dict[str, Any]:
        symbol = normalize_ashare_symbol(payload.get("symbol") or payload.get("instrument_id"))
        side = str(payload.get("side") or "").strip().upper()
        if side not in {"BUY", "SELL"}:
            raise LocalSandboxError("SANDBOX_SIDE_INVALID")
        qty = _parse_decimal(
            payload.get("quantity"), code="SANDBOX_QUANTITY_INVALID",
            min_value=Decimal("1"), max_value=Decimal("10000000"),
        )
        if qty != int(qty):
            raise LocalSandboxError("SANDBOX_QUANTITY_INVALID")
        limit_price = self._requested_price(payload.get("limit_price"), symbol, strict_tick=True)
        reference_price = self._requested_price(payload.get("reference_price"), symbol)
        t_plus_zero = payload.get("t_plus_zero")
        if t_plus_zero is not None and (type(t_plus_zero) is not bool
                                        or (t_plus_zero and not is_exchange_traded_fund(symbol))):
            raise LocalSandboxError("SANDBOX_T_PLUS_ZERO_INVALID", "仅符合当日回转规则的场内 ETF 可使用 T+0。")
        quote_source = str(payload.get("quote_source") or (
            "USER_LIMIT_PRICE" if reference_price is None else "LOCAL_RETAINED_DAILY"
        )).strip()[:64]
        execution_mode = str(payload.get("execution_mode") or "IMMEDIATE_OR_PENDING").strip().upper()
        if execution_mode not in {"IMMEDIATE_OR_PENDING", "PENDING_LIMIT"}:
            raise LocalSandboxError("SANDBOX_EXECUTION_MODE_INVALID")
        time_in_force = str(payload.get("time_in_force") or "DAY").strip().upper()
        if time_in_force != "DAY":
            raise LocalSandboxError("SANDBOX_TIME_IN_FORCE_INVALID", "本地沙盒委托目前仅支持 DAY。")
        budget = None
        if payload.get("allocation_budget") not in (None, ""):
            if side != "BUY":
                raise LocalSandboxError("SANDBOX_ORDER_BUDGET_CAP_INVALID", "分票预算上限仅适用于买入委托。")
            amount = _parse_decimal(
                payload["allocation_budget"], code="SANDBOX_ORDER_BUDGET_CAP_INVALID",
                min_value=CENT, max_value=MAX_INITIAL_CASH,
            )
            if amount != _q2(amount):
                raise LocalSandboxError("SANDBOX_ORDER_BUDGET_CAP_INVALID", "分票预算须精确到分。")
            budget = _money_str(amount)
        for key in ("decision_ref", "card_id"):
            ref = payload.get(key)
            if ref is not None and (not isinstance(ref, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", ref)):
                raise LocalSandboxError("SANDBOX_ORDER_REFERENCE_INVALID", f"{key} 引用格式无效。")
        return {
            "symbol": symbol, "side": side, "quantity": int(qty),
            "limit_price": limit_price, "reference_price": reference_price, "quote_source": quote_source,
            "execution_mode": execution_mode, "time_in_force": time_in_force, "allocation_budget": budget,
            "price_rule": price_rule,
            **{key: payload[key] for key in ("decision_ref", "card_id") if payload.get(key)},
            **({"t_plus_zero": t_plus_zero} if t_plus_zero is not None else {}),
        }

    def _validate_order_request(
        self, state: dict[str, Any], terms: Mapping[str, Any], moment: datetime,
        execution_quote: SandboxExecutionQuote | None = None,
    ) -> dict[str, Any]:
        if state["status"] != "ACTIVE":
            raise LocalSandboxError("SANDBOX_NOT_ACTIVE", "本地沙盒模拟未处于运行状态，请先开启或恢复。")
        target_day = self._target_trade_date(moment, date.fromisoformat(state["sandbox_day"]))
        if target_day is None:
            raise LocalSandboxError("SANDBOX_CALENDAR_UNAVAILABLE", "DAY 委托的目标交易日超出已核验日历范围。")
        symbol, side, qty = terms["symbol"], terms["side"], terms["quantity"]
        pos = state["positions"].get(symbol)
        reference = terms["reference_price"]
        if terms["limit_price"] is None and reference is None and pos:
            reference = pos.get("last_price")
        effective_limit = terms["limit_price"] or reference
        if effective_limit is None:
            raise LocalSandboxError("SANDBOX_PRICE_REQUIRED", "请填写限价或先读取该标的参考价。")
        limit = Decimal(effective_limit)
        target_date = target_day.isoformat()
        try:
            rule = quantity_rule_for(symbol, target_date, sandbox=True)
        except LedgerError as exc:
            raise LocalSandboxError(str(exc)) from exc
        if qty > rule.maximum:
            raise LocalSandboxError("SANDBOX_ORDER_QUANTITY_LIMIT", f"单笔委托数量不能超过 {rule.maximum}。")
        if (execution_quote_status(execution_quote, symbol=symbol, now=moment, profile_root=self.profile_root)
                == "EXECUTION_QUOTE_AVAILABLE" and execution_quote.trade_date == target_day):
            self._validate_book_price(limit, side, rule.board, execution_quote)
        reserve = Decimal("0")
        if side == "BUY":
            if qty < rule.buy_minimum or (qty - rule.buy_minimum) % rule.buy_step:
                raise LocalSandboxError("SANDBOX_LOT_SIZE_REQUIRED",
                                        f"该标的最少买入 {rule.buy_minimum}，按 {rule.buy_step} 递增。")
            reserve = _buy_reserve(limit, qty, symbol=symbol, target_date=target_date)
            cash = Decimal(state["cash"])
            if cash < reserve:
                raise LocalSandboxError(
                    "SANDBOX_INSUFFICIENT_CASH",
                    f"可用资金不足：需要 ¥{_money_str(reserve)}，当前可用 ¥{_money_str(cash)}。",
                )
            if terms["allocation_budget"] is not None and reserve > Decimal(terms["allocation_budget"]):
                cap = terms["allocation_budget"]
                raise LocalSandboxError(
                    "SANDBOX_ORDER_BUDGET_CAP_EXCEEDED",
                    f"该委托含预计费用需 ¥{_money_str(reserve)}，超过分票预算 ¥{cap}。",
                )
        else:
            if pos is None:
                raise LocalSandboxError("SANDBOX_POSITION_NOT_FOUND", f"当前没有 {symbol} 持仓。")
            total_qty, avail_qty = pos["quantity"], pos["available_quantity"]
            if qty > avail_qty:
                if qty <= total_qty:
                    raise LocalSandboxError(
                        "SANDBOX_T1_LOCKED",
                        f"{symbol} 总持仓 {total_qty} 股，当前可卖 {avail_qty} 股，请核对 T+1 或卖单冻结数量。",
                    )
                raise LocalSandboxError(
                    "SANDBOX_INSUFFICIENT_POSITION",
                    f"{symbol} 可卖数量不足：请求卖出 {qty} 股，当前可卖 {avail_qty} 股。",
                )
            if qty != avail_qty and (qty < rule.sell_minimum or (qty - rule.sell_minimum) % rule.buy_step):
                raise LocalSandboxError("SANDBOX_LOT_SIZE_REQUIRED", "卖出数量须符合该标的申报单位或一次性卖出全部可卖零股。")
        t_plus_zero = terms.get("t_plus_zero", state.get("t_plus_zero_symbols", {}).get(
            symbol, bool(pos and pos.get("t_plus_zero")),
        ))
        return {
            **terms, "limit_price": limit, "reference_price": Decimal(reference or effective_limit),
            "target_trade_date": target_date, "reserve": reserve, "t_plus_zero": t_plus_zero,
        }

    @staticmethod
    def _book_band(board: str, quote: SandboxExecutionQuote) -> tuple[Decimal | None, Decimal | None]:
        band = None
        if quote.prev_close is not None:
            band = board_daily_price_band(quote.prev_close, board, quote.trade_date.isoformat(),
                                          quote.security_status or "NORMAL", tick=price_tick_for(quote.symbol))
        return (quote.limit_down_price or (band.minimum if band else None),
                quote.limit_up_price or (band.maximum if band else None))

    @classmethod
    def _validate_book_price(cls, limit: Decimal, side: str, board: str, quote: SandboxExecutionQuote) -> None:
        lower, upper = cls._book_band(board, quote)
        if (lower is not None and limit < lower) or (upper is not None and limit > upper):
            raise LocalSandboxError("SANDBOX_DAILY_PRICE_BAND", "委托价格超出当日涨跌停范围。")
        if not quote.session.startswith("CONTINUOUS"):
            return
        opposite = quote.book("BUY" if side == "SELL" else "SELL")
        levels = quote.book(side) or opposite
        reference = levels[0].price if levels else quote.prev_close
        if reference is None:
            return
        tick = price_tick_for(quote.symbol)
        step = tick * 10 if board != "STAR" else tick
        fraction = Decimal("0.05") if board == "BSE" else Decimal("0.02")
        spread = max(reference * fraction, step)
        boundary = (reference + spread if side == "BUY" else reference - spread).quantize(tick, ROUND_HALF_UP)
        if (side == "BUY" and limit > boundary) or (side == "SELL" and limit < max(tick, boundary)):
            raise LocalSandboxError("SANDBOX_CONTINUOUS_PRICE_CAGE", "委托价格超出连续竞价有效申报范围。")

    def _available_order_book(
        self, symbol: str, execution_quote: SandboxExecutionQuote | None, moment: datetime,
    ) -> SandboxExecutionQuote | None:
        if execution_quote is not None or not exchange_session_open(moment, self.profile_root):
            return execution_quote
        packet = read_profile_execution_quote(self.profile_root, symbol)
        return read_execution_quote(packet) if packet is not None else None

    def preview_order(
        self, payload: Mapping[str, Any], *, execution_quote: SandboxExecutionQuote | None = None,
        now_dt: datetime | None = None,
    ) -> dict[str, Any]:
        moment = _market_now(now_dt)
        with self._lock:
            state = self._load_unlocked()
            if state is None:
                raise LocalSandboxError("SANDBOX_NOT_ACTIVE")
            self._refresh_unlocked(state, moment)
            terms = self._order_terms(payload)
            execution_quote = self._available_order_book(terms["symbol"], execution_quote, moment)
            validated = self._validate_order_request(state, terms, moment, execution_quote)
            candidate = {**validated, "filled_quantity": 0, "created_at": moment.isoformat(),
                         "fee_trade_date": validated["target_trade_date"]}
            plan, reason = self._preview_match(state, candidate, execution_quote, moment)
            quantity = plan.quantity if plan else 0
            full = quantity == validated["quantity"]
            notional = _q2(plan.gross if full else validated["limit_price"] * validated["quantity"])
            symbol = validated["symbol"]
            fees = estimate_ashare_fees(validated["side"], notional, symbol=symbol,
                                        target_date=validated["target_trade_date"])
            avail_cash = Decimal(state["cash"])
            if validated["side"] == "BUY":
                net_impact = -(notional + fees["total"])
            else:
                net_impact = notional - fees["total"] if quantity == validated["quantity"] else Decimal("0")
            return {
                "schema": "AQN-LOCAL-SANDBOX-PREVIEW/1",
                "sandbox_only": True,
                "broker_enabled": False,
                "live_enabled": False,
                "clock_basis": CLOCK_BASIS,
                "symbol": validated["symbol"],
                "side": validated["side"],
                "quantity": validated["quantity"],
                "limit_price": _price_str(validated["limit_price"], symbol),
                "reference_price": _price_str(validated["reference_price"], symbol),
                "quote_source": validated["quote_source"],
                "time_in_force": validated["time_in_force"],
                "target_trade_date": validated["target_trade_date"],
                "pending_reason": reason,
                "expected_state": "FILLED" if quantity == validated["quantity"] else "PENDING",
                "expected_fill_quantity": quantity,
                "remaining_quantity": validated["quantity"] - quantity,
                "expected_fill_price": _price_str(plan.price, symbol) if plan else None,
                "notional": _money_str(notional),
                "fees": _fees_dict(fees),
                "cash_before": _money_str(avail_cash),
                "estimated_cash_after": _money_str(avail_cash + net_impact),
            }

    @staticmethod
    def _observation_key(quote: SandboxExecutionQuote, side: str, index: int) -> str:
        book_source = quote.quote_tier if quote.practice_public_l1 else quote.source
        parts = (
            [quote.trade_date.isoformat(), quote.symbol, "CALL_AUCTION", quote.session]
            if quote.auction_match else
            [quote.trade_date.isoformat(), quote.symbol, book_source, quote.observation_id, side]
        )
        if index:
            parts.append(index)
        return json.dumps(parts, ensure_ascii=False, separators=(",", ":"))

    @staticmethod
    def _observation_record(quote: SandboxExecutionQuote, level: SandboxExecutionLevel) -> dict[str, Any]:
        return {
            "as_of": quote.as_of.astimezone(_SHANGHAI).isoformat(),
            "price": _price_str(level.price, quote.symbol), "available_quantity": level.available_quantity,
        }

    @staticmethod
    def _matching_orders(
        state: dict[str, Any], symbol: str, *, candidate: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        def priority(order: Mapping[str, Any]) -> tuple[int, Decimal, datetime]:
            price = Decimal(order["limit_price"])
            buy = order["side"] == "BUY"
            return (0 if buy else 1, -price if buy else price, _market_now(datetime.fromisoformat(order["created_at"])))

        orders = [row for row in state["orders"]
                  if row["state"] == "PENDING" and row["symbol"] == symbol and row.get("target_trade_date")]
        if candidate is not None:
            orders.append(candidate)
        # The ledger insertion order breaks ties when two acceptance timestamps are identical.
        return sorted(orders, key=priority)

    def _consume_observation(
        self, state: dict[str, Any], key: str, quote: SandboxExecutionQuote,
        level: SandboxExecutionLevel, quantity: int,
    ) -> None:
        observations = state.setdefault("execution_observations", {})
        consumed = observations.get(key, {}).get("consumed", 0)
        observations[key] = {**self._observation_record(quote, level), "consumed": consumed + quantity}

    def _consume_match(
        self, state: dict[str, Any], quote: SandboxExecutionQuote, side: str, plan: _MatchPlan,
    ) -> None:
        quantities = {key: filled for key, _, filled in plan.legs}
        for index, level in enumerate(quote.book(side)):
            key = self._observation_key(quote, side, index)
            self._consume_observation(state, key, quote, level, quantities.get(key, 0))

    def _preview_match(
        self, state: dict[str, Any], candidate: dict[str, Any], quote: SandboxExecutionQuote | None,
        moment: datetime,
    ) -> tuple[_MatchPlan | None, str | None]:
        simulated = {**state, "execution_observations": dict(state.get("execution_observations", {}))}
        for order in self._matching_orders(state, candidate["symbol"], candidate=candidate):
            if order["side"] != candidate["side"] and not (quote and quote.auction_match):
                continue
            submitting = order is candidate
            plan, reason = self._match_plan(simulated, order, quote, moment, submitting=submitting)
            if submitting:
                return plan, reason
            if plan:
                self._consume_match(simulated, quote, order["side"], plan)
                if order["side"] == "SELL":
                    notional = self._fill_notional(order, plan)
                    fees = self._incremental_fees(order, notional)[1]
                    simulated["cash"] = _money_str(Decimal(simulated["cash"]) + notional - fees["total"])
        raise AssertionError("order preview candidate disappeared")

    def _match_symbol_unlocked(
        self, state: dict[str, Any], symbol: str, quote: SandboxExecutionQuote | None, moment: datetime,
        *, just_accepted: dict[str, Any] | None = None,
    ) -> tuple[list[dict[str, Any]], bool]:
        matched = []
        changed = False
        for order in self._matching_orders(state, symbol):
            plan, reason = self._match_plan(state, order, quote, moment, submitting=order is just_accepted)
            if "pending_reason" not in order or order["pending_reason"] != reason:
                order["pending_reason"] = reason
                changed = True
            if plan:
                matched.append(self._apply_fill_unlocked(state, order, quote, plan, moment))
                changed = True
        return matched, changed

    @staticmethod
    def _fill_notional(order: Mapping[str, Any], plan: _MatchPlan) -> Decimal:
        prior = Decimal(order.get("notional") or "0")
        return _q2(Decimal(order.get("execution_gross") or prior) + plan.gross) - prior

    @staticmethod
    def _incremental_fees(
        order: Mapping[str, Any], notional: Decimal,
    ) -> tuple[dict[str, Decimal], dict[str, Decimal]]:
        prior_notional = Decimal(order.get("notional") or "0")
        symbol, side = order["symbol"], order["side"]
        target_date = order.get("fee_trade_date")
        prior_fees = estimate_ashare_fees(side, prior_notional, symbol=symbol, target_date=target_date)
        cumulative_fees = estimate_ashare_fees(side, prior_notional + notional, symbol=symbol, target_date=target_date)
        return cumulative_fees, {name: amount - prior_fees[name] for name, amount in cumulative_fees.items()}

    def _match_plan(
        self, state: dict[str, Any], order: Mapping[str, Any], quote: SandboxExecutionQuote | None,
        moment: datetime, *, submitting: bool = False,
    ) -> tuple[_MatchPlan | None, str | None]:
        if order["target_trade_date"] != moment.date().isoformat() or not exchange_session_open(moment, self.profile_root):
            return None, "MARKET_CLOSED"
        if execution_quote_status(quote, symbol=order["symbol"], now=moment, profile_root=self.profile_root) != "EXECUTION_QUOTE_AVAILABLE":
            return None, "QUOTE_UNAVAILABLE"
        assert quote is not None
        if submitting and (quote.practice_public_l1 or order["execution_mode"] == "PENDING_LIMIT" or quote.as_of != moment):
            return None, "WAITING_NEXT_OBSERVATION"
        if not submitting and quote.as_of <= _market_now(datetime.fromisoformat(order["created_at"])):
            return None, "WAITING_NEXT_OBSERVATION"
        side = order["side"]
        levels = quote.book(side)
        try:
            rule = quantity_rule_for(order["symbol"], order["target_trade_date"], sandbox=True)
        except LedgerError:
            return None, "EXCHANGE_RULE_UNAVAILABLE"
        lower, upper = self._book_band(rule.board, quote)
        if not levels:
            opposite = quote.book("SELL" if side == "BUY" else "BUY")
            boundary = upper if side == "BUY" else lower
            extremes = (quote.day_high, quote.day_low)
            if (opposite and boundary is not None and opposite[0].price == boundary
                    and all(price is None or price == boundary for price in extremes)):
                return None, "LIMIT_UP_LOCKED" if side == "BUY" else "LIMIT_DOWN_LOCKED"
            return None, "QUOTE_UNAVAILABLE"

        limit = Decimal(order["limit_price"])
        remaining = _remaining(order)
        crossed = False
        legs = []
        observations = state.get("execution_observations", {})
        for index, level in enumerate(levels):
            key = self._observation_key(quote, side, index)
            observed = self._observation_record(quote, level)
            prior = observations.get(key)
            if prior is not None and any(prior[name] != value for name, value in observed.items()):
                return None, "QUOTE_UNAVAILABLE"
        for index, level in enumerate(levels):
            if (side == "BUY" and level.price > limit) or (side == "SELL" and level.price < limit):
                break
            if (lower is not None and level.price < lower) or (upper is not None and level.price > upper):
                return None, "QUOTE_UNAVAILABLE"
            crossed = True
            key = self._observation_key(quote, side, index)
            prior = observations.get(key)
            quantity = min(remaining, level.available_quantity - (prior["consumed"] if prior else 0))
            if quantity:
                legs.append((key, level, quantity))
                remaining -= quantity
            if not remaining:
                break
        if not legs:
            return None, "INSUFFICIENT_QUOTE_LIQUIDITY" if crossed else "LIMIT_NOT_REACHED"
        plan = _MatchPlan(tuple(legs))
        if side == "SELL":
            notional = self._fill_notional(order, plan)
            fees = self._incremental_fees(order, notional)[1]
            if Decimal(state["cash"]) + notional - fees["total"] < 0:
                return None, "INSUFFICIENT_CASH_FOR_FEES"
        return plan, "INSUFFICIENT_QUOTE_LIQUIDITY" if remaining else None

    def _apply_fill_unlocked(
        self, state: dict[str, Any], order: dict[str, Any], quote: SandboxExecutionQuote,
        plan: _MatchPlan, now: datetime,
    ) -> dict[str, Any]:
        symbol, side = order["symbol"], order["side"]
        fill_price, quantity = plan.price, plan.quantity
        notional = self._fill_notional(order, plan)
        prior_notional = Decimal(order.get("notional") or "0")
        cumulative_notional = prior_notional + notional
        cumulative_gross = Decimal(order.get("execution_gross") or prior_notional) + plan.gross
        cumulative_fees, fees = self._incremental_fees(order, notional)
        remaining = _remaining(order) - quantity

        cash, reserved_cash = Decimal(state["cash"]), Decimal(state["reserved_cash"])
        positions = state["positions"]
        pos = positions.get(symbol)
        if side == "BUY":
            cost = notional + fees["total"]
            order_reserve = Decimal(order["reserved_cash"])
            still_reserved = _buy_reserve(Decimal(order["limit_price"]), remaining, cumulative_gross,
                                          symbol=symbol, target_date=order.get("fee_trade_date"))
            cash += order_reserve - cost - still_reserved
            reserved_cash += still_reserved - order_reserve
            order["reserved_cash"] = _money_str(still_reserved)
            if pos is None:
                pos = positions[symbol] = {
                    "symbol": symbol, "quantity": 0, "available_quantity": 0, "reserved_quantity": 0,
                    "cost_basis": "0.00",
                }
            old_cost = Decimal(pos["cost_basis"]) if pos.get("cost_basis") is not None else Decimal(pos["avg_cost"]) * pos["quantity"]
            pos["quantity"] += quantity
            if is_exchange_traded_fund(symbol):
                pos["t_plus_zero"] = order.get("t_plus_zero", False)
            if not state.get("t_plus_one", True) or pos.get("t_plus_zero"):
                pos["available_quantity"] += quantity
            new_cost = old_cost + cost
            pos["acquired_day"] = quote.trade_date.isoformat()
            fill_realized = Decimal("0")
        else:
            assert pos is not None
            old_cost = Decimal(pos["cost_basis"]) if pos.get("cost_basis") is not None else Decimal(pos["avg_cost"]) * pos["quantity"]
            sold_cost = _q2(old_cost * quantity / pos["quantity"])
            proceeds = notional - fees["total"]
            cash += proceeds
            fill_realized = _q2(proceeds - sold_cost)
            pos["quantity"] -= quantity
            pos["reserved_quantity"] -= quantity
            new_cost = old_cost - sold_cost
        if pos["quantity"]:
            pos["cost_basis"] = _money_str(new_cost)
            pos["avg_cost"] = f"{(new_cost / pos['quantity']).quantize(Decimal('0.0001'), rounding=ROUND_HALF_UP):.4f}"
            pos["last_price"] = _price_str(fill_price, symbol)
            pos["quote_source"] = quote.source
        else:
            positions.pop(symbol)
        state["cash"] = _money_str(cash)
        state["reserved_cash"] = _money_str(reserved_cash)
        state["total_fees"] = _money_str(Decimal(state["total_fees"]) + fees["total"])
        state["realized_pnl"] = _money_str(Decimal(state.get("realized_pnl", "0.00")) + fill_realized)

        when = now.isoformat()
        evidence = {
            "symbol": quote.symbol, "source": quote.source, "as_of": quote.as_of.isoformat(),
            "trade_date": quote.trade_date.isoformat(), "session": quote.session,
            "observation_id": quote.observation_id, "counterparty_side": "ASK" if side == "BUY" else "BID",
            "price": _price_str(fill_price, symbol),
            "available_quantity": sum(level.available_quantity for _, level, _ in plan.legs),
            "levels": [{"price": _price_str(level.price, symbol), "available_quantity": level.available_quantity,
                        "filled_quantity": filled} for _, level, filled in plan.legs],
            "fill_basis": "SANDBOX_CALL_AUCTION" if quote.auction_match else "SANDBOX_VISIBLE_BOOK",
            "exchange_queue_position": None,
            "quote_tier": quote.quote_tier, "practice_public_l1": quote.practice_public_l1,
        }
        fill = {
            "fill_id": f"SBX-F-{secrets.token_hex(8).upper()}", "order_id": order["order_id"],
            "ledger_generation": state.get("ledger_generation", 1),
            "symbol": symbol, "side": side, "quantity": quantity, "fill_price": _price_str(fill_price, symbol),
            "notional": _money_str(notional), "fees": _fees_dict(fees), "realized_pnl": _money_str(fill_realized),
            "quote_source": quote.source, "execution_quote": evidence, "sandbox_day": quote.trade_date.isoformat(),
            "quote_tier": quote.quote_tier,
            "filled_at": when, "clock_basis": CLOCK_BASIS, "sandbox_only": True,
            "broker_enabled": False, "live_enabled": False,
        }
        if order.get("price_rule"):
            fill["price_rule"] = dict(order["price_rule"])
        fill.update({key: order[key] for key in ("decision_ref", "card_id") if key in order})
        if order.get("trusted_decision_ref"):
            fill["trusted_decision_ref"] = order["trusted_decision_ref"]
        if quote.practice_public_l1:
            fill["execution_note"] = PRACTICE_LABEL
        state["fills"].append(fill)

        self._consume_match(state, quote, side, plan)
        order["filled_quantity"] += quantity
        order["remaining_quantity"] = remaining
        order["state"] = "PENDING" if remaining else "FILLED"
        order["pending_reason"] = "INSUFFICIENT_QUOTE_LIQUIDITY" if remaining else None
        order["execution_gross"] = format(cumulative_gross, "f")
        order["fill_price"] = _price_str(cumulative_gross / order["filled_quantity"], symbol)
        order["notional"] = _money_str(cumulative_notional)
        order["fees"] = _fees_dict(cumulative_fees)
        order["filled_at"] = when
        order["fill_id"] = fill["fill_id"]
        self._append_event(
            state, "ORDER_PARTIALLY_FILLED" if remaining else "ORDER_FILLED",
            f"沙盒委托 {order['order_id']} 按可见盘口模拟成交 {quantity} 股 @ ¥{fill['fill_price']}，本笔费用 ¥{fill['fees']['total']}。",
            order_id=order["order_id"], fill_id=fill["fill_id"],
        )
        return fill

    @staticmethod
    def _receipt(state: dict[str, Any], order: dict[str, Any]) -> dict[str, Any]:
        fills = [row for row in state["fills"] if row["order_id"] == order["order_id"]]
        notional = sum((Decimal(row["notional"]) for row in fills), Decimal("0"))
        fee_total = sum((Decimal(row["fees"]["total"]) for row in fills), Decimal("0"))
        return {
            "schema": "AQN-LOCAL-SANDBOX-ORDER-RECEIPT/1",
            "status": order["state"], "order": order, "fill": fills[-1] if fills else None, "fills": fills,
            "filled_notional": _money_str(notional), "filled_fees": _money_str(fee_total),
            "sandbox_only": True, "broker_enabled": False, "live_enabled": False, "clock_basis": CLOCK_BASIS,
        }

    def _normalize_close_terms(self, request: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "symbol": request.get("symbol"),
            "limit_price": self._requested_price(request.get("limit_price"), request.get("symbol"), strict_tick=True),
            "reference_price": self._requested_price(request.get("reference_price"), request.get("symbol")),
            "quote_source": request.get("quote_source") or "LOCAL_RETAINED_DAILY",
            "pause_auto_reentry": request.get("pause_auto_reentry", False),
            "expected_available_quantity": request.get("expected_available_quantity"),
        }

    def _replay_order(
        self, state: dict[str, Any], command_key: str, terms: Mapping[str, Any],
    ) -> dict[str, Any] | None:
        if not command_key:
            return None
        entry = state.get("order_command_index", {}).get(command_key)
        legacy = state.get("close_command_receipts", {}).get(command_key) or state.get("command_receipts", {}).get(command_key)
        if entry is not None:
            order_id = entry["order_id"]
            same = entry["terms"] == terms
        elif legacy is not None:
            old = legacy["order"]
            order_id = old["order_id"]
            legacy_close = legacy.get("close_request")
            if legacy_close is not None:
                same = terms.get("close") == self._normalize_close_terms(legacy_close)
            else:
                price = terms.get("limit_price") or terms.get("reference_price")
                same = (
                    "close" not in terms
                    and all(old.get(name) == terms.get(name) for name in ("symbol", "side", "quantity", "allocation_budget", "price_rule"))
                    and (price is None or self._requested_price(old["limit_price"]) == price)
                    and (terms.get("reference_price") is None
                         or self._requested_price(old.get("reference_price")) == terms["reference_price"])
                )
        else:
            return None
        if not same:
            raise LocalSandboxError("SANDBOX_ORDER_COMMAND_CONFLICT", "该操作编号已用于条款不同的委托。")
        order = next((row for row in state["orders"] if row["order_id"] == order_id), None)
        if order is None:
            raise self._ledger_corrupt(ValueError("stored command references a missing order"))
        return {**self._receipt(state, order), "cached": True, "sandbox": self._project(state)}

    def submit_order(
        self, payload: Mapping[str, Any], *, execution_quote: SandboxExecutionQuote | None = None,
        now_dt: datetime | None = None, trusted_decision_ref: str | None = None,
    ) -> dict[str, Any]:
        command_key = self._command_key(payload)
        terms = self._order_terms(payload)
        moment = _market_now(now_dt)
        with self._lock:
            state = self._load_unlocked()
            if state is None:
                raise LocalSandboxError("SANDBOX_NOT_ACTIVE", "请先开启本地沙盒模拟模式。")
            self._refresh_unlocked(state, moment)
            cached = self._replay_order(state, command_key, terms)
            if cached is not None:
                return cached
            execution_quote = self._available_order_book(terms["symbol"], execution_quote, moment)
            order = self._validate_order_request(state, terms, moment, execution_quote)
            if trusted_decision_ref:
                order["trusted_decision_ref"] = trusted_decision_ref
            return self._submit_order_unlocked(state, order, command_key, terms, execution_quote, moment)

    def submit_price_rule_order(
        self,
        payload: Mapping[str, Any],
        *,
        max_single_order_amount: Any,
        max_position_pct: Any,
        daily_trades_today: int = 0,
        daily_trade_limit: int = 0,
        rule_id: str | None = None,
        trigger_no: int | None = None,
        total_rule_budget: Any = None,
        rule_terms: Mapping[str, Any] | None = None,
        trigger_quote: Mapping[str, Any] | None = None,
        execution_quote: SandboxExecutionQuote | None = None,
        now_dt: datetime | None = None,
    ) -> dict[str, Any]:
        """Atomically apply sandbox autopilot caps and submit one idempotent rule order."""
        provenance = None
        if rule_id is not None or trigger_no is not None:
            if not rule_id or type(trigger_no) is not int or trigger_no <= 0:
                raise LocalSandboxError("SANDBOX_PRICE_RULE_COMMAND_INVALID", "规则委托来源编号无效。")
            provenance = {"rule_id": str(rule_id), "trigger_no": trigger_no}
            if rule_terms is not None:
                provenance["terms"] = dict(rule_terms)
            if trigger_quote is not None:
                provenance["trigger_quote"] = dict(trigger_quote)
        command_key = self._command_key(payload)
        terms = self._order_terms(payload, price_rule=provenance)
        moment = _market_now(now_dt)
        with self._lock:
            state = self._load_unlocked()
            if state is None:
                raise LocalSandboxError("SANDBOX_NOT_ACTIVE", "请先开启本地沙盒模拟模式。")
            self._refresh_unlocked(state, moment)
            cached = self._replay_order(state, command_key, terms)
            if cached is not None:
                return cached

            if daily_trade_limit > 0 and daily_trades_today >= daily_trade_limit:
                raise LocalSandboxError("SANDBOX_PRICE_RULE_DAILY_LIMIT", "规则委托达到每日自动交易笔数上限。")
            execution_quote = self._available_order_book(terms["symbol"], execution_quote, moment)
            order = self._validate_order_request(state, terms, moment, execution_quote)
            amount_cap = _parse_decimal(
                max_single_order_amount, code="SANDBOX_PRICE_RULE_ORDER_CAP_INVALID",
                min_value=Decimal("0.00"), max_value=MAX_INITIAL_CASH,
            )
            position_cap_pct = _parse_decimal(
                max_position_pct, code="SANDBOX_PRICE_RULE_POSITION_CAP_INVALID",
                min_value=Decimal("0.00"), max_value=Decimal("100.00"),
            )
            notional = _q2(order["limit_price"] * order["quantity"])
            if amount_cap > 0 and notional > amount_cap:
                raise LocalSandboxError("SANDBOX_PRICE_RULE_ORDER_CAP", "规则委托金额超过自动单笔上限。")
            if order["side"] == "BUY" and position_cap_pct > 0:
                snapshot = self._project(state)
                held = next((row for row in snapshot["positions"] if row["symbol"] == order["symbol"]), None)
                held_value = Decimal(held["market_value"]) if held else Decimal("0.00")
                pending_value = sum(
                    (Decimal(row["limit_price"]) * _remaining(row) for row in state["orders"]
                     if row["symbol"] == order["symbol"] and row["side"] == "BUY" and row["state"] == "PENDING"),
                    Decimal("0"),
                )
                position_limit = Decimal(snapshot["total_equity"]) * position_cap_pct / Decimal("100")
                if held_value + pending_value + notional > position_limit:
                    raise LocalSandboxError("SANDBOX_PRICE_RULE_POSITION_CAP", "规则委托将超过自动单票仓位上限。")
            if rule_id is not None and total_rule_budget is not None:
                budget_limit = _parse_decimal(
                    total_rule_budget, code="SANDBOX_PRICE_RULE_BUDGET_INVALID",
                    min_value=CENT, max_value=MAX_INITIAL_CASH,
                )
                spent = _rule_commitments(state).get(str(rule_id), Decimal("0"))
                proposed_cost = order["reserve"] if order["side"] == "BUY" else notional
                if spent + proposed_cost > budget_limit:
                    raise LocalSandboxError("SANDBOX_PRICE_RULE_TOTAL_BUDGET", "规则委托将超过该规则累计预算。")
            return self._submit_order_unlocked(state, order, command_key, terms, execution_quote, moment)

    def order_receipt(self, order_id: str, *, now_dt: datetime | None = None) -> dict[str, Any] | None:
        """Read the current durable receipt, including any partial fills."""
        with self._lock:
            state = self._load_unlocked()
            if state is None:
                return None
            self._refresh_unlocked(state, _market_now(now_dt))
            order = next((row for row in state["orders"] if row["order_id"] == order_id), None)
            return self._receipt(state, order) if order is not None else None

    def find_price_rule_order(
        self, rule_id: str, trigger_no: int, *, now_dt: datetime | None = None,
    ) -> dict[str, Any] | None:
        with self._lock:
            state = self._load_unlocked()
            if state is None:
                return None
            self._refresh_unlocked(state, _market_now(now_dt))
            order = next((row for row in reversed(state["orders"])
                          if (row.get("price_rule") or {}).get("rule_id") == str(rule_id)
                          and (row.get("price_rule") or {}).get("trigger_no") == trigger_no), None)
            return self._receipt(state, order) if order is not None else None

    def _submit_order_unlocked(
        self, state: dict[str, Any], validated: dict[str, Any], command_key: str,
        terms: Mapping[str, Any], execution_quote: SandboxExecutionQuote | None, moment: datetime,
    ) -> dict[str, Any]:
        order_id = f"SBX-O-{secrets.token_hex(8).upper()}"
        order = {
            "order_id": order_id, "symbol": validated["symbol"], "side": validated["side"],
            "ledger_generation": state.get("ledger_generation", 1),
            "quantity": validated["quantity"], "filled_quantity": 0, "remaining_quantity": validated["quantity"],
            "limit_price": _price_str(validated["limit_price"], validated["symbol"]),
            "reference_price": _price_str(validated["reference_price"], validated["symbol"]),
            "t_plus_zero": validated["t_plus_zero"], "fee_trade_date": validated["target_trade_date"],
            "fill_price": None, "fees": None, "notional": None, "reserved_cash": _money_str(validated["reserve"]),
            "state": "PENDING", "quote_source": validated["quote_source"], "time_in_force": validated["time_in_force"],
            "execution_mode": validated["execution_mode"], "target_trade_date": validated["target_trade_date"],
            "sandbox_day": state["sandbox_day"], "created_at": moment.isoformat(), "filled_at": None,
            "cancelled_at": None, "clock_basis": CLOCK_BASIS, "sandbox_only": True,
        }
        if validated["allocation_budget"] is not None:
            order["allocation_budget"] = validated["allocation_budget"]
        if validated["price_rule"] is not None:
            order["price_rule"] = validated["price_rule"]
        order.update({key: terms[key] for key in ("decision_ref", "card_id") if key in terms})
        if validated.get("trusted_decision_ref"):
            order["trusted_decision_ref"] = validated["trusted_decision_ref"]
        if "t_plus_zero" in terms:
            state.setdefault("t_plus_zero_symbols", {})[order["symbol"]] = validated["t_plus_zero"]

        if order["side"] == "BUY":
            reserve = validated["reserve"]
            state["cash"] = _money_str(Decimal(state["cash"]) - reserve)
            state["reserved_cash"] = _money_str(Decimal(state["reserved_cash"]) + reserve)
        else:
            pos = state["positions"][order["symbol"]]
            pos["available_quantity"] -= order["quantity"]
            pos["reserved_quantity"] = pos.get("reserved_quantity", 0) + order["quantity"]
        state["orders"].append(order)
        if command_key:
            state.setdefault("order_command_index", {})[command_key] = {"order_id": order_id, "terms": terms}
        self._append_event(
            state, "ORDER_ACCEPTED",
            f"已受理沙盒 DAY 委托 {order_id}，{order['symbol']} {order['quantity']} 股，限价 ¥{order['limit_price']}。",
            order_id=order_id,
        )
        if execution_quote is not None:
            self._match_symbol_unlocked(state, order["symbol"], execution_quote, moment, just_accepted=order)
        else:
            _, order["pending_reason"] = self._match_plan(state, order, None, moment, submitting=True)
        state["version"] += 1
        self._save_unlocked(state)
        return {**self._receipt(state, order), "cached": False, "sandbox": self._project(state)}

    def cancel_order(self, order_id: str, *, now_dt: datetime | None = None) -> dict[str, Any]:
        moment = _market_now(now_dt)
        with self._lock:
            state = self._load_unlocked()
            if state is None or state["status"] == "DISABLED":
                raise LocalSandboxError("SANDBOX_NOT_ENABLED")
            self._refresh_unlocked(state, moment)
            target = next((row for row in state["orders"] if row["order_id"] == order_id), None)
            if target is None:
                raise LocalSandboxError("SANDBOX_ORDER_NOT_FOUND")
            if target["state"] != "PENDING":
                raise LocalSandboxError("SANDBOX_ORDER_NOT_CANCELLABLE", "仅待成交挂单可撤单。")
            clock = moment.time()
            if target.get("target_trade_date") == moment.date().isoformat() and (
                time(9, 20) <= clock < time(9, 25) or time(14, 57) <= clock < time(15)
            ):
                raise LocalSandboxError("SANDBOX_CANCELLATION_WINDOW_LOCKED", "集合竞价禁止撤单时段。")
            status = "PARTIAL_CANCELLED" if target["filled_quantity"] else "CANCELLED"
            self._release_remainder(state, target, moment, status=status)
            state["version"] += 1
            self._append_event(state, "ORDER_CANCELLED", f"已撤销沙盒挂单 {order_id}（{target['symbol']}）", order_id=order_id)
            self._save_unlocked(state)
            return {
                "schema": "AQN-LOCAL-SANDBOX-CANCEL/1", "status": status,
                "order": target, "sandbox_only": True, "sandbox": self._project(state),
            }

    def close_position(
        self, payload: Mapping[str, Any], *, execution_quote: SandboxExecutionQuote | None = None,
        now_dt: datetime | None = None,
    ) -> dict[str, Any]:
        symbol = normalize_ashare_symbol(payload.get("symbol") or payload.get("instrument_id"))
        pause_auto_reentry = payload.get("pause_auto_reentry", False)
        if not isinstance(pause_auto_reentry, bool):
            raise LocalSandboxError("SANDBOX_CLOSE_AUTO_REENTRY_INVALID", "pause_auto_reentry 必须为布尔值。")
        expected = payload.get("expected_available_quantity")
        if expected is not None and (type(expected) is not int or expected < 0):
            raise LocalSandboxError("SANDBOX_CLOSE_QUANTITY_INVALID", "确认时可卖股数须为非负整数。")
        close_request = self._normalize_close_terms({**payload, "symbol": symbol})
        command_key = self._command_key(payload)
        if pause_auto_reentry and not command_key:
            raise LocalSandboxError("SANDBOX_CLOSE_COMMAND_KEY_REQUIRED", "选择停止后续自动开仓时需要稳定的操作编号。")
        moment = _market_now(now_dt)
        with self._lock:
            state = self._load_unlocked()
            if state is None:
                raise LocalSandboxError("SANDBOX_NOT_ACTIVE")
            self._refresh_unlocked(state, moment)
            terms = {"close": close_request}
            cached = self._replay_order(state, command_key, terms)
            if cached is not None:
                return cached
            pos = state["positions"].get(symbol)
            if not pos:
                raise LocalSandboxError("SANDBOX_POSITION_NOT_FOUND")
            avail = pos["available_quantity"]
            if expected is not None and avail != expected:
                raise LocalSandboxError(
                    "SANDBOX_CLOSE_QUANTITY_CHANGED",
                    f"确认后可卖股数已从 {expected} 股变为 {avail} 股，请刷新确认卡。",
                )
            if avail <= 0:
                raise LocalSandboxError("SANDBOX_T1_LOCKED", f"{symbol} 当前可卖为 0，请核对 T+1 或卖单冻结数量。")
            order_terms = self._order_terms({**close_request, "side": "SELL", "quantity": avail})
            execution_quote = self._available_order_book(symbol, execution_quote, moment)
            validated = self._validate_order_request(state, order_terms, moment, execution_quote)
            return self._submit_order_unlocked(state, validated, command_key, terms, execution_quote, moment)

    def update_price_and_match(
        self, *, symbol: str, price: Any = None, quote_source: str = "LOCAL_RETAINED_DAILY",
        execution_quote: SandboxExecutionQuote | None = None, now_dt: datetime | None = None,
    ) -> dict[str, Any]:
        norm_symbol = normalize_ashare_symbol(symbol)
        mark = None if price is None else self._requested_price(price, norm_symbol)
        moment = _market_now(now_dt)
        with self._lock:
            state = self._load_unlocked()
            self._refresh_unlocked(state, moment, closing_quote=execution_quote)
            if state is None or state["status"] == "DISABLED":
                return {"matched_orders": [], "sandbox": self._project(state)}
            changed = False
            pos = state["positions"].get(norm_symbol)
            if pos is not None and mark is not None and pos.get("last_price") != mark:
                pos["last_price"] = mark
                pos["quote_source"] = quote_source
                changed = True

            matched: list[dict[str, Any]] = []
            if state["status"] == "ACTIVE":
                execution_quote = self._available_order_book(norm_symbol, execution_quote, moment)
                matched, match_changed = self._match_symbol_unlocked(state, norm_symbol, execution_quote, moment)
                changed |= match_changed
            if changed:
                state["version"] += 1
                self._save_unlocked(state)
            return {
                "schema": "AQN-LOCAL-SANDBOX-MATCH/1", "symbol": norm_symbol, "price": mark,
                "matched_orders": matched, "sandbox": self._project(state),
            }

    def analytics_state(self) -> dict[str, Any]:
        with self._lock:
            return self._load_unlocked() or {}

    def apply_corporate_action(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        from aq_next.sandbox_corporate_actions import apply_action
        from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

        team = SandboxMultiAgentStore(self.profile_root, self.account_id)
        with team._lock, self._lock:
            state = self._load_unlocked()
            if state is None or state["status"] not in {"ACTIVE", "PAUSED"}:
                raise LocalSandboxError("SANDBOX_NOT_ENABLED")
            receipt = apply_action(state, payload)
            if not receipt["cached"]:
                team_state = team._load_unlocked()
                symbol, ex_date = receipt["symbol"], receipt["ex_date"]
                card = team_state["symbol_strategies"].get(symbol, {})
                blockers = []
                if any(card.get(field) is not None for field in
                       ("stop_loss_price", "take_profit_price", "entry_low", "entry_high")):
                    blockers.append("移除策略卡中原有的绝对止损、止盈和入场价")
                if any(row.get("symbol") == symbol and row.get("status") in {"ACTIVE", "PAUSED"}
                       and (row.get("valid_until") or ex_date) >= ex_date for row in team_state["price_rules"]):
                    blockers.append("取消该标的仍有效的原价格规则")
                high = team_state["trailing_highs"].get(symbol)
                if high and symbol in team._current_trailing_rows({symbol: high}, self):
                    blockers.append("由维护人员重置该标的移动止盈的旧高点")
                if blockers:
                    raise LocalSandboxError(
                        "SANDBOX_CORPORATE_ACTION_REBASE_REQUIRED",
                        f"{symbol} 公司行动需先处理除权前的自动交易价位：{'；'.join(blockers)}。记账后可按除权口径重新配置。",
                    )
                self._append_event(state, "CORPORATE_ACTION", f"{symbol} 公司行动已记账。",
                                   action_id=receipt["action_id"], symbol=symbol)
                state["version"] += 1
                self._validate_loaded_ledger(state)
                self._save_unlocked(state)
            return {**receipt, "sandbox_only": True, "broker_enabled": False, "live_enabled": False}

    def record_research(self, record: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            state = self._load_unlocked()
            if state is None:
                return self._project(None)
            state["last_research"] = record
            state["version"] = int(state.get("version", 1)) + 1
            self._append_event(
                state,
                "SANDBOX_RESEARCH",
                f"沙盒研究完成：{record.get('symbol') or '账户组合'}（模型 {record.get('model')}）",
            )
            self._save_unlocked(state)
            return self._project(state)


def require_sandbox_model_grant(option, grant):
    if option.get("remote") and not (
        grant and grant.get("allow_remote") is True
        and all(option.get(key) and option[key] == grant.get(key) for key in ("connection_id", "service_id", "model"))
    ):
        raise LocalSandboxError("SANDBOX_REMOTE_CONTEXT_NOT_AUTHORIZED",
                                "请授权当前云端模型使用沙盒脱敏上下文后重发，或选择本机模型。")


def run_sandbox_research(
    *,
    profile_root: str | Path,
    profile_lease,
    settings_store,
    sandbox_store: LocalSandboxStore,
    payload: Mapping[str, Any],
) -> dict[str, Any]:
    """Run an explicit opt-in sandbox research brief using the user's saved model (local or cloud)."""
    from aq_next.providers.personal_home_chat import chat as personal_chat, chat_options

    snap = sandbox_store.status()
    if not snap["enabled"]:
        raise LocalSandboxError("SANDBOX_NOT_ENABLED", "请先开启本地沙盒模拟模式后再运行沙盒研究。")

    raw_symbol = str(payload.get("symbol") or "").strip()
    symbol = normalize_ashare_symbol(raw_symbol) if raw_symbol else ""
    ref_price_text = str(payload.get("reference_price") or "").strip()[:32]
    quote_note = str(payload.get("quote_note") or "").strip()[:240]
    requested_service = str(payload.get("service_id") or "").strip()
    requested_model = str(payload.get("model") or "").strip()
    command_key = str(payload.get("command_key") or f"sbx-res-{secrets.token_hex(6)}").strip()[:128]

    options = chat_options(settings_store, {"service_id": requested_service} if requested_service else {})
    models = options.get("models") or []
    chosen = None
    if requested_model:
        chosen = next(
            (
                row for row in models
                if row.get("model") == requested_model
                and (not requested_service or row.get("service_id") == requested_service)
            ),
            None,
        )
    if chosen is None and models and not requested_model:
        chosen = next((row for row in models if row.get("service_id") == "default"), models[0])
    if chosen is None:
        raise LocalSandboxError("SANDBOX_RESEARCH_MODEL_UNAVAILABLE", "尚未保存可用模型，请先在设置页配置模型服务。")

    require_sandbox_model_grant(chosen, payload)
    holdings_lines = [
        f"- {p['symbol']}: {p['quantity']}股(可卖{p['available_quantity']}), 均价¥{p['avg_cost']}, 现价¥{p['last_price']}, 浮盈¥{p['unrealized_pnl']}"
        for p in snap["positions"][:10]
    ]
    account_note = f"可用资金：¥{snap['available_cash']} | 总权益：¥{snap['total_equity']}"
    if chosen.get("remote"):
        account_note = "金额已隐藏"
        holdings_lines = [p["symbol"] for p in snap["positions"][:10]]
    holdings_block = "\n".join(holdings_lines) if holdings_lines else "当前空仓"
    target_line = f"重点标的：{symbol}" + (f"（页面参考价 ¥{ref_price_text}）" if ref_price_text else "") if symbol else "重点标的：当前沙盒模拟账户整体观察"
    prompt = (
        "你正在为本地模拟练习账户输出一份简洁、客观的 A 股沙盒研究备忘（仅供参考，不具备自动下单权限）。\n"
        f"{target_line}\n"
        f"沙盒交易日：{snap['sandbox_day']} | {account_note}\n"
        f"当前沙盒持仓：\n{holdings_block}\n"
        + (f"行情摘要：{quote_note}\n" if quote_note else "")
        + "请用中文按以下 4 点给出简明分析（总字数 400 字以内）：\n"
        "1. 当前态势与已知事实边界（明确标出缺失数据，不编造行情）；\n"
        "2. 关键观察价位或风险点；\n"
        "3. 模拟练习仓位建议（A 股 100 股整数倍与 T+1 约束）；\n"
        "4. 下一步需要核对的信息。"
    )

    chat_payload: dict[str, Any] = {
        "command_key": command_key,
        "message": prompt,
        "model": chosen["model"],
        "service_id": chosen["service_id"],
        "reasoning_effort": None,
        "context_scope": "message-only",
    }
    if chosen.get("remote"):
        from aq_next.sandbox_session_dispatcher import _redact_account_disclosures
        chat_payload["message"] = _redact_account_disclosures(prompt)
        chat_payload.update(allow_remote=payload["allow_remote"], connection_id=payload["connection_id"])

    try:
        answer = personal_chat(profile_root, profile_lease=profile_lease, store=settings_store, payload=chat_payload,
                               remote_grant_check=payload.get("_cloud_grant_check"))
    except LocalSandboxError:
        raise
    except ValueError as exc:
        raise LocalSandboxError(str(exc) or "SANDBOX_RESEARCH_MODEL_FAILED") from exc

    record = {
        "schema": RESEARCH_SCHEMA,
        "status": "COMPLETED",
        "symbol": symbol or None,
        "reference_price": ref_price_text or None,
        "model": answer["model"],
        "service_id": answer["service_id"],
        "remote": bool(chosen.get("remote")),
        "sandbox_day": snap["sandbox_day"],
        "generated_at": _now_iso(),
        "clock_basis": CLOCK_BASIS,
        "research_only": True,
        "execution_authority": False,
        "sandbox_only": True,
        "content": answer["reply"],
    }
    updated_sandbox = sandbox_store.record_research(record)
    return {**record, "sandbox": updated_sandbox}


SANDBOX_ACTIONS = frozenset({
    "local_sandbox_status",
    "local_sandbox_history",
    "local_sandbox_enable",
    "local_sandbox_pause",
    "local_sandbox_resume",
    "local_sandbox_disable",
    "local_sandbox_reset",
    "local_sandbox_adjust_cash",
    "local_sandbox_analytics",
    "local_sandbox_export",
    "local_sandbox_corporate_action",
    "local_sandbox_advance_day",
    "local_sandbox_preview_order",
    "local_sandbox_submit_order",
    "local_sandbox_cancel_order",
    "local_sandbox_close_position",
    "local_sandbox_update_price",
    "local_sandbox_research",
    "local_sandbox_team_status",
    "local_sandbox_team_config",
    "local_sandbox_team_run",
    "local_sandbox_observe_now",
    "local_sandbox_proposal_decide",
    "local_sandbox_chat",
    "local_sandbox_cloud_grant",
    "local_sandbox_dispatch",
    "local_sandbox_symbols_resolve",
    "local_sandbox_watchlist",
    "local_sandbox_strategies",
    "local_sandbox_undo",
    "local_sandbox_eod_review",
    "local_sandbox_scheduled_tasks",
    "local_sandbox_scheduled_tasks_runs",
    "local_sandbox_intraday_alerts",
    "local_sandbox_cancel_cooldown",
})
