from __future__ import annotations

import json
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from pathlib import Path
from threading import RLock
from time import time
from typing import Any, Callable, Mapping, Protocol


from .broker import BrokerCapabilityProfile, ReconciliationResult as BrokerReconciliationResult


class AccountExecutionMode(StrEnum):
    PAPER = "PAPER"
    PINGAN_SIM = "PINGAN_SIM"
    PINGAN_LIVE = "PINGAN_LIVE"


class OrderStatus(StrEnum):
    LOCAL_RESERVED = "LOCAL_RESERVED"
    SUBMITTING = "SUBMITTING"
    REPORTED = "REPORTED"
    PARTIAL_FILLED = "PARTIAL_FILLED"
    FILLED = "FILLED"
    CANCELLING = "CANCELLING"
    CANCELLED = "CANCELLED"
    PARTIAL_CANCELLED = "PARTIAL_CANCELLED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"


_TERMINAL = frozenset({
    OrderStatus.FILLED, OrderStatus.CANCELLED, OrderStatus.PARTIAL_CANCELLED,
    OrderStatus.REJECTED, OrderStatus.EXPIRED,
})


@dataclass(frozen=True)
class OrderTerms:
    symbol: str
    side: str
    quantity: int
    price: Decimal

    @classmethod
    def normalize(cls, request: Mapping[str, Any]) -> OrderTerms:
        symbol = request["symbol"].strip().upper()
        side = request["side"].strip().upper()
        quantity = Decimal(str(request["quantity"]))
        price = Decimal(str(request["price"]))
        if (
            not symbol or side not in {"BUY", "SELL"}
            or not quantity.is_finite() or quantity <= 0 or quantity != quantity.to_integral_value()
            or not price.is_finite() or price <= 0
        ):
            raise ValueError("INVALID_ORDER_TERMS")
        return cls(symbol, side, int(quantity), price)

    def serialized(self) -> str:
        return json.dumps({**asdict(self), "price": format(self.price, "f")}, sort_keys=True)


@dataclass(frozen=True)
class GatewayOrder:
    broker_order_id: str
    order_remark: str
    terms: OrderTerms
    status: OrderStatus
    filled_quantity: int = 0
    revision: int = 1


@dataclass(frozen=True)
class GatewayTrade:
    broker_trade_id: str
    broker_order_id: str
    quantity: int
    price: Decimal


@dataclass(frozen=True)
class Position:
    quantity: int
    sellable: int


@dataclass(frozen=True)
class AccountSnapshot:
    asset: Mapping[str, Decimal]
    positions: Mapping[str, Position]
    orders: tuple[GatewayOrder, ...]
    trades: tuple[GatewayTrade, ...]


@dataclass(frozen=True)
class ReconciliationResult(BrokerReconciliationResult):
    asset_differences: dict[str, Decimal] | None = None
    position_differences: dict[str, Position] | None = None
    external_manual_orders: tuple[GatewayOrder, ...] = ()
    state_drift: tuple[GatewayOrder, ...] = ()
    unresolved_differences: tuple[str, ...] = ()
    snapshot: AccountSnapshot | None = None


class MiniQMTGatewayProtocol(Protocol):
    mode: AccountExecutionMode
    account_id: str

    def submit(self, terms: OrderTerms, *, order_remark: str) -> GatewayOrder: ...
    def cancel(self, broker_order_id: str) -> GatewayOrder: ...
    def query_asset(self) -> Mapping[str, Decimal]: ...
    def query_positions(self) -> Mapping[str, Position]: ...
    def query_orders(self) -> tuple[GatewayOrder, ...]: ...
    def query_trades(self) -> tuple[GatewayTrade, ...]: ...


class GatewayUnavailable(ConnectionError):
    pass


class KillSwitch:
    def __init__(self) -> None:
        self._lock = RLock()
        self._state_path: Path | None = None
        self._active = False

    def _bind(self, state_path: Path) -> None:
        with self._lock:
            state_path = state_path.resolve()
            if self._state_path not in {None, state_path}:
                raise ValueError("KILL_SWITCH_ACCOUNT_MISMATCH")
            self._state_path = state_path
            if self._active:
                self.activate()

    @staticmethod
    def _read(db: sqlite3.Connection) -> bool:
        return bool(db.execute("SELECT active FROM kill_switch WHERE id = 1").fetchone()[0])

    @property
    def active(self) -> bool:
        with self._lock:
            if self._state_path is None:
                return self._active
            with closing(sqlite3.connect(self._state_path)) as db:
                return self._read(db)

    def _set(self, active: bool, reason: str) -> None:
        with self._lock:
            if self._state_path is None:
                self._active = active
                return
            with closing(sqlite3.connect(self._state_path)) as db, db:
                db.execute("UPDATE kill_switch SET active = ?, reason = ? WHERE id = 1", (active, reason))
            self._active = False

    def activate(self) -> None:
        self._set(True, "")

    def unlock(self, *, manual_reason: str) -> None:
        if not manual_reason.strip():
            raise ValueError("MANUAL_UNLOCK_REASON_REQUIRED")
        self._set(False, manual_reason.strip())


@dataclass(frozen=True)
class OrderRateLimiter:
    per_second: int = 5
    per_day: int = 500
    clock: Callable[[], float] = time

    def __post_init__(self) -> None:
        if not 1 <= self.per_second < 300 or not 1 <= self.per_day < 20000:
            raise ValueError("INVALID_ORDER_RATE_LIMIT")

    def reserve(self, db: sqlite3.Connection) -> bool:
        now = self.clock()
        day = datetime.fromtimestamp(now, timezone(timedelta(hours=8))).date().isoformat()
        second_count = db.execute("SELECT count(*) FROM attempts WHERE at > ?", (now - 1,)).fetchone()[0]
        day_count = db.execute("SELECT count(*) FROM attempts WHERE day = ?", (day,)).fetchone()[0]
        if second_count >= self.per_second or day_count >= self.per_day:
            return False
        db.execute("INSERT INTO attempts VALUES (?, ?)", (now, day))
        return True


class PinganMiniQMTAdapter:
    def __init__(
        self,
        mode: AccountExecutionMode,
        *,
        account_id: str,
        gateway: MiniQMTGatewayProtocol | None,
        state_path: Path,
        profile: BrokerCapabilityProfile = BrokerCapabilityProfile(),
        filing_reference: str = "",
        manual_confirmation_token: str = "",
        confirm_manual_token: Callable[[str], bool] | None = None,
        limiter: OrderRateLimiter | None = None,
        kill_switch: KillSwitch | None = None,
    ) -> None:
        self.mode = AccountExecutionMode(mode)
        self.account_id = account_id
        self.gateway = gateway
        self.profile = profile
        self.filing_reference = filing_reference
        self.manual_confirmation_token = manual_confirmation_token
        self.confirm_manual_token = confirm_manual_token
        self.limiter = limiter or OrderRateLimiter()
        self.kill_switch = kill_switch or KillSwitch()
        self.state_path = Path(state_path)
        if self._denial() is None:
            self._initialize()
            self.kill_switch._bind(self.state_path)

    @contextmanager
    def _transaction(self):
        with closing(sqlite3.connect(self.state_path)) as db, db:
            db.row_factory = sqlite3.Row
            db.execute("BEGIN IMMEDIATE")
            yield db

    def _initialize(self) -> None:
        with self._transaction() as db:
            db.execute("CREATE TABLE IF NOT EXISTS account (mode TEXT, id TEXT)")
            db.execute("CREATE TABLE IF NOT EXISTS attempts (at REAL, day TEXT)")
            db.execute("CREATE TABLE IF NOT EXISTS kill_switch (id INTEGER PRIMARY KEY, active INTEGER, reason TEXT)")
            db.execute("INSERT OR IGNORE INTO kill_switch VALUES (1, 0, '')")
            db.execute("CREATE TABLE IF NOT EXISTS balances (id INTEGER PRIMARY KEY, asset TEXT, positions TEXT)")
            db.execute("""
                CREATE TABLE IF NOT EXISTS commands (
                    key TEXT PRIMARY KEY, terms TEXT NOT NULL, status TEXT NOT NULL,
                    broker_id TEXT UNIQUE, filled INTEGER NOT NULL DEFAULT 0,
                    revision INTEGER NOT NULL DEFAULT 0
                )
            """)
            binding = db.execute("SELECT mode, id FROM account").fetchone()
            if binding is None:
                db.execute("INSERT INTO account VALUES (?, ?)", (self.mode, self.account_id))
            elif tuple(binding) != (self.mode, self.account_id):
                raise ValueError("EXECUTION_STATE_ACCOUNT_MISMATCH")

    def _denial(self) -> str | None:
        if self.mode == AccountExecutionMode.PAPER:
            return "BROKER_LOCKED"
        if self.mode == AccountExecutionMode.PINGAN_LIVE:
            if not self.profile.broker_enabled or not self.profile.live_enabled:
                return "BROKER_LOCKED"
            if (
                not self.profile.real_submit_authorized or not self.filing_reference.strip()
                or not self.manual_confirmation_token.strip() or self.confirm_manual_token is None
                or not self.confirm_manual_token(self.manual_confirmation_token)
            ):
                return "LIVE_AUTHORIZATION_REQUIRED"
        if (
            not self.account_id.strip() or self.gateway is None
            or self.gateway.mode != self.mode or self.gateway.account_id != self.account_id
            or (self.mode == AccountExecutionMode.PINGAN_SIM
                and not isinstance(self.gateway, SimulatedMiniQMTGateway))
            or (self.mode == AccountExecutionMode.PINGAN_LIVE
                and isinstance(self.gateway, SimulatedMiniQMTGateway))
        ):
            return "BROKER_LOCKED"
        return None

    @staticmethod
    def _result(status: str, calls: int = 0, broker_id: str = "") -> dict[str, Any]:
        return {"status": status, "external_call_count": calls, "broker_order_id": broker_id}

    def submit(self, request: Any) -> dict[str, Any]:
        denial = self._denial()
        if denial:
            return self._result(denial)
        try:
            key = request["command_key"].strip()
            terms = OrderTerms.normalize(request)
            if not (1 <= len(key) <= 24 and key.isascii() and key.isprintable()):
                raise ValueError("COMMAND_KEY_REQUIRED")
        except (KeyError, TypeError, AttributeError, ValueError, InvalidOperation):
            return self._result("INVALID_ORDER_REQUEST")
        with self.kill_switch._lock:
            with self._transaction() as db:
                previous = db.execute("SELECT * FROM commands WHERE key = ?", (key,)).fetchone()
                if previous is not None:
                    if OrderTerms.normalize(json.loads(previous["terms"])) != terms:
                        return self._result("IDEMPOTENT_CONFLICT")
                    return self._result(previous["status"], broker_id=previous["broker_id"] or "")
                if self.kill_switch._read(db):
                    return self._result("KILL_SWITCH_ACTIVE")
                if not self.limiter.reserve(db):
                    return self._result("RATE_LIMIT_EXCEEDED")
                db.execute(
                    "INSERT INTO commands (key, terms, status) VALUES (?, ?, ?)",
                    (key, terms.serialized(), OrderStatus.LOCAL_RESERVED),
                )
            with self._transaction() as db:
                db.execute("UPDATE commands SET status = ? WHERE key = ?", (OrderStatus.SUBMITTING, key))
            try:
                order = self.gateway.submit(terms, order_remark=key)
            except GatewayUnavailable:
                return self._result("SUBMISSION_OUTCOME_UNKNOWN", 1)
        return self._submission_result(order, expected_key=key)

    def cancel(self, order_id: str) -> dict[str, Any]:
        denial = self._denial()
        if denial:
            return self._result(denial)
        if not isinstance(order_id, str) or not order_id.strip():
            return self._result("INVALID_BROKER_ORDER_ID")
        with self._transaction() as db:
            if not self.limiter.reserve(db):
                return self._result("RATE_LIMIT_EXCEEDED")
        try:
            order = self.gateway.cancel(order_id)
        except GatewayUnavailable:
            return self._result("CANCELLATION_OUTCOME_UNKNOWN", 1, order_id)
        except KeyError:
            return self._result("BROKER_ORDER_NOT_FOUND", 1, order_id)
        if order.broker_order_id != order_id:
            return self._result("BROKER_ORDER_MISMATCH", 1)
        return self._submission_result(order)

    def apply_order_report(self, order: GatewayOrder) -> dict[str, Any]:
        denial = self._denial()
        if denial:
            return self._result(denial)
        return self._submission_result(order, calls=0)

    def _submission_result(self, order: GatewayOrder, *, expected_key: str | None = None, calls: int = 1) -> dict[str, Any]:
        if expected_key is not None and expected_key != order.order_remark:
            return self._result("BROKER_ORDER_MISMATCH", 1)
        with self._transaction() as db:
            row, finding = self._apply_order(db, order)
            if finding in {"BROKER_ORDER_MISMATCH", "INCONSISTENT_ORDER_REPORT"}:
                return self._result(finding, calls)
            status = row["status"] if row is not None else order.status
            return self._result(status, calls, order.broker_order_id)

    @staticmethod
    def _apply_order(db: sqlite3.Connection, order: GatewayOrder):
        row = db.execute("SELECT * FROM commands WHERE key = ?", (order.order_remark,)).fetchone()
        owner = db.execute("SELECT key FROM commands WHERE broker_id = ?", (order.broker_order_id,)).fetchone()
        if owner is not None and owner["key"] != order.order_remark:
            return row, "BROKER_ORDER_MISMATCH"
        if row is None:
            return None, "EXTERNAL_MANUAL_ORDER"
        if (
            row["broker_id"] not in {None, order.broker_order_id}
            or OrderTerms.normalize(json.loads(row["terms"])) != order.terms
        ):
            return row, "BROKER_ORDER_MISMATCH"
        if order.revision < row["revision"]:
            return row, "STALE_ORDER_REPORT"
        if order.revision == row["revision"]:
            if row["status"] != order.status or row["filled"] != order.filled_quantity:
                return row, "INCONSISTENT_ORDER_REPORT"
            return row, None
        if (
            row["status"] in _TERMINAL and row["status"] != order.status
            or order.filled_quantity < row["filled"]
            or order.filled_quantity > order.terms.quantity
            or (order.status == OrderStatus.REPORTED and row["status"] in {
                OrderStatus.PARTIAL_FILLED, OrderStatus.CANCELLING,
            })
            or (row["status"] == OrderStatus.CANCELLING and order.status == OrderStatus.PARTIAL_FILLED)
        ):
            return row, "INCONSISTENT_ORDER_REPORT"
        changed = row["status"] != order.status or row["filled"] != order.filled_quantity
        db.execute(
            "UPDATE commands SET broker_id = ?, filled = ?, status = ?, revision = ? WHERE key = ?",
            (order.broker_order_id, order.filled_quantity, order.status, order.revision, order.order_remark),
        )
        updated = db.execute("SELECT * FROM commands WHERE key = ?", (order.order_remark,)).fetchone()
        return updated, "ORDER_STATE_DRIFT" if changed else None

    def reconcile_account(self, previous: AccountSnapshot | None = None) -> ReconciliationResult:
        denial = self._denial()
        if denial:
            return ReconciliationResult(status=denial)
        calls = 0
        try:
            calls += 1
            asset = dict(self.gateway.query_asset())
            calls += 1
            positions = dict(self.gateway.query_positions())
            calls += 1
            orders = self.gateway.query_orders()
            calls += 1
            trades = self.gateway.query_trades()
        except GatewayUnavailable:
            return ReconciliationResult(status="GATEWAY_DISCONNECTED", external_call_count=calls)
        if (
            not asset
            or any(not isinstance(amount, Decimal) or not amount.is_finite() for amount in asset.values())
            or any(not 0 <= position.sellable <= position.quantity for position in positions.values())
        ):
            return ReconciliationResult(status="INCOMPLETE_BROKER_SNAPSHOT", external_call_count=calls)
        snapshot = AccountSnapshot(asset, positions, orders, trades)
        differences = []
        manual_orders = []
        state_drift = []
        unresolved = []
        with self._transaction() as db:
            stored = db.execute("SELECT asset, positions FROM balances WHERE id = 1").fetchone()
            if previous is None and stored is not None:
                previous = AccountSnapshot(
                    {key: Decimal(value) for key, value in json.loads(stored["asset"]).items()},
                    {key: Position(**value) for key, value in json.loads(stored["positions"]).items()},
                    (), (),
                )
            if previous is not None and previous.asset.keys() - asset.keys():
                return ReconciliationResult(
                    status="INCOMPLETE_BROKER_SNAPSHOT", external_call_count=calls,
                    differences=tuple(
                        f"ASSET_FIELD_MISSING:{key}" for key in sorted(previous.asset.keys() - asset.keys())
                    ),
                )
            db.execute("SAVEPOINT reconcile_orders")
            order_ids = set()
            managed_remarks = set()
            for order in orders:
                if order.broker_order_id in order_ids:
                    unresolved.append(f"DUPLICATE_BROKER_ORDER:{order.broker_order_id}")
                    continue
                order_ids.add(order.broker_order_id)
                _, finding = self._apply_order(db, order)
                if finding == "EXTERNAL_MANUAL_ORDER":
                    manual_orders.append(order)
                else:
                    managed_remarks.add(order.order_remark)
                if finding == "ORDER_STATE_DRIFT":
                    state_drift.append(order)
                elif finding not in {None, "EXTERNAL_MANUAL_ORDER"}:
                    unresolved.append(f"{finding}:{order.broker_order_id}")
            for row in db.execute("SELECT key, status FROM commands ORDER BY key"):
                if row["key"] not in managed_remarks and row["status"] not in _TERMINAL:
                    unresolved.append(f"LOCAL_ORDER_MISSING_AT_BROKER:{row['key']}")
            if unresolved:
                db.execute("ROLLBACK TO reconcile_orders")
            else:
                db.execute(
                    "INSERT OR REPLACE INTO balances VALUES (1, ?, ?)",
                    (json.dumps({key: str(value) for key, value in asset.items()}),
                     json.dumps({key: asdict(value) for key, value in positions.items()})),
                )
            db.execute("RELEASE reconcile_orders")
        differences.extend(f"EXTERNAL_MANUAL_ORDER:{order.broker_order_id}" for order in manual_orders)
        differences.extend(f"ORDER_STATE_DRIFT:{order.broker_order_id}" for order in state_drift)
        differences.extend(unresolved)
        asset_delta = {}
        position_delta = {}
        if previous is not None:
            for key in sorted(asset.keys() & previous.asset.keys()):
                if asset[key] != previous.asset[key]:
                    asset_delta[key] = asset[key] - previous.asset[key]
            for key in sorted(asset.keys() - previous.asset.keys()):
                differences.append(f"ASSET_FIELD_ADDED:{key}")
            for symbol in sorted(positions.keys() | previous.positions.keys()):
                old = previous.positions.get(symbol, Position(0, 0))
                new = positions.get(symbol, Position(0, 0))
                if new != old:
                    position_delta[symbol] = Position(new.quantity - old.quantity, new.sellable - old.sellable)
        return ReconciliationResult(
            status="RECONCILIATION_REQUIRED" if unresolved else "RECONCILED",
            external_call_count=calls, differences=tuple(differences),
            unresolved_differences=tuple(unresolved),
            asset_differences=asset_delta, position_differences=position_delta,
            external_manual_orders=tuple(manual_orders), state_drift=tuple(state_drift), snapshot=None if unresolved else snapshot,
        )


class SimulatedMiniQMTGateway:
    mode = AccountExecutionMode.PINGAN_SIM

    def __init__(self, account_id: str) -> None:
        self.account_id = account_id
        self.connected = True
        self.lose_next_response = False
        self.reject_next_order = False
        self.call_count = 0
        self._lock = RLock()
        self._orders: dict[str, GatewayOrder] = {}
        self._trades: list[GatewayTrade] = []
        self._asset: dict[str, Decimal] = {}
        self._positions: dict[str, Position] = {}
        self._reports: list[GatewayOrder] = []

    def disconnect(self) -> None:
        with self._lock:
            self.connected = False

    def reconnect(self) -> None:
        with self._lock:
            self.connected = True

    def seed_balances(self, *, asset: Mapping[str, Decimal], positions: Mapping[str, Position]) -> None:
        """Inject a precise cabinet snapshot, including venue-specific fees and sellable quantities."""
        with self._lock:
            self._asset = dict(asset)
            self._positions = dict(positions)

    def _call(self) -> None:
        self.call_count += 1
        if not self.connected:
            raise GatewayUnavailable("GATEWAY_DISCONNECTED")

    def _add(self, terms: OrderTerms, remark: str, status: OrderStatus) -> GatewayOrder:
        order_id = str(len(self._orders) + 1)
        order = GatewayOrder(order_id, remark, terms, status)
        self._orders[order_id] = order
        self._reports.append(order)
        return order

    def submit(self, terms: OrderTerms, *, order_remark: str) -> GatewayOrder:
        with self._lock:
            self._call()
            status = OrderStatus.REJECTED if self.reject_next_order else OrderStatus.REPORTED
            self.reject_next_order = False
            order = self._add(terms, order_remark, status)
            if self.lose_next_response:
                self.lose_next_response = False
                raise GatewayUnavailable("SUBMIT_RESPONSE_LOST")
            return order

    def add_manual_order(self, terms: OrderTerms) -> GatewayOrder:
        with self._lock:
            return self._add(terms, "", OrderStatus.REPORTED)

    def advance(
        self, broker_order_id: str, status: OrderStatus, *, filled_quantity: int | None = None,
    ) -> GatewayOrder:
        with self._lock:
            old = self._orders[broker_order_id]
            allowed = {
                OrderStatus.REPORTED: {OrderStatus.PARTIAL_FILLED, OrderStatus.FILLED, OrderStatus.CANCELLING,
                                       OrderStatus.REJECTED, OrderStatus.EXPIRED},
                OrderStatus.PARTIAL_FILLED: {OrderStatus.PARTIAL_FILLED, OrderStatus.FILLED,
                                             OrderStatus.CANCELLING, OrderStatus.EXPIRED},
                OrderStatus.CANCELLING: {OrderStatus.CANCELLED, OrderStatus.PARTIAL_CANCELLED, OrderStatus.FILLED},
            }
            if status not in allowed.get(old.status, set()):
                raise ValueError("INVALID_ORDER_TRANSITION")
            filled = old.filled_quantity if filled_quantity is None else filled_quantity
            if status == OrderStatus.FILLED and filled_quantity is None:
                filled = old.terms.quantity
            if (
                not old.filled_quantity <= filled <= old.terms.quantity
                or (status == OrderStatus.FILLED and filled != old.terms.quantity)
                or (status in {OrderStatus.PARTIAL_FILLED, OrderStatus.PARTIAL_CANCELLED}
                    and not 0 < filled < old.terms.quantity)
                or (status in {OrderStatus.CANCELLED, OrderStatus.REJECTED} and filled != 0)
                or (status not in {OrderStatus.PARTIAL_FILLED, OrderStatus.FILLED} and filled != old.filled_quantity)
            ):
                raise ValueError("INVALID_FILL_QUANTITY")
            order = replace(old, status=status, filled_quantity=filled, revision=old.revision + 1)
            self._orders[broker_order_id] = order
            self._reports.append(order)
            if filled > old.filled_quantity:
                self._trades.append(GatewayTrade(
                    str(len(self._trades) + 1), broker_order_id, filled - old.filled_quantity, old.terms.price,
                ))
            return order

    def cancel(self, broker_order_id: str) -> GatewayOrder:
        with self._lock:
            self._call()
            order = self._orders[broker_order_id]
            if order.status in _TERMINAL:
                return order
            if order.status != OrderStatus.CANCELLING:
                self.advance(broker_order_id, OrderStatus.CANCELLING)
            status = OrderStatus.PARTIAL_CANCELLED if order.filled_quantity else OrderStatus.CANCELLED
            return self.advance(broker_order_id, status)

    def drain_reports(self, *, newest_first: bool = False) -> tuple[GatewayOrder, ...]:
        with self._lock:
            reports = tuple(reversed(self._reports)) if newest_first else tuple(self._reports)
            self._reports.clear()
            return reports

    def query_asset(self) -> Mapping[str, Decimal]:
        with self._lock:
            self._call()
            return dict(self._asset)

    def query_positions(self) -> Mapping[str, Position]:
        with self._lock:
            self._call()
            return dict(self._positions)

    def query_orders(self) -> tuple[GatewayOrder, ...]:
        with self._lock:
            self._call()
            return tuple(self._orders.values())

    def query_trades(self) -> tuple[GatewayTrade, ...]:
        with self._lock:
            self._call()
            return tuple(self._trades)
