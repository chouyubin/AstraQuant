"""One-shot, user-authorized Paper limit buys on the existing runtime pump."""

from datetime import datetime, time, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import re
from threading import RLock

from aq_next.execution.paper_default_policy import instrument_key
from aq_next.providers.secret_store import atomic_write

FILE_NAME = "paper-scheduled-limit-buys.json"
ACTIONS = frozenset({
    "scheduled_limit_buy_create", "scheduled_limit_buy_list", "scheduled_limit_buy_cancel",
})
CN = timezone(timedelta(hours=8))


class ScheduledLimitBuyError(ValueError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


def _local_time(value):
    try:
        value = datetime.fromisoformat(value) if type(value) is str else None
    except ValueError:
        value = None
    if value is None or value.utcoffset() != timedelta(hours=8):
        raise ScheduledLimitBuyError("SCHEDULED_LIMIT_BUY_BEIJING_TIME_REQUIRED")
    return value.astimezone(CN)


def _session_end(at):
    clock = at.time()
    for start, end in ((time(9, 30), time(11, 30)), (time(13), time(14, 57))):
        if start <= clock < end:
            return datetime.combine(at.date(), end, CN)
    raise ScheduledLimitBuyError("SCHEDULED_LIMIT_BUY_OUTSIDE_SESSION")


def validate_dispatch_window(plan, lower, upper, max_lateness_seconds):
    at = _local_time(plan["execute_at"])
    end = min(_session_end(at), at + timedelta(seconds=max_lateness_seconds))
    if lower < at or upper >= end:
        raise ScheduledLimitBuyError("SCHEDULED_LIMIT_BUY_WINDOW_MISSED")


def is_in_stock_pool(instrument, spec):
    return (
        instrument in {instrument_key(symbol) for symbol in spec.symbols}
        and instrument not in {instrument_key(symbol) for symbol in spec.exclude_symbols}
    )


def _failure_code(exc):
    code = getattr(exc, "code", "")
    if code == "MANUAL_ORDER_REJECTED":
        code = getattr(exc.__cause__, "code", code)
    return code if type(code) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{0,159}", code) else (
        "SCHEDULED_LIMIT_BUY_EXECUTION_FAILED"
    )


class ScheduledLimitBuys:
    def __init__(self, profile_lease, account_id):
        self._lease = profile_lease
        self._account_id = account_id
        self._path = profile_lease.profile_root / FILE_NAME
        self._lock = RLock()

    def exists(self):
        return self._path.exists()

    def _read(self):
        path = self._lease.assert_store_path(self._path)
        try:
            state = json.loads(path.read_bytes())
        except FileNotFoundError:
            return {}
        if (not isinstance(state, dict) or state.get("account_id") != self._account_id
                or not isinstance(state.get("plans"), dict)):
            raise ScheduledLimitBuyError("SCHEDULED_LIMIT_BUY_STORE_INVALID")
        return state["plans"]

    def _write(self, plans):
        raw = json.dumps({"account_id": self._account_id, "plans": plans}, sort_keys=True)
        atomic_write(self._path, raw.encode("utf-8"), profile_lease=self._lease)

    def request(self, action, payload, *, spec, clock, validate_create_route=None):
        expected = {"account_id"}
        if action == "scheduled_limit_buy_create":
            expected |= {"instrument_id", "execute_at", "quantity", "limit_price"}
        elif action == "scheduled_limit_buy_cancel":
            expected.add("plan_id")
        if action not in ACTIONS or type(payload) is not dict or set(payload) != expected:
            raise ScheduledLimitBuyError("SCHEDULED_LIMIT_BUY_REQUEST_INVALID")
        if payload["account_id"] != self._account_id or spec.account_id != self._account_id:
            raise ScheduledLimitBuyError("SCHEDULED_LIMIT_BUY_ACCOUNT_MISMATCH")
        if action == "scheduled_limit_buy_create":
            at = _local_time(payload["execute_at"])
            _session_end(at)
            instrument = instrument_key(payload["instrument_id"])
            quantity, price = payload["quantity"], payload["limit_price"]
            if (not re.fullmatch(r"CN\.(SH|SZ|BJ)\.[0-9]{6}", instrument)
                    or type(quantity) is not int or quantity <= 0 or type(price) is not str
                    or not re.fullmatch(r"[0-9]{1,8}(?:\.[0-9]{1,2})?", price)
                    or Decimal(price) <= 0):
                raise ScheduledLimitBuyError("SCHEDULED_LIMIT_BUY_TERMS_INVALID")
            terms = {
                "account_id": self._account_id,
                "instrument_id": instrument,
                "execute_at": at.isoformat(),
                "quantity": quantity,
                "limit_price": format(Decimal(price), ".2f"),
            }
            plan_id = hashlib.sha256(json.dumps(terms, sort_keys=True).encode()).hexdigest()
            with self._lock:
                prior = self._read().get(plan_id)
            if prior is not None:
                return {"plan": prior}
            if not is_in_stock_pool(instrument, spec):
                raise ScheduledLimitBuyError("SCHEDULED_LIMIT_BUY_INSTRUMENT_OUTSIDE_POOL")
            if at.date().isoformat() not in spec.calendar_days:
                raise ScheduledLimitBuyError("SCHEDULED_LIMIT_BUY_TRADING_DAY_NOT_VERIFIED")
            if validate_create_route is None:
                raise ScheduledLimitBuyError("SCHEDULED_LIMIT_BUY_INTRADAY_ROUTE_REQUIRED")
            validate_create_route(spec.policy.policy_id)
            _lower, upper = clock()
            if at <= upper:
                raise ScheduledLimitBuyError("SCHEDULED_LIMIT_BUY_TIME_NOT_FUTURE")
            with self._lock:
                plans = self._read()
                if plan_id not in plans:
                    plans[plan_id] = {
                        **terms, "plan_id": plan_id, "status": "PENDING",
                        "reason_code": None, "order_id": None,
                    }
                    self._write(plans)
                return {"plan": plans[plan_id]}
        with self._lock:
            plans = self._read()
            if action == "scheduled_limit_buy_list":
                return {"plans": sorted(plans.values(), key=lambda row: row["execute_at"], reverse=True)}
            plan_id = payload["plan_id"]
            if type(plan_id) is not str or plan_id not in plans:
                raise ScheduledLimitBuyError("SCHEDULED_LIMIT_BUY_PLAN_NOT_FOUND")
            plan = plans[plan_id]
            if plan["status"] == "CANCELLED":
                return {"plan": plan}
            if plan["status"] != "PENDING":
                raise ScheduledLimitBuyError("SCHEDULED_LIMIT_BUY_ALREADY_TRIGGERED")
            plan.update(status="CANCELLED", reason_code=None)
            self._write(plans)
            return {"plan": plan}

    def _finish(self, plan_id, status, reason=None, order_id=None):
        with self._lock:
            plans = self._read()
            plans[plan_id].update(status=status, reason_code=reason, order_id=order_id)
            self._write(plans)

    def run_due(self, lower, upper, *, max_lateness_seconds, submit, replay):
        """Dispatch at most one due plan per pump pass; reread exact receipts first."""
        with self._lock:
            plans = self._read()
            due = sorted(
                (plan for plan in plans.values() if plan["status"] in {"PENDING", "WAITING"}
                 and _local_time(plan["execute_at"]) <= lower),
                key=lambda plan: (plan["execute_at"], plan["plan_id"]),
            )
            if not due:
                return
            def needs_resolution(plan):
                return plan["reason_code"] == "SCHEDULED_LIMIT_BUY_RESULT_UNKNOWN"

            # An uncertain older receipt should not starve other due plans.
            plan = min(due, key=lambda row: needs_resolution(row))
            plan_id = plan["plan_id"]
            was_triggered = plan["status"] == "WAITING"
            if not was_triggered:
                plan.update(status="WAITING", reason_code="SCHEDULED_LIMIT_BUY_SUBMITTING")
                self._write(plans)
        order = {
            "command_key": "scheduled-limit-buy:" + plan_id,
            "instrument_id": plan["instrument_id"], "side": "BUY",
            "quantity": plan["quantity"], "limit_price": plan["limit_price"],
        }
        try:
            receipt = replay(**order) if was_triggered else None
        except Exception:
            if not needs_resolution(plan):
                self._finish(plan_id, "WAITING", "SCHEDULED_LIMIT_BUY_RESULT_UNKNOWN")
            return
        if receipt is None:
            try:
                validate_dispatch_window(plan, lower, upper, max_lateness_seconds)
                receipt = submit(plan, order)
            except Exception as exc:
                code = _failure_code(exc)
                if ("RESULT_UNKNOWN" in code
                        or code in {"PAPER_SESSION_LEDGER_DIVERGED", "PENDING_COMMIT_TIMING_UNVERIFIED"}):
                    if not needs_resolution(plan):
                        self._finish(plan_id, "WAITING", "SCHEDULED_LIMIT_BUY_RESULT_UNKNOWN")
                    return
                status = "EXPIRED" if code == "SCHEDULED_LIMIT_BUY_WINDOW_MISSED" else "FAILED"
                self._finish(plan_id, status, code)
                return
        if receipt.get("state") == "ACCEPTED" and type(receipt.get("order_id")) is str:
            self._finish(plan_id, "ACCEPTED", order_id=receipt["order_id"])
        elif not needs_resolution(plan):
            self._finish(plan_id, "WAITING", "SCHEDULED_LIMIT_BUY_RESULT_UNKNOWN")
