"""Observe an existing Paper account through ordinary product HTTP routes.

This driver deliberately does not replace the product clock, market adapter,
model client, scheduler, Risk, PreTrade, or Paper fill resolver. It copies the
locally protected model binding into a fresh isolated profile, then uses the
same bootstrap HTTP routes as the UI. A one-run technical-flow observation is
kept separate from action coverage, complete natural trading-day observation,
candidate technical acceptance, and user acceptance. HOLD is a valid natural
task result and is never rewritten as a trade. Broker, Live, and real
submission remain disabled. An explicit
``--adopt-configured`` mode runs the same full flow on an already-created
configured/assembled CONFIG/7 account from current owner facts only: it never
reads source-profile credentials or reinitializes the account.
"""
from __future__ import annotations

import argparse
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
from pathlib import Path
import re
import time
from http.server import ThreadingHTTPServer
from threading import Thread
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.execution.paper_default_policy import instrument_key
from aq_next.paper_runtime_resources import PaperRuntimeResourceError, WindowsNtpClock
from aq_next.persistence.ledger import TERMINAL as LEDGER_TERMINAL
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.settings import LLMSettingsStore
from aq_next.web import handler_for_bootstrap


SOURCE_PROFILE = Path("build/user-paper-uat-20260922/profile")
_UAT_UNBOUNDED_MODEL_CALLS = 1_000_000
_MODEL_INTENTS = ("BUY", "ADD", "REDUCE", "EXIT", "HOLD")
_MODEL_INTENT_SET = frozenset(_MODEL_INTENTS)
_BUSINESS_ACTIONS = ("BUY", "ADD", "REDUCE", "SELL", "EXIT", "HOLD")
_USER_ACCEPTANCE_TASKS = (
    "START", "EXPLAIN_A_ROUND", "VIEW_ORDERS", "PAUSE_OR_EMERGENCY_STOP",
    "RESUME", "REVIEW",
)
_DIAGNOSTIC_SAFE_CODES = frozenset({
    "ACTIVE", "CLOSED", "ENGINEERING_VALIDATION", "FAILED", "IDLE",
    "MODEL_CAPABILITY_NOT_READY", "NOT_READY", "OPENED", "OPENED_NOW",
    "PAPER", "PAPER_CLOCK_UNAVAILABLE", "PAPER_FILL_NOT_READY",
    "PAPER_MODEL_INFERENCE_NOT_READY", "PAPER_TRUSTED_CLOCK_NOT_READY",
    "PAUSED", "READY", "REAL_DATA_NOT_READY", "RUNNING", "STARTED",
    "STARTING", "STOPPED", "SUCCEEDED", "TRUSTED_CLOCK_NOT_READY",
    "WAITING", "WAITING_FOR_NEXT_RUN",
})


class HttpFailure(RuntimeError):
    def __init__(self, status: int, code: str) -> None:
        super().__init__(f"HTTP_{status}:{code}")
        self.status = status
        self.code = code


def _safe_error(raw: bytes) -> str:
    try:
        value = json.loads(raw.decode("utf-8", errors="replace"))
        candidate = value.get("code") or value.get("error") if isinstance(value, dict) else None
    except Exception:
        candidate = None
    if not isinstance(candidate, str):
        return "REQUEST_FAILED"
    # Avoid writing provider messages, URLs, or credentials to the evidence file.
    return re.sub(r"[^A-Z0-9_.:-]", "_", candidate.upper())[:96] or "REQUEST_FAILED"


class ProductHttp:
    def __init__(self, application) -> None:
        self.application = application
        handler = handler_for_bootstrap(application)
        handler.log_message = lambda _self, *_args: None
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self.thread = Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.server.server_port}"
        self.token = ""

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=10)

    def get(self, path: str):
        try:
            with urlopen(self.base + path, timeout=60) as response:
                raw = response.read()
        except HTTPError as exc:
            raise HttpFailure(exc.code, _safe_error(exc.read())) from None
        return json.loads(raw.decode("utf-8")) if raw else None

    def text(self, path: str) -> str:
        try:
            with urlopen(self.base + path, timeout=60) as response:
                return response.read().decode("utf-8", errors="replace")
        except HTTPError as exc:
            raise HttpFailure(exc.code, _safe_error(exc.read())) from None

    def post(self, action: str, payload: dict):
        request = Request(
            self.base + "/api/workbench/" + action,
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "X-AQN-CSRF": self.token,
                "Origin": self.base,
            },
            method="POST",
        )
        try:
            with urlopen(request, timeout=600) as response:
                raw = response.read()
        except HTTPError as exc:
            raise HttpFailure(exc.code, _safe_error(exc.read())) from None
        except URLError as exc:
            raise RuntimeError("HTTP_TRANSPORT_UNAVAILABLE") from exc
        return json.loads(raw.decode("utf-8")) if raw else None

    def initialize(self) -> dict[str, int]:
        self.get("/health")
        pages = {}
        for path in ("/index.html", "/settings.html", "/simulation.html"):
            try:
                self.text(path)
                pages[path] = 200
            except HttpFailure as exc:
                pages[path] = exc.status
                raise
        script = self.text("/workbench.js")
        first = script.splitlines()[0]
        self.token = json.loads(first.partition("=")[2].rstrip(";"))
        if not self.token:
            raise RuntimeError("CSRF_TOKEN_MISSING")
        return pages


def _load_model_binding(source: Path) -> tuple[dict, str]:
    config, key = LLMSettingsStore(source).connection_settings()
    if not config.enabled or not config.quick_model or not key:
        raise RuntimeError("SAVED_MODEL_BINDING_NOT_READY")
    names = (
        "provider_type", "display_name", "deep_model", "quick_model", "base_url",
        "protocol", "deployment", "api_key_ref", "reasoning_effort", "timeout",
        "max_retries", "max_output_tokens", "max_input_bytes", "budget_max_calls",
        "budget_total_units", "budget_max_request_units", "enabled",
    )
    payload = {name: getattr(config, name) for name in names}
    payload["api_key"] = key
    return payload, config.quick_model


def _unbounded_model_budget(payload: dict) -> dict:
    """Lift only the fresh UAT profile's local budget above this test horizon.

    The saved source profile is never modified. The provider's per-request
    limit stays intact, while a 30-day real-clock run cannot exhaust the
    copied low default call/units totals after a sequence of natural HOLDs.
    """
    try:
        per_request = Decimal(payload["budget_max_request_units"])
        total = Decimal(payload["budget_total_units"])
        if (not per_request.is_finite() or per_request <= 0
                or not total.is_finite() or total <= 0):
            raise InvalidOperation
    except (KeyError, TypeError, InvalidOperation) as exc:
        raise RuntimeError("UAT_MODEL_BUDGET_CONFIGURATION_INVALID") from exc
    result = dict(payload)
    result["budget_max_calls"] = _UAT_UNBOUNDED_MODEL_CALLS
    result["budget_total_units"] = format(
        max(total, per_request * _UAT_UNBOUNDED_MODEL_CALLS), "f"
    )
    return result


def _slot_for_local_time(now: datetime, *, allow_next_session: bool) -> tuple[datetime, bool]:
    if not isinstance(now, datetime) or now.tzinfo is not None:
        raise RuntimeError("UAT_SCHEDULE_TIME_INVALID")
    if now.strftime("%H:%M:%S") >= "14:50:00" and not allow_next_session:
        raise RuntimeError("INSUFFICIENT_REMAINING_TRADING_SESSION")
    if now.strftime("%H:%M:%S") < "09:30:00":
        slot = now.replace(hour=9, minute=45, second=0, microsecond=0)
    elif now.strftime("%H:%M:%S") < "14:39:00":
        slot = now.replace(second=0, microsecond=0) + timedelta(minutes=6)
    else:
        # After the late-afternoon cutoff, keep a valid in-session slot in the
        # daily manifest. The real PaperScheduler will seal today's missed
        # slot and advance to the next source-verified trading date.
        slot = now.replace(hour=14, minute=45, second=0, microsecond=0)
    missed = (
        now >= slot + timedelta(seconds=600)
        or now.strftime("%H:%M:%S") >= "15:00:00"
    )
    return slot, missed


def _slot_after_real_time(*, allow_next_session: bool = False) -> tuple[str, str, str, bool]:
    reading = None
    for attempt in range(3):
        try:
            reading = WindowsNtpClock()()
            break
        except PaperRuntimeResourceError as exc:
            # A transient Windows Time Service/UDP response can fail one
            # startup probe even while an already-running Paper host still
            # holds a fresh, valid NTP lease. Retry only that same fixed
            # provider a small bounded number of times; never substitute the
            # local wall clock or a different source.
            if exc.code != "PAPER_TRUSTED_CLOCK_NOT_READY" or attempt == 2:
                raise
            time.sleep(0.5 * (attempt + 1))
    if reading is None:  # Defensive: the bounded loop must always return or raise.
        raise RuntimeError("PAPER_TRUSTED_CLOCK_NOT_READY")
    if reading.origin != WindowsNtpClock.PROVIDER_ID:
        raise RuntimeError("TRUSTED_CLOCK_ORIGIN_INVALID")
    # Use the explicit UTC+08 conversion to avoid depending on host locale.
    from datetime import timezone
    now = reading.lower.astimezone(timezone(timedelta(hours=8))).replace(tzinfo=None)
    slot, missed = _slot_for_local_time(now, allow_next_session=allow_next_session)
    slot_text = slot.strftime("%H:%M:%S")
    if slot_text >= "14:50:00":
        raise RuntimeError("INSUFFICIENT_REMAINING_TRADING_SESSION")
    return reading.lower.isoformat(), slot_text, slot.date().isoformat(), missed


def _validated_symbols(values) -> tuple[str, ...]:
    if not isinstance(values, (list, tuple)) or not 1 <= len(values) <= 8:
        raise RuntimeError("UAT_SYMBOL_LIST_INVALID")
    normalized = tuple(instrument_key(value) for value in values)
    if (
        any(not re.fullmatch(r"CN\.(?:SH|SZ)\.[0-9]{6}", value) for value in normalized)
        or len(set(normalized)) != len(normalized)
    ):
        raise RuntimeError("UAT_SYMBOL_LIST_INVALID")
    return normalized


def _validated_bound_symbols(values) -> tuple[str, ...]:
    """Validate symbols already owned by CONFIG/7 or bound UAT evidence."""
    if not isinstance(values, (list, tuple)) or not 1 <= len(values) <= 10_000:
        raise RuntimeError("UAT_SYMBOL_LIST_INVALID")
    normalized = tuple(instrument_key(value) for value in values)
    if (
        any(not re.fullmatch(r"CN\.(?:SH|SZ|BJ)\.[0-9]{6}", value) for value in normalized)
        or len(set(normalized)) != len(normalized)
    ):
        raise RuntimeError("UAT_SYMBOL_LIST_INVALID")
    return normalized


def _configuration_symbols(values: tuple[str, ...]) -> list[str]:
    return [f"{value.rsplit('.', 1)[1]}.{value.split('.')[1]}" for value in values]


def _decimal_value(value):
    try:
        number = Decimal(str(value))
        return number if number.is_finite() else None
    except (InvalidOperation, TypeError, ValueError):
        return None


def _daily_partial_fill_proof(order_id: str, order: dict):
    """Check a settled partial-fill order against its original Ledger payload."""
    terms = order.get("terms")
    progress = order.get("fill_progress")
    result = order.get("result")
    if (
        type(terms) is not dict or type(progress) is not dict or type(result) is not dict
        or order.get("order_id") != order_id or order.get("state") != "FILLED"
    ):
        return None
    quantity = terms.get("quantity")
    fills = progress.get("fills")
    if type(quantity) is not int or quantity <= 0 or type(fills) is not list or not fills:
        return None
    for owner, key, expected in (
        (progress, "filled_quantity", quantity), (progress, "remaining_quantity", 0),
        (progress, "cancelled_quantity", 0), (result, "filled_quantity", quantity),
        (result, "remaining_quantity", 0), (result, "cancelled_quantity", 0),
    ):
        if type(owner.get(key)) is not int or owner[key] != expected:
            return None

    total_quantity = 0
    total_gross = Decimal(0)
    total_fees = Decimal(0)
    event_ids: set[str] = set()
    digests: set[str] = set()
    for fill in fills:
        if type(fill) is not dict:
            return None
        fill_quantity = fill.get("quantity")
        gross = _decimal_value(fill.get("gross"))
        fees = _decimal_value(fill.get("fees"))
        event_id = fill.get("event_identity")
        digest = fill.get("raw_facts_digest")
        if (
            type(fill_quantity) is not int or fill_quantity <= 0
            or gross is None or gross <= 0 or fees is None or fees < 0
            or type(event_id) is not str or not event_id or event_id in event_ids
            or type(digest) is not str or re.fullmatch(r"[0-9a-f]{64}", digest) is None
            or digest in digests
            or any(type(fill.get(key)) is not str for key in (
                "occurred_at", "available_at", "confirmed_at",
            ))
        ):
            return None
        total_quantity += fill_quantity
        total_gross += gross
        total_fees += fees
        if (
            type(fill.get("cumulative_quantity")) is not int
            or fill["cumulative_quantity"] != total_quantity
            or _decimal_value(fill.get("cumulative_gross")) != total_gross
            or _decimal_value(fill.get("cumulative_fees")) != total_fees
        ):
            return None
        event_ids.add(event_id)
        digests.add(digest)

    last_fill = fills[-1]
    evidence = result.get("evidence")
    daily_bar = evidence.get("daily_bar") if type(evidence) is dict else None
    if (
        total_quantity != quantity
        or _decimal_value(progress.get("cumulative_gross")) != total_gross
        or _decimal_value(progress.get("cumulative_fees")) != total_fees
        or result.get("fill_quantity") != last_fill.get("quantity")
        or _decimal_value(result.get("gross")) != _decimal_value(last_fill.get("gross"))
        or _decimal_value(result.get("fees")) != _decimal_value(last_fill.get("fees"))
        or _decimal_value(result.get("cumulative_gross")) != total_gross
        or _decimal_value(result.get("cumulative_fees")) != total_fees
        or result.get("fee_lines") != last_fill.get("fee_lines")
        or result.get("cumulative_fee_lines") != progress.get("cumulative_fee_lines")
        or last_fill.get("cumulative_fee_lines") != progress.get("cumulative_fee_lines")
        or result.get("event_identity") != last_fill.get("event_identity")
        or result.get("raw_facts_digest") != last_fill.get("raw_facts_digest")
        or result.get("confirmed_at") != last_fill.get("confirmed_at")
        or type(evidence) is not dict or evidence.get("kind") != "EVENT"
        or evidence.get("instrument_id") != terms.get("instrument_id")
        or evidence.get("target_date") != terms.get("target_date")
        or evidence.get("occurred_at") != last_fill.get("occurred_at")
        or evidence.get("available_at") != last_fill.get("available_at")
        or type(daily_bar) is not dict or daily_bar.get("daily_bar_complete") is not True
        or daily_bar.get("instrument_id") != terms.get("instrument_id")
        or daily_bar.get("trading_day") != terms.get("target_date")
    ):
        return None
    return {"fills": fills, "fees": total_fees}


def _capture_sell_allocation_observations(ledger: dict, previous=None) -> dict:
    """Retain exact accepted SELL allocations before Ledger consumes them."""
    if previous is None:
        observations = {}
    elif type(previous) is dict:
        observations = deepcopy(previous)
    else:
        return {"_invalid_observations": True}
    orders = ledger.get("orders") if type(ledger) is dict else None
    lots = ledger.get("lots") if type(ledger) is dict else None
    if type(orders) is not dict or type(lots) is not list:
        return observations
    lots_by_id = {}
    for lot in lots:
        if type(lot) is dict and type(lot.get("order_id")) is str:
            lots_by_id.setdefault(lot["order_id"], []).append(lot)
    for order_id, order in orders.items():
        if type(order_id) is not str or type(order) is not dict:
            continue
        terms = order.get("terms")
        progress = order.get("fill_progress")
        allocations = order.get("lot_allocations")
        if (
            order.get("state") not in {"ACCEPTED", "AWAITING_EVIDENCE"}
            or type(terms) is not dict
            or terms.get("side") != "SELL" or type(progress) is not dict
            or type(progress.get("filled_quantity")) is not int
            or progress["filled_quantity"] != 0
            or type(progress.get("remaining_quantity")) is not int
            or progress.get("remaining_quantity") != terms.get("quantity")
            or type(progress.get("cancelled_quantity")) is not int
            or progress.get("cancelled_quantity") != 0
            or progress.get("fills") != []
            or type(allocations) is not list or not allocations
            or type(terms.get("quantity")) is not int
        ):
            continue
        lot_ids = [row.get("lot_id") for row in allocations if type(row) is dict]
        quantities = [row.get("quantity") for row in allocations if type(row) is dict]
        if (
            len(lot_ids) != len(allocations)
            or any(type(lot_id) is not str for lot_id in lot_ids)
            or len(set(lot_ids)) != len(lot_ids)
            or any(type(value) is not int or value <= 0 for value in quantities)
            or sum(quantities) != terms["quantity"]
        ):
            continue
        allocated_lots = []
        for lot_id in lot_ids:
            matches = lots_by_id.get(lot_id, [])
            if len(matches) != 1:
                allocated_lots = []
                break
            lot = matches[0]
            allocated_lots.append({
                name: deepcopy(lot.get(name))
                for name in ("order_id", "instrument_id", "quantity", "sellable_date", "cost")
            })
        if len(allocated_lots) != len(allocations):
            continue
        candidate = {
            "schema_id": "AQN-UAT-SELL-LOT-ALLOCATION-OBSERVATION/1",
            "account_id": ledger.get("account_id"),
            "ledger_version": ledger.get("version"),
            "order_id": order_id,
            "state": order["state"],
            "terms": deepcopy(terms),
            "lot_allocations": deepcopy(allocations),
            "allocated_lots": allocated_lots,
        }
        previous_observation = observations.get(order_id)
        if previous_observation is None:
            observations[order_id] = candidate
        elif type(previous_observation) is not dict or any(previous_observation.get(name) != candidate[name]
                for name in ("schema_id", "account_id", "order_id", "terms", "lot_allocations", "allocated_lots")):
            observations[order_id] = {"conflict": True}
    return observations


def _indexed_sell_lot_snapshots(
    symbol_orders, observations, ledger, buy_lots, lot_quantities, lot_costs,
    indexed_lot_ids,
):
    """Replay captured indexed-lot states in Ledger acceptance chronology."""
    quantities = {lot_id: lot_quantities[lot_id] for lot_id in indexed_lot_ids}
    costs = {lot_id: lot_costs[lot_id] for lot_id in indexed_lot_ids}
    if any(type(cost) is not Decimal for cost in costs.values()):
        return None

    records = []
    for sell_id, order in symbol_orders.items():
        terms = order.get("terms") if type(order) is dict else None
        if (
            type(terms) is not dict or terms.get("side") != "SELL"
            or order.get("state") != "FILLED"
            or type(order.get("fill_progress")) is not dict
        ):
            continue
        proof = _daily_partial_fill_proof(sell_id, order)
        observed = observations.get(sell_id)
        allocations = observed.get("lot_allocations") if type(observed) is dict else None
        allocation_ids = [
            row.get("lot_id") for row in allocations if type(row) is dict
        ] if type(allocations) is list else []
        if not indexed_lot_ids.intersection(
            lot_id for lot_id in allocation_ids if type(lot_id) is str
        ):
            continue
        if (
            proof is None or type(observed) is not dict
            or observed.get("schema_id") != "AQN-UAT-SELL-LOT-ALLOCATION-OBSERVATION/1"
            or observed.get("account_id") != ledger.get("account_id")
            or observed.get("order_id") != sell_id
            or observed.get("state") not in {"ACCEPTED", "AWAITING_EVIDENCE"}
            or observed.get("terms") != terms
            or type(observed.get("ledger_version")) is not int
            or type(ledger.get("version")) is not int
            or observed["ledger_version"] > ledger["version"]
            or type(allocations) is not list
            or type(observed.get("allocated_lots")) is not list
            or order.get("lot_allocations") != []
        ):
            return None
        quantity = terms.get("quantity")
        captured = observed["allocated_lots"]
        captured_by_id = {
            row.get("order_id"): row for row in captured
            if type(row) is dict and type(row.get("order_id")) is str
        }
        if (
            type(quantity) is not int or quantity <= 0
            or len(captured_by_id) != len(captured)
            or len(captured) != len(allocations)
            or len(allocation_ids) != len(allocations)
            or any(type(lot_id) is not str for lot_id in allocation_ids)
            or len(set(allocation_ids)) != len(allocation_ids)
            or set(allocation_ids) != set(captured_by_id)
            or any(type(row.get("quantity")) is not int or row["quantity"] <= 0
                   for row in allocations)
            or sum(row["quantity"] for row in allocations) != quantity
            or not indexed_lot_ids.issubset(set(buy_lots))
        ):
            return None
        records.append((observed["ledger_version"], sell_id, order, proof, allocations, captured_by_id))

    versions = [record[0] for record in records]
    if len(versions) != len(set(versions)):
        return None

    snapshots = {}
    for _version, sell_id, order, proof, allocations, captured_by_id in sorted(records):
        for allocation in allocations:
            lot_id = allocation["lot_id"]
            if lot_id not in buy_lots:
                return None
            if lot_id not in indexed_lot_ids:
                continue
            lot = buy_lots[lot_id]
            captured = captured_by_id[lot_id]
            expected_quantity = quantities[lot_id]
            expected_cost = costs[lot_id]
            try:
                captured_symbol = instrument_key(captured.get("instrument_id"))
            except (TypeError, ValueError):
                return None
            if (
                captured.get("quantity") != expected_quantity
                or captured_symbol != instrument_key(lot["instrument_id"])
                or captured.get("sellable_date") != lot.get("sellable_date")
                or _decimal_value(captured.get("cost")) != expected_cost
            ):
                return None
            snapshots[(sell_id, lot_id)] = (expected_quantity, expected_cost)

        remaining_allocations = {
            row["lot_id"]: row["quantity"] for row in allocations
        }
        for fill in proof["fills"]:
            remaining = fill.get("quantity")
            if type(remaining) is not int or remaining <= 0:
                return None
            consumed_cost = Decimal(0)
            indexed_only = all(row["lot_id"] in indexed_lot_ids for row in allocations)
            for allocation in allocations:
                lot_id = allocation["lot_id"]
                available = remaining_allocations[lot_id]
                take = min(available, remaining)
                if take <= 0:
                    continue
                if lot_id in indexed_lot_ids:
                    before_quantity = quantities[lot_id]
                    if before_quantity < take:
                        return None
                    before_cost = costs[lot_id]
                    allocated_cost = (
                        before_cost if take == before_quantity
                        else (before_cost * take / before_quantity).quantize(Decimal("0.01"))
                    )
                    quantities[lot_id] = before_quantity - take
                    costs[lot_id] = before_cost - allocated_cost
                    consumed_cost += allocated_cost
                remaining_allocations[lot_id] -= take
                remaining -= take
                if remaining == 0:
                    break
            fill_cost_basis = _decimal_value(fill.get("cost_basis"))
            if (
                remaining != 0 or fill_cost_basis is None
                or (indexed_only and fill_cost_basis != consumed_cost)
            ):
                return None
        if any(remaining_allocations.values()):
            return None

    for lot_id in indexed_lot_ids:
        lot = buy_lots[lot_id]
        if (
            lot.get("quantity") != quantities[lot_id]
            or _decimal_value(lot.get("cost")) != costs[lot_id]
        ):
            return None
    return snapshots


def _full_trade_cycle(
    ledger: dict, symbols: tuple[str, ...], *, sell_allocation_observations=None,
) -> dict:
    """Verify a fully closed, fee-bearing BUY then T+1 SELL from Ledger facts."""
    orders = ledger.get("orders")
    lots = ledger.get("lots")
    if not isinstance(orders, dict) or not isinstance(lots, list):
        return {"status": "LEDGER_PROJECTION_INVALID"}
    observations = sell_allocation_observations
    if observations is None:
        observations = {}
    if type(observations) is not dict:
        observations = {"_invalid_observations": True}

    def matches_symbol(value, symbol):
        try:
            return instrument_key(value) == symbol
        except (TypeError, ValueError):
            return False

    for symbol in symbols:
        symbol_orders = {
            order_id: order for order_id, order in orders.items()
            if isinstance(order, dict)
            and isinstance(order.get("terms"), dict)
            and matches_symbol(order["terms"].get("instrument_id"), symbol)
        }
        buys = {
            order_id: order for order_id, order in symbol_orders.items()
            if order.get("state") == "FILLED" and order["terms"].get("side") == "BUY"
        }
        if not buys:
            continue

        lots_by_id: dict[str, list[dict]] = {}
        for lot in lots:
            if type(lot) is dict and type(lot.get("order_id")) is str:
                lots_by_id.setdefault(lot["order_id"], []).append(lot)
        buy_lots: dict[str, dict] = {}
        lot_quantities: dict[str, int] = {}
        lot_costs: dict[str, Decimal | None] = {}
        buy_lot_ids: dict[str, list[str]] = {}
        settled_fees: dict[str, Decimal] = {}
        valid_buys = True
        for buy_id, order in buys.items():
            terms = order["terms"]
            quantity, target_date = terms.get("quantity"), terms.get("target_date")
            if type(buy_id) is not str or type(quantity) is not int or quantity <= 0:
                valid_buys = False
                break
            progress = order.get("fill_progress")
            proof = _daily_partial_fill_proof(buy_id, order) if type(progress) is dict else None
            if type(progress) is dict and proof is None:
                valid_buys = False
                break
            if proof is None:
                result = order.get("result")
                fee = _decimal_value(result.get("fees")) if type(result) is dict else None
                ids = [buy_id]
                fills = [None]
                if fee is None or len(lots_by_id.get(buy_id, [])) != 1:
                    valid_buys = False
                    break
            else:
                fee, fills = proof["fees"], proof["fills"]
                ids = [f"{buy_id}:F{index}" for index in range(1, len(fills) + 1)]
                parent_lots = [
                    lot for lot_id, matches in lots_by_id.items()
                    if lot_id == buy_id or lot_id.startswith(buy_id + ":F")
                    for lot in matches
                ]
                if (
                    len(parent_lots) != len(ids)
                    or any(len(lots_by_id.get(lot_id, [])) != 1 for lot_id in ids)
                ):
                    valid_buys = False
                    break
            for lot_id, fill in zip(ids, fills):
                lot = lots_by_id[lot_id][0]
                lot_quantity = quantity if fill is None else fill["quantity"]
                fill_cost = None if fill is None else (
                    _decimal_value(fill["gross"]) + _decimal_value(fill["fees"])
                )
                current_quantity = lot.get("quantity")
                if (
                    type(current_quantity) is not int or not 0 <= current_quantity <= lot_quantity
                    or not matches_symbol(lot.get("instrument_id"), symbol)
                    or type(target_date) is not str
                    or type(lot.get("sellable_date")) is not str
                    or lot["sellable_date"] <= target_date
                    or (fill is not None and lot.get("order_id") != lot_id)
                ):
                    valid_buys = False
                    break
                buy_lots[lot_id] = lot
                lot_quantities[lot_id] = lot_quantity
                lot_costs[lot_id] = fill_cost
            if not valid_buys:
                break
            buy_lot_ids[buy_id] = ids
            settled_fees[buy_id] = fee
        if not valid_buys:
            continue

        indexed_lot_ids = {
            lot_id for buy_id, lot_ids in buy_lot_ids.items()
            for lot_id in lot_ids if lot_id != buy_id
        }
        indexed_sell_snapshots = _indexed_sell_lot_snapshots(
            symbol_orders,
            observations,
            ledger,
            buy_lots,
            lot_quantities,
            lot_costs,
            indexed_lot_ids,
        )
        if indexed_sell_snapshots is None:
            continue

        sold_by_lot: dict[str, int] = {}
        sell_order_ids: list[str] = []
        for sell_id, order in symbol_orders.items():
            terms = order.get("terms") or {}
            if order.get("state") != "FILLED" or terms.get("side") != "SELL":
                continue
            quantity, target_date = terms.get("quantity"), terms.get("target_date")
            if type(quantity) is not int or quantity <= 0 or type(target_date) is not str:
                continue
            progress = order.get("fill_progress")
            if type(progress) is dict:
                proof = _daily_partial_fill_proof(sell_id, order)
                observed = observations.get(sell_id)
                if (
                    proof is None or type(observed) is not dict
                    or observed.get("schema_id") != "AQN-UAT-SELL-LOT-ALLOCATION-OBSERVATION/1"
                    or observed.get("account_id") != ledger.get("account_id")
                    or observed.get("order_id") != sell_id
                    or observed.get("state") not in {"ACCEPTED", "AWAITING_EVIDENCE"}
                    or observed.get("terms") != terms
                    or type(observed.get("ledger_version")) is not int
                    or type(ledger.get("version")) is not int
                    or observed["ledger_version"] > ledger["version"]
                    or type(observed.get("lot_allocations")) is not list
                    or type(observed.get("allocated_lots")) is not list
                ):
                    continue
                allocations = observed["lot_allocations"]
                captured = observed["allocated_lots"]
                captured_by_id = {
                    lot.get("order_id"): lot for lot in captured
                    if type(lot) is dict and type(lot.get("order_id")) is str
                }
                fee = proof["fees"]
                if len(captured_by_id) != len(captured) or len(captured) != len(allocations):
                    continue
            else:
                result = order.get("result")
                fee = _decimal_value(result.get("fees")) if type(result) is dict else None
                allocations = order.get("lot_allocations")
                captured_by_id = None
                if fee is None or type(allocations) is not list:
                    continue
            allocation_ids = [item.get("lot_id") for item in allocations if type(item) is dict]
            if (
                not allocations or len(allocation_ids) != len(allocations)
                or any(type(lot_id) is not str for lot_id in allocation_ids)
                or len(set(allocation_ids)) != len(allocation_ids)
                or any(type(item.get("quantity")) is not int or item["quantity"] <= 0
                       for item in allocations)
                or sum(item.get("quantity", 0) for item in allocations) != quantity
                or (captured_by_id is not None and set(allocation_ids) != set(captured_by_id))
            ):
                continue
            pending: dict[str, int] = {}
            valid_allocations = True
            for allocation in allocations:
                lot_id, allocated = allocation["lot_id"], allocation.get("quantity")
                lot = buy_lots.get(lot_id)
                original_quantity = lot_quantities.get(lot_id)
                if (
                    lot is None or type(allocated) is not int or allocated <= 0
                    or original_quantity is None or allocated > original_quantity
                    or type(lot.get("sellable_date")) is not str
                    or target_date < lot["sellable_date"]
                    or sold_by_lot.get(lot_id, 0) + allocated > original_quantity
                ):
                    valid_allocations = False
                    break
                if captured_by_id is not None:
                    captured_lot = captured_by_id[lot_id]
                    if lot_id in indexed_lot_ids:
                        expected_snapshot = indexed_sell_snapshots.get((sell_id, lot_id))
                        snapshot_mismatch = (
                            expected_snapshot is None
                            or captured_lot.get("quantity") != expected_snapshot[0]
                            or _decimal_value(captured_lot.get("cost")) != expected_snapshot[1]
                        )
                    else:
                        snapshot_mismatch = (
                            captured_lot.get("quantity") != original_quantity
                            or (lot_costs[lot_id] is not None
                                and _decimal_value(captured_lot.get("cost")) != lot_costs[lot_id])
                        )
                    if (
                        snapshot_mismatch
                        or not matches_symbol(captured_lot.get("instrument_id"), symbol)
                        or captured_lot.get("sellable_date") != lot.get("sellable_date")
                    ):
                        valid_allocations = False
                        break
                pending[lot_id] = allocated
            if not valid_allocations:
                continue
            for lot_id, allocated in pending.items():
                sold_by_lot[lot_id] = sold_by_lot.get(lot_id, 0) + allocated
            settled_fees[sell_id] = fee
            sell_order_ids.append(sell_id)

        complete_buy_ids = [
            buy_id for buy_id, order in buys.items()
            if type(order["terms"].get("quantity")) is int
            and sum(sold_by_lot.get(lot_id, 0) for lot_id in buy_lot_ids.get(buy_id, ()))
                >= order["terms"]["quantity"]
        ]
        if len(complete_buy_ids) != len(buys):
            continue
        relevant_orders = [
            order for order in orders.values()
            if isinstance(order, dict) and isinstance(order.get("terms"), dict)
            and any(matches_symbol(order["terms"].get("instrument_id"), item) for item in symbols)
        ]
        if any(order.get("state") not in LEDGER_TERMINAL for order in relevant_orders):
            return {"status": "RELATED_ORDER_PENDING", "instrument_id": symbol}
        if any(
            isinstance(lot, dict)
            and type(lot.get("quantity")) is int and lot["quantity"] > 0
            for lot in lots
        ):
            return {"status": "POSITION_REMAINS", "instrument_id": symbol}
        try:
            pnl = _decimal_value(ledger.get("realized_pnl"))
            if any(order.get("state") == "FILLED" and order_id not in settled_fees
                   for order_id, order in symbol_orders.items()):
                raise InvalidOperation
            fees = sum(
                settled_fees[order_id]
                for order_id, order in symbol_orders.items() if order.get("state") == "FILLED"
            )
            if pnl is None or not fees.is_finite():
                raise InvalidOperation
        except (InvalidOperation, TypeError, ValueError):
            return {"status": "PNL_OR_FEES_INVALID", "instrument_id": symbol}
        if fees <= 0:
            return {"status": "PNL_OR_FEES_UNPROVEN", "instrument_id": symbol}
        buy_id = complete_buy_ids[0]
        first_lot_id = buy_lot_ids[buy_id][0]
        return {
            "status": "BUY_T1_SELL_FILLED",
            "instrument_id": symbol,
            "buy_order_ids": complete_buy_ids,
            "sell_order_ids": sell_order_ids,
            "sellable_date": buy_lots[first_lot_id]["sellable_date"],
            "realized_pnl": format(pnl, ".2f"),
            "fees": format(fees, ".2f"),
            "remaining_quantity": 0,
        }
    return {"status": "BUY_T1_SELL_NOT_OBSERVED"}


def _task_summary(state: dict) -> dict | None:
    task = (state.get("scheduler") or {}).get("last_task")
    if not isinstance(task, dict):
        return None
    outcome = task.get("outcome") if isinstance(task.get("outcome"), dict) else {}
    acceptances = outcome.get("automatic_acceptances")
    rows = [row for row in acceptances if isinstance(row, dict)] if isinstance(acceptances, list) else []
    acceptance_records = []
    for row in rows:
        receipt = row.get("receipt") if type(row.get("receipt")) is dict else {}
        order_id = receipt.get("order_id")
        acceptance_records.append({
            "action": _observed_action(row.get("action")),
            "status": row.get("status"),
            "order_id": (
                order_id if type(order_id) is str
                and re.fullmatch(r"[A-Za-z0-9._:-]{1,160}", order_id) else None
            ),
        })
    return {
        "task_key": task.get("task_key"),
        "status": task.get("status"),
        "scheduled_for": task.get("scheduled_for"),
        "started_at": task.get("started_at"),
        "finished_at": task.get("finished_at"),
        "clock_origin": task.get("clock_origin"),
        "automatic_acceptance": outcome.get("automatic_acceptance"),
        "failure_code": outcome.get("code"),
        "runner_reason": outcome.get("runner_reason"),
        "actions": [row["action"] for row in acceptance_records],
        "acceptance_statuses": [row.get("status") for row in rows],
        "acceptance_records": acceptance_records,
        "order_ids": [
            row["order_id"] for row in acceptance_records if row["order_id"]
        ],
    }


def _observed_action(value: object) -> str:
    return value if type(value) is str and value in _MODEL_INTENT_SET else "UNKNOWN_ACTION"


def _identity_digest(identity: dict) -> str:
    if type(identity) is not dict:
        raise RuntimeError("UAT_OBSERVATION_ACCOUNT_IDENTITY_INVALID")
    payload = json.dumps(identity, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _new_acceptance_dimensions() -> dict:
    return {
        "schema": "AQN-UAT-ACCEPTANCE-DIMENSIONS/1",
        "automated_technical_flow": {
            "status": "NOT_RUN",
            "scope": "ONE_NATURAL_TASK_RESTART_RECOVERY_AND_CONFIRMED_PAUSE",
            "full_project_technical_acceptance": "NOT_ESTABLISHED",
        },
        "action_coverage": {
            action: {
                "controlled_capability": "NOT_VERIFIED_BY_RUNTIME_OBSERVATION",
                "natural_observation": "NOT_OBSERVED",
                "model_intent": (
                    action if action in _MODEL_INTENT_SET
                    else "NOT_A_MODEL_INTENT_SELL_IS_A_LEDGER_ORDER_SIDE"
                ),
                "execution_evidence": "NOT_OBSERVED",
                "task_keys": [],
                "task_observation_ids": [],
                "order_ids": [],
                "filled_order_ids": [],
                "order_observations": [],
                "acceptance_statuses": [],
            }
            for action in _BUSINESS_ACTIONS
        },
        "natural_observation": {
            "required_consecutive_complete_trading_days": 5,
            "account_identity_sha256": None,
            "account_identity_status": "NOT_BOUND",
            "candidate_identity_status": "NOT_EXPOSED_BY_PRODUCT_WORKBENCH",
            "candidate_technical_acceptance_status": "NOT_AVAILABLE_FROM_PRODUCT_WORKBENCH",
            "observed_tasks": [],
            "observed_task_fingerprints": [],
            "observed_trading_dates": [],
            "complete_trading_dates": [],
            "observation_sessions": [],
            "continuity_interruptions": [],
            "complete_day_count": 0,
            "status": "NOT_READY",
        },
        "user_acceptance": {
            "status": "NOT_RECORDED",
            "required_tasks": list(_USER_ACCEPTANCE_TASKS),
            "task_statuses": {task: "NOT_RECORDED" for task in _USER_ACCEPTANCE_TASKS},
        },
    }


def _acceptance_dimensions(evidence: dict) -> dict:
    dimensions = evidence.get("acceptance_dimensions")
    if dimensions is None:
        dimensions = _new_acceptance_dimensions()
        evidence["acceptance_dimensions"] = dimensions
    if (
        type(dimensions) is not dict
        or dimensions.get("schema") != "AQN-UAT-ACCEPTANCE-DIMENSIONS/1"
        or type(dimensions.get("action_coverage")) is not dict
        or type(dimensions.get("natural_observation")) is not dict
        or type(dimensions.get("user_acceptance")) is not dict
    ):
        raise RuntimeError("UAT_ACCEPTANCE_DIMENSIONS_INVALID")
    return dimensions


def _begin_observation_session(evidence: dict, identity: dict) -> dict:
    dimensions = _acceptance_dimensions(evidence)
    natural = dimensions["natural_observation"]
    identity_sha256 = _identity_digest(identity)
    prior_identity = natural.get("account_identity_sha256")
    if prior_identity is not None and prior_identity != identity_sha256:
        raise RuntimeError("UAT_OBSERVATION_ACCOUNT_IDENTITY_MISMATCH")
    natural["account_identity_sha256"] = identity_sha256
    natural["account_identity_status"] = "VERIFIED_BY_PRODUCT_HTTP_PREFLIGHT"

    sessions = natural.get("observation_sessions")
    interruptions = natural.get("continuity_interruptions")
    if type(sessions) is not list or type(interruptions) is not list:
        raise RuntimeError("UAT_OBSERVATION_HISTORY_INVALID")
    now = datetime.now(timezone.utc).isoformat()
    for prior in sessions:
        if type(prior) is dict and prior.get("status") == "IN_PROGRESS":
            interruptions.append({
                "observed_at": now,
                "kind": "PRIOR_SESSION_CHECKPOINT_LEFT_IN_PROGRESS",
                "session_sequence": prior.get("sequence"),
                "effect": "CONTINUITY_NOT_PROVEN",
            })
    session = {
        "sequence": len(sessions) + 1,
        "started_at": now,
        "ended_at": None,
        "account_identity_sha256": identity_sha256,
        "candidate_identity_status": "NOT_EXPOSED_BY_PRODUCT_WORKBENCH",
        "observed_task_keys": [],
        "observed_task_observation_ids": [],
        "observed_trading_dates": [],
        "complete_natural_trading_day": False,
        "session_integrity": "NOT_PROVEN_BY_SINGLE_TASK_HTTP_SNAPSHOTS",
        "status": "IN_PROGRESS",
    }
    sessions.append(session)
    natural["status"] = "NOT_READY"
    return session


def _task_order_observations(task: dict, ledger: dict) -> list[dict]:
    records = task.get("acceptance_records")
    records = [row for row in records if type(row) is dict] if type(records) is list else []
    orders = ledger.get("orders") if type(ledger.get("orders")) is dict else {}
    output = []
    seen = set()
    for record in records:
        action = _observed_action(record.get("action"))
        order_id = record.get("order_id")
        if (
            type(order_id) is not str
            or re.fullmatch(r"[A-Za-z0-9._:-]{1,160}", order_id) is None
            or (action, order_id) in seen
        ):
            continue
        seen.add((action, order_id))
        order = orders.get(order_id)
        if type(order) is not dict:
            output.append({
                "action": action,
                "order_id": order_id,
                "ledger_match": False,
                "order_state": None,
                "side": None,
                "fill_status": "NOT_PROVEN",
                "filled_quantity": None,
                "fill_count": 0,
                "order_snapshot_sha256": None,
            })
            continue
        terms = order.get("terms") if type(order.get("terms")) is dict else {}
        side = terms.get("side") if terms.get("side") in {"BUY", "SELL"} else None
        fill = (
            _ledger_order_fill_evidence(order_id, order, side)
            if side is not None else {"order_observed": False, "fill_status": "SIDE_UNKNOWN"}
        )
        rendered = json.dumps(order, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
        output.append({
            "action": action,
            "order_id": order_id,
            "ledger_match": True,
            "order_state": order.get("state"),
            "side": side,
            "fill_status": fill.get("fill_status", "NOT_PROVEN"),
            "filled_quantity": fill.get("filled_quantity"),
            "fill_count": fill.get("fill_count", 0),
            "order_snapshot_sha256": hashlib.sha256(rendered.encode("utf-8")).hexdigest(),
        })
    return output


def _task_observation_fingerprint(task: dict, ledger: dict) -> str:
    fields = (
        "task_key", "status", "scheduled_for", "started_at", "finished_at",
        "clock_origin", "actions", "acceptance_statuses", "acceptance_records",
        "order_ids", "failure_code", "runner_reason",
    )
    payload = {name: task.get(name) for name in fields}
    payload["linked_order_observations"] = _task_order_observations(task, ledger)
    rendered = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(rendered.encode("utf-8")).hexdigest()


def _record_linked_order_fact(
    evidence: dict,
    task_key: str,
    task_observation_id: str,
    order_observation: dict,
    account_identity_sha256: str,
) -> bool:
    if order_observation.get("ledger_match") is not True:
        return False
    action = order_observation.get("action")
    side = order_observation.get("side")
    expected_side = (
        "BUY" if action in {"BUY", "ADD"}
        else "SELL" if action in {"REDUCE", "EXIT"}
        else None
    )
    coverage = _acceptance_dimensions(evidence)["action_coverage"]
    targets = []
    if expected_side is not None and side == expected_side:
        targets.append(coverage[action])
    if side == "SELL":
        targets.append(coverage["SELL"])

    changed = False
    order_id = order_observation["order_id"]
    fill_status = order_observation.get("fill_status")
    snapshot_hash = order_observation.get("order_snapshot_sha256")
    for item in targets:
        prior_orders = item["order_observations"]
        prior_state = (item["execution_evidence"], item["natural_observation"])
        if order_id not in item["order_ids"]:
            item["order_ids"].append(order_id)
            changed = True
        if not any(
            previous.get("task_key") == task_key
            and previous.get("order_id") == order_id
            and previous.get("order_snapshot_sha256") == snapshot_hash
            for previous in prior_orders if type(previous) is dict
        ):
            prior_orders.append({
                "task_key": task_key,
                "task_observation_id": task_observation_id,
                "account_identity_sha256": account_identity_sha256,
                **order_observation,
            })
            changed = True
        if task_key and task_key not in item["task_keys"]:
            item["task_keys"].append(task_key)
            changed = True
        if task_observation_id not in item["task_observation_ids"]:
            item["task_observation_ids"].append(task_observation_id)
            changed = True
        if fill_status in {"FILLED", "PARTIALLY_FILLED"}:
            if order_id not in item["filled_order_ids"]:
                item["filled_order_ids"].append(order_id)
                changed = True
        if item["filled_order_ids"]:
            verified_fill_statuses = {
                previous.get("fill_status")
                for previous in prior_orders
                if type(previous) is dict
                and previous.get("order_id") in item["filled_order_ids"]
                and previous.get("account_identity_sha256") == account_identity_sha256
            }
            if "FILLED" in verified_fill_statuses or item["execution_evidence"] == "FILLED":
                item["execution_evidence"] = "FILLED"
            elif (
                "PARTIALLY_FILLED" in verified_fill_statuses
                or item["execution_evidence"] == "PARTIALLY_FILLED"
            ):
                item["execution_evidence"] = "PARTIALLY_FILLED"
            else:
                item["execution_evidence"] = "FILL_OBSERVED"
        elif item["order_ids"]:
            item["execution_evidence"] = "ORDER_OBSERVED_FILL_NOT_PROVEN"
        if side == "SELL":
            item["natural_observation"] = (
                "SELL_FILL_OBSERVED" if item["filled_order_ids"]
                else "SELL_ORDER_OBSERVED_FILL_NOT_PROVEN"
            )
        changed = changed or prior_state != (
            item["execution_evidence"], item["natural_observation"],
        )
    return changed


def _ledger_order_fill_evidence(order_id: str, order: dict, expected_side: str) -> dict:
    terms = order.get("terms") if type(order.get("terms")) is dict else {}
    state = order.get("state")
    result = order.get("result") if type(order.get("result")) is dict else {}
    if terms.get("side") != expected_side:
        return {"order_observed": False, "fill_status": "SIDE_MISMATCH"}
    observed = {"order_observed": True, "order_state": state, "fill_status": "NOT_PROVEN"}
    if state == "FILLED":
        if type(order.get("fill_progress")) is dict:
            proof = _daily_partial_fill_proof(order_id, order)
            if proof is not None:
                observed.update(
                    fill_status="FILLED",
                    filled_quantity=terms.get("quantity"),
                    fill_count=len(proof["fills"]),
                )
        else:
            quantity = terms.get("quantity")
            gross = _decimal_value(result.get("gross"))
            fees = _decimal_value(result.get("fees"))
            if (
                type(quantity) is int and quantity > 0
                and gross is not None and gross > 0
                and fees is not None and fees >= 0
            ):
                observed.update(
                    fill_status="FILLED", filled_quantity=quantity,
                    fill_count=1,
                )
    elif state == "PARTIALLY_FILLED":
        progress = order.get("fill_progress")
        fills = progress.get("fills") if type(progress) is dict else None
        result_quantity = result.get("filled_quantity")
        valid_fills = (
            type(fills) is list and bool(fills)
            and all(
                type(fill) is dict
                and type(fill.get("quantity")) is int and fill["quantity"] > 0
                and _decimal_value(fill.get("gross")) is not None
                and _decimal_value(fill.get("gross")) > 0
                and _decimal_value(fill.get("fees")) is not None
                and _decimal_value(fill.get("fees")) >= 0
                and type(fill.get("event_identity")) is str and fill["event_identity"]
                and type(fill.get("raw_facts_digest")) is str
                and re.fullmatch(r"[0-9a-f]{64}", fill["raw_facts_digest"]) is not None
                and all(type(fill.get(name)) is str for name in (
                    "occurred_at", "available_at", "confirmed_at",
                ))
                for fill in fills
            )
        )
        quantity = sum(fill["quantity"] for fill in fills) if valid_fills else 0
        if (
            valid_fills and type(progress.get("filled_quantity")) is int
            and progress["filled_quantity"] == quantity
            and result_quantity == quantity
        ):
            observed.update(
                fill_status="PARTIALLY_FILLED", filled_quantity=quantity,
                fill_count=len(fills),
            )
    return observed


def _record_observed_task(
    evidence: dict, session: dict, task: dict, ledger: dict,
) -> dict | None:
    dimensions = _acceptance_dimensions(evidence)
    natural = dimensions["natural_observation"]
    observations = natural.get("observed_tasks")
    fingerprints = natural.get("observed_task_fingerprints")
    if type(observations) is not list or type(fingerprints) is not list:
        raise RuntimeError("UAT_OBSERVATION_HISTORY_INVALID")
    task_key = task.get("task_key")
    order_observations = _task_order_observations(task, ledger)
    fingerprint = _task_observation_fingerprint(task, ledger)
    if fingerprint in fingerprints:
        return None
    actions = task.get("actions") if type(task.get("actions")) is list else []
    actions = [_observed_action(action) for action in actions]
    statuses = task.get("acceptance_statuses")
    statuses = list(statuses) if type(statuses) is list else []
    acceptance_records = task.get("acceptance_records")
    acceptance_records = (
        [row for row in acceptance_records if type(row) is dict]
        if type(acceptance_records) is list else []
    )
    scheduled_for = task.get("scheduled_for")
    natural_date = None
    if isinstance(scheduled_for, str):
        try:
            scheduled = datetime.fromisoformat(scheduled_for)
            if scheduled.tzinfo is not None:
                scheduled = scheduled.astimezone(timezone(timedelta(hours=8)))
            natural_date = scheduled.date().isoformat()
        except ValueError:
            natural_date = None
    observed_at = datetime.now(timezone.utc).isoformat()
    prior_for_key = [
        row for row in observations
        if type(row) is dict and row.get("task_key") == task_key
    ] if task_key else []
    observation_id = "task-observation-" + fingerprint
    row = {
        "observation_id": observation_id,
        "observation_fingerprint": fingerprint,
        "revision_for_task_key": len(prior_for_key) + 1,
        "supersedes_observation_id": (
            prior_for_key[-1].get("observation_id") if prior_for_key else None
        ),
        "task_key": task_key,
        "status": task.get("status"),
        "scheduled_for": scheduled_for,
        "natural_date_from_product_schedule": natural_date,
        "started_at": task.get("started_at"),
        "finished_at": task.get("finished_at"),
        "clock_origin": task.get("clock_origin"),
        "actions": actions,
        "acceptance_statuses": statuses,
        "acceptance_records": acceptance_records,
        "order_observations": order_observations,
        "observed_at": observed_at,
        "session_integrity": "TASK_SNAPSHOT_ONLY_FULL_DAY_NOT_PROVEN",
        "counts_toward_five_day_requirement": False,
    }
    observations.append(row)
    fingerprints.append(fingerprint)
    session.setdefault("observed_task_observation_ids", []).append(observation_id)
    if task_key and task_key not in session["observed_task_keys"]:
        session["observed_task_keys"].append(task_key)
    if natural_date and natural_date not in natural["observed_trading_dates"]:
        natural["observed_trading_dates"].append(natural_date)
    if natural_date and natural_date not in session["observed_trading_dates"]:
        session["observed_trading_dates"].append(natural_date)
    coverage = dimensions["action_coverage"]
    for index, action in enumerate(actions):
        if action not in _MODEL_INTENT_SET:
            continue
        item = coverage.get(action)
        if type(item) is not dict:
            raise RuntimeError("UAT_ACTION_COVERAGE_INVALID")
        item["natural_observation"] = "MODEL_INTENT_OBSERVED"
        if task_key and task_key not in item["task_keys"]:
            item["task_keys"].append(task_key)
        if observation_id not in item["task_observation_ids"]:
            item["task_observation_ids"].append(observation_id)
        status = statuses[index] if index < len(statuses) else None
        item["acceptance_statuses"].append(status)

    for order_observation in order_observations:
        _record_linked_order_fact(
            evidence, task_key, observation_id, order_observation,
            session.get("account_identity_sha256"),
        )
    return row


def _refresh_tracked_linked_orders(
    evidence: dict, ledger: dict, session: dict, identity: dict,
) -> bool:
    if type(ledger) is not dict or type(session) is not dict or type(identity) is not dict:
        raise RuntimeError("UAT_OBSERVATION_LEDGER_ACCOUNT_IDENTITY_MISMATCH")
    dimensions = _acceptance_dimensions(evidence)
    natural = dimensions["natural_observation"]
    identity_sha256 = _identity_digest(identity)
    if (
        session.get("account_identity_sha256") != identity_sha256
        or natural.get("account_identity_sha256") != identity_sha256
        or type(identity.get("account_id")) is not str
        or ledger.get("account_id") != identity.get("account_id")
    ):
        raise RuntimeError("UAT_OBSERVATION_LEDGER_ACCOUNT_IDENTITY_MISMATCH")
    observations = natural.get("observed_tasks")
    if type(observations) is not list:
        raise RuntimeError("UAT_OBSERVATION_HISTORY_INVALID")

    changed = False
    tracked_links = set()
    for task_observation in observations:
        if type(task_observation) is not dict:
            continue
        task_key = task_observation.get("task_key")
        task_observation_id = task_observation.get("observation_id")
        receipt_records = task_observation.get("acceptance_records")
        prior_orders = (
            receipt_records if type(receipt_records) is list
            else task_observation.get("order_observations")
        )
        if (
            type(task_key) is not str or not task_key
            or type(task_observation_id) is not str or not task_observation_id
            or type(prior_orders) is not list
        ):
            continue
        for prior in prior_orders:
            if type(prior) is not dict:
                continue
            action = _observed_action(prior.get("action"))
            order_id = prior.get("order_id")
            if (
                type(order_id) is not str
                or re.fullmatch(r"[A-Za-z0-9._:-]{1,160}", order_id) is None
                or (task_key, action, order_id) in tracked_links
            ):
                continue
            tracked_links.add((task_key, action, order_id))
            current = _task_order_observations({
                "acceptance_records": [{"action": action, "order_id": order_id}],
            }, ledger)[0]
            if current.get("ledger_match") is not True:
                continue
            changed = _record_linked_order_fact(
                evidence, task_key, task_observation_id, current, identity_sha256,
            ) or changed
    return changed


def _finish_observation_session(evidence: dict, session: dict | None) -> None:
    if session is None:
        return
    dimensions = _acceptance_dimensions(evidence)
    natural = dimensions["natural_observation"]
    pause = evidence.get("test_cleanup_pause")
    session["ended_at"] = datetime.now(timezone.utc).isoformat()
    session["status"] = "INCOMPLETE_OBSERVATION"
    session["complete_natural_trading_day"] = False
    session["session_integrity"] = "NOT_PROVEN_BY_SINGLE_TASK_HTTP_SNAPSHOTS"
    if type(pause) is dict:
        confirmed = pause.get("confirmed") is True or pause.get("plan_state") == "PAUSED"
        session["end_event"] = "CONFIRMED_CLEANUP_PAUSE" if confirmed else "CLEANUP_PAUSE_UNCONFIRMED"
        natural["continuity_interruptions"].append({
            "observed_at": session["ended_at"],
            "kind": session["end_event"],
            "session_sequence": session["sequence"],
            "effect": "CONTINUITY_NOT_PROVEN",
        })
    elif evidence.get("failure"):
        session["end_event"] = "RUN_FAILED_OR_INCOMPLETE"
        natural["continuity_interruptions"].append({
            "observed_at": session["ended_at"],
            "kind": "RUN_FAILED_OR_INCOMPLETE",
            "session_sequence": session["sequence"],
            "failure_code": evidence["failure"],
            "effect": "CONTINUITY_NOT_PROVEN",
        })
    else:
        session["end_event"] = "BOUNDED_RUN_ENDED"
    natural["complete_trading_dates"] = []
    natural["complete_day_count"] = 0
    natural["candidate_identity_status"] = "NOT_EXPOSED_BY_PRODUCT_WORKBENCH"
    natural["candidate_technical_acceptance_status"] = "NOT_AVAILABLE_FROM_PRODUCT_WORKBENCH"
    natural["status"] = "NOT_READY"
    dimensions["user_acceptance"]["status"] = "NOT_RECORDED"


def _workbench_checkpoint(state: dict) -> dict:
    """Project only live acceptance state needed to review a long UAT run."""
    application = state.get("application") if isinstance(state.get("application"), dict) else {}
    scheduler = state.get("scheduler") if isinstance(state.get("scheduler"), dict) else {}
    readiness = state.get("readiness") if isinstance(state.get("readiness"), dict) else {}
    return {
        "schema": "AQN-UAT-WORKBENCH-CHECKPOINT/1",
        "stage": state.get("stage"),
        "user_paper_uat": state.get("user_paper_uat"),
        "application_status": application.get("status"),
        "application_reasons": application.get("reasons"),
        "readiness": {
            name: readiness.get(name) if type(readiness.get(name)) is bool else None
            for name in ("model", "data", "clock", "fill", "policy")
        },
        "scheduler": {
            "plan_state": scheduler.get("plan_state"),
            "worker_status": scheduler.get("worker_status"),
            "next_run_at": scheduler.get("next_run_at"),
            "last_task": _task_summary(state),
        },
        "broker_enabled": state.get("broker_enabled") is True,
        "live_enabled": state.get("live_enabled") is True,
    }


def _diagnostic_code(value: object) -> str | None:
    """Keep only a known, stable enum value from runtime diagnostics."""
    if value is None:
        return None
    if type(value) is dict:
        value = value.get("code") or value.get("error_code") or value.get("reason")
    if type(value) is not str:
        return "PRESENT_REDACTED"
    return value if value in _DIAGNOSTIC_SAFE_CODES else "PRESENT_REDACTED"


def _open_diagnostic_checkpoint(
    state: dict, opened: dict, sequence: int | str,
) -> dict:
    """Capture a timestamped, allowlisted snapshot immediately after Open."""
    checkpoint = _workbench_checkpoint(state)
    application = state.get("application") if type(state) is dict else None
    runtime = state.get("runtime") if type(state) is dict else None
    scheduler = state.get("scheduler") if type(state) is dict else None
    ledger = runtime.get("ledger") if type(runtime) is dict else None
    worker = application.get("scheduler_worker") if type(application) is dict else None
    paper_orders = application.get("paper_order_capability") if type(application) is dict else None
    clock = application.get("clock") if type(application) is dict else None
    if type(application) is not dict:
        application = {}
    if type(scheduler) is not dict:
        scheduler = {}
    if type(ledger) is not dict:
        ledger = {}
    if type(worker) is not dict:
        worker = {}
    if type(paper_orders) is not dict:
        paper_orders = {}
    if type(clock) is not dict:
        clock = {}

    def enum_value(value: object) -> str | None:
        return _diagnostic_code(value)

    reasons = checkpoint.get("application_reasons")
    safe_reasons = (
        [enum_value(value) or "UNKNOWN" for value in reasons[:16]]
        if type(reasons) is list else []
    )
    orders = ledger.get("orders")
    lots = ledger.get("lots")
    return {
        "schema": "AQN-UAT-OPEN-DIAGNOSTIC/1",
        "observed_at": datetime.now(timezone.utc).isoformat(),
        "time_source": "LOCAL_PROCESS_TIME_EVIDENCE_ONLY",
        "sequence": sequence,
        "phase": "AFTER_OPEN",
        "open": {
            "status": enum_value(opened.get("status")) if type(opened) is dict else None,
            "host_origin": enum_value(opened.get("host_origin")) if type(opened) is dict else None,
        },
        "workbench": {
            "stage": enum_value(checkpoint.get("stage")),
            "application_status": enum_value(checkpoint.get("application_status")),
            "application_reasons": safe_reasons,
            "readiness": checkpoint.get("readiness"),
            "scheduler": {
                "plan_state": enum_value(scheduler.get("plan_state")),
                "process_state": enum_value(scheduler.get("process_state")),
                "worker_status": enum_value(scheduler.get("worker_status")),
            },
            "broker_enabled": checkpoint.get("broker_enabled"),
            "live_enabled": checkpoint.get("live_enabled"),
        },
        "application": {
            "mode": enum_value(application.get("mode")),
            "broker_capability": application.get("broker_capability")
            if type(application.get("broker_capability")) is bool else None,
            "live_capability": application.get("live_capability")
            if type(application.get("live_capability")) is bool else None,
            "live_submit": paper_orders.get("live_submit")
            if type(paper_orders.get("live_submit")) is bool else None,
            "scheduler_worker": {
                "enabled": worker.get("enabled") if type(worker.get("enabled")) is bool else None,
                "running": worker.get("running") if type(worker.get("running")) is bool else None,
                "last_error": _diagnostic_code(worker.get("last_error")),
            },
            "clock": {
                "trusted": clock.get("trusted") if type(clock.get("trusted")) is bool else None,
                "status": enum_value(clock.get("status")),
                "code": enum_value(clock.get("code")),
                "sample_age_seconds": clock.get("sample_age_seconds")
                if type(clock.get("sample_age_seconds")) in (int, float) else None,
                "max_sample_age_seconds": clock.get("max_sample_age_seconds")
                if type(clock.get("max_sample_age_seconds")) in (int, float) else None,
            },
        },
        "ledger": {
            "account_id": ledger.get("account_id") if type(ledger.get("account_id")) is str else None,
            "version": ledger.get("version") if type(ledger.get("version")) is int else None,
            "read_enabled": ledger.get("read_enabled") if type(ledger.get("read_enabled")) is bool else None,
            "new_enabled": ledger.get("new_enabled") if type(ledger.get("new_enabled")) is bool else None,
            "tail_enabled": ledger.get("tail_enabled") if type(ledger.get("tail_enabled")) is bool else None,
            "hard_lock": ledger.get("hard_lock") if type(ledger.get("hard_lock")) is bool else None,
            "orders_count": len(orders) if type(orders) is dict else None,
            "lots_count": len(lots) if type(lots) is list else None,
        },
    }


def _ledger_summary(state: dict) -> dict:
    runtime = state.get("runtime") if isinstance(state.get("runtime"), dict) else {}
    ledger = runtime.get("ledger") if isinstance(runtime.get("ledger"), dict) else {}
    return {
        "account_id": ledger.get("account_id"),
        "version": ledger.get("version"),
        "origin": ledger.get("origin"),
        "initial_cash": ledger.get("initial_cash"),
        "cash": ledger.get("cash"),
        "available_cash": ledger.get("available_cash"),
        "realized_pnl": ledger.get("realized_pnl"),
        "orders": ledger.get("orders"),
        "lots": ledger.get("lots"),
        "read_enabled": ledger.get("read_enabled"),
        "new_enabled": ledger.get("new_enabled"),
        "tail_enabled": ledger.get("tail_enabled"),
        "hard_lock": ledger.get("hard_lock"),
        "timing_pending": ledger.get("timing_pending"),
        "broker_capability": runtime.get("broker_capability"),
        "live_capability": runtime.get("live_capability"),
    }


_LEGACY_LEDGER_FIELDS = {
    "version", "initial_cash", "cash", "available_cash", "realized_pnl",
    "orders", "lots", "broker_capability", "live_capability",
}
_TERMINAL_ORDER_STATES = set(LEDGER_TERMINAL)
_ORDER_TRANSITIONS = {
    "ACCEPTED": {"ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED"} | _TERMINAL_ORDER_STATES,
    "AWAITING_EVIDENCE": {"AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED"} | _TERMINAL_ORDER_STATES,
    "UNRESOLVED": {"UNRESOLVED", "PARTIALLY_FILLED"} | _TERMINAL_ORDER_STATES,
    "PARTIALLY_FILLED": {"PARTIALLY_FILLED"} | _TERMINAL_ORDER_STATES,
    **{state: {state} for state in _TERMINAL_ORDER_STATES},
}


def _validate_ledger_continuity(prior: dict, current: dict) -> None:
    """Prove that recovery retained the prior durable ledger projection."""
    if type(prior) is not dict or type(current) is not dict:
        raise RuntimeError("UAT_RESUME_LEDGER_MISMATCH")
    prior_version = prior.get("version")
    current_version = current.get("version")
    if (
        type(prior_version) is not int
        or type(current_version) is not int
        or current_version < prior_version
        or prior.get("initial_cash") != current.get("initial_cash")
    ):
        raise RuntimeError("UAT_RESUME_LEDGER_MISMATCH")
    for field in ("account_id", "origin"):
        if field in prior and prior.get(field) != current.get(field):
            raise RuntimeError("UAT_RESUME_LEDGER_MISMATCH")
    if current_version == prior_version:
        if _LEGACY_LEDGER_FIELDS.issubset(prior):
            if any(prior.get(field) != current.get(field) for field in prior):
                raise RuntimeError("UAT_RESUME_LEDGER_SAME_VERSION_CHANGED")
        elif prior != current:
            raise RuntimeError("UAT_RESUME_LEDGER_SAME_VERSION_CHANGED")
        return
    prior_orders = prior.get("orders")
    current_orders = current.get("orders")
    if not isinstance(prior_orders, dict) or not isinstance(current_orders, dict):
        raise RuntimeError("UAT_RESUME_LEDGER_MISMATCH")
    for order_id, old in prior_orders.items():
        new = current_orders.get(order_id)
        if type(old) is not dict or type(new) is not dict:
            raise RuntimeError("UAT_RESUME_LEDGER_HISTORY_MISSING")
        if old.get("terms") != new.get("terms"):
            raise RuntimeError("UAT_RESUME_ORDER_TERMS_CHANGED")
        old_state = old.get("state")
        new_state = new.get("state")
        if new_state not in _ORDER_TRANSITIONS.get(old_state, set()):
            raise RuntimeError("UAT_RESUME_ORDER_STATE_INVALID")
        if old_state in _TERMINAL_ORDER_STATES and old != new:
            raise RuntimeError("UAT_RESUME_TERMINAL_ORDER_CHANGED")


def _resume_evidence(
    path: Path | None, profile: Path, symbols: tuple[str, ...] | None,
    acceptance_target: str,
) -> dict:
    """Load and bind a continuation to the exact prior UAT/profile identity."""
    if path is None or not path.is_file():
        raise RuntimeError("UAT_RESUME_EVIDENCE_REQUIRED")
    try:
        evidence = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise RuntimeError("UAT_RESUME_EVIDENCE_INVALID") from exc
    if type(evidence) is not dict or evidence.get("schema") != "AQN-REAL-CLOCK-PAPER-UAT/1":
        raise RuntimeError("UAT_RESUME_EVIDENCE_INVALID")
    try:
        recorded_profile = Path(evidence["profile"]).resolve()
    except (KeyError, TypeError, OSError) as exc:
        raise RuntimeError("UAT_RESUME_PROFILE_MISMATCH") from exc
    if recorded_profile != profile:
        raise RuntimeError("UAT_RESUME_PROFILE_MISMATCH")
    try:
        recorded_symbols = _validated_bound_symbols(evidence.get("symbols"))
    except RuntimeError as exc:
        raise RuntimeError("UAT_RESUME_EVIDENCE_INVALID") from exc
    if list(recorded_symbols) != evidence.get("symbols"):
        raise RuntimeError("UAT_RESUME_EVIDENCE_INVALID")
    if symbols is not None and _validated_bound_symbols(symbols) != recorded_symbols:
        raise RuntimeError("UAT_RESUME_SYMBOL_MISMATCH")
    if evidence.get("acceptance_target") != acceptance_target:
        raise RuntimeError("UAT_RESUME_TARGET_MISMATCH")
    if (
        evidence.get("mode") != "PAPER"
        or evidence.get("broker_capability") is not False
        or evidence.get("live_capability") is not False
        or evidence.get("real_submission") is not False
    ):
        raise RuntimeError("UAT_RESUME_UNSAFE_MODE")
    prior_ledger = evidence.get("post_task_ledger")
    prior_scheduler = (evidence.get("latest_workbench") or {}).get("scheduler")
    if (
        type(prior_ledger) is not dict
        or type(prior_ledger.get("version")) is not int
        or prior_ledger["version"] < 0
        or not isinstance(prior_ledger.get("initial_cash"), str)
        or type(prior_scheduler) is not dict
        or prior_scheduler.get("plan_state") != "ACTIVE"
    ):
        raise RuntimeError("UAT_RESUME_CHECKPOINT_INCOMPLETE")
    return evidence


def _cash_account_identity(account: object) -> tuple[str, str]:
    """Recognise the validated PAPER_CASH summary without guessing its type.

    The product's cash summary deliberately has no ``account_type`` field;
    PAPER_CREDIT does.  Require the complete current cash projection and reject
    all credit/recovery markers so absence alone can never grant cash identity.
    """
    if type(account) is not dict:
        raise RuntimeError("UAT_RESUME_ACCOUNT_IDENTITY_INVALID")
    required = {
        "account_id", "cash", "initial_cash", "version", "new_enabled",
        "tail_enabled", "read_enabled", "hard_lock", "origin", "orders",
        "lots", "realized_pnl", "policy_bindings", "calendar_bindings",
        "available_cash", "timing_pending",
    }
    allowed = required | {
        "last_clock_lower", "last_clock_upper", "clock_upper_history_unknown",
    }
    if (
        set(account) - allowed
        or not required.issubset(account)
        or account.get("origin") != "PAPER_DEFAULT"
        or type(account.get("account_id")) is not str
        or not account["account_id"]
        or type(account.get("version")) is not int
        or account["version"] < 0
        or any(type(account.get(field)) is not bool for field in (
            "new_enabled", "tail_enabled", "read_enabled", "hard_lock",
        ))
        or account.get("new_enabled") is not True
        or account.get("tail_enabled") is not True
        or account.get("read_enabled") is not True
        or account.get("hard_lock") is not False
        or type(account.get("orders")) is not dict
        or type(account.get("lots")) is not list
        or type(account.get("policy_bindings")) is not dict
        or type(account.get("calendar_bindings")) is not dict
        or account.get("timing_pending") != []
        or any(type(account.get(field)) is not str for field in (
            "initial_cash", "cash", "available_cash", "realized_pnl",
        ))
    ):
        raise RuntimeError("UAT_RESUME_ACCOUNT_IDENTITY_INVALID")
    try:
        initial = Decimal(account["initial_cash"])
        cash = Decimal(account["cash"])
        available = Decimal(account["available_cash"])
        pnl = Decimal(account["realized_pnl"])
    except (InvalidOperation, KeyError, TypeError, ValueError):
        raise RuntimeError("UAT_RESUME_ACCOUNT_IDENTITY_INVALID") from None
    if (
        not all(value.is_finite() for value in (initial, cash, available, pnl))
        or initial <= 0
        or cash < 0
        or available < 0
    ):
        raise RuntimeError("UAT_RESUME_ACCOUNT_IDENTITY_INVALID")
    return account["account_id"], str(account["initial_cash"])


def _daily_public_model_binding_matches(model: object, configuration: dict) -> bool:
    """Compare public CONFIG/7 routes without reading or qualifying credentials.

    A local route can legitimately have no key. Remote routes still need the
    product's protected-key status, and every saved public route identity must
    match. The original host's current model/Source gates remain authoritative.
    """
    if (type(model) is not dict or model.get("enabled") is not True
            or type(model.get("api_key_set")) is not bool
            or model.get("team_model_config_error") is not None):
        return False
    from aq_next.providers.configured_model import configured_provider_id
    from aq_next.providers.team_model_config import (
        TeamModelConfigError, resolve_team_model_routes, route_binding_identity,
    )

    if configured_provider_id(model.get("provider_type"), model.get("protocol")) != configuration.get("model_provider_id"):
        return False
    try:
        expected = resolve_team_model_routes(model, model.get("team_model_config"))
        actual = configuration.get("team_role_routes")
        if type(actual) is not list or len(actual) != len(expected):
            return False
        selected = False
        for saved, current in zip(actual, expected, strict=True):
            if (type(saved) is not dict or saved.get("role_id") != current["role_id"]
                    or type(saved.get("primary")) is not dict
                    or type(saved.get("fallbacks")) is not list):
                return False
            saved_routes = [saved["primary"], *saved["fallbacks"]]
            current_routes = [current["primary"], *current["fallbacks"]]
            if len(saved_routes) != len(current_routes):
                return False
            for saved_route, current_route in zip(saved_routes, current_routes, strict=True):
                identity = route_binding_identity(current_route)
                if (type(saved_route) is not dict
                        or any(saved_route.get(key) != value for key, value in identity.items())
                        or current_route["credential_ref"] != model.get("api_key_ref")):
                    return False
                if current_route["deployment"] == "USER_CONFIGURED_REMOTE" and model["api_key_set"] is not True:
                    return False
                selected |= (identity["provider_id"] == configuration.get("model_provider_id")
                             and identity["requested_model_id"] == configuration.get("model_name"))
        return selected
    except (TeamModelConfigError, KeyError, TypeError, ValueError):
        return False


def _resume_preflight(state: dict, evidence: dict, symbols: tuple[str, ...]) -> dict:
    """Validate immutable account/config/assembly identity before host recovery."""
    if type(state) is not dict:
        raise RuntimeError("UAT_RESUME_WORKBENCH_INVALID")
    application = state.get("application")
    setup = state.get("account_setup")
    configuration_state = state.get("account_configuration")
    assembly_state = state.get("account_assembly")
    model = state.get("model_settings")
    assembled = state.get("assembled_runtime")
    if (
        type(application) is not dict
        or application.get("mode") != "PAPER"
        or application.get("broker_capability") is not False
        or application.get("live_capability") is not False
        or state.get("broker_enabled") is not False
        or state.get("live_enabled") is not False
    ):
        raise RuntimeError("UAT_RESUME_UNSAFE_MODE")
    if type(setup) is not dict or setup.get("status") != "INITIALIZED":
        raise RuntimeError("UAT_RESUME_ACCOUNT_NOT_INITIALIZED")
    account = setup.get("account")
    account_id, account_initial_cash = _cash_account_identity(account)
    if type(configuration_state) is not dict or configuration_state.get("status") != "CONFIGURED":
        raise RuntimeError("UAT_RESUME_CONFIGURATION_INVALID")
    configuration = configuration_state.get("configuration")
    if type(configuration) is not dict:
        raise RuntimeError("UAT_RESUME_CONFIGURATION_INVALID")
    try:
        configured_symbols = _validated_bound_symbols(configuration.get("symbols"))
    except RuntimeError as exc:
        raise RuntimeError("UAT_RESUME_CONFIGURATION_INVALID") from exc
    if configured_symbols != symbols:
        raise RuntimeError("UAT_RESUME_SYMBOL_MISMATCH")
    config_digest = configuration.get("digest")
    if (
        configuration.get("account_id") != account_id
        or configuration.get("initial_cash") != account_initial_cash
        or configuration.get("initial_cash") != evidence["post_task_ledger"]["initial_cash"]
        or not isinstance(config_digest, str)
        or not config_digest
        or configuration.get("model_name") != evidence.get("model_name")
        or (configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/7"
            and configuration.get("model_provider_id") != "openai-compatible")
    ):
        raise RuntimeError("UAT_RESUME_CONFIGURATION_MISMATCH")
    if type(assembly_state) is not dict or assembly_state.get("status") != "ASSEMBLED":
        raise RuntimeError("UAT_RESUME_ASSEMBLY_INVALID")
    assembly = assembly_state.get("assembly")
    if (
        type(assembly) is not dict
        or assembly.get("account_id") != account_id
        or assembly.get("initial_cash") != configuration.get("initial_cash")
        or assembly.get("configuration_digest") != config_digest
        or assembly.get("schedule_id") != configuration.get("schedule_id")
        or assembly.get("schedule_version") != configuration.get("schedule_version")
    ):
        raise RuntimeError("UAT_RESUME_ASSEMBLY_MISMATCH")
    if (
        type(assembled) is not dict
        or assembled.get("assembled") is not True
        or assembled.get("account_id") != account_id
        or assembled.get("configuration_digest") != config_digest
        or tuple(assembled.get("symbols") or ()) != tuple(configuration.get("symbols") or ())
        or assembled.get("broker_enabled") is not False
        or assembled.get("live_enabled") is not False
    ):
        raise RuntimeError("UAT_RESUME_ASSEMBLED_RUNTIME_MISMATCH")
    if configuration.get("schema") == "AQN-PAPER-ACCOUNT-CONFIG/7":
        model_matches = _daily_public_model_binding_matches(model, configuration)
    else:
        model_matches = (
            type(model) is dict and model.get("enabled") is True
            and model.get("api_key_set") is True
            and model.get("quick_model") == configuration.get("model_name")
        )
    if not model_matches:
        raise RuntimeError("UAT_RESUME_MODEL_BINDING_NOT_READY")
    identity = {
        "schema": "AQN-UAT-PROFILE-IDENTITY/1",
        "account_id": account_id,
        "account_type": "PAPER_CASH",
        "initial_cash": configuration["initial_cash"],
        "configuration_digest": config_digest,
        "assembly_digest": assembly.get("digest"),
        "strategy_version": configuration.get("strategy_version"),
        "policy_id": configuration.get("policy_id"),
        "policy_digest": configuration.get("policy_digest"),
        "calendar_id": configuration.get("calendar_id"),
        "calendar_digest": configuration.get("calendar_digest"),
        "schedule_id": configuration["schedule_id"],
        "schedule_version": configuration["schedule_version"],
        "model_name": configuration["model_name"],
        "model_provider_id": configuration["model_provider_id"],
        "model_grant_id": configuration.get("model_grant_id"),
        "model_grant_version": configuration.get("model_grant_version"),
        "model_account_id": configuration.get("model_account_id"),
        "data_binding_id": configuration.get("data_binding_id"),
        "clock_binding_id": configuration.get("clock_binding_id"),
        "symbols": list(symbols),
        "mode": "PAPER",
        "broker_capability": False,
        "live_capability": False,
        "real_submission": False,
    }
    string_fields = (
        "account_id", "account_type", "initial_cash", "configuration_digest",
        "assembly_digest", "strategy_version", "policy_id", "policy_digest",
        "calendar_id", "calendar_digest", "schedule_id", "model_name",
        "model_provider_id", "model_grant_id", "model_account_id",
        "data_binding_id", "clock_binding_id",
    )
    if (
        any(not isinstance(identity.get(field), str) or not identity[field] for field in string_fields)
        or type(identity.get("schedule_version")) is not int
        or identity["schedule_version"] < 1
        or type(identity.get("model_grant_version")) is not int
        or identity["model_grant_version"] < 1
    ):
        raise RuntimeError("UAT_RESUME_IDENTITY_INCOMPLETE")
    return identity


def _bind_resume_identity(
    evidence: dict, identity: dict, *, history_proven: bool = False,
) -> str:
    """Verify a prior binding, or bind a freshly created UAT exactly once."""
    for item in evidence.get("continuations", ()):
        if type(item) is dict and "identity" in item and item.get("identity") != identity:
            raise RuntimeError("UAT_RESUME_CONTINUATION_IDENTITY_MISMATCH")
    registered = evidence.get("resume_identity")
    if registered is not None:
        if (
            type(registered) is not dict
            or registered.get("schema") != "AQN-UAT-RESUME-IDENTITY/1"
            or registered.get("identity") != identity
        ):
            raise RuntimeError("UAT_RESUME_IDENTITY_MISMATCH")
        historical = registered.get("historical_identity_proven")
        if historical is not True:
            # A legacy registration cannot prove which identity owned activity
            # before it was written.  Do not upgrade it or open its ACTIVE host.
            if historical is False:
                raise RuntimeError("UAT_RESUME_IDENTITY_HISTORY_UNPROVEN")
            raise RuntimeError("UAT_RESUME_IDENTITY_REGISTRATION_INCOMPLETE")
        if registered.get("baseline_status") != "NOT_REQUIRED":
            raise RuntimeError("UAT_RESUME_IDENTITY_REGISTRATION_INCOMPLETE")
        status = "VERIFIED_EXISTING"
    else:
        if not history_proven:
            raise RuntimeError("UAT_RESUME_IDENTITY_HISTORY_UNPROVEN")
        evidence["resume_identity"] = {
            "schema": "AQN-UAT-RESUME-IDENTITY/1",
            "identity": deepcopy(identity),
            "registered_at": datetime.now(timezone.utc).isoformat(),
            "time_source": "LOCAL_PROCESS_TIME_EVIDENCE_ONLY",
            "source": "PRODUCT_HTTP_SIDE_EFFECT_FREE_PREFLIGHT_UNDER_PROFILE_LEASE",
            "historical_identity_proven": True,
            "acceptance_scope": "CURRENT_RUN_FULL_HISTORY",
            "baseline_status": "NOT_REQUIRED",
        }
        status = "REGISTERED_CURRENT_RUN"
    return status


def _account_row_ledger(state: dict) -> dict:
    """Project the durable account row before any runtime ledger exists.

    This mirrors ``_ledger_summary`` field-for-field from the public account
    facts Workbench GET already exposes, so the original preflight helpers can
    validate an adopted account before Start without reading any source profile
    or connection setting. It is read-only and never repairs account state.
    """
    setup = state.get("account_setup")
    account = setup.get("account") if type(setup) is dict else None
    if type(account) is not dict:
        return {}
    application = state.get("application")
    application = application if type(application) is dict else {}
    return {
        "account_id": account.get("account_id"),
        "version": account.get("version"),
        "origin": account.get("origin"),
        "initial_cash": account.get("initial_cash"),
        "cash": account.get("cash"),
        "available_cash": account.get("available_cash"),
        "realized_pnl": account.get("realized_pnl"),
        "orders": account.get("orders"),
        "lots": account.get("lots"),
        "read_enabled": account.get("read_enabled"),
        "new_enabled": account.get("new_enabled"),
        "tail_enabled": account.get("tail_enabled"),
        "hard_lock": account.get("hard_lock"),
        "timing_pending": account.get("timing_pending"),
        "broker_capability": application.get("broker_capability"),
        "live_capability": application.get("live_capability"),
    }


def _adopt_configured_preflight(
    state: dict, evidence: dict, symbols: tuple[str, ...] | None,
    expected_account_id: str, requested_initial_cash: str,
) -> dict:
    """Admit an already-created configured/assembled account for a first run.

    Admission is a read-only Workbench GET plus the original preflight helpers:
    it refuses (never repairs) a running/locked/invalid profile, requires the
    exact expected account id and CONFIG/7, keeps the saved symbol universe
    unchanged, and requires a genuinely fresh zero-history account before this
    run may issue Start. Public model/config metadata only, never source-profile
    credentials or connection settings.
    """
    if type(state) is not dict:
        raise RuntimeError("UAT_ADOPT_WORKBENCH_INVALID")
    configuration_state = state.get("account_configuration")
    configuration = (
        configuration_state.get("configuration")
        if type(configuration_state) is dict else None
    )
    if type(configuration) is not dict or configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/7":
        raise RuntimeError("UAT_ADOPT_CONFIG_NOT_CONFIG7")
    try:
        configured_symbols = _validated_bound_symbols(configuration.get("symbols"))
    except RuntimeError as exc:
        raise RuntimeError("UAT_RESUME_CONFIGURATION_INVALID") from exc
    if symbols is not None and _validated_bound_symbols(symbols) != configured_symbols:
        raise RuntimeError("UAT_ADOPT_SYMBOL_MISMATCH")
    admission_evidence = dict(evidence)
    if isinstance(configuration.get("model_name"), str):
        admission_evidence["model_name"] = configuration["model_name"]
    admission_evidence["post_task_ledger"] = _account_row_ledger(state)
    identity = _resume_preflight(state, admission_evidence, configured_symbols)
    if identity["account_id"] != expected_account_id:
        raise RuntimeError("UAT_ADOPT_ACCOUNT_ID_MISMATCH")
    try:
        requested_cash = Decimal(requested_initial_cash)
    except (InvalidOperation, TypeError, ValueError):
        raise RuntimeError("UAT_ADOPT_INITIAL_CASH_MISMATCH") from None
    if (
        not requested_cash.is_finite()
        or requested_cash != Decimal(identity["initial_cash"])
    ):
        raise RuntimeError("UAT_ADOPT_INITIAL_CASH_MISMATCH")
    ledger_sources = [admission_evidence["post_task_ledger"]]
    runtime = state.get("runtime")
    runtime_ledger = runtime.get("ledger") if type(runtime) is dict else None
    if type(runtime_ledger) is dict:
        ledger_sources.append(runtime_ledger)
    for source in ledger_sources:
        orders = source.get("orders")
        lots = source.get("lots")
        try:
            realized = Decimal(str(source.get("realized_pnl")))
            cash = Decimal(str(source.get("cash")))
            available_cash = Decimal(str(source.get("available_cash")))
            initial_cash = Decimal(identity["initial_cash"])
        except (InvalidOperation, TypeError, ValueError):
            raise RuntimeError("UAT_ADOPT_ACCOUNT_NOT_FRESH") from None
        if (
            type(orders) is not dict or orders
            or type(lots) is not list or lots
            or not realized.is_finite() or realized != 0
            or not cash.is_finite() or not available_cash.is_finite()
            or cash != initial_cash or available_cash != initial_cash
            or source.get("timing_pending") != []
        ):
            raise RuntimeError("UAT_ADOPT_ACCOUNT_NOT_FRESH")
    evidence["model_name"] = admission_evidence["model_name"]
    evidence["post_task_ledger"] = admission_evidence["post_task_ledger"]
    evidence["symbols"] = list(configured_symbols)
    evidence["configuration_symbols"] = _configuration_symbols(configured_symbols)
    return identity


def _resume_opened_runtime(
    state: dict, identity: dict, evidence: dict, symbols: tuple[str, ...],
    *, allow_deferred_model: bool = False,
) -> dict:
    """Validate recovered state, optionally retaining a deferred-model Open."""
    application = state.get("application") if type(state) is dict else None
    runtime = state.get("runtime") if type(state) is dict else None
    scheduler = state.get("scheduler") if type(state) is dict else None
    readiness = state.get("readiness") if type(state) is dict else None
    ledger = runtime.get("ledger") if type(runtime) is dict else None
    paper_orders = application.get("paper_order_capability") if type(application) is dict else None
    worker = application.get("scheduler_worker") if type(application) is dict else None
    deferred_model = bool(
        allow_deferred_model
        and type(application) is dict
        and application.get("status") == "NOT_READY"
        and application.get("reasons") == ["MODEL_CAPABILITY_NOT_READY"]
    )
    if (
        type(application) is not dict
        or (application.get("status") != "READY" and not deferred_model)
        or application.get("mode") != "PAPER"
        or application.get("broker_capability") is not False
        or application.get("live_capability") is not False
        or type(paper_orders) is not dict
        or paper_orders.get("live_submit") is not False
        or state.get("broker_enabled") is not False
        or state.get("live_enabled") is not False
        or type(runtime) is not dict
        or runtime.get("mode") != "PAPER"
        or runtime.get("ledger_capability") is not True
        or runtime.get("broker_capability") is not False
        or runtime.get("live_capability") is not False
        or type(worker) is not dict
        or worker.get("enabled") is not True
        or worker.get("running") is not True
        or worker.get("last_error") is not None
    ):
        raise RuntimeError("UAT_RESUME_RUNTIME_UNSAFE")
    if type(readiness) is not dict or any(
        readiness.get(name) is not True for name in ("data", "clock", "fill", "policy")
    ) or (readiness.get("model") is not True and not (
        deferred_model and readiness.get("model") is False
    )):
        raise RuntimeError("UAT_RESUME_READINESS_NOT_READY")
    if (
        type(scheduler) is not dict
        or scheduler.get("plan_state") != "ACTIVE"
        or scheduler.get("process_state") != "RUNNING"
    ):
        raise RuntimeError("UAT_RESUME_SCHEDULER_NOT_ACTIVE")
    if (
        type(ledger) is not dict
        or ledger.get("account_id") != identity["account_id"]
        or ledger.get("initial_cash") != identity["initial_cash"]
        or not isinstance(ledger.get("orders"), dict)
        or not isinstance(ledger.get("lots"), list)
        or ledger.get("origin") != "PAPER_DEFAULT"
        or ledger.get("read_enabled") is not True
        or ledger.get("new_enabled") is not True
        or ledger.get("tail_enabled") is not True
        or ledger.get("hard_lock") is not False
        or ledger.get("timing_pending") != []
        or "pending_commit" in ledger
        or "pending_changes" in ledger
        or "execution_status" in ledger
    ):
        raise RuntimeError("UAT_RESUME_LEDGER_MISMATCH")
    current_ledger = _ledger_summary(state)
    _validate_ledger_continuity(evidence["post_task_ledger"], current_ledger)
    if _resume_preflight(state, evidence, symbols) != identity:
        raise RuntimeError("UAT_RESUME_IDENTITY_CHANGED_DURING_OPEN")
    return {
        "ledger": current_ledger,
        "scheduler": {
            "plan_state": scheduler.get("plan_state"),
            "process_state": scheduler.get("process_state"),
            "worker_status": scheduler.get("worker_status"),
            "next_run_at": scheduler.get("next_run_at"),
            "last_task": _task_summary(state),
        },
        "readiness": {name: readiness[name] for name in ("model", "data", "clock", "fill", "policy")},
        "application_status": application["status"],
        "scheduler_worker": {
            "enabled": worker["enabled"],
            "running": worker["running"],
            "last_error": worker["last_error"],
        },
        "mode": application["mode"],
        "broker_capability": False,
        "live_capability": False,
        "real_submission": paper_orders["live_submit"],
    }


def _resume_over_product_http(
    product_http: ProductHttp, evidence: dict, symbols: tuple[str, ...], sequence: int,
    *, history_proven: bool = False, open_diagnostic_sink=None,
) -> tuple[dict, dict]:
    """Recover an already-ACTIVE host without granting or resuming authority."""
    before_open = product_http.get("/api/workbench")
    identity = _resume_preflight(before_open, evidence, symbols)
    # Identity evidence is checked (or a deliberately limited legacy baseline
    # is registered) before OPEN.  OPEN starts the existing ACTIVE scheduler
    # worker, so no mismatch may be discovered after this side effect.
    identity_status = _bind_resume_identity(
        evidence, identity, history_proven=history_proven,
    )
    opened = product_http.post("open_paper_application", {
        "command_key": f"real-clock-uat-continuation-{sequence}:open",
    })
    if opened.get("host_origin") != "OPENED_NOW":
        raise RuntimeError("UAT_RESUME_HOST_ORIGIN_INVALID")
    opened_state = product_http.get("/api/workbench")
    open_diagnostic = _open_diagnostic_checkpoint(opened_state, opened, sequence)
    if callable(open_diagnostic_sink):
        open_diagnostic_sink(open_diagnostic)
    open_recovered = _resume_opened_runtime(
        opened_state, identity, evidence, symbols, allow_deferred_model=True,
    )
    recovery_start = None
    if (opened_state.get("application") or {}).get("status") == "NOT_READY":
        # Open is intentionally deferred and must remain recorded as such.
        # This narrowly scoped Start probes model readiness without binding or
        # resuming the already ACTIVE account.
        started = product_http.post("start_paper_application", {
            "command_key": f"real-clock-uat-continuation-{sequence}:active-only-readiness",
            "active_only": True,
        })
        start_steps = started.get("steps") if type(started) is dict else None
        if (
            type(started) is not dict
            or started.get("status") != "STARTED"
            or started.get("active_only") is not True
            or type(start_steps) is not dict
            or start_steps.get("model_readiness", {}).get("status") not in {"READY", "ALREADY_READY"}
        ):
            raise RuntimeError("UAT_RESUME_ACTIVE_ONLY_START_NOT_READY")
        recovery_start = {
            "status": started.get("status"),
            "active_only": started.get("active_only"),
            "model_readiness": start_steps["model_readiness"].get("status"),
        }
        opened_state = product_http.get("/api/workbench")
    recovered = _resume_opened_runtime(opened_state, identity, evidence, symbols)
    return opened_state, {
        "identity": identity,
        "identity_status": identity_status,
        "open": {"status": opened.get("status"), "host_origin": opened.get("host_origin")},
        "open_diagnostic": open_diagnostic,
        "open_recovered": open_recovered,
        "recovery_start": recovery_start,
        "recovered": recovered,
    }


def _open_resume_diagnostic_over_product_http(
    product_http: ProductHttp, evidence: dict, symbols: tuple[str, ...], sequence: int | str,
    *, open_diagnostic_sink=None,
) -> tuple[dict, dict]:
    """Open the bound profile once and capture state without any recovery action."""
    before_open = product_http.get("/api/workbench")
    identity = _resume_preflight(before_open, evidence, symbols)
    identity_status = _bind_resume_identity(
        evidence, identity, history_proven=False,
    )
    opened = product_http.post("open_paper_application", {
        "command_key": f"real-clock-uat-open-diagnostic-{sequence}:open",
    })
    opened_state = product_http.get("/api/workbench")
    open_diagnostic = _open_diagnostic_checkpoint(opened_state, opened, sequence)
    if callable(open_diagnostic_sink):
        open_diagnostic_sink(open_diagnostic)
    return opened_state, {
        "identity": identity,
        "identity_status": identity_status,
        "open": {"status": opened.get("status"), "host_origin": opened.get("host_origin")}
        if type(opened) is dict else {"status": None, "host_origin": None},
        "open_diagnostic": open_diagnostic,
        "status": "DIAGNOSTIC_ONLY_NOT_RESUMED",
    }


def _pause_confirmed(pause_result: dict, state: dict) -> bool:
    runtime = state.get("runtime") if type(state) is dict else None
    ledger = runtime.get("ledger") if type(runtime) is dict else None
    scheduler = state.get("scheduler") if type(state) is dict else None
    return bool(
        type(pause_result) is dict
        and type(pause_result.get("scheduler")) is dict
        and pause_result["scheduler"].get("plan_state") == "PAUSED"
        and type(scheduler) is dict
        and scheduler.get("plan_state") == "PAUSED"
        and type(ledger) is dict
        and ledger.get("new_enabled") is False
        and ledger.get("read_enabled") is True
        and ledger.get("tail_enabled") is True
        and ledger.get("hard_lock") is False
        and ledger.get("timing_pending") == []
        and runtime.get("broker_capability") is False
        and runtime.get("live_capability") is False
    )


def _ledger_business_projection(ledger: dict) -> dict:
    """Project the financial state that PAUSE itself must never change."""
    if type(ledger) is not dict:
        return {}
    fields = (
        "account_id", "origin", "initial_cash", "cash", "available_cash",
        "realized_pnl", "orders", "lots", "timing_pending",
        "broker_capability", "live_capability",
    )
    return {field: deepcopy(ledger.get(field)) for field in fields}


def _pending_order_ids(ledger: dict) -> list[str]:
    orders = ledger.get("orders") if type(ledger) is dict else None
    if not isinstance(orders, dict):
        return ["<INVALID_ORDERS_PROJECTION>"]
    return sorted(
        str(order_id) for order_id, order in orders.items()
        if not isinstance(order, dict) or order.get("state") not in _TERMINAL_ORDER_STATES
    )


def _activity_is_quiescent(activity: dict) -> bool:
    return bool(
        type(activity) is dict
        and activity.get("schema") == "AQN-RUNTIME-ACTIVITY/1"
        and activity.get("application_open") is True
        and activity.get("worker_enabled") is True
        and activity.get("worker_running") is True
        and activity.get("closed") is False
        and activity.get("execution_authority") is False
        and activity.get("current") is None
        and activity.get("queued_count") == 0
        and activity.get("last_error") is None
    )


def _wait_for_quiescent_pause(
    product_http: ProductHttp,
    pause_result: dict,
    expected_ledger: dict,
    expected_task: dict | None,
    symbols: tuple[str, ...],
    sell_allocation_observations: dict,
    *,
    attempts: int = 8,
) -> dict:
    """Prove PAUSE drained in-flight work and left the expected final ledger.

    The scheduler worker remains alive by product design, but PAUSE removes its
    execution authority.  Runtime activity plus two stable workbench snapshots
    prove no tick/fill/control operation was in flight while the final ledger
    was read.  Pending orders are rejected because their later settlement
    could still change positions or cash.
    """
    expected_business = _ledger_business_projection(expected_ledger)
    previous = None
    stable_samples = 0
    last_reason = "NO_SAMPLE"
    for _attempt in range(attempts):
        before_activity = product_http.get("/api/runtime-activity")
        if not _activity_is_quiescent(before_activity):
            last_reason = "RUNTIME_ACTIVITY_NOT_QUIESCENT"
            time.sleep(0.1)
            continue
        state = product_http.get("/api/workbench")
        after_activity = product_http.get("/api/runtime-activity")
        if not _activity_is_quiescent(after_activity):
            last_reason = "RUNTIME_ACTIVITY_CHANGED_DURING_LEDGER_READ"
            stable_samples = 0
            previous = None
            time.sleep(0.1)
            continue
        if not _pause_confirmed(pause_result, state):
            raise RuntimeError("UAT_CLEANUP_PAUSE_NOT_CONFIRMED")
        task = _task_summary(state)
        if task != expected_task:
            raise RuntimeError("UAT_POST_PAUSE_TASK_CHANGED")
        if task is not None and task.get("status") not in {"SUCCEEDED", "FAILED", "INTERRUPTED"}:
            last_reason = "SCHEDULER_TASK_NOT_TERMINAL"
            stable_samples = 0
            previous = None
            time.sleep(0.1)
            continue
        ledger = _ledger_summary(state)
        observed_allocations = _capture_sell_allocation_observations(
            ledger, sell_allocation_observations,
        )
        if _pending_order_ids(ledger):
            raise RuntimeError("UAT_POST_PAUSE_PENDING_ORDERS")
        if _ledger_business_projection(ledger) != expected_business:
            raise RuntimeError("UAT_POST_PAUSE_LEDGER_CHANGED")
        trade_flow = _full_trade_cycle(
            ledger, symbols, sell_allocation_observations=observed_allocations,
        )
        sample = {
            "ledger": ledger,
            "task": task,
            "trade_flow": trade_flow,
            "activity": after_activity,
        }
        comparison = {
            "ledger": ledger,
            "task": task,
            "trade_flow": trade_flow,
        }
        if previous == comparison:
            stable_samples += 1
        else:
            previous = comparison
            stable_samples = 1
        if stable_samples >= 2:
            return {
                **sample,
                "confirmed": True,
                "plan_state": "PAUSED",
                "stable_samples": stable_samples,
                "pending_order_ids": [],
                "business_projection_matches_expected": True,
            }
        time.sleep(0.1)
    raise RuntimeError("UAT_PAUSE_QUIESCENCE_NOT_PROVEN:" + last_reason)


def _automation_technical_flow_passed(
    task: dict | None,
    current_ledger: dict,
    restart_recovery: dict,
    cleanup_pause: dict,
) -> bool:
    recovered_ledger = restart_recovery.get("ledger")
    paused_ledger = cleanup_pause.get("ledger")
    actions = task.get("actions") if type(task) is dict else None
    valid_task = bool(
        type(task) is dict
        and task.get("status") == "SUCCEEDED"
        and isinstance(task.get("task_key"), str) and task["task_key"]
        and task.get("clock_origin") == WindowsNtpClock.PROVIDER_ID
        and type(actions) is list and actions
        and all(type(action) is str and action in _MODEL_INTENT_SET for action in actions)
    )
    if valid_task and all(action == "HOLD" for action in actions):
        valid_task = not task.get("order_ids")
    return bool(
        valid_task
        and type(recovered_ledger) is dict
        and recovered_ledger == current_ledger
        and type(paused_ledger) is dict
        and _ledger_business_projection(paused_ledger) == _ledger_business_projection(recovered_ledger)
        and not _pending_order_ids(paused_ledger)
        and restart_recovery.get("open_status") in {"READY", "NOT_READY"}
        and (
            restart_recovery.get("open_status") == "READY"
            or (
                type(restart_recovery.get("recovery_start")) is dict
                and restart_recovery["recovery_start"].get("status") == "STARTED"
                and restart_recovery["recovery_start"].get("active_only") is True
                and restart_recovery["recovery_start"].get("model_readiness")
                in {"READY", "ALREADY_READY"}
            )
        )
        and restart_recovery.get("host_origin") == "OPENED_NOW"
        and restart_recovery.get("application_status") == "READY"
        and restart_recovery.get("scheduler_task_key_matches") is True
        and restart_recovery.get("scheduler_task_snapshot_matches") is True
        and restart_recovery.get("broker_capability") is False
        and restart_recovery.get("live_capability") is False
        and restart_recovery.get("real_submission") is False
        and cleanup_pause.get("confirmed") is True
        and cleanup_pause.get("plan_state") == "PAUSED"
        and cleanup_pause.get("stable_samples", 0) >= 2
        and cleanup_pause.get("business_projection_matches_expected") is True
    )


def _persist_evidence(path: Path | None, evidence: dict) -> None:
    if path is None:
        return
    path = path.resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    rendered = json.dumps(evidence, ensure_ascii=False, indent=2, default=str) + "\n"
    temporary.write_text(rendered, encoding="utf-8")
    temporary.replace(path)


def run(
    profile: Path, source: Path, *, initial_cash: str, max_wait: int,
    symbols: tuple[str, ...] | None, require_buy_sell: bool, out: Path | None = None,
    unbounded_model_budget: bool = False, resume_existing: bool = False,
    resume_open_only: bool = False,
    adopt_configured: bool = False, expected_account_id: str | None = None,
) -> dict:
    # New-mode identity admission runs before every profile/source action so an
    # unusable invocation can never read source credentials, create files, or
    # take a lease.
    if adopt_configured:
        if resume_existing or resume_open_only:
            raise RuntimeError("UAT_ADOPT_EXCLUSIVE_WITH_RESUME")
        if unbounded_model_budget:
            raise RuntimeError("UAT_ADOPT_BUDGET_CHANGE_FORBIDDEN")
        if not isinstance(expected_account_id, str) or not expected_account_id.strip():
            raise RuntimeError("UAT_ADOPT_ACCOUNT_ID_REQUIRED")
    elif expected_account_id is not None:
        raise RuntimeError("UAT_ADOPT_ACCOUNT_ID_REQUIRES_ADOPT")
    requested_symbols = symbols
    if adopt_configured or resume_existing:
        if symbols is not None:
            requested_symbols = _validated_bound_symbols(symbols)
        symbols = ()
    else:
        symbols = _validated_symbols(symbols if symbols is not None else ("000001.SZ",))
    profile = profile.resolve()
    driver_sha256 = hashlib.sha256(Path(__file__).resolve().read_bytes()).hexdigest()
    acceptance_target = "BUY_T1_SELL_AND_RESTART" if require_buy_sell else "ONE_NATURAL_CYCLE"
    if resume_open_only and not resume_existing:
        raise RuntimeError("UAT_OPEN_DIAGNOSTIC_REQUIRES_RESUME")
    if resume_existing:
        if unbounded_model_budget:
            raise RuntimeError("UAT_RESUME_BUDGET_CHANGE_FORBIDDEN")
        evidence = {}
        continuation = None
    elif adopt_configured:
        if out is not None and out.exists():
            raise RuntimeError("UAT_ADOPT_EVIDENCE_ALREADY_EXISTS")
        account_file = profile / "paper.sqlite3"
        if not account_file.is_file() or not account_file.stat().st_size:
            raise RuntimeError("UAT_ADOPT_ACCOUNT_NOT_PRESENT")
        evidence = {
            "schema": "AQN-REAL-CLOCK-PAPER-UAT/1",
            "driver_sha256": driver_sha256,
            "profile": str(profile),
            "input_mode": "ADOPT_CONFIGURED",
            "input_provenance": "EXISTING_CONFIGURED_ACCOUNT",
            "expected_account_id": expected_account_id,
            "clock_origin": WindowsNtpClock.PROVIDER_ID,
            "acceptance_target": acceptance_target,
            "mode": "PAPER",
            "broker_capability": False,
            "live_capability": False,
            "real_submission": False,
        }
    else:
        if (profile / "paper.sqlite3").exists() and (profile / "paper.sqlite3").stat().st_size:
            raise RuntimeError("PROFILE_ALREADY_HAS_PAPER_ACCOUNT")
        model_payload, model_name = _load_model_binding(source)
        if unbounded_model_budget:
            model_payload = _unbounded_model_budget(model_payload)
        evidence = {
            "schema": "AQN-REAL-CLOCK-PAPER-UAT/1",
            "driver_sha256": driver_sha256,
            "profile": str(profile),
            "source_profile": str(source.resolve()),
            "clock_origin": WindowsNtpClock.PROVIDER_ID,
            "model_name": model_name,
            "symbols": list(symbols),
            "configuration_symbols": _configuration_symbols(symbols),
            "acceptance_target": acceptance_target,
            "mode": "PAPER",
            "broker_capability": False,
            "live_capability": False,
            "real_submission": False,
        }
    lease = None
    application = None
    product_http = None
    host_open = False
    failure_cleanup_allowed = True
    resume_evidence_loaded = False
    current_identity = None
    observation_session = None
    resume_baseline_task = None
    resume_baseline_ledger = None
    try:
        if resume_existing:
            lease = ProfileLease.acquire(profile)
            evidence = _resume_evidence(out, profile, requested_symbols, acceptance_target)
            symbols = _validated_bound_symbols(evidence["symbols"])
            resume_evidence_loaded = True
            continuations = evidence.get("continuations")
            if continuations is None:
                continuations = []
            if type(continuations) is not list or any(type(item) is not dict for item in continuations):
                raise RuntimeError("UAT_RESUME_EVIDENCE_INVALID")
            previous_driver_sha256 = (
                continuations[-1].get("continuation_driver_sha256")
                if continuations else evidence.get("driver_sha256")
            )
            continuation = {
                "schema": "AQN-UAT-CONTINUATION/1",
                "sequence": len(continuations) + 1,
                "previous_driver_sha256": previous_driver_sha256,
                "continuation_driver_sha256": driver_sha256,
                "prior_progress_status": evidence.get("progress_status"),
                "prior_user_paper_uat": evidence.get("user_paper_uat"),
                "prior_trade_flow": deepcopy(evidence.get("trade_flow")),
                "prior_completed_tasks": deepcopy(evidence.get("completed_tasks", [])),
                "status": "PREFLIGHT",
            }
            continuations.append(continuation)
            evidence["continuations"] = continuations

            # This checkpoint predates the current Open. Keep it as history and
            # mark it stale until a current HTTP observation has been recorded.
            if "latest_workbench" in evidence:
                evidence["latest_workbench_current"] = False
                evidence["latest_workbench_observation"] = {
                    "status": "HISTORICAL_NOT_CURRENT_OPEN",
                    "source": "PRIOR_UAT_CHECKPOINT",
                }

            def record_resume_open_diagnostic(snapshot: dict) -> None:
                continuation["open_diagnostic"] = snapshot
                evidence["latest_workbench_current"] = False
                evidence["latest_workbench_observation"] = {
                    "status": "CURRENT_OPEN_DIAGNOSTIC_ONLY",
                    "observed_at": snapshot["observed_at"],
                    "sequence": snapshot["sequence"],
                    "source": "PRODUCT_HTTP_AFTER_OPEN",
                }
                _persist_evidence(out, evidence)

            application = create_bootstrap_application(profile, lease)
            product_http = ProductHttp(application)
            continuation["http_pages"] = product_http.initialize()
            if resume_open_only:
                state, diagnostic_record = _open_resume_diagnostic_over_product_http(
                    product_http, evidence, symbols, continuation["sequence"],
                    open_diagnostic_sink=record_resume_open_diagnostic,
                )
                host_open = diagnostic_record["open"].get("host_origin") == "OPENED_NOW"
                continuation.update(diagnostic_record)
                continuation["status"] = "DIAGNOSTIC_ONLY_NOT_RESUMED"
                evidence["progress_status"] = "RESUME_OPEN_DIAGNOSTIC_ONLY_NOT_READY"
                evidence["user_paper_uat"] = "NOT_READY"
                evidence.pop("failure", None)
                return evidence
            else:
                state, resume_record = _resume_over_product_http(
                    product_http, evidence, symbols, continuation["sequence"],
                    open_diagnostic_sink=record_resume_open_diagnostic,
                )
                current_identity = resume_record["identity"]
                resume_baseline_task = _task_summary(state)
                resume_baseline_ledger = _ledger_summary(state)
                host_open = True
                continuation.update(resume_record)
                continuation["historical_identity_proven"] = True
                continuation["acceptance_scope"] = "FULL_BOUND_CONTINUATION"
                continuation["status"] = "ACTIVE"
                continuation["durable_state_source"] = "PRODUCT_HTTP_WORKBENCH_AFTER_RECOVERY"
                evidence["progress_status"] = "RESUME_ACTIVE_AWAITING_FRESH_OBSERVATION"
                evidence["user_paper_uat"] = "NOT_READY"
                evidence["trade_flow"] = {"status": "BUY_T1_SELL_NOT_OBSERVED"}
                evidence["completed_tasks"] = []
                evidence["latest_workbench"] = _workbench_checkpoint(state)
                evidence["latest_workbench_current"] = True
                evidence["latest_workbench_observed_at"] = datetime.now(timezone.utc).isoformat()
                evidence["latest_workbench_observation"] = {
                    "status": "CURRENT_PRODUCT_HTTP_STATE",
                    "source": "PRODUCT_HTTP_AFTER_RECOVERY",
                }
                evidence.pop("failure", None)
                _persist_evidence(out, evidence)
        elif adopt_configured:
            # Adopt an already-created account through the original
            # Lease/Bootstrap/HTTP admission only: no source binding read, no
            # model save, no account initialization/configuration/assembly, no
            # schedule or real-clock derivation, and no budget change.
            lease = ProfileLease.acquire(profile)
            application = create_bootstrap_application(profile, lease)
            product_http = ProductHttp(application)
            evidence["http_pages"] = product_http.initialize()
            state = product_http.get("/api/workbench")
            identity = _adopt_configured_preflight(
                state, evidence, requested_symbols, expected_account_id, initial_cash,
            )
            symbols = tuple(identity["symbols"])
            baseline_ledger = evidence["post_task_ledger"]
            evidence["configured_account_baseline"] = {
                "schema": "AQN-UAT-ADOPTED-ACCOUNT-BASELINE/1",
                "input_provenance": "EXISTING_CONFIGURED_ACCOUNT",
                "account_id": identity["account_id"],
                "initial_cash": identity["initial_cash"],
                "configuration_digest": identity["configuration_digest"],
                "assembly_digest": identity["assembly_digest"],
                "fresh_history": {
                    "orders": len(baseline_ledger.get("orders") or []),
                    "lots": len(baseline_ledger.get("lots") or []),
                    "realized_pnl": baseline_ledger.get("realized_pnl"),
                },
                "established_at": datetime.now(timezone.utc).isoformat(),
                "historical_identity_proven": False,
            }
            _persist_evidence(out, evidence)
            started = product_http.post("start_paper_application", {
                "command_key": "real-clock-uat-adopted-start",
            })
            evidence["start"] = {
                "status": started.get("status"),
                "reasons": started.get("reasons"),
                "steps": started.get("steps"),
            }
            if started.get("status") != "STARTED":
                raise RuntimeError("PAPER_APPLICATION_START_NOT_READY")
            host_open = True
            # Re-run the original identity admission against the started host.
            # The durable UAT identity binding stays owned by the original
            # final-restart path and is never claimed from this new baseline.
            fresh_state = product_http.get("/api/workbench")
            evidence["post_task_ledger"] = _ledger_summary(fresh_state)
            if _resume_preflight(fresh_state, evidence, symbols) != identity:
                raise RuntimeError("UAT_ADOPT_IDENTITY_CHANGED_AFTER_START")
            current_identity = identity
        else:
            sampled_at, run_time, slot_date, first_slot_missed = _slot_after_real_time(
                allow_next_session=require_buy_sell
            )
            evidence["clock_sample_lower"] = sampled_at
            evidence["scheduled_run_time_shanghai"] = run_time
            evidence["scheduled_first_date_shanghai"] = slot_date
            evidence["initial_slot_missed"] = first_slot_missed
            profile.mkdir(parents=True, exist_ok=True)
            _persist_evidence(out, evidence)
            lease = ProfileLease.acquire(profile)
            application = create_bootstrap_application(profile, lease)
            product_http = ProductHttp(application)
            evidence["http_pages"] = product_http.initialize()

            saved = product_http.post("save_model_settings", {
                "command_key": "real-clock-uat-model-settings",
                "config": model_payload,
            })
            evidence["model_settings"] = {
                "status": saved.get("status"),
                "enabled": (saved.get("config") or {}).get("enabled"),
                "api_key_set": (saved.get("config") or {}).get("api_key_set"),
            }
            evidence["initialization"] = product_http.post("initialize_account", {
                "command_key": "real-clock-uat-initialize",
                "initial_cash": initial_cash,
            }).get("status")
            derived = product_http.post("derive_account_configuration", {
                "minimal": {
                    "symbols": _configuration_symbols(symbols),
                    "strategy_version": "paper-default@1",
                    "model_name": model_name,
                    "model_provider_id": "openai-compatible",
                    "schedule": {
                        "schedule_id": f"real-clock-uat-{slot_date}",
                        "version": 1,
                        "calendar_id": "PAPER-DEFAULT-CALENDAR",
                        "run_times": [run_time],
                        "window_start": "09:30:00",
                        "window_end": "15:00:00",
                        "freeze_time": "15:00:00",
                        "max_lateness_seconds": 600,
                        "max_clock_uncertainty_seconds": 1,
                    },
                }
            })
            evidence["calendar_provenance"] = derived.get("calendar_provenance")
            configured = product_http.post("configure_account", {
                "command_key": "real-clock-uat-configure",
                "configuration": derived["configuration"],
            })
            evidence["configuration"] = configured.get("status")
            evidence["assembly"] = product_http.post("assemble_account", {
                "command_key": "real-clock-uat-assemble",
            }).get("status")
            started = product_http.post("start_paper_application", {
                "command_key": "real-clock-uat-start",
            })
            evidence["start"] = {
                "status": started.get("status"),
                "reasons": started.get("reasons"),
                "steps": started.get("steps"),
            }
            if started.get("status") != "STARTED":
                raise RuntimeError("PAPER_APPLICATION_START_NOT_READY")
            host_open = True
            # Bind the exact identity while this driver still owns the fresh
            # account's creation lease.  A later process can then resume it
            # without trusting an unbound historical JSON checkpoint.
            fresh_state = product_http.get("/api/workbench")
            evidence["post_task_ledger"] = _ledger_summary(fresh_state)
            fresh_identity = _resume_preflight(fresh_state, evidence, symbols)
            _bind_resume_identity(evidence, fresh_identity, history_proven=True)
            current_identity = fresh_identity
        if current_identity is None:
            raise RuntimeError("UAT_OBSERVATION_ACCOUNT_IDENTITY_UNAVAILABLE")
        observation_session = _begin_observation_session(evidence, current_identity)
        evidence["user_paper_uat"] = "NOT_READY"
        evidence["progress_status"] = "WAITING_FOR_NATURAL_RESEARCH_AND_PAPER_FLOW"
        _persist_evidence(out, evidence)
        deadline = time.monotonic() + max_wait
        completed_tasks = []
        natural_observations = _acceptance_dimensions(evidence)["natural_observation"]["observed_tasks"]
        completed_task_fingerprints = {
            row.get("observation_fingerprint") for row in natural_observations
            if type(row) is dict and isinstance(row.get("observation_fingerprint"), str)
        }
        observed_task_keys = {
            row.get("task_key") for row in natural_observations
            if type(row) is dict and isinstance(row.get("task_key"), str)
        }
        if (
            resume_baseline_task is not None
            and resume_baseline_task.get("task_key") not in observed_task_keys
        ):
            completed_task_fingerprints.add(
                _task_observation_fingerprint(
                    resume_baseline_task, resume_baseline_ledger or {"orders": {}}
                )
            )
        first_completed = None
        trade_flow = {"status": "BUY_T1_SELL_NOT_OBSERVED"}
        sell_allocation_observations = {}
        state = None
        last_transport_error = None
        last_checkpoint = time.monotonic()
        while time.monotonic() < deadline:
            try:
                state = product_http.get("/api/workbench")
                last_transport_error = None
            except HttpFailure as exc:
                last_transport_error = exc.code
                time.sleep(2)
                continue
            task = _task_summary(state)
            ledger = _ledger_summary(state)
            task_changed = False
            if (
                task and task.get("status") in {"SUCCEEDED", "FAILED", "INTERRUPTED"}
            ):
                task_fingerprint = _task_observation_fingerprint(task, ledger)
                if task_fingerprint not in completed_task_fingerprints:
                    completed_task_fingerprints.add(task_fingerprint)
                    completed_tasks.append(task)
                    if first_completed is None:
                        first_completed = task
                    task_changed = True
                    evidence["task"] = task
                    evidence["completed_tasks"] = completed_tasks
                    _record_observed_task(
                        evidence, observation_session, task, ledger,
                    )
                    print(
                        "UAT_TASK_COMPLETED " + json.dumps({
                            "task_key": task.get("task_key"),
                            "status": task.get("status"),
                            "scheduled_for": task.get("scheduled_for"),
                            "actions": task.get("actions"),
                            "acceptance_statuses": task.get("acceptance_statuses"),
                        }, ensure_ascii=False),
                        flush=True,
                    )
            tracked_order_facts_changed = _refresh_tracked_linked_orders(
                evidence, ledger, observation_session, current_identity,
            )
            workbench_checkpoint = _workbench_checkpoint(state)
            workbench_changed = workbench_checkpoint != evidence.get("latest_workbench")
            evidence["latest_workbench"] = workbench_checkpoint
            evidence["latest_workbench_current"] = True
            if workbench_changed:
                evidence["latest_workbench_observed_at"] = datetime.now(timezone.utc).isoformat()
                evidence["latest_workbench_observation"] = {
                    "status": "CURRENT_PRODUCT_HTTP_STATE",
                    "source": "PRODUCT_HTTP_POLL",
                }
            observed_allocations = _capture_sell_allocation_observations(
                ledger, sell_allocation_observations,
            )
            allocations_changed = observed_allocations != sell_allocation_observations
            sell_allocation_observations = observed_allocations
            evidence["post_task_ledger"] = ledger
            if require_buy_sell:
                observed = _full_trade_cycle(
                    ledger, symbols, sell_allocation_observations=observed_allocations,
                )
                if observed != trade_flow:
                    trade_flow = observed
                    evidence["trade_flow"] = trade_flow
                    print("UAT_TRADE_FLOW " + json.dumps(trade_flow, ensure_ascii=False), flush=True)
                    last_checkpoint = 0
            if (task_changed or tracked_order_facts_changed or workbench_changed
                    or allocations_changed or last_checkpoint == 0
                    or time.monotonic() - last_checkpoint >= 60):
                evidence["progress_status"] = (
                    "WAITING_FOR_NATURAL_BUY_T1_SELL"
                    if require_buy_sell else "WAITING_FOR_NATURAL_RESEARCH"
                )
                _persist_evidence(out, evidence)
                last_checkpoint = time.monotonic()
            if (
                require_buy_sell
                and trade_flow.get("status") == "BUY_T1_SELL_FILLED"
            ):
                break
            if not require_buy_sell and first_completed:
                break
            time.sleep(2)
        if first_completed is None:
            raise RuntimeError("SCHEDULED_RESEARCH_TIMEOUT:" + str(last_transport_error or "NO_TERMINAL_TASK"))
        # Re-read the product immediately before restart.  Historical JSON and
        # an earlier poll never authorize PASS; only this current HTTP ledger
        # projection and a second projection after recovery can do that.
        state = product_http.get("/api/workbench")
        current_task = _task_summary(state)
        current_ledger = _ledger_summary(state)
        if (
            current_task
            and current_task.get("status") in {"SUCCEEDED", "FAILED", "INTERRUPTED"}
        ):
            task_fingerprint = _task_observation_fingerprint(current_task, current_ledger)
            if task_fingerprint not in completed_task_fingerprints:
                completed_task_fingerprints.add(task_fingerprint)
                completed_tasks.append(current_task)
                if first_completed is None:
                    first_completed = current_task
                _record_observed_task(
                    evidence, observation_session, current_task, current_ledger,
                )
        _refresh_tracked_linked_orders(
            evidence, current_ledger, observation_session, current_identity,
        )
        observed_allocations = _capture_sell_allocation_observations(
            current_ledger, sell_allocation_observations,
        )
        sell_allocation_observations = observed_allocations
        current_trade_flow = _full_trade_cycle(
            current_ledger, symbols, sell_allocation_observations=observed_allocations,
        )
        if require_buy_sell and current_trade_flow.get("status") != "BUY_T1_SELL_FILLED":
            raise RuntimeError("UAT_CURRENT_TRADE_FLOW_NOT_COMPLETE")
        evidence["task"] = current_task or first_completed
        evidence["completed_tasks"] = completed_tasks
        evidence["trade_flow"] = current_trade_flow
        evidence["wait_result"] = (
            "FULL_FLOW_OBSERVED" if current_trade_flow.get("status") == "BUY_T1_SELL_FILLED"
            else "MAX_WAIT_REACHED" if require_buy_sell else "SINGLE_CYCLE_OBSERVED"
        )
        evidence["progress_status"] = "RESTART_RECOVERY_CHECK"
        evidence["post_task_ledger"] = current_ledger
        evidence["runtime_readiness"] = {
            "application": (state.get("application") or {}).get("status"),
            "reasons": (state.get("application") or {}).get("reasons"),
            "clock": (state.get("application") or {}).get("clock"),
            "readiness": state.get("readiness"),
            "worker": product_http.get("/api/runtime-activity"),
        }
        team = state.get("research_team") if isinstance(state.get("research_team"), dict) else {}
        latest_team_run = team.get("latest_run") if isinstance(team.get("latest_run"), dict) else {}
        team_roles = team.get("roles_latest") if isinstance(team.get("roles_latest"), list) else []
        evidence["research_team"] = {
            "status": team.get("status"),
            "latest_run_status": latest_team_run.get("status"),
            "intent_actions": latest_team_run.get("intent_actions"),
            "role_statuses": [
                row.get("status") for row in team_roles if isinstance(row, dict)
            ],
        }
        authoritative_task = current_task or first_completed
        actions = authoritative_task.get("actions") or []
        task_orders = evidence["post_task_ledger"].get("orders") or {}
        order_ids = [order_id for order_id in authoritative_task.get("order_ids", []) if order_id]
        filled = bool(order_ids) and any(
            isinstance(task_orders.get(order_id), dict)
            and task_orders[order_id].get("state") == "FILLED"
            for order_id in order_ids
        )
        has_lots = bool(evidence["post_task_ledger"].get("lots"))
        if authoritative_task.get("status") == "SUCCEEDED" and filled and has_lots:
            evidence["cycle_result"] = "AUTONOMOUS_PAPER_FILL"
        elif authoritative_task.get("status") == "SUCCEEDED" and actions and all(action == "HOLD" for action in actions):
            evidence["cycle_result"] = "COMPLETED_HOLD"
        else:
            evidence["cycle_result"] = "INCOMPLETE_OR_FAILED"

        # Restart the actual application around the same isolated profile.
        # Persist this checkpoint while the first lease is still held, then
        # recover only through OPEN.  START could revoke a concurrent pause.
        _persist_evidence(out, evidence)
        failure_cleanup_allowed = False
        host_open = False
        product_http.close()
        product_http = None
        application.close()
        application = None
        # Keep the same profile lease across the host restart.  Releasing and
        # reacquiring here would let another process change profile/evidence
        # between the pre-restart checkpoint and the recovery proof.
        application = create_bootstrap_application(profile, lease)
        product_http = ProductHttp(application)
        product_http.initialize()
        def record_final_restart_open_diagnostic(snapshot: dict) -> None:
            evidence["final_restart_open_diagnostic"] = snapshot
            evidence["latest_workbench_current"] = False
            evidence["latest_workbench_observation"] = {
                "status": "CURRENT_OPEN_DIAGNOSTIC_ONLY",
                "observed_at": snapshot["observed_at"],
                "sequence": snapshot["sequence"],
                "source": "PRODUCT_HTTP_FINAL_RESTART_OPEN",
            }
            _persist_evidence(out, evidence)

        recovered, restart_record = _resume_over_product_http(
            product_http, evidence, symbols, "final-restart",
            history_proven=not resume_existing,
            open_diagnostic_sink=record_final_restart_open_diagnostic,
        )
        host_open = True
        recovered_task = _task_summary(recovered)
        recovered_ledger = _ledger_summary(recovered)
        if (
            recovered_task
            and recovered_task.get("status") in {"SUCCEEDED", "FAILED", "INTERRUPTED"}
        ):
            recovered_fingerprint = _task_observation_fingerprint(
                recovered_task, recovered_ledger,
            )
            if recovered_fingerprint not in completed_task_fingerprints:
                completed_task_fingerprints.add(recovered_fingerprint)
                _record_observed_task(
                    evidence, observation_session, recovered_task, recovered_ledger,
                )
        _refresh_tracked_linked_orders(
            evidence, recovered_ledger, observation_session, current_identity,
        )
        observed_allocations = _capture_sell_allocation_observations(
            recovered_ledger, sell_allocation_observations,
        )
        sell_allocation_observations = observed_allocations
        recovered_trade_flow = _full_trade_cycle(
            recovered_ledger, symbols, sell_allocation_observations=observed_allocations,
        )
        evidence["restart_recovery"] = {
            "open_status": restart_record["open"].get("status"),
            "host_origin": restart_record["open"].get("host_origin"),
            "recovery_start": restart_record.get("recovery_start"),
            "account_setup": (recovered.get("account_setup") or {}).get("status"),
            "scheduler_task_key_matches": bool(
                recovered_task and recovered_task.get("task_key") == authoritative_task.get("task_key")
            ),
            "scheduler_task_snapshot_matches": recovered_task == authoritative_task,
            "ledger": recovered_ledger,
            "trade_flow": recovered_trade_flow,
            "application_status": (recovered.get("application") or {}).get("status"),
            "broker_capability": (recovered.get("application") or {}).get("broker_capability", False),
            "live_capability": (recovered.get("application") or {}).get("live_capability", False),
            "real_submission": ((recovered.get("application") or {}).get("paper_order_capability") or {}).get("live_submit"),
        }
        pause_result = product_http.post("pause", {
            "command_key": "real-clock-uat-cleanup-pause",
        })
        paused = _wait_for_quiescent_pause(
            product_http,
            pause_result,
            recovered_ledger,
            recovered_task,
            symbols,
            observed_allocations,
        )
        evidence["test_cleanup_pause"] = {
            **paused,
            "runtime": pause_result.get("runtime"),
            "scheduler": pause_result.get("scheduler"),
        }
        flow_passed = _automation_technical_flow_passed(
            authoritative_task,
            evidence["post_task_ledger"],
            evidence["restart_recovery"],
            evidence["test_cleanup_pause"],
        )
        dimensions = _acceptance_dimensions(evidence)
        dimensions["automated_technical_flow"].update({
            "status": "PASS_SCOPED_AUTOMATION_FLOW" if flow_passed else "NOT_READY",
            "task_key": authoritative_task.get("task_key") if authoritative_task else None,
            "actions": authoritative_task.get("actions") if authoritative_task else [],
            "full_project_technical_acceptance": "NOT_ESTABLISHED",
        })
        evidence["user_paper_uat"] = "NOT_READY"
        evidence["progress_status"] = (
            "AUTOMATION_FLOW_RECORDED_NOT_FINAL_ACCEPTANCE"
            if flow_passed else "NOT_READY"
        )
        if resume_existing and continuation is not None:
            continuation["status"] = evidence["progress_status"]
    except Exception as exc:
        code = getattr(exc, "code", None) or str(exc).split(":", 1)[0]
        evidence["failure"] = re.sub(r"[^A-Z0-9_.:-]", "_", str(code).upper())[:128]
        evidence["user_paper_uat"] = "NOT_READY"
        if resume_existing and continuation is not None:
            continuation["status"] = "FAILED"
            continuation["failure"] = evidence["failure"]
    finally:
        if (
            product_http is not None
            and host_open
            and failure_cleanup_allowed
            and not resume_existing
            and evidence.get("test_cleanup_pause") is None
        ):
            cleanup_key = "real-clock-uat-finally-pause"
            cleanup = None
            for _attempt in range(2):
                try:
                    cleanup = product_http.post("pause", {"command_key": cleanup_key})
                    after_cleanup = product_http.get("/api/workbench")
                    evidence["test_cleanup_pause"] = {
                        "plan_state": (after_cleanup.get("scheduler") or {}).get("plan_state"),
                        "runtime": cleanup.get("runtime"),
                        "scheduler": cleanup.get("scheduler"),
                        "source": "FAILURE_PATH_FINALIZER",
                    }
                    break
                except Exception as exc:
                    code = getattr(exc, "code", None) or type(exc).__name__
                    evidence["test_cleanup_pause"] = {
                        "status": "RETRYING" if _attempt == 0 else "FAILED",
                        "error_code": re.sub(r"[^A-Z0-9_.:-]", "_", str(code).upper())[:96],
                        "source": "FAILURE_PATH_FINALIZER",
                    }
            if evidence["test_cleanup_pause"].get("plan_state") != "PAUSED" and evidence["test_cleanup_pause"].get("status") != "FAILED":
                evidence["test_cleanup_pause"]["status"] = "UNCONFIRMED"
        if product_http is not None:
            product_http.close()
        if application is not None:
            application.close()
        _finish_observation_session(evidence, observation_session)
        if resume_open_only and resume_existing and continuation is not None:
            continuation["host_closed_by_driver"] = True
        if not resume_existing or (lease is not None and resume_evidence_loaded):
            _persist_evidence(out, evidence)
        if lease is not None:
            lease.close()
    return evidence


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", required=True, type=Path)
    parser.add_argument("--source-profile", type=Path, default=SOURCE_PROFILE)
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument("--initial-cash", default="100000.00")
    parser.add_argument("--symbols", nargs="+", default=None)
    parser.add_argument("--require-buy-sell", action="store_true")
    parser.add_argument(
        "--unbounded-model-budget", action="store_true",
        help="raise the copied isolated-profile budget to 1,000,000 calls for this UAT",
    )
    parser.add_argument(
        "--resume-existing", action="store_true",
        help="recover this exact assembled profile and continue without reinitializing it",
    )
    parser.add_argument(
        "--resume-open-only", action="store_true",
        help="with --resume-existing, perform Open plus GET diagnostics only; never Start or wait",
    )
    parser.add_argument(
        "--adopt-configured", action="store_true",
        help="run the full flow on the already-created configured/assembled "
             "CONFIG/7 account in this profile without reading the source profile",
    )
    parser.add_argument(
        "--expected-account-id", type=str, default=None,
        help="exact account id that --adopt-configured must match",
    )
    parser.add_argument("--max-wait-seconds", type=int, default=None)
    parser.add_argument("--max-wait-days", type=int, default=28)
    args = parser.parse_args()
    max_wait = args.max_wait_seconds
    if max_wait is None:
        max_wait = args.max_wait_days * 24 * 60 * 60 if args.require_buy_sell else 1200
    if max_wait <= 0 or max_wait > 30 * 24 * 60 * 60:
        parser.error("max wait must be between 1 second and 30 days")
    if args.resume_open_only and not args.resume_existing:
        parser.error("--resume-open-only requires --resume-existing")
    if args.adopt_configured and (args.resume_existing or args.resume_open_only):
        parser.error(
            "--adopt-configured is mutually exclusive with "
            "--resume-existing/--resume-open-only",
        )
    if args.adopt_configured and args.unbounded_model_budget:
        parser.error(
            "--adopt-configured is mutually exclusive with --unbounded-model-budget",
        )
    if args.adopt_configured and not (args.expected_account_id or "").strip():
        parser.error("--adopt-configured requires --expected-account-id")
    if args.expected_account_id is not None and not args.adopt_configured:
        parser.error("--expected-account-id requires --adopt-configured")
    if args.adopt_configured or args.resume_existing:
        if args.symbols is not None:
            parser.error("--symbols is read from the bound account/evidence in adopt/resume mode")
        symbols = None
    else:
        try:
            symbols = _validated_symbols(args.symbols or ["000001.SZ"])
        except RuntimeError as exc:
            parser.error(str(exc))
    out = args.out
    if out is None:
        parent_evidence = args.profile.parent / "real-clock-paper-uat.json"
        out = (
            parent_evidence
            if args.resume_existing and parent_evidence.is_file()
            else args.profile / "real-clock-paper-uat.json"
        )
    evidence = run(
        args.profile, args.source_profile,
        initial_cash=args.initial_cash, max_wait=max_wait,
        symbols=symbols, require_buy_sell=args.require_buy_sell,
        out=out,
        unbounded_model_budget=args.unbounded_model_budget,
        resume_existing=args.resume_existing,
        resume_open_only=args.resume_open_only,
        adopt_configured=args.adopt_configured,
        expected_account_id=args.expected_account_id,
    )
    out.parent.mkdir(parents=True, exist_ok=True)
    rendered = json.dumps(evidence, ensure_ascii=False, indent=2, default=str)
    print(rendered)
    print("EVIDENCE_WRITTEN", out)
    diagnostic_completed = bool(
        args.resume_open_only
        and evidence.get("continuations")
        and evidence["continuations"][-1].get("status") == "DIAGNOSTIC_ONLY_NOT_RESUMED"
    )
    automation_flow = (evidence.get("acceptance_dimensions") or {}).get(
        "automated_technical_flow", {},
    )
    return 0 if diagnostic_completed or automation_flow.get("status") == "PASS_SCOPED_AUTOMATION_FLOW" else 1


if __name__ == "__main__":
    raise SystemExit(main())
