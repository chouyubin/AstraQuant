"""Read-only, indicative valuation. It never changes ledger cash or authority."""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_EVEN, localcontext
import json
import math
import re
from collections.abc import Mapping

_INSTRUMENT = re.compile(r"^CN\.(SH|SZ|BJ)\.[0-9]{6}$")
_SHANGHAI = timezone(timedelta(hours=8))
_CENT = Decimal("0.01")
_MAX_MARK_AGE = 300


def _number(value, *, positive=False):
    if not isinstance(value, str) or len(value) > 64:
        raise ValueError("invalid decimal")
    try:
        number = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError("invalid decimal") from exc
    if (not number.is_finite() or number < 0 or (positive and number == 0)
            or abs(number.as_tuple().exponent) > 12 or number.adjusted() > 18):
        raise ValueError("invalid decimal")
    return number


def _display_mark(instrument, marks, current):
    mark = marks.get(instrument) if isinstance(marks, Mapping) else None
    if not isinstance(mark, Mapping):
        raise ValueError("mark missing")
    age = mark.get("cache_age_seconds")
    if (mark.get("display_only") is not True
            or mark.get("execution_evidence") is not False
            or mark.get("instrument_id") != instrument
            or type(mark.get("provider")) is not str or not mark["provider"]
            or type(age) not in (int, float) or not math.isfinite(age)
            or not 0 <= age <= _MAX_MARK_AGE):
        raise ValueError("mark invalid")
    as_of = mark.get("as_of")
    if type(as_of) is not str:
        raise ValueError("mark time invalid")
    if len(as_of) == 10:
        if date.fromisoformat(as_of) > current.astimezone(_SHANGHAI).date():
            raise ValueError("future mark")
    else:
        instant = datetime.fromisoformat(as_of)
        if instant.tzinfo is None or instant.utcoffset() is None or instant > current:
            raise ValueError("future or unzoned mark")
    return _number(mark.get("price"), positive=True), as_of, mark["provider"]


def _money_text(value):
    with localcontext() as context:
        context.prec = 64
        context.rounding = ROUND_HALF_EVEN
        return format(value.quantize(_CENT, rounding=ROUND_HALF_EVEN), ".2f")


def _paid_fees(ledger):
    """Read authoritative cumulative fees without counting trial/last deltas."""
    result = {"status": "UNAVAILABLE", "total": None, "filled_order_count": None}
    orders = ledger.get("orders")
    if (not isinstance(orders, Mapping) or ledger.get("hard_lock")
            or ledger.get("timing_pending") or ledger.get("pending_changes")
            or ledger.get("execution_status") == "RECOVERY_REQUIRED"):
        return result
    filled, total = 0, Decimal(0)
    try:
        with localcontext() as context:
            context.prec = 64
            for order in orders.values():
                if not isinstance(order, Mapping) or order.get("state") == "TIMING_UNVERIFIED":
                    return result
                if "fill_progress" in order:
                    progress = order.get("fill_progress")
                    if not isinstance(progress, Mapping):
                        raise ValueError("partial fill progress missing")
                    fills = progress.get("fills")
                    filled_quantity = progress.get("filled_quantity")
                    remaining_quantity = progress.get("remaining_quantity")
                    cancelled_quantity = progress.get("cancelled_quantity")
                    terms = order.get("terms")
                    order_quantity = terms.get("quantity") if isinstance(terms, Mapping) else None
                    if (
                        not isinstance(fills, list)
                        or type(filled_quantity) is not int or filled_quantity < 0
                        or type(remaining_quantity) is not int or remaining_quantity < 0
                        or type(cancelled_quantity) is not int or cancelled_quantity < 0
                        or type(order_quantity) is not int or order_quantity <= 0
                        or filled_quantity + remaining_quantity + cancelled_quantity != order_quantity
                    ):
                        raise ValueError("partial fill progress shape invalid")
                    observed_quantity = 0
                    observed_fees = Decimal(0)
                    for fill in fills:
                        if not isinstance(fill, Mapping):
                            raise ValueError("partial fill row missing")
                        quantity = fill.get("quantity")
                        if type(quantity) is not int or quantity <= 0:
                            raise ValueError("partial fill quantity invalid")
                        observed_quantity += quantity
                        observed_fees += _number(fill.get("fees"))
                    cumulative_fees = _number(progress.get("cumulative_fees"))
                    if observed_quantity != filled_quantity or observed_fees != cumulative_fees:
                        raise ValueError("partial fill cumulative totals mismatch")
                    if filled_quantity:
                        filled += 1
                        # This is the Ledger's committed order cumulative, not
                        # result.fees (which may be only the latest fee delta).
                        total += cumulative_fees
                    continue
                if order.get("state") != "FILLED":
                    continue
                filled += 1
                receipt = order.get("result")
                if not isinstance(receipt, Mapping):
                    raise ValueError("fill fee missing")
                total += _number(receipt.get("fees"))
    except (ValueError, TypeError, InvalidOperation):
        result.update(status="INCOMPLETE", filled_order_count=filled)
        return result
    return dict(status="COMPLETE", total=_money_text(total), filled_order_count=filled)


def _lot_availability(ledger, clock_status):
    """Project T+1 and existing reservations from the same snapshot, without I/O.

    This is not order admission. The existing application must provide a
    fresh, cached trusted reading; the display never substitutes host time.
    """
    info = {"status": "UNAVAILABLE", "reason": "TRUSTED_CLOCK_READING_UNAVAILABLE",
            "clock_lower": None, "clock_upper": None, "origin": None}
    if (ledger.get("hard_lock") or ledger.get("timing_pending") or ledger.get("pending_changes")
            or ledger.get("execution_status") == "RECOVERY_REQUIRED"):
        info["reason"] = "LEDGER_RECOVERY_REQUIRED"
        return info, {}
    if not isinstance(clock_status, Mapping) or clock_status.get("trusted") is not True:
        return info, {}
    try:
        reading = clock_status["reading"]
        lower = datetime.fromisoformat(reading["lower"])
        upper = datetime.fromisoformat(reading["upper"])
        if (lower.utcoffset() is None or upper.utcoffset() is None or lower > upper
                or not isinstance(clock_status.get("provider"), str)
                or not clock_status["provider"] or reading["origin"] != clock_status["provider"]):
            raise ValueError("invalid trusted display reading")
        for field, value in (("last_clock_lower", lower), ("last_clock_upper", upper)):
            if ledger.get(field) and value < datetime.fromisoformat(ledger[field]):
                raise ValueError("clock behind ledger")
        day = lower.astimezone(_SHANGHAI).date().isoformat()
        # Reuse the execution owner's lot reservation projection, not a
        # browser approximation or a second set of active-order semantics.
        from aq_next.execution.close_available import _claimed_by_lot

        orders = ledger["orders"]
        if not isinstance(orders, Mapping):
            raise ValueError("orders unavailable")
        for order in orders.values():
            if not isinstance(order, Mapping) or order.get("state") == "TIMING_UNVERIFIED":
                raise ValueError("orders unavailable")
            for allocation in order.get("lot_allocations", ()):
                if (type(allocation.get("lot_id")) is not str
                        or type(allocation.get("quantity")) is not int or allocation["quantity"] <= 0):
                    raise ValueError("reservation unavailable")
        claimed = _claimed_by_lot(ledger)
        lots = {}
        for lot in ledger["lots"]:
            lot_id, quantity = lot["order_id"], lot["quantity"]
            if (type(lot_id) is not str or not lot_id or lot_id in lots
                    or type(quantity) is not int or quantity < 0
                    or date.fromisoformat(lot["sellable_date"]).isoformat() != lot["sellable_date"]):
                raise ValueError("lot metadata unavailable")
            reserved = claimed.get(lot_id, 0)
            if reserved > quantity:
                raise ValueError("reservation exceeds lot")
            lots[lot_id] = {"reserved_quantity": reserved,
                            "available_quantity": quantity - reserved if lot["sellable_date"] <= day else 0}
        if set(claimed) - set(lots):
            raise ValueError("reservation lot missing")
    except (KeyError, ValueError, TypeError, AttributeError):
        info["reason"] = "LEDGER_AVAILABILITY_UNAVAILABLE"
        return info, {}
    info.update(status="AVAILABLE", reason=None, clock_lower=lower.isoformat(),
                clock_upper=upper.isoformat(), origin=reading["origin"])
    return info, lots


def _credit_portfolio(ledger, marks, current, result):
    """Return a replay-checked, display-only view of the connected short kernel."""
    from aq_next.persistence.ledger import LedgerError, PaperLedgerStore

    def unavailable(reason):
        result.update(unavailable_reason=reason, status="UNAVAILABLE")
        return result

    if (not current.tzinfo or current.utcoffset() is None
            or ledger.get("hard_lock") is True
            or ledger.get("read_enabled") is not True
            or ledger.get("execution_status") == "RECOVERY_REQUIRED"
            or ledger.get("timing_pending")
            or ledger.get("pending_changes")):
        return unavailable("CREDIT_READMODEL_RECOVERY_REQUIRED")

    try:
        snapshot = json.loads(json.dumps(dict(ledger), allow_nan=False))
        # These fields are read-time projections added by Ledger.snapshot() and
        # account setup inspection. They are not part of the persisted credit
        # state whose genesis and command history are checked below.
        for field in ("available_cash", "execution_status", "timing_pending"):
            snapshot.pop(field, None)
        PaperLedgerStore._check_credit_control_state(snapshot)
        initial_cash = _number(snapshot["initial_cash"], positive=True)
        credit_state = snapshot.get("credit_short_state")
        if credit_state is None:
            cash = initial_cash
            credit = {
                "scope": "SHORT_KERNEL_ONLY",
                "reducer_status": "NOT_BOUND",
                "cash_balance": _money_text(cash),
                "free_cash": _money_text(cash),
                "restricted_proceeds": "0.00",
                "margin_locked": "0.00",
                "open_short_debt_count": 0,
                "open_short_liability_estimate": "0.00",
                "unposted_interest_estimate": "0.00",
                "realized_pnl_estimate": "0.00",
                "unrealized_pnl_estimate": "0.00",
                "total_pnl_estimate": "0.00",
                "orders": [],
                "debts": [],
                "inventory": [
                    {"instrument_id": row["instrument_id"], **row["balance"]}
                    for row in snapshot["credit_resources"]["stock_loan_inventory"]
                ],
                "valuation_note": "信用交易尚未接入产品；仅显示经验证的空账户本金。",
            }
            result.update(
                status="INDICATIVE", net_asset_estimate=_money_text(cash),
                market_value_estimate="0.00", unrealized_pnl_estimate="0.00",
                credit=credit,
            )
            return result

        binding = PaperLedgerStore._credit_execution_binding_from_state(snapshot)
        from aq_next.execution.credit_interest import (
            accrue_credit_interest, credit_interest_accrual_from_record,
        )
        from aq_next.execution.credit_reducer import _free_cash

        cash = _number(credit_state["cash_balance"])
        free_cash = _free_cash(credit_state)
        debts = credit_state["debts"]
        orders = credit_state["orders"]
        opening_orders = {
            order.get("debt_id"): order for order in orders.values()
            if order.get("business_type") == "SHORT_SELL"
            and order.get("status") == "FILLED"
        }
        return_orders = [
            order for order in orders.values()
            if order.get("business_type") == "BUY_TO_RETURN"
            and order.get("status") == "FILLED"
        ]
        realized = Decimal("0.00")
        for debt_id, debt in debts.items():
            if debt["status"] != "CLOSED":
                continue
            opening = opening_orders[debt_id]
            closing = next(order for order in return_orders if order["debt_id"] == debt_id)
            realized += (
                Decimal(opening["gross"]) - Decimal(opening["fee"])
                - Decimal(closing["gross"]) - Decimal(closing["fee"])
                - Decimal(closing["interest_paid"])
            )

        today = current.astimezone(_SHANGHAI).date()
        positions = []
        missing = []
        liability_total = Decimal("0.00")
        unposted_interest = Decimal("0.00")
        unrealized = Decimal("0.00")
        open_debts = []
        for debt_id, debt in sorted(debts.items()):
            opening = opening_orders[debt_id]
            if debt["status"] == "OPEN":
                opened = date.fromisoformat(debt["open_date"])
                days = (today - opened).days
                if days < 0:
                    return unavailable("CREDIT_READMODEL_TIME_INVALID")
                accrual = credit_interest_accrual_from_record(
                    debt["interest_accrual"], binding.credit_policy, "SHORT_LOAN",
                    debt["interest_base"],
                    expected_policy_digest=binding.credit_policy_digest,
                )
                preview = accrue_credit_interest(
                    accrual, days, closing=False,
                    expected_policy_digest=binding.credit_policy_digest,
                )
                interest = Decimal(preview.charged_amount)
                unposted_interest += interest
                instrument = debt["instrument_id"]
                item = {
                    "debt_id": debt_id, "status": "OPEN", "side": "SHORT",
                    "instrument_id": instrument, "quantity": debt["quantity"],
                    "reserved_quantity": debt["reserved_quantity"],
                    "open_date": debt["open_date"], "maturity_date": debt["maturity_date"],
                    "open_price": debt["open_price"],
                    "restricted_proceeds": debt["restricted_proceeds"],
                    "margin_locked": debt["margin_locked"],
                    "unposted_interest_estimate": _money_text(interest),
                    "mark": None, "liability_estimate": None,
                    "unrealized_pnl_estimate": None,
                }
                try:
                    price, as_of, provider = _display_mark(instrument, marks, current)
                except (KeyError, ValueError, TypeError, InvalidOperation):
                    missing.append(instrument)
                else:
                    with localcontext() as context:
                        context.prec = 64
                        context.rounding = ROUND_HALF_EVEN
                        liability = (price * debt["quantity"]).quantize(_CENT)
                    pnl = (
                        Decimal(opening["gross"]) - Decimal(opening["fee"])
                        - liability - interest
                    )
                    liability_total += liability
                    unrealized += pnl
                    item.update(
                        mark={"price": format(price, "f"), "as_of": as_of, "provider": provider},
                        liability_estimate=_money_text(liability),
                        unrealized_pnl_estimate=_money_text(pnl),
                    )
                open_debts.append(item)
                positions.append(item)

        if missing:
            status = "INCOMPLETE"
            net_asset = market_value = unrealized_text = total_pnl = None
        else:
            status = "INDICATIVE"
            net_asset = cash - liability_total - unposted_interest
            market_value = liability_total
            unrealized_text = unrealized
            total_pnl = realized + unrealized

        restricted = sum(
            (Decimal(debt["restricted_proceeds"]) for debt in debts.values()
             if debt["status"] == "OPEN"), Decimal("0.00"),
        )
        margin_locked = sum(
            (Decimal(debt["margin_locked"]) for debt in debts.values()
             if debt["status"] == "OPEN"), Decimal("0.00"),
        )
        order_rows = [
            {"order_id": order_id, **{
                key: order.get(key) for key in (
                    "business_type", "status", "instrument_id", "debt_id", "quantity",
                    "limit_price", "target_date", "accepted_at", "gross", "fee",
                    "interest_paid",
                ) if key in order
            }}
            for order_id, order in sorted(orders.items())
        ]
        credit = {
            "scope": "SHORT_KERNEL_ONLY", "reducer_status": "CONNECTED_READ_ONLY",
            "cash_balance": _money_text(cash), "free_cash": _money_text(free_cash),
            "restricted_proceeds": _money_text(restricted),
            "margin_locked": _money_text(margin_locked),
            "open_short_debt_count": len(open_debts),
            "open_short_liability_estimate": (
                None if missing else _money_text(liability_total)
            ),
            "unposted_interest_estimate": _money_text(unposted_interest),
            "realized_pnl_estimate": _money_text(realized),
            "unrealized_pnl_estimate": (
                None if missing else _money_text(unrealized)
            ),
            "total_pnl_estimate": None if total_pnl is None else _money_text(total_pnl),
            "orders": order_rows, "debts": open_debts,
            "inventory": [
                {"instrument_id": instrument, **balance}
                for instrument, balance in sorted(credit_state["inventory"].items())
            ],
            "valuation_note": (
                "只读参考估值；利息按当前日期预估但尚未入账，展示行情不构成成交证据。"
            ),
        }
        result.update(
            status=status,
            net_asset_estimate=None if net_asset is None else _money_text(net_asset),
            market_value_estimate=None if market_value is None else _money_text(market_value),
            unrealized_pnl_estimate=(
                None if unrealized_text is None else _money_text(unrealized_text)
            ),
            positions=positions,
            missing_instruments=sorted(set(missing)),
            credit=credit,
        )
        return result
    except (LedgerError, KeyError, TypeError, ValueError, AttributeError,
            InvalidOperation, OverflowError):
        return unavailable("CREDIT_LEDGER_INVALID")


def _phase_reference_portfolio(ledger, phase_context, *, clock_status=None):
    """Project one exact in-memory phase capability; this function never fetches."""
    from aq_next.data.paper_phase_valuation import PhaseValuationResult, validate_issued_valuation
    from aq_next.persistence.ledger import ClockReading, canonical_instrument_identity

    phase_id = phase_context.get("phase_id") if isinstance(phase_context, Mapping) else None
    expected_kind = {
        "OPEN_AUCTION": "PREVIOUS_CLOSE",
        "FIXED_PRICE_MATCH": "OFFICIAL_CLOSE",
    }.get(phase_id)
    result = {
        "schema": "AQN-INDICATIVE-PORTFOLIO/1", "status": "UNAVAILABLE",
        "display_only": True, "execution_authority": False,
        "ledger_version": ledger.get("version") if isinstance(ledger, Mapping) else None,
        "net_asset_estimate": None, "market_value_estimate": None,
        "unrealized_pnl_estimate": None, "positions": [], "missing_instruments": [],
        "valuation_reference": {
            "phase_id": phase_id, "price_kind": expected_kind,
            "status": "UNAVAILABLE", "verified_at": None, "valid_until": None,
        },
    }

    if not isinstance(ledger, Mapping) or type(ledger.get("version")) is not int:
        return result
    result["paid_fees"] = _paid_fees(ledger)
    result["availability"], available_lots = _lot_availability(ledger, clock_status)
    reading = phase_context.get("reading")

    try:
        lots = ledger["lots"]
        cash = _number(ledger["cash"])
        if not isinstance(lots, list) or len(lots) > 10000:
            raise ValueError("ledger lots unavailable")
        grouped = {}
        with localcontext() as context:
            context.prec = 64
            context.rounding = ROUND_HALF_EVEN
            for lot in lots:
                instrument = canonical_instrument_identity(lot["instrument_id"])
                quantity = lot["quantity"]
                if (not isinstance(instrument, str) or not _INSTRUMENT.fullmatch(instrument)
                        or type(quantity) is not int or not 0 <= quantity < 2**53):
                    raise ValueError("invalid lot")
                cost = _number(lot["cost"])
                if quantity == 0:
                    if cost != 0:
                        raise ValueError("nonzero cost on empty lot")
                    continue
                position = grouped.setdefault(
                    instrument, {"quantity": 0, "cost": Decimal(0), "lots": []},
                )
                position["quantity"] += quantity
                position["cost"] += cost
                available = available_lots.get(lot.get("order_id"), {})
                position["lots"].append({
                    "lot_id": lot.get("order_id"), "quantity": quantity,
                    "cost": format(cost, "f"), "sellable_date": lot.get("sellable_date"),
                    "available_quantity": available.get("available_quantity"),
                    "reserved_quantity": available.get("reserved_quantity"),
                })
    except (KeyError, TypeError, ValueError, InvalidOperation, AttributeError):
        result["valuation_reference"]["status"] = "LEDGER_UNAVAILABLE"
        return result

    def positions_without_marks():
        rows = []
        for instrument, position in sorted(grouped.items()):
            rows.append({
                "instrument_id": instrument, "quantity": position["quantity"],
                "cost": format(position["cost"], "f"), "mark": None,
                "market_value_estimate": None, "unrealized_pnl_estimate": None,
                "lots": position["lots"],
                "available_quantity": sum(lot["available_quantity"] for lot in position["lots"])
                if result["availability"]["status"] == "AVAILABLE" else None,
                "reserved_quantity": sum(lot["reserved_quantity"] for lot in position["lots"])
                if result["availability"]["status"] == "AVAILABLE" else None,
            })
        return rows

    # A missing phase/clock prevents valuation, but does not erase the
    # positions already committed to this Ledger snapshot. Availability is
    # independently qualified by the original trusted-clock projection.
    if (phase_context.get("phase_uncertain") is True
            or type(reading) is not ClockReading or reading.lower > reading.upper):
        result["positions"] = positions_without_marks()
        result["missing_instruments"] = sorted(grouped)
        result["status"] = "INCOMPLETE" if grouped else "UNAVAILABLE"
        result["valuation_reference"]["status"] = (
            "PHASE_UNCERTAIN" if phase_context.get("phase_uncertain") is True
            else "TRUSTED_CLOCK_UNAVAILABLE"
        )
        return result

    reference = phase_context.get("result")
    if type(reference) is not PhaseValuationResult:
        # A cash-only empty account has an exact, complete NAV independent of
        # market evidence. Holdings never fall back to cached quotes here.
        result["positions"] = positions_without_marks()
        result["missing_instruments"] = sorted(grouped)
        if not grouped:
            result.update(status="INDICATIVE", net_asset_estimate=_money_text(cash),
                          market_value_estimate="0.00", unrealized_pnl_estimate="0.00")
        else:
            result["status"] = "INCOMPLETE"
        return result

    try:
        if expected_kind is None or reading.lower.astimezone(_SHANGHAI).date().isoformat() != reference.request.target_date:
            raise ValueError("phase binding mismatch")
        payload = validate_issued_valuation(reference, reading)
        request = reference.request
        held = set(grouped)
        if (request.account_id != ledger.get("account_id")
                or request.ledger_version != ledger.get("version")
                or request.phase_id != phase_id
                or request.target_date != reading.lower.astimezone(_SHANGHAI).date().isoformat()
                or request.instrument_ids != tuple(sorted(set(request.instrument_ids)))
                or not held <= set(request.instrument_ids)
                or payload.get("instrument_ids") != list(request.instrument_ids)
                or type(payload.get("marks")) is not list
                or len(payload["marks"]) != len(request.instrument_ids)):
            raise ValueError("phase valuation account or mark set mismatch")
        by_symbol = {}
        for mark in payload["marks"]:
            instrument = mark.get("instrument_id") if isinstance(mark, Mapping) else None
            if type(instrument) is not str or instrument in by_symbol:
                raise ValueError("duplicate phase mark")
            by_symbol[instrument] = mark
        if set(by_symbol) != set(request.instrument_ids) or not held <= set(by_symbol):
            raise ValueError("incomplete phase mark set")

        total = Decimal(0)
        cost_total = Decimal(0)
        positions = []
        for instrument, position in sorted(grouped.items()):
            mark = by_symbol[instrument]
            price = _number(mark.get("price"), positive=True)
            market_value = (price * position["quantity"]).quantize(_CENT, rounding=ROUND_HALF_EVEN)
            unrealized = (market_value - position["cost"]).quantize(_CENT, rounding=ROUND_HALF_EVEN)
            shown_mark = {
                "price": format(price, "f"), "event_time": mark["event_time"],
                "reference_date": mark["reference_date"], "price_kind": mark["price_kind"],
                "provider": mark["provider_id"], "verified_at": payload["verified_at"],
                "valid_until": payload["valid_until"], "status": mark["status"],
                "corporate_actions_status": mark["corporate_actions_status"],
                "display_only": True, "execution_evidence": False,
            }
            positions.append({
                "instrument_id": instrument, "quantity": position["quantity"],
                "cost": format(position["cost"], "f"), "mark": shown_mark,
                "market_value_estimate": format(market_value, ".2f"),
                "unrealized_pnl_estimate": format(unrealized, ".2f"),
                "lots": position["lots"],
                "available_quantity": sum(lot["available_quantity"] for lot in position["lots"])
                if result["availability"]["status"] == "AVAILABLE" else None,
                "reserved_quantity": sum(lot["reserved_quantity"] for lot in position["lots"])
                if result["availability"]["status"] == "AVAILABLE" else None,
            })
            total += market_value
            cost_total += position["cost"]

        result.update(
            status="INDICATIVE", positions=positions, missing_instruments=[],
            net_asset_estimate=_money_text(cash + total),
            market_value_estimate=_money_text(total),
            unrealized_pnl_estimate=_money_text(total - cost_total),
            valuation_reference={
                "phase_id": phase_id, "price_kind": expected_kind,
                "status": "CURRENT", "reference_dates": sorted({
                    mark["reference_date"] for mark in by_symbol.values()
                }),
                "verified_at": payload["verified_at"], "valid_until": payload["valid_until"],
                "provider": payload["provider_id"],
            },
        )
        return result
    except Exception as exc:
        result["positions"] = positions_without_marks()
        result["missing_instruments"] = sorted(grouped)
        result["status"] = "INCOMPLETE" if grouped else "UNAVAILABLE"
        code = getattr(exc, "code", None)
        result["valuation_reference"]["status"] = (
            code if type(code) is str else "PHASE_VALUATION_UNAVAILABLE"
        )
        return result


def indicative_portfolio(ledger, marks, *, now=None, clock_status=None, phase_context=None):
    """Compute from one ledger version and existing display quotes, with no I/O.

    A missing/stale quote makes totals unknown, never zero. Reservations are
    already part of ledger cash and must not be deducted again. Stale here is
    cache observation age; each quote's market time remains explicit as well.
    """
    result = {"schema": "AQN-INDICATIVE-PORTFOLIO/1", "status": "UNAVAILABLE",
              "display_only": True, "execution_authority": False,
              "ledger_version": None, "net_asset_estimate": None,
              "market_value_estimate": None, "unrealized_pnl_estimate": None,
              "positions": [], "missing_instruments": []}
    if not isinstance(ledger, Mapping) or type(ledger.get("version")) is not int:
        return result
    result["ledger_version"] = ledger["version"]
    current = now or datetime.now(_SHANGHAI)
    if current.tzinfo is None or current.utcoffset() is None:
        return result
    if ledger.get("account_type") == "PAPER_CREDIT":
        return _credit_portfolio(
            ledger, marks if isinstance(marks, Mapping) else {}, current, result,
        )
    if isinstance(phase_context, Mapping):
        if (phase_context.get("phase_uncertain") is True
                or phase_context.get("phase_id") in {"OPEN_AUCTION", "FIXED_PRICE_MATCH"}):
            return _phase_reference_portfolio(ledger, phase_context, clock_status=clock_status)
    result["paid_fees"] = _paid_fees(ledger)
    result["availability"], available_lots = _lot_availability(ledger, clock_status)
    if not isinstance(marks, Mapping):
        marks = {}
    try:
        cash = _number(ledger["cash"])
        lots = ledger["lots"]
        if not isinstance(lots, list) or len(lots) > 10000:
            return result
        grouped = {}
        with localcontext() as context:
            context.prec = 64
            context.rounding = ROUND_HALF_EVEN
            for lot in lots:
                # Ledger keeps the source identifier authoritative. Normalize
                # only this read model, using the Ledger's shared identity
                # helper before validating and grouping the cash lots.
                from aq_next.persistence.ledger import canonical_instrument_identity

                instrument = canonical_instrument_identity(lot["instrument_id"])
                quantity = lot["quantity"]
                if (not isinstance(instrument, str) or not _INSTRUMENT.fullmatch(instrument)
                        or type(quantity) is not int or not 0 <= quantity < 2**53):
                    return result
                lot_cost = _number(lot["cost"])
                if quantity == 0:
                    # A fully sold lot remains in the authoritative audit history.
                    if lot_cost != 0:
                        return result
                    continue
                position = grouped.setdefault(instrument, {"quantity": 0, "cost": Decimal(0), "lots": []})
                position["quantity"] += quantity
                position["cost"] += lot_cost
                available = available_lots.get(lot.get("order_id"), {})
                position["lots"].append({"lot_id": lot.get("order_id"), "quantity": quantity,
                                         "cost": format(lot_cost, "f"), "sellable_date": lot.get("sellable_date"),
                                         "available_quantity": available.get("available_quantity"),
                                         "reserved_quantity": available.get("reserved_quantity")})
            total = Decimal(0)
            cost = Decimal(0)
            positions, missing = [], []
            for instrument, position in sorted(grouped.items()):
                item = {"instrument_id": instrument, "quantity": position["quantity"],
                        "cost": format(position["cost"], "f"), "mark": None,
                        "market_value_estimate": None, "unrealized_pnl_estimate": None,
                        "lots": position["lots"],
                        "available_quantity": sum(lot["available_quantity"] for lot in position["lots"])
                        if result["availability"]["status"] == "AVAILABLE" else None,
                        "reserved_quantity": sum(lot["reserved_quantity"] for lot in position["lots"])
                        if result["availability"]["status"] == "AVAILABLE" else None}
                try:
                    mark = marks[instrument]
                    if (mark.get("display_only") is not True or mark.get("execution_evidence") is not False
                            or mark.get("instrument_id") != instrument
                            or not isinstance(mark.get("provider"), str) or not mark["provider"]
                            or type(mark.get("cache_age_seconds")) not in (int, float)
                            or not 0 <= mark["cache_age_seconds"] <= _MAX_MARK_AGE):
                        raise ValueError("invalid mark")
                    price = _number(mark["price"], positive=True)
                    as_of = mark["as_of"]
                    if len(as_of) == 10:
                        if date.fromisoformat(as_of) > current.astimezone(_SHANGHAI).date():
                            raise ValueError("future date")
                    else:
                        instant = datetime.fromisoformat(as_of)
                        if instant.tzinfo is None or instant > current:
                            raise ValueError("future or unzoned mark")
                    value = (price * position["quantity"]).quantize(_CENT, rounding=ROUND_HALF_EVEN)
                    item.update(mark={"price": str(price), "as_of": as_of, "provider": mark["provider"],
                                      "observed_at": mark.get("observed_at")},
                                market_value_estimate=format(value, ".2f"),
                                unrealized_pnl_estimate=format(value - position["cost"], ".2f"))
                    total += value
                except (KeyError, ValueError, TypeError, AttributeError, InvalidOperation):
                    missing.append(instrument)
                cost += position["cost"]
                positions.append(item)
            result.update(status="INCOMPLETE" if missing else "INDICATIVE",
                          positions=positions, missing_instruments=missing)
            if not missing:
                result.update(net_asset_estimate=format(cash + total, ".2f"),
                              market_value_estimate=format(total, ".2f"),
                              unrealized_pnl_estimate=format(total - cost, ".2f"))
    except (KeyError, ValueError, TypeError, AttributeError, InvalidOperation):
        pass
    return result
