from __future__ import annotations

from decimal import Decimal, ROUND_HALF_UP

from aq_next.contracts import DailyBar, Fill, Order, PaperLedger, Position, PreTradeDecision, PreTradeStatus, TradeProposal, digest


def _fee(notional: Decimal) -> Decimal:
    return max(Decimal("5.00"), notional * Decimal("0.00025")) + notional * Decimal("0.00001")


class PaperEngine:
    def submit_and_match(self, proposal: TradeProposal, validation: PreTradeDecision, *, decision_bar: DailyBar, next_bar: DailyBar, ledger: PaperLedger) -> tuple[Order, Fill | None, PaperLedger]:
        if validation.status is not PreTradeStatus.PASS or validation.approved_quantity <= 0:
            raise ValueError("cannot create Paper order before PreTrade PASS")
        order_id = "PO-" + digest({"validation": validation, "bar": decision_bar.trade_date})[:20]
        order = Order(order_id, proposal.proposal_id, proposal.instrument_id, proposal.side, validation.approved_quantity, proposal.limit_price, "ACKNOWLEDGED", decision_bar.trade_date)
        # Strictly future bar: a marketable buy fills at next open, capped by limit.
        if proposal.side == "BUY" and next_bar.open <= proposal.limit_price:
            price = min(next_bar.open * Decimal("1.0005"), proposal.limit_price, next_bar.high).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            notional, fees = price * validation.approved_quantity, _fee(price * validation.approved_quantity)
            fill = Fill("PF-" + digest({"order": order, "bar": next_bar})[:20], order_id, proposal.instrument_id, "BUY", validation.approved_quantity, price, fees, next_bar.trade_date)
            existing = next((item for item in ledger.positions if item.instrument_id == proposal.instrument_id), None)
            existing_quantity = existing.quantity if existing else 0
            total_quantity = existing_quantity + fill.quantity
            average_cost = ((existing.average_cost * existing_quantity) + (price * fill.quantity)) / total_quantity if existing else price
            position = Position(proposal.instrument_id, total_quantity, average_cost.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP))
            positions = tuple(position if item.instrument_id == proposal.instrument_id else item for item in ledger.positions)
            if existing is None:
                positions = positions + (position,)
            cash = ledger.cash - notional - fees
            unrealized = sum((next_bar.close - item.average_cost) * item.quantity for item in positions if item.instrument_id == proposal.instrument_id)
            equity = cash + sum(next_bar.close * item.quantity for item in positions if item.instrument_id == proposal.instrument_id)
            new_ledger = PaperLedger(ledger.account_id, cash, equity, ledger.realized_pnl, unrealized, positions)
            return order, fill, new_ledger
        return Order(order_id, proposal.proposal_id, proposal.instrument_id, proposal.side, validation.approved_quantity, proposal.limit_price, "EXPIRED", decision_bar.trade_date), None, ledger
