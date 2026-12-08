from __future__ import annotations

from decimal import Decimal

from aq_next.contracts import ActionBias, PaperLedger, ResearchDecision, TradeProposal, digest, lot_quantity


class ProposalBuilder:
    def build(self, decision: ResearchDecision, *, account_id: str, cash: Decimal, reference_price: Decimal, lot_size: int = 100) -> TradeProposal:
        side = "BUY" if decision.action_bias is ActionBias.BUY else "SELL" if decision.action_bias is ActionBias.SELL else "HOLD"
        qty = lot_quantity(cash, reference_price, fraction=Decimal("0.20"), lot_size=lot_size) if side == "BUY" else 0
        proposal_id = "TP-" + digest({"research_run_id": decision.research_run_id, "account": account_id, "side": side})[:20]
        return TradeProposal(proposal_id, decision.research_run_id, decision.instrument_id, side, qty, reference_price, account_id, cash * Decimal("0.20"), cash * Decimal("0.02"), "Deterministic AQ sizing: 20% notional cap, rounded to A-share lot; Risk remains the final authority.")
