from __future__ import annotations

from aq_next.contracts import ShadowOutcome, TradeProposal, digest


class ShadowEngine:
    """Runs an observation-only simulation and never mutates PaperLedger."""

    def simulate(self, proposal: TradeProposal, *, next_open, next_close) -> ShadowOutcome:
        if proposal.side != "BUY" or proposal.requested_quantity <= 0:
            return ShadowOutcome("SO-" + digest(proposal)[:20], proposal.proposal_id, "NO_ACTION", 0, None, ("NO_ACTION",))
        price = min(next_open, proposal.limit_price)
        label = "FAVORABLE" if next_close > price else "UNFAVORABLE"
        return ShadowOutcome("SO-" + digest({"proposal": proposal, "open": next_open})[:20], proposal.proposal_id, label, proposal.requested_quantity, price, ("OBSERVATION_ONLY", "PAPER_ISOLATED"))
