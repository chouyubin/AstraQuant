from __future__ import annotations

from decimal import Decimal

from aq_next.contracts import PaperLedger, RiskDecision, RiskStatus, TradeProposal, digest


class DeterministicRisk:
    policy_version = "AQ_RISK_PAPER_CN_A_V1"

    def evaluate(self, proposal: TradeProposal, ledger: PaperLedger) -> RiskDecision:
        reasons: list[str] = []
        approved = proposal.requested_quantity
        notional = proposal.limit_price * approved
        if proposal.side == "HOLD" or approved == 0:
            return RiskDecision("RD-" + digest(proposal)[:20], proposal.proposal_id, RiskStatus.PASS, 0, ("NO_ACTION",), self.policy_version)
        if proposal.side == "BUY" and notional + proposal.risk_budget > ledger.cash:
            reasons.append("CASH_FLOOR_LIMIT")
            approved = 0
        if not (Decimal(0) < proposal.risk_budget <= ledger.equity * Decimal("0.02")):
            reasons.append("RISK_BUDGET_LIMIT")
            approved = 0
        status = RiskStatus.PASS if approved > 0 and not reasons else RiskStatus.BLOCK
        return RiskDecision("RD-" + digest({"proposal": proposal, "ledger": ledger})[:20], proposal.proposal_id, status, approved, tuple(reasons), self.policy_version)
