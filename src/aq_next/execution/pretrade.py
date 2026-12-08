from __future__ import annotations

from decimal import Decimal

from aq_next.contracts import PreTradeDecision, PreTradeStatus, RiskDecision, RiskStatus, TradeProposal, digest


class PreTradeValidator:
    rule_pack_id = "RULEPACK_CN_A_PAPER_V1"
    calendar_pack_id = "CALENDAR_CN_A_DEMO_2026_V1"

    def validate(self, proposal: TradeProposal, risk: RiskDecision, *, current_price, bar_date: str, dataset_revision_id: str, data_quality_status: str = "PASS") -> PreTradeDecision:
        reasons = list(risk.reasons)
        approved = risk.approved_quantity
        if data_quality_status != "PASS": reasons.append(f"DATASET_{data_quality_status}")
        if risk.status is not RiskStatus.PASS: reasons.append("RISK_NOT_PASS")
        if proposal.side == "BUY" and proposal.limit_price < current_price * Decimal("0.90"): reasons.append("LIMIT_PRICE_OUTSIDE_GUARD")
        if proposal.instrument_id == "": reasons.append("INSTRUMENT_REQUIRED")
        status = PreTradeStatus.PASS if not reasons else PreTradeStatus.BLOCK
        return PreTradeDecision("PT-" + digest({"proposal": proposal, "risk": risk, "date": bar_date})[:20], proposal.proposal_id, risk.decision_id, status, approved if status is PreTradeStatus.PASS else 0, tuple(reasons), self.rule_pack_id, self.calendar_pack_id)
