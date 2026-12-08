"""Explicitly synthetic intraday execution policy for controlled Paper validation.

This policy accepts only labelled synthetic evidence. Its event and quantity
fields support deterministic core-path tests; they are not real market or
liquidity evidence and cannot be promoted by changing an origin field.
"""
from dataclasses import dataclass

from aq_next.execution.finite_policy import SyntheticFinitePolicy
from aq_next.persistence.ledger import (
    DECLARED_CAPACITY_EVENT_ALLOCATION,
    INTRADAY_MARKET_EVENT_TIMING,
    SINGLE_ORDER_EVENT_ALLOCATION,
    LedgerError,
    money,
)


@dataclass(frozen=True)
class SyntheticIntradayPolicy(SyntheticFinitePolicy):
    execution_sessions: tuple[tuple[str, str], ...] = ()
    event_allocation_policy_id: str = SINGLE_ORDER_EVENT_ALLOCATION

    def manifest(self):
        if self.event_allocation_policy_id not in {
            SINGLE_ORDER_EVENT_ALLOCATION,
            DECLARED_CAPACITY_EVENT_ALLOCATION,
        }:
            raise LedgerError("EVENT_ALLOCATION_CAPABILITY_INVALID")
        manifest = super().manifest()
        manifest.pop("event_allocation_policy_id")
        manifest["execution_timing"] = {
            "policy_id": INTRADAY_MARKET_EVENT_TIMING,
            "timezone": "Asia/Shanghai",
            "sessions": [
                {"start": start, "end": end}
                for start, end in self.execution_sessions
            ],
        }
        if self.event_allocation_policy_id != SINGLE_ORDER_EVENT_ALLOCATION:
            manifest["event_allocation"] = {
                "policy_id": self.event_allocation_policy_id,
            }
        return manifest

    def validate_event(self, terms, evidence):
        if (
            evidence.get("origin") != "SYNTHETIC"
            or evidence.get("instrument_id") != terms.instrument_id
            or evidence.get("target_date") != terms.target_date
            or evidence.get("price_basis") != "RAW"
            or evidence.get("policy_id") != self.policy_id
        ):
            raise LedgerError("EVENT_BINDING_INVALID")
        kind = evidence.get("kind")
        if kind == "NO_EVENT" and (
            evidence.get("closed_coverage") is not True
            or not isinstance(evidence.get("coverage_reference"), str)
            or not evidence["coverage_reference"].strip()
            or not isinstance(evidence.get("order_id"), str)
            or not isinstance(evidence.get("coverage_start"), str)
            or not isinstance(evidence.get("coverage_end"), str)
            or evidence.get("timing_policy_id") != INTRADAY_MARKET_EVENT_TIMING
            or not isinstance(evidence.get("execution_policy_digest"), str)
        ):
            raise LedgerError("NO_EVENT_NOT_PROVEN")
        if kind == "EVENT":
            rule = self._rule(terms)
            if not money(rule.lower) <= money(evidence.get("price")) <= money(rule.upper):
                raise LedgerError("PRICE_OUTSIDE_BOUND_RULE_DOMAIN")
            if evidence.get("definition") != "QUALIFIED_INTRADAY_EXECUTABLE_EVENT":
                raise LedgerError("WRONG_EVENT_DEFINITION")
            if evidence.get("fee_resolution") != "DETERMINED":
                raise LedgerError("FEE_UNRESOLVED")
            if (
                evidence.get("liquidity_basis") not in {"TRADE", "ORDER_BOOK"}
                or type(evidence.get("executable_quantity")) is not int
                or evidence["executable_quantity"] < terms.quantity
            ):
                raise LedgerError("SYNTHETIC_LIQUIDITY_EVIDENCE_REQUIRED")
