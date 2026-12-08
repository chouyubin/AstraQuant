"""Finite-domain integration for explicitly isolated synthetic paper scenarios.

This adapter connects the mathematical IR to deterministic account checks. It
does not certify market rules, imported evidence, or online execution eligibility.
"""
from dataclasses import asdict, dataclass
from decimal import Decimal

from aq_next.core import (BoundRequest, CalendarProjection, ComputationPolicy, FeeContext,
                          FeeProfile, GridPriceDomain, PriceModelProjection, Rounding,
                          RuleProjection, Subject, calculate_fee, compute_resource_bound,
                          recompute_verified_resources)
from aq_next.persistence.ledger import LedgerError, OrderTerms, Resources, instant, money


@dataclass(frozen=True)
class SimulationRule:
    instrument_id: str
    lower: str
    upper: str
    buy_step: int = 100
    max_quantity: int = 10000
    max_position: int = 20000


@dataclass(frozen=True)
class SyntheticFinitePolicy:
    policy_id: str
    buy_profile: FeeProfile
    sell_profile: FeeProfile
    rules: tuple[SimulationRule, ...]
    known_at: str
    max_cash_fraction: str = "0.20"
    max_pairs: int = 100000

    def manifest(self):
        return {"implementation": "synthetic-finite-policy/1", "origin": "SYNTHETIC", **asdict(self)}

    def _profile(self, terms):
        return self.buy_profile if terms.side == "BUY" else self.sell_profile

    def _rule(self, terms):
        matches = [r for r in self.rules if r.instrument_id == terms.instrument_id]
        if len(matches) != 1:
            raise LedgerError("INSTRUMENT_NOT_SUPPORTED")
        return matches[0]

    def _inputs(self, terms: OrderTerms, account):
        if account["origin"] != "SYNTHETIC":
            raise LedgerError("SYNTHETIC_POLICY_SCOPE")
        rule, profile = self._rule(terms), self._profile(terms)
        at = account["_read_at"]
        if instant(self.known_at) > instant(at):
            raise LedgerError("POLICY_NOT_YET_KNOWN")
        if not 0 < Decimal(self.max_cash_fraction) <= 1:
            raise LedgerError("INVALID_RISK_FRACTION")
        holdings = sum(l["quantity"] for l in account["lots"] if l["instrument_id"] == terms.instrument_id)
        pending_buys = sum(o["terms"]["quantity"] for o in account["orders"].values()
                           if o["state"] in {"ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED"}
                           and o["terms"]["side"] == "BUY" and o["terms"]["instrument_id"] == terms.instrument_id)
        if terms.side == "BUY" and holdings + pending_buys + terms.quantity > rule.max_position:
            raise LedgerError("POSITION_RISK_LIMIT")
        sellable = sum(l["quantity"] for l in account["lots"]
                       if l["instrument_id"] == terms.instrument_id and l["sellable_date"] <= terms.target_date)
        subject = Subject(terms.instrument_id, "SYNTHETIC", "SYNTHETIC_EQUITY", "CNY", terms.target_date)
        context = FeeContext("context@1", account["account_id"], "proposal", "subject@1", subject,
                             terms.side, str(terms.quantity), "CNY", str(account["version"]), str(account["version"]),
                             at, "SYNTHETIC_ONLY", account["cash"], str(sellable))
        lower = rule.lower if terms.side == "BUY" else format(max(money(rule.lower), money(terms.limit_price)), "f")
        upper = rule.upper if terms.side == "SELL" else format(min(money(rule.upper), money(terms.limit_price)), "f")
        step = rule.buy_step if terms.side == "BUY" else 1
        request = BoundRequest(
            "request@1", "proposal", account["account_id"], str(account["version"]), str(account["version"]),
            "subject@1", subject, terms.side, str(terms.quantity), terms.limit_price, at,
            GridPriceDomain(lower, upper, "0.01", "0"), ("rule@1",), profile.profile_ref, "context@1",
            RuleProjection("subject@1", terms.side, str(step), str(rule.max_quantity), str(step), rule.lower, rule.upper),
            PriceModelProjection(("SYNTHETIC",)), CalendarProjection(terms.target_date),
            Rounding("0.01", "EXACT"), Rounding("0.01", "CEILING"), (),
            ComputationPolicy(self.max_pairs, 24, 10, 12), (("rule@1", self.known_at),))
        return request, profile, context

    def resources(self, terms, account):
        request, profile, context = self._inputs(terms, account)
        candidate = compute_resource_bound(request, profile, context)
        checked = recompute_verified_resources(request, profile, context, candidate)
        if terms.side == "BUY" and checked.cash_required > money(account["initial_cash"]) * Decimal(self.max_cash_fraction):
            raise LedgerError("ORDER_CASH_RISK_LIMIT")
        return Resources(checked.cash_required, checked.shares_required, "SYNTHETIC_FINITE_DOMAIN")

    def validate_event(self, terms, evidence):
        if (evidence.get("origin") != "SYNTHETIC" or evidence.get("instrument_id") != terms.instrument_id
                or evidence.get("target_date") != terms.target_date or evidence.get("price_basis") != "RAW"
                or evidence.get("policy_id") != self.policy_id):
            raise LedgerError("EVENT_BINDING_INVALID")
        available = instant(evidence["available_at"])
        # Synthetic reference event scenario has an explicit completed-day evidence time.
        if available < instant(terms.target_date + "T15:00:00+08:00"):
            raise LedgerError("EVENT_COVERAGE_NOT_CLOSED")
        if evidence.get("kind") == "NO_EVENT" and evidence.get("closed_coverage") is not True:
            raise LedgerError("NO_EVENT_NOT_PROVEN")
        if evidence.get("kind") == "EVENT":
            rule = self._rule(terms)
            if not money(rule.lower) <= money(evidence.get("price")) <= money(rule.upper):
                raise LedgerError("PRICE_OUTSIDE_BOUND_RULE_DOMAIN")
            if evidence.get("definition") != "FIRST_COMPETITIVE_TRADE_OF_TARGET_DAY":
                raise LedgerError("WRONG_EVENT_DEFINITION")
            if evidence.get("fee_resolution") != "DETERMINED":
                raise LedgerError("FEE_UNRESOLVED")

    def fee(self, terms, price, evidence):
        self.validate_event(terms, evidence)
        profile = self._profile(terms)
        subject = Subject(terms.instrument_id, "SYNTHETIC", "SYNTHETIC_EQUITY", "CNY", terms.target_date)
        context = FeeContext("post-context@1", "post-account", "post-proposal", "subject@1", subject,
                             terms.side, str(terms.quantity), "CNY", "post", "post", evidence["available_at"],
                             "SYNTHETIC_ONLY", "0.00", str(terms.quantity))
        return calculate_fee(profile, context, quantity=str(terms.quantity), price=format(price, "f"),
                             parameter_values=evidence.get("fee_parameters", {}),
                             policy=ComputationPolicy(self.max_pairs, 24, 10, 12),
                             gross_rounding=Rounding("0.01", "EXACT")).total
