"""Offline AQN-IR/0.1.1 fee and finite-resource-bound subset.

This package has no ledger, broker, provider, service, filesystem, or network handle.
"""

from .bounds import compute_resource_bound, recompute_verified_resources, verify_resource_bound
from .decimal_math import IRValidationError, decimal_value, limited_decimal_value, limited_shares_value, round_money, shares_value
from .fee import (
    FeeShortfallBound,
    FeeShortfallWitness,
    bound_partial_sell_fee_shortfall,
    calculate_fee,
    calculate_fee_for_gross,
    validate_fee_profile,
)
from .event import validate_field_mapping, validate_reference_event_evidence
from .models import *
from .registry import registry_from_dict, validate_registry

__all__ = [
    "IRValidationError",
    "FeeShortfallBound",
    "FeeShortfallWitness",
    "bound_partial_sell_fee_shortfall",
    "calculate_fee",
    "calculate_fee_for_gross",
    "compute_resource_bound",
    "decimal_value",
    "limited_decimal_value",
    "limited_shares_value",
    "registry_from_dict",
    "round_money",
    "shares_value",
    "validate_fee_profile",
    "validate_field_mapping",
    "validate_reference_event_evidence",
    "validate_registry",
    "recompute_verified_resources",
    "verify_resource_bound",
]
