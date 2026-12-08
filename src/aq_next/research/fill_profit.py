"""Validate one original Ledger SELL fill's trade-realized profit.

This is a single-fill fact check, not a second financial reducer.  Callers
aggregate only facts that pass this check and retain the original gross, fee,
cost-basis, occurrence-time, and evidence fields beside the result.
"""

from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation
from typing import Any, Mapping


LEDGER_REALIZED_PNL_FORMULA = "SELL_GROSS_MINUS_FEES_MINUS_COST_BASIS"
_MONEY_STEP = Decimal("0.01")
_SHA256_RE = re.compile(r"[0-9a-f]{64}")


def _money_fact(value: Any) -> Decimal | None:
    if isinstance(value, bool) or not isinstance(value, (str, Decimal)):
        return None
    try:
        parsed = value if isinstance(value, Decimal) else Decimal(value)
        if not parsed.is_finite() or parsed != parsed.quantize(_MONEY_STEP):
            return None
    except (InvalidOperation, TypeError, ValueError, ArithmeticError):
        return None
    return parsed


def sell_realized_pnl(
    fill: Mapping[str, Any],
    *,
    evidence_key: str = "raw_facts_digest",
) -> tuple[Decimal | None, str | None]:
    """Return ``(gross - fees - cost_basis, None)`` for an original SELL fact."""
    if not isinstance(fill, Mapping):
        return None, "FILL_ROW_INVALID"

    gross = _money_fact(fill.get("gross"))
    if gross is None:
        return None, "SELL_GROSS_FACT_UNKNOWN"
    fees = _money_fact(fill.get("fees"))
    if fees is None:
        return None, "SELL_FEE_FACT_UNKNOWN"
    cost_basis = _money_fact(fill.get("cost_basis"))
    if cost_basis is None:
        return None, "SELL_COST_BASIS_UNKNOWN"

    evidence = fill.get(evidence_key)
    if not isinstance(evidence, str) or _SHA256_RE.fullmatch(evidence) is None:
        return None, "SELL_RAW_FACT_UNAVAILABLE"
    return gross - fees - cost_basis, None
