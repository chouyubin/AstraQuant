from __future__ import annotations

from decimal import (
    Decimal,
    ROUND_CEILING,
    ROUND_FLOOR,
    ROUND_HALF_EVEN,
    ROUND_HALF_UP,
    Inexact,
    Rounded,
    localcontext,
)
import re


DECIMAL_RE = re.compile(r"^(0|[1-9][0-9]*)(\.[0-9]+)?$")
SHARES_RE = re.compile(r"^[1-9][0-9]*$")
NONNEGATIVE_SHARES_RE = re.compile(r"^(0|[1-9][0-9]*)$")


class IRValidationError(ValueError):
    def __init__(self, code: str, location: str, message: str):
        self.code = code
        self.location = location
        self.message = message
        super().__init__(f"{code} at {location}: {message}")


def decimal_value(raw: str, *, location: str, positive: bool = False) -> Decimal:
    if not isinstance(raw, str) or not DECIMAL_RE.fullmatch(raw):
        raise IRValidationError("DECIMAL_INVALID", location, "expected a non-negative plain decimal string")
    value = Decimal(raw)
    if positive and value <= 0:
        raise IRValidationError("DECIMAL_INVALID", location, "expected a positive decimal")
    return value


def limited_decimal_value(
    raw: str,
    *,
    max_digits: int,
    max_scale: int,
    location: str,
    positive: bool = False,
) -> Decimal:
    if not isinstance(raw, str) or not DECIMAL_RE.fullmatch(raw):
        raise IRValidationError("DECIMAL_INVALID", location, "expected a non-negative plain decimal string")
    whole, dot, fractional = raw.partition(".")
    coefficient = (whole + fractional).lstrip("0") or "0"
    if len(coefficient) > max_digits or (dot and len(fractional) > max_scale):
        raise IRValidationError("INPUT_LIMIT", location, "decimal exceeds configured digit or scale limit")
    return decimal_value(raw, location=location, positive=positive)


def shares_value(raw: str, *, location: str, positive: bool = True) -> int:
    matcher = SHARES_RE if positive else NONNEGATIVE_SHARES_RE
    if not isinstance(raw, str) or not matcher.fullmatch(raw):
        raise IRValidationError("SHARES_INVALID", location, "expected an integer share string")
    return int(raw)


def limited_shares_value(raw: str, *, max_digits: int, location: str, positive: bool = True) -> int:
    if not isinstance(raw, str) or len(raw) > max_digits:
        raise IRValidationError("INPUT_LIMIT", location, "share count exceeds configured digit limit")
    return shares_value(raw, location=location, positive=positive)


def validate_decimal_limits(value: Decimal, *, max_digits: int, max_scale: int, location: str) -> None:
    sign, digits, exponent = value.as_tuple()
    del sign
    scale = max(0, -exponent)
    if len(digits) > max_digits or scale > max_scale:
        raise IRValidationError("INPUT_LIMIT", location, "decimal exceeds configured digit or scale limit")


ROUNDINGS = {
    "CEILING": ROUND_CEILING,
    "FLOOR": ROUND_FLOOR,
    "HALF_UP": ROUND_HALF_UP,
    "HALF_EVEN": ROUND_HALF_EVEN,
}


def round_money(value: Decimal, quantum_raw: str, mode: str, *, location: str) -> Decimal:
    quantum = decimal_value(quantum_raw, location=f"{location}.quantum", positive=True)
    with localcontext() as arithmetic:
        arithmetic.prec = max(28, len(value.as_tuple().digits) + abs(value.as_tuple().exponent) + len(quantum.as_tuple().digits) + 8)
        normalized = quantum.normalize()
        if normalized.as_tuple().digits != (1,):
            raise IRValidationError("ROUNDING_INVALID", location, "quantum must be an integer power of ten")
        # Decimal.quantize uses the operand exponent, so 0.010 must have the
        # same business meaning as the numerically equal quantum 0.01.
        quantum = normalized
        arithmetic.traps[Inexact] = False
        arithmetic.traps[Rounded] = False
        if mode == "EXACT":
            rounded = value.quantize(quantum)
            if rounded != value:
                raise IRValidationError("ROUNDING_INEXACT", location, "EXACT cannot represent the amount")
            return rounded
        rounding = ROUNDINGS.get(mode)
        if rounding is None:
            raise IRValidationError("ROUNDING_INVALID", location, f"unsupported mode {mode!r}")
        return value.quantize(quantum, rounding=rounding)
