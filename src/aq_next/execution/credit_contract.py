"""Pure, fail-closed contract objects for a new PAPER_CREDIT account.

This module deliberately has no ledger, profile, model, market-data, or service
dependency.  It validates the finite inputs that a later single-writer
``PaperLedgerStore`` integration must bind atomically.  Creating these objects
does not enable credit trading.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, fields
from datetime import datetime
from decimal import (
    Context,
    Decimal,
    DivisionByZero,
    InvalidOperation,
    Overflow,
    ROUND_HALF_EVEN,
    localcontext,
)
import hashlib
import json
import re
from typing import Any, Mapping


CONTRACT_VERSION = "AQN-PAPER-CREDIT/2"
POLICY_SCHEMA = "AQN-PAPER-CREDIT-POLICY/2"
ACCOUNT_TYPE = "PAPER_CREDIT"
STATE_SCHEMA = "AQN-PAPER-CREDIT-STATE/1"
ORIGIN = "PAPER_DEFAULT"

MAX_IDENTIFIER_LENGTH = 128
MAX_DECIMAL_DIGITS = 24
MAX_DECIMAL_SCALE = 10
MAX_FINITE_INTEGER = 10**15
MAX_POLICY_ITEMS = 10_000
MAX_EQUITY_EVENT_TYPES = 128

# Resource balances use money strings: each operand has at most
# MAX_DECIMAL_DIGITS significant digits and two fractional places.  Adding
# three such non-negative operands needs at most one carry digit.  A complete
# private Context keeps the result independent of a caller's precision,
# exponent bounds, rounding, traps, flags, and clamp setting.
_RESOURCE_ARITHMETIC_CONTEXT = Context(
    prec=MAX_DECIMAL_DIGITS + 1,
    rounding=ROUND_HALF_EVEN,
    Emin=-2,
    Emax=MAX_DECIMAL_DIGITS,
    capitals=1,
    clamp=0,
    flags=[],
    traps=[InvalidOperation, DivisionByZero, Overflow],
)

_IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/@+-]{0,127}\Z")
_DECIMAL = re.compile(r"(?:0|[1-9][0-9]*)(?:\.([0-9]+))?\Z")
_INSTRUMENT = re.compile(r"CN\.(SH|SZ)\.([0-9]{6})\Z")
_COVERAGE_STATUS = frozenset({"COMPLETE_FOR_NEW_RISK", "INCOMPLETE_BLOCK_NEW_RISK"})
_ROUNDING_MODES = frozenset({"CEILING", "FLOOR", "HALF_EVEN", "HALF_UP", "EXACT"})
_REPAYMENT_ORDER = ("INTEREST_AND_FEES", "PRINCIPAL")
# POLICY/2 recognizes these fee meanings only.  This is a vocabulary check,
# not an accrual algorithm or permission to create a debt.
_FEE_SEMANTICS = (
    ("day_count_basis", "ACTUAL_365_NATURAL_DAYS"),
    ("financing_charge_basis", "OUTSTANDING_PRINCIPAL"),
    ("stock_loan_charge_basis", "BOUND_OPEN_VALUE"),
)
# Revision and category are both required.  The controlled row is test-only;
# the current exchange rows apply solely to new synthetic Paper contracts.
# Existing contracts require their own bound historical policy version.
_MARGIN_FLOOR_REGISTRY = (
    ("CONTROLLED-MARKET-RULES@1", "CONTROLLED_GENERAL_INVESTOR", "1.00", "1.00"),
    ("CN-MARGIN-NEW-CONTRACTS@2026-01-19", "GENERAL_INVESTOR", "1.00", "1.00"),
    ("CN-MARGIN-NEW-CONTRACTS@2026-01-19", "PRIVATE_SECURITIES_INVESTMENT_FUND", "1.00", "1.20"),
)
_POLICY_CONFIG_FIELDS = (
    "policy_id", "policy_version", "investor_category", "financing_limit",
    "per_instrument_limit", "stock_loan_inventory", "eligibility",
    "initial_financing_margin_ratio", "initial_short_margin_ratio",
    "applicable_financing_margin_floor", "applicable_short_margin_floor",
    "maintenance_warning_ratio", "maintenance_close_ratio",
    "financing_annual_rate", "stock_loan_annual_rate", "max_contract_days",
    "fee_policy", "repayment_order", "risk_disposition_permission",
    "policy_source", "market_rules", "equity_coverage",
)


class CreditContractError(ValueError):
    """Validation failure with a stable machine-readable code."""

    def __init__(self, code: str, field: str | None = None) -> None:
        self.code = code
        self.field = field
        super().__init__(code if field is None else f"{code}: {field}")


@dataclass(frozen=True)
class BusinessSpec:
    business_type: str
    execution_kind: str
    market_side: str | None


_BUSINESS_SPEC_ROWS = (
    ("FINANCE_BUY", "MARKET_ORDER", "BUY"),
    ("SELL_TO_REPAY", "MARKET_ORDER", "SELL"),
    ("CASH_REPAY", "NON_MARKET_COMMAND", None),
    ("SHORT_SELL", "MARKET_ORDER", "SELL"),
    ("BUY_TO_RETURN", "MARKET_ORDER", "BUY"),
    ("DIRECT_RETURN", "NON_MARKET_COMMAND", None),
)
BUSINESS_SPECS = tuple(BusinessSpec(*row) for row in _BUSINESS_SPEC_ROWS)


def business_spec(business_type: object) -> BusinessSpec:
    if type(business_type) is not str:
        raise CreditContractError("CREDIT_BUSINESS_TYPE_INVALID", "business_type")
    _require_utf8(business_type, "business_type")
    for spec_type, execution_kind, market_side in _BUSINESS_SPEC_ROWS:
        if spec_type == business_type:
            return BusinessSpec(spec_type, execution_kind, market_side)
    raise CreditContractError("CREDIT_BUSINESS_TYPE_INVALID", "business_type")


def _require_utf8(value: str, field: str) -> str:
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise CreditContractError("CREDIT_TEXT_INVALID", field) from None
    return value


def _identifier(value: object, field: str) -> str:
    if type(value) is not str:
        raise CreditContractError("CREDIT_IDENTIFIER_INVALID", field)
    _require_utf8(value, field)
    if not _IDENTIFIER.fullmatch(value):
        raise CreditContractError("CREDIT_IDENTIFIER_INVALID", field)
    return value


def _text(value: object, field: str) -> str:
    if type(value) is not str:
        raise CreditContractError("CREDIT_TEXT_INVALID", field)
    _require_utf8(value, field)
    if not value or value != value.strip() or len(value) > 512:
        raise CreditContractError("CREDIT_TEXT_INVALID", field)
    return value


def _instant(value: object, field: str) -> str:
    if type(value) is not str:
        raise CreditContractError("CREDIT_TIME_INVALID", field)
    _require_utf8(value, field)
    if value != value.strip():
        raise CreditContractError("CREDIT_TIME_INVALID", field)
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise CreditContractError("CREDIT_TIME_INVALID", field) from None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise CreditContractError("CREDIT_TIME_INVALID", field)
    return value


def _decimal_text(
    value: object,
    field: str,
    *,
    max_scale: int = MAX_DECIMAL_SCALE,
    positive: bool = False,
) -> str:
    if type(value) is not str:
        raise CreditContractError("CREDIT_DECIMAL_INVALID", field)
    _require_utf8(value, field)
    matched = _DECIMAL.fullmatch(value)
    if matched is None:
        raise CreditContractError("CREDIT_DECIMAL_INVALID", field)
    fractional = matched.group(1) or ""
    digits = len(value.replace(".", ""))
    if digits > MAX_DECIMAL_DIGITS or len(fractional) > max_scale:
        raise CreditContractError("CREDIT_DECIMAL_OUT_OF_BOUNDS", field)
    number = Decimal(value)
    if not number.is_finite() or (positive and number.is_zero()):
        raise CreditContractError("CREDIT_DECIMAL_INVALID", field)
    return value


def _initial_cash_text(value: object, field: str) -> str:
    if type(value) is not str:
        raise CreditContractError("CREDIT_DECIMAL_INVALID", field)
    _require_utf8(value, field)
    if re.fullmatch(r"(?:0|[1-9][0-9]{0,17})\.[0-9]{2}\Z", value) is None:
        raise CreditContractError("CREDIT_DECIMAL_INVALID", field)
    if Decimal(value).is_zero():
        raise CreditContractError("CREDIT_DECIMAL_INVALID", field)
    return value


def _integer(value: object, field: str, *, allow_zero: bool = False) -> int:
    if type(value) is not int:
        raise CreditContractError("CREDIT_INTEGER_INVALID", field)
    lower = 0 if allow_zero else 1
    if not lower <= value <= MAX_FINITE_INTEGER:
        raise CreditContractError("CREDIT_INTEGER_OUT_OF_BOUNDS", field)
    return value


def _instrument_id(value: object, field: str) -> str:
    if type(value) is not str:
        raise CreditContractError("CREDIT_INSTRUMENT_INVALID", field)
    _require_utf8(value, field)
    match = _INSTRUMENT.fullmatch(value)
    if match is None:
        raise CreditContractError("CREDIT_INSTRUMENT_INVALID", field)
    exchange, code = match.groups()
    if (exchange == "SH" and not code.startswith("6")) or (
        exchange == "SZ" and not code.startswith(("0", "3"))
    ):
        raise CreditContractError("CREDIT_INSTRUMENT_INVALID", field)
    return value


def _bool(value: object, field: str) -> bool:
    if type(value) is not bool:
        raise CreditContractError("CREDIT_BOOLEAN_INVALID", field)
    return value


def _string_tuple(
    value: object,
    field: str,
    *,
    allow_empty: bool = False,
    max_items: int = MAX_POLICY_ITEMS,
) -> tuple[str, ...]:
    if type(value) is not list or (not value and not allow_empty):
        raise CreditContractError("CREDIT_LIST_INVALID", field)
    if len(value) > max_items:
        raise CreditContractError("CREDIT_LIST_OUT_OF_BOUNDS", field)
    result = tuple(_identifier(item, f"{field}[{index}]") for index, item in enumerate(value))
    if len(set(result)) != len(result):
        raise CreditContractError("CREDIT_DUPLICATE_VALUE", field)
    return result


def _mapping(value: object, field: str) -> Mapping[str, Any]:
    if type(value) is not dict or any(type(key) is not str for key in value):
        raise CreditContractError("CREDIT_OBJECT_INVALID", field)
    for key in value:
        _require_utf8(key, f"{field}.key")
    return value


def _bounded_list(value: object, field: str, *, max_items: int) -> list[Any]:
    if type(value) is not list:
        raise CreditContractError("CREDIT_LIST_INVALID", field)
    if len(value) > max_items:
        raise CreditContractError("CREDIT_LIST_OUT_OF_BOUNDS", field)
    return value


def _exact_keys(value: Mapping[str, Any], expected: set[str], field: str) -> None:
    actual = set(value)
    if actual != expected:
        missing = sorted(expected - actual)
        extra = sorted(actual - expected)
        suffix = f"{field};missing={','.join(missing)};extra={','.join(extra)}"
        raise CreditContractError("CREDIT_SCHEMA_FIELDS_INVALID", suffix)


@dataclass(frozen=True)
class SourceRevision:
    """Versioned evidence timing.

    ``obtained_at`` is when the source was acquired. ``available_at`` is when
    that acquired value became usable by this application, so it cannot be
    earlier.  Upstream publication time is intentionally not represented by
    either field.
    """

    revision: str
    source: str
    obtained_at: str
    available_at: str

    def __post_init__(self) -> None:
        _identifier(self.revision, "revision")
        _text(self.source, "source")
        obtained = datetime.fromisoformat(_instant(self.obtained_at, "obtained_at"))
        available = datetime.fromisoformat(_instant(self.available_at, "available_at"))
        if available < obtained:
            raise CreditContractError("CREDIT_SOURCE_TIME_INVALID", "available_at")


@dataclass(frozen=True)
class EligibilityEntry:
    instrument_id: str
    financing_eligible: bool
    short_eligible: bool

    def __post_init__(self) -> None:
        _instrument_id(self.instrument_id, "eligibility.instrument_id")
        _bool(self.financing_eligible, "eligibility.financing_eligible")
        _bool(self.short_eligible, "eligibility.short_eligible")


@dataclass(frozen=True)
class EligibilityPolicy:
    evidence: SourceRevision
    entries: tuple[EligibilityEntry, ...]

    def __post_init__(self) -> None:
        if type(self.evidence) is not SourceRevision or type(self.entries) is not tuple or not self.entries:
            raise CreditContractError("CREDIT_ELIGIBILITY_INVALID", "eligibility")
        if len(self.entries) > MAX_POLICY_ITEMS:
            raise CreditContractError("CREDIT_LIST_OUT_OF_BOUNDS", "eligibility.entries")
        if any(type(entry) is not EligibilityEntry for entry in self.entries):
            raise CreditContractError("CREDIT_ELIGIBILITY_INVALID", "eligibility.entries")
        ids = [entry.instrument_id for entry in self.entries]
        if len(set(ids)) != len(ids):
            raise CreditContractError("CREDIT_DUPLICATE_INSTRUMENT", "eligibility.entries")


@dataclass(frozen=True)
class StockLoanItem:
    instrument_id: str
    quantity: int

    def __post_init__(self) -> None:
        _instrument_id(self.instrument_id, "stock_loan_inventory.instrument_id")
        _integer(self.quantity, "stock_loan_inventory.quantity")


@dataclass(frozen=True)
class StockLoanInventory:
    revision: str
    source: str
    obtained_at: str
    available_at: str
    items: tuple[StockLoanItem, ...]

    def __post_init__(self) -> None:
        SourceRevision(self.revision, self.source, self.obtained_at, self.available_at)
        if self.source != "PAPER_ASSUMPTION":
            raise CreditContractError("CREDIT_INVENTORY_SOURCE_INVALID", "stock_loan_inventory.source")
        if type(self.items) is not tuple:
            raise CreditContractError("CREDIT_INVENTORY_INVALID", "stock_loan_inventory.items")
        if len(self.items) > MAX_POLICY_ITEMS:
            raise CreditContractError("CREDIT_LIST_OUT_OF_BOUNDS", "stock_loan_inventory.items")
        if any(type(item) is not StockLoanItem for item in self.items):
            raise CreditContractError("CREDIT_INVENTORY_INVALID", "stock_loan_inventory.items")
        ids = [item.instrument_id for item in self.items]
        if len(set(ids)) != len(ids):
            raise CreditContractError("CREDIT_DUPLICATE_INSTRUMENT", "stock_loan_inventory.items")


@dataclass(frozen=True)
class EquityCoverage:
    evidence: SourceRevision
    status: str
    covered_event_types: tuple[str, ...]
    unsupported_event_types: tuple[str, ...]

    def __post_init__(self) -> None:
        if (
            type(self.evidence) is not SourceRevision
            or type(self.status) is not str
            or self.status not in _COVERAGE_STATUS
        ):
            raise CreditContractError("CREDIT_EQUITY_COVERAGE_INVALID", "equity_coverage")
        if type(self.covered_event_types) is not tuple or type(self.unsupported_event_types) is not tuple:
            raise CreditContractError("CREDIT_EQUITY_COVERAGE_INVALID", "equity_coverage.event_types")
        if len(self.covered_event_types) + len(self.unsupported_event_types) > MAX_EQUITY_EVENT_TYPES:
            raise CreditContractError("CREDIT_LIST_OUT_OF_BOUNDS", "equity_coverage.event_types")
        values = self.covered_event_types + self.unsupported_event_types
        if not values or any(type(item) is not str or not _IDENTIFIER.fullmatch(item) for item in values):
            raise CreditContractError("CREDIT_EQUITY_COVERAGE_INVALID", "equity_coverage.event_types")
        if len(set(values)) != len(values):
            raise CreditContractError("CREDIT_DUPLICATE_VALUE", "equity_coverage.event_types")
        if self.status == "COMPLETE_FOR_NEW_RISK" and self.unsupported_event_types:
            raise CreditContractError("CREDIT_EQUITY_COVERAGE_CONTRADICTORY", "equity_coverage")
        if self.status == "INCOMPLETE_BLOCK_NEW_RISK" and not self.unsupported_event_types:
            raise CreditContractError("CREDIT_EQUITY_COVERAGE_CONTRADICTORY", "equity_coverage")


@dataclass(frozen=True)
class CreditFeePolicy:
    version: str
    currency: str
    day_count_basis: str
    financing_charge_basis: str
    stock_loan_charge_basis: str
    minimum_charge_days: int
    rounding_quantum: str
    rounding_mode: str
    source: SourceRevision

    def __post_init__(self) -> None:
        _identifier(self.version, "fee_policy.version")
        if self.currency != "CNY":
            raise CreditContractError("CREDIT_CURRENCY_INVALID", "fee_policy.currency")
        for name, supported in _FEE_SEMANTICS:
            if object.__getattribute__(self, name) != supported:
                raise CreditContractError("CREDIT_FEE_SEMANTICS_UNSUPPORTED", f"fee_policy.{name}")
        _integer(self.minimum_charge_days, "fee_policy.minimum_charge_days")
        _decimal_text(self.rounding_quantum, "fee_policy.rounding_quantum", positive=True)
        if type(self.rounding_mode) is not str or self.rounding_mode not in _ROUNDING_MODES:
            raise CreditContractError("CREDIT_ROUNDING_MODE_INVALID", "fee_policy.rounding_mode")
        if type(self.source) is not SourceRevision:
            raise CreditContractError("CREDIT_SOURCE_INVALID", "fee_policy.source")


@dataclass(frozen=True)
class RiskDispositionPermission:
    accepted_order_tail_while_paused: bool
    debt_accrual_while_paused: bool
    new_reducing_orders_while_paused: bool
    forced_close_orders_while_paused: bool

    def __post_init__(self) -> None:
        for name in (
            "accepted_order_tail_while_paused",
            "debt_accrual_while_paused",
            "new_reducing_orders_while_paused",
            "forced_close_orders_while_paused",
        ):
            _bool(
                object.__getattribute__(self, name),
                f"risk_disposition_permission.{name}",
            )


@dataclass(frozen=True)
class CreditPolicy:
    policy_id: str
    policy_version: str
    investor_category: str
    financing_limit: str
    per_instrument_limit: str
    stock_loan_inventory: StockLoanInventory
    eligibility: EligibilityPolicy
    initial_financing_margin_ratio: str
    initial_short_margin_ratio: str
    applicable_financing_margin_floor: str
    applicable_short_margin_floor: str
    maintenance_warning_ratio: str
    maintenance_close_ratio: str
    financing_annual_rate: str
    stock_loan_annual_rate: str
    max_contract_days: int
    fee_policy: CreditFeePolicy
    repayment_order: tuple[str, ...]
    risk_disposition_permission: RiskDispositionPermission
    policy_source: SourceRevision
    market_rules: SourceRevision
    equity_coverage: EquityCoverage

    def __post_init__(self) -> None:
        _identifier(self.policy_id, "policy_id")
        if self.policy_version != POLICY_SCHEMA:
            raise CreditContractError("CREDIT_POLICY_VERSION_INVALID", "policy_version")
        _identifier(self.investor_category, "investor_category")
        financing_limit = Decimal(
            _decimal_text(self.financing_limit, "financing_limit", max_scale=2, positive=True)
        )
        per_instrument = Decimal(
            _decimal_text(self.per_instrument_limit, "per_instrument_limit", max_scale=2, positive=True)
        )
        if per_instrument > financing_limit:
            raise CreditContractError("CREDIT_PER_INSTRUMENT_LIMIT_EXCEEDS_TOTAL", "per_instrument_limit")
        for name in (
            "initial_financing_margin_ratio",
            "initial_short_margin_ratio",
            "applicable_financing_margin_floor",
            "applicable_short_margin_floor",
            "maintenance_warning_ratio",
            "maintenance_close_ratio",
            "financing_annual_rate",
            "stock_loan_annual_rate",
        ):
            _decimal_text(getattr(self, name), name, positive=True)
        if type(self.market_rules) is not SourceRevision:
            raise CreditContractError("CREDIT_OBJECT_INVALID", "market_rules")
        categories = {row[1] for row in _MARGIN_FLOOR_REGISTRY}
        revisions = {row[0] for row in _MARGIN_FLOOR_REGISTRY}
        if self.investor_category not in categories:
            raise CreditContractError("CREDIT_INVESTOR_CATEGORY_UNSUPPORTED", "investor_category")
        if self.market_rules.revision not in revisions:
            raise CreditContractError("CREDIT_MARKET_RULES_REVISION_UNSUPPORTED", "market_rules.revision")
        floor_row = next(
            (row for row in _MARGIN_FLOOR_REGISTRY
             if row[:2] == (self.market_rules.revision, self.investor_category)),
            None,
        )
        if floor_row is None:
            raise CreditContractError("CREDIT_MARKET_RULES_CATEGORY_MISMATCH", "investor_category")
        _, _, financing_floor, short_floor = floor_row
        if (Decimal(self.applicable_financing_margin_floor) != Decimal(financing_floor)
                or Decimal(self.applicable_short_margin_floor) != Decimal(short_floor)):
            raise CreditContractError("CREDIT_APPLICABLE_FLOOR_MISMATCH", "applicable_margin_floor")
        if Decimal(self.initial_financing_margin_ratio) < Decimal(financing_floor):
            raise CreditContractError("CREDIT_MARGIN_BELOW_APPLICABLE_FLOOR", "initial_financing_margin_ratio")
        if Decimal(self.initial_short_margin_ratio) < Decimal(short_floor):
            raise CreditContractError("CREDIT_MARGIN_BELOW_APPLICABLE_FLOOR", "initial_short_margin_ratio")
        if Decimal(self.maintenance_warning_ratio) <= Decimal(self.maintenance_close_ratio):
            raise CreditContractError("CREDIT_MAINTENANCE_THRESHOLDS_INVALID", "maintenance_warning_ratio")
        _integer(self.max_contract_days, "max_contract_days")
        if type(self.repayment_order) is not tuple or self.repayment_order != _REPAYMENT_ORDER:
            raise CreditContractError("CREDIT_REPAYMENT_ORDER_INVALID", "repayment_order")
        for name, expected in (
            ("stock_loan_inventory", StockLoanInventory),
            ("eligibility", EligibilityPolicy),
            ("fee_policy", CreditFeePolicy),
            ("risk_disposition_permission", RiskDispositionPermission),
            ("policy_source", SourceRevision),
            ("market_rules", SourceRevision),
            ("equity_coverage", EquityCoverage),
        ):
            if type(getattr(self, name)) is not expected:
                raise CreditContractError("CREDIT_OBJECT_INVALID", name)
        eligible = {entry.instrument_id: entry for entry in self.eligibility.entries}
        if not any(entry.financing_eligible for entry in self.eligibility.entries):
            raise CreditContractError("CREDIT_FINANCING_ELIGIBILITY_EMPTY", "eligibility.entries")
        for item in self.stock_loan_inventory.items:
            if item.instrument_id not in eligible or not eligible[item.instrument_id].short_eligible:
                raise CreditContractError("CREDIT_INVENTORY_NOT_SHORT_ELIGIBLE", item.instrument_id)

    def manifest(self) -> dict[str, Any]:
        return _policy_manifest_snapshot(self)

    @property
    def digest(self) -> str:
        return hashlib.sha256(_canonical_manifest_bytes(_policy_manifest_snapshot(self))).hexdigest()

    def binding(self) -> dict[str, Any]:
        manifest = _policy_manifest_snapshot(self)
        return {
            "digest_algorithm": "SHA-256",
            "policy_digest": hashlib.sha256(_canonical_manifest_bytes(manifest)).hexdigest(),
            "manifest": manifest,
        }


_POLICY_DATACLASS_TYPES = frozenset(
    {
        SourceRevision,
        EligibilityEntry,
        EligibilityPolicy,
        StockLoanItem,
        StockLoanInventory,
        EquityCoverage,
        CreditFeePolicy,
        RiskDispositionPermission,
        CreditPolicy,
    }
)


def _strict_policy_value_snapshot(value: object, field: str) -> Any:
    """Copy policy data without invoking deepcopy or caller-defined methods."""

    value_type = type(value)
    if value_type in (str, int, float, bool) or value is None:
        return value
    if value_type in _POLICY_DATACLASS_TYPES:
        return {
            item.name: _strict_policy_value_snapshot(
                object.__getattribute__(value, item.name), f"{field}.{item.name}"
            )
            for item in fields(value_type)
        }
    if value_type in (tuple, list):
        if len(value) > MAX_POLICY_ITEMS:
            raise CreditContractError("CREDIT_LIST_OUT_OF_BOUNDS", field)
        return [
            _strict_policy_value_snapshot(item, f"{field}[{index}]")
            for index, item in enumerate(value)
        ]
    if value_type is dict:
        if any(type(key) is not str for key in value):
            raise CreditContractError("CREDIT_OBJECT_INVALID", field)
        return {
            _require_utf8(key, f"{field}.key"): _strict_policy_value_snapshot(
                item, f"{field}.{key}"
            )
            for key, item in value.items()
        }
    raise CreditContractError("CREDIT_POLICY_INVALID", field)


def _strict_policy_body_snapshot(policy: CreditPolicy) -> dict[str, Any]:
    if type(policy) is not CreditPolicy:
        raise CreditContractError("CREDIT_POLICY_INVALID", "policy")
    body = _strict_policy_value_snapshot(policy, "policy")
    if type(body) is not dict:
        raise CreditContractError("CREDIT_POLICY_INVALID", "policy")
    return body


def _policy_manifest_snapshot(policy: CreditPolicy) -> dict[str, Any]:
    body = _strict_policy_body_snapshot(policy)
    body.update(
        {
            "implementation": "paper-credit-contract/2",
            "contract_version": CONTRACT_VERSION,
            "account_type": ACCOUNT_TYPE,
            "state_schema": STATE_SCHEMA,
            "origin": ORIGIN,
            "financing_allocation": "SHARED_AGGREGATE_WITH_PER_INSTRUMENT_CAPS",
            "business_mapping": [
                {
                    "business_type": business_type,
                    "execution_kind": execution_kind,
                    "market_side": market_side,
                }
                for business_type, execution_kind, market_side in _BUSINESS_SPEC_ROWS
            ],
        }
    )
    return body


def _canonical_manifest_bytes(manifest: dict[str, Any]) -> bytes:
    try:
        return json.dumps(
            manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
    except UnicodeEncodeError:
        raise CreditContractError("CREDIT_TEXT_INVALID", "policy") from None


def canonical_policy_bytes(policy: CreditPolicy) -> bytes:
    if type(policy) is not CreditPolicy:
        raise CreditContractError("CREDIT_POLICY_INVALID", "policy")
    return _canonical_manifest_bytes(_policy_manifest_snapshot(policy))


def _validated_policy_snapshot(policy: CreditPolicy) -> CreditPolicy:
    """Rebuild every policy layer from one detached manifest snapshot.

    Frozen dataclasses prevent ordinary assignment, but persistence is a trust
    boundary and must also reject a policy or nested object changed through a
    low-level mutation.  A digest only proves which bytes were hashed; it does
    not prove those bytes still satisfy the policy invariants.  Round-tripping
    a complete manifest detaches it from the supplied object, and parsing all
    config fields reconstructs every nested dataclass through its validators.
    """

    if type(policy) is not CreditPolicy:
        raise CreditContractError("CREDIT_POLICY_INVALID", "policy")
    try:
        raw_policy_body = _strict_policy_body_snapshot(policy)
        encoded = json.dumps(
            raw_policy_body,
            allow_nan=False,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        config = json.loads(encoded)
    except UnicodeEncodeError:
        raise CreditContractError("CREDIT_TEXT_INVALID", "policy") from None
    except (AttributeError, KeyError, TypeError, ValueError, RecursionError):
        raise CreditContractError("CREDIT_POLICY_INVALID", "policy") from None
    validated = credit_policy_from_config(config)
    try:
        validated_body = json.loads(
            json.dumps(
                _strict_policy_body_snapshot(validated),
                allow_nan=False,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            )
        )
    except (TypeError, ValueError, RecursionError):
        raise CreditContractError("CREDIT_POLICY_INVALID", "policy") from None
    if validated_body != config:
        raise CreditContractError("CREDIT_POLICY_INVALID", "policy")
    return validated


@dataclass(frozen=True)
class DecimalResourceBalance:
    total: str
    available: str
    reserved: str
    outstanding: str

    def __post_init__(self) -> None:
        values = tuple(
            Decimal(_decimal_text(getattr(self, name), name, max_scale=2))
            for name in ("total", "available", "reserved", "outstanding")
        )
        with localcontext(_RESOURCE_ARITHMETIC_CONTEXT):
            if values[0] != values[1] + values[2] + values[3]:
                raise CreditContractError("CREDIT_RESOURCE_BALANCE_INVALID", "decimal_balance")


@dataclass(frozen=True)
class IntegerResourceBalance:
    total: int
    available: int
    reserved: int
    outstanding: int

    def __post_init__(self) -> None:
        values = tuple(
            _integer(getattr(self, name), name, allow_zero=True)
            for name in ("total", "available", "reserved", "outstanding")
        )
        if values[0] != values[1] + values[2] + values[3]:
            raise CreditContractError("CREDIT_RESOURCE_BALANCE_INVALID", "integer_balance")


@dataclass(frozen=True)
class FinancingInstrumentResource:
    instrument_id: str
    cap: DecimalResourceBalance

    def __post_init__(self) -> None:
        _instrument_id(self.instrument_id, "financing_resource.instrument_id")
        if type(self.cap) is not DecimalResourceBalance:
            raise CreditContractError("CREDIT_RESOURCE_INVALID", "financing_resource.cap")


@dataclass(frozen=True)
class StockLoanResource:
    instrument_id: str
    inventory_revision: str
    source: str
    balance: IntegerResourceBalance

    def __post_init__(self) -> None:
        _instrument_id(self.instrument_id, "stock_loan_resource.instrument_id")
        _identifier(self.inventory_revision, "stock_loan_resource.inventory_revision")
        if self.source != "PAPER_ASSUMPTION" or type(self.balance) is not IntegerResourceBalance:
            raise CreditContractError("CREDIT_RESOURCE_INVALID", "stock_loan_resource")


@dataclass(frozen=True)
class CreditResources:
    financing: DecimalResourceBalance
    financing_by_instrument: tuple[FinancingInstrumentResource, ...]
    stock_loan_inventory: tuple[StockLoanResource, ...]
    restricted_short_sale_proceeds: DecimalResourceBalance
    margin_cash: DecimalResourceBalance

    def __post_init__(self) -> None:
        for name in ("financing", "restricted_short_sale_proceeds", "margin_cash"):
            if type(getattr(self, name)) is not DecimalResourceBalance:
                raise CreditContractError("CREDIT_RESOURCE_INVALID", name)
        if type(self.financing_by_instrument) is not tuple:
            raise CreditContractError("CREDIT_RESOURCE_INVALID", "financing_by_instrument")
        if type(self.stock_loan_inventory) is not tuple:
            raise CreditContractError("CREDIT_RESOURCE_INVALID", "stock_loan_inventory")
        if len(self.financing_by_instrument) > MAX_POLICY_ITEMS:
            raise CreditContractError("CREDIT_LIST_OUT_OF_BOUNDS", "financing_by_instrument")
        if len(self.stock_loan_inventory) > MAX_POLICY_ITEMS:
            raise CreditContractError("CREDIT_LIST_OUT_OF_BOUNDS", "stock_loan_inventory")
        if any(type(item) is not FinancingInstrumentResource for item in self.financing_by_instrument):
            raise CreditContractError("CREDIT_RESOURCE_INVALID", "financing_by_instrument")
        if any(type(item) is not StockLoanResource for item in self.stock_loan_inventory):
            raise CreditContractError("CREDIT_RESOURCE_INVALID", "stock_loan_inventory")
        for items, field in (
            (self.financing_by_instrument, "financing_by_instrument"),
            (self.stock_loan_inventory, "stock_loan_inventory"),
        ):
            ids = [item.instrument_id for item in items]
            if len(set(ids)) != len(ids):
                raise CreditContractError("CREDIT_DUPLICATE_INSTRUMENT", field)
        with localcontext(_RESOURCE_ARITHMETIC_CONTEXT):
            aggregate = Decimal(self.financing.total)
            if any(Decimal(item.cap.total) > aggregate for item in self.financing_by_instrument):
                raise CreditContractError(
                    "CREDIT_PER_INSTRUMENT_LIMIT_EXCEEDS_TOTAL", "financing_by_instrument"
                )


def _validated_decimal_resource_snapshot(
    balance: object, field: str
) -> DecimalResourceBalance:
    if type(balance) is not DecimalResourceBalance:
        raise CreditContractError("CREDIT_RESOURCE_INVALID", field)
    try:
        values = tuple(
            object.__getattribute__(balance, name)
            for name in ("total", "available", "reserved", "outstanding")
        )
    except AttributeError:
        raise CreditContractError("CREDIT_RESOURCE_INVALID", field) from None
    return DecimalResourceBalance(*values)


def _validated_integer_resource_snapshot(
    balance: object, field: str
) -> IntegerResourceBalance:
    if type(balance) is not IntegerResourceBalance:
        raise CreditContractError("CREDIT_RESOURCE_INVALID", field)
    try:
        values = tuple(
            object.__getattribute__(balance, name)
            for name in ("total", "available", "reserved", "outstanding")
        )
    except AttributeError:
        raise CreditContractError("CREDIT_RESOURCE_INVALID", field) from None
    return IntegerResourceBalance(*values)


def _validated_credit_resources_snapshot(resources: object) -> CreditResources:
    if type(resources) is not CreditResources:
        raise CreditContractError("CREDIT_RESOURCE_INVALID", "credit_resources")
    try:
        financing = object.__getattribute__(resources, "financing")
        financing_items = object.__getattribute__(resources, "financing_by_instrument")
        stock_items = object.__getattribute__(resources, "stock_loan_inventory")
        restricted = object.__getattribute__(resources, "restricted_short_sale_proceeds")
        margin = object.__getattribute__(resources, "margin_cash")
    except AttributeError:
        raise CreditContractError("CREDIT_RESOURCE_INVALID", "credit_resources") from None
    if type(financing_items) is not tuple or type(stock_items) is not tuple:
        raise CreditContractError("CREDIT_RESOURCE_INVALID", "credit_resources")
    if len(financing_items) > MAX_POLICY_ITEMS:
        raise CreditContractError("CREDIT_LIST_OUT_OF_BOUNDS", "financing_by_instrument")
    if len(stock_items) > MAX_POLICY_ITEMS:
        raise CreditContractError("CREDIT_LIST_OUT_OF_BOUNDS", "stock_loan_inventory")

    validated_financing_items = []
    for index, item in enumerate(financing_items):
        field = f"financing_by_instrument[{index}]"
        if type(item) is not FinancingInstrumentResource:
            raise CreditContractError("CREDIT_RESOURCE_INVALID", field)
        try:
            instrument_id = object.__getattribute__(item, "instrument_id")
            cap = object.__getattribute__(item, "cap")
        except AttributeError:
            raise CreditContractError("CREDIT_RESOURCE_INVALID", field) from None
        _instrument_id(instrument_id, f"{field}.instrument_id")
        validated_financing_items.append(
            FinancingInstrumentResource(
                instrument_id,
                _validated_decimal_resource_snapshot(cap, f"{field}.cap"),
            )
        )

    validated_stock_items = []
    for index, item in enumerate(stock_items):
        field = f"stock_loan_inventory[{index}]"
        if type(item) is not StockLoanResource:
            raise CreditContractError("CREDIT_RESOURCE_INVALID", field)
        try:
            instrument_id = object.__getattribute__(item, "instrument_id")
            revision = object.__getattribute__(item, "inventory_revision")
            source = object.__getattribute__(item, "source")
            balance = object.__getattribute__(item, "balance")
        except AttributeError:
            raise CreditContractError("CREDIT_RESOURCE_INVALID", field) from None
        _instrument_id(instrument_id, f"{field}.instrument_id")
        _identifier(revision, f"{field}.inventory_revision")
        if type(source) is not str:
            raise CreditContractError("CREDIT_RESOURCE_INVALID", f"{field}.source")
        validated_stock_items.append(
            StockLoanResource(
                instrument_id,
                revision,
                source,
                _validated_integer_resource_snapshot(balance, f"{field}.balance"),
            )
        )

    return CreditResources(
        financing=_validated_decimal_resource_snapshot(financing, "financing"),
        financing_by_instrument=tuple(validated_financing_items),
        stock_loan_inventory=tuple(validated_stock_items),
        restricted_short_sale_proceeds=_validated_decimal_resource_snapshot(
            restricted, "restricted_short_sale_proceeds"
        ),
        margin_cash=_validated_decimal_resource_snapshot(margin, "margin_cash"),
    )


@dataclass(frozen=True)
class _ValidatedInitialStateSnapshot:
    account_id: str
    initial_cash: str
    cash: str
    policy: CreditPolicy
    resources: CreditResources


@dataclass(frozen=True)
class CreditInitialState:
    account_id: str
    initial_cash: str
    cash: str
    policy_id: str
    policy_version: str
    policy_digest: str
    policy: CreditPolicy
    credit_resources: CreditResources
    lots: tuple[()] = ()
    debts: tuple[()] = ()
    orders: tuple[()] = ()

    def __post_init__(self) -> None:
        self._validate()

    def _validate(self) -> _ValidatedInitialStateSnapshot:
        try:
            (
                account_id,
                initial_cash,
                cash,
                policy_id,
                policy_version,
                policy_digest,
                policy,
                resources,
                lots,
                debts,
                orders,
            ) = tuple(
                object.__getattribute__(self, name)
                for name in (
                    "account_id",
                    "initial_cash",
                    "cash",
                    "policy_id",
                    "policy_version",
                    "policy_digest",
                    "policy",
                    "credit_resources",
                    "lots",
                    "debts",
                    "orders",
                )
            )
        except AttributeError:
            raise CreditContractError("CREDIT_INITIAL_STATE_INVALID", "state") from None

        account_id = _identifier(account_id, "account_id")
        initial_cash = _initial_cash_text(initial_cash, "initial_cash")
        cash = _initial_cash_text(cash, "cash")
        if cash != initial_cash:
            raise CreditContractError("CREDIT_INITIAL_CASH_MISMATCH", "cash")
        if type(policy) is not CreditPolicy:
            raise CreditContractError("CREDIT_POLICY_INVALID", "policy")
        validated_policy = _validated_policy_snapshot(policy)
        policy_id = _identifier(policy_id, "policy_id")
        if type(policy_version) is not str or type(policy_digest) is not str:
            raise CreditContractError("CREDIT_POLICY_BINDING_INVALID", "policy_binding")
        if (
            policy_id != validated_policy.policy_id
            or policy_version != validated_policy.policy_version
            or policy_version != POLICY_SCHEMA
            or re.fullmatch(r"[0-9a-f]{64}\Z", policy_digest) is None
            or policy_digest != validated_policy.digest
        ):
            raise CreditContractError("CREDIT_POLICY_BINDING_INVALID", "policy_binding")
        if (
            type(lots) is not tuple
            or type(debts) is not tuple
            or type(orders) is not tuple
            or lots
            or debts
            or orders
        ):
            raise CreditContractError("CREDIT_INITIAL_STATE_NOT_EMPTY", "positions_or_obligations")
        resource_snapshot = _validated_credit_resources_snapshot(resources)
        decimal_balances = (
            resource_snapshot.financing,
            resource_snapshot.restricted_short_sale_proceeds,
            resource_snapshot.margin_cash,
            *(item.cap for item in resource_snapshot.financing_by_instrument),
        )
        with localcontext(_RESOURCE_ARITHMETIC_CONTEXT):
            if any(
                not Decimal(balance.reserved).is_zero()
                or not Decimal(balance.outstanding).is_zero()
                for balance in decimal_balances
            ):
                raise CreditContractError("CREDIT_INITIAL_RESOURCES_NOT_EMPTY", "credit_resources")
        if any(
            item.balance.reserved != 0 or item.balance.outstanding != 0
            for item in resource_snapshot.stock_loan_inventory
        ):
            raise CreditContractError("CREDIT_INITIAL_RESOURCES_NOT_EMPTY", "stock_loan_inventory")
        zero_only = (
            resource_snapshot.restricted_short_sale_proceeds,
            resource_snapshot.margin_cash,
        )
        with localcontext(_RESOURCE_ARITHMETIC_CONTEXT):
            if any(
                not Decimal(balance.total).is_zero()
                or not Decimal(balance.available).is_zero()
                for balance in zero_only
            ):
                raise CreditContractError(
                    "CREDIT_INITIAL_RESOURCES_NOT_EMPTY", "restricted_or_margin_cash"
                )
        validated_resources = _initial_credit_resources(validated_policy)
        if resource_snapshot != validated_resources:
            raise CreditContractError("CREDIT_RESOURCE_POLICY_MISMATCH", "credit_resources")
        return _ValidatedInitialStateSnapshot(
            account_id=account_id,
            initial_cash=initial_cash,
            cash=cash,
            policy=validated_policy,
            resources=validated_resources,
        )

    def persisted(self) -> dict[str, Any]:
        snapshot = self._validate()
        return {
            "account_id": snapshot.account_id,
            "account_type": ACCOUNT_TYPE,
            "state_schema": STATE_SCHEMA,
            "origin": ORIGIN,
            "version": 0,
            "initial_cash": snapshot.initial_cash,
            "cash": snapshot.cash,
            "realized_pnl": "0.00",
            "policy_binding": snapshot.policy.binding(),
            "lots": [],
            "debts": [],
            "orders": {},
            "credit_resources": asdict(snapshot.resources),
            "credit_capability_status": "CONTRACT_ONLY_NOT_CONNECTED",
        }


def _source_revision(value: object, field: str) -> SourceRevision:
    body = _mapping(value, field)
    _exact_keys(body, {"revision", "source", "obtained_at", "available_at"}, field)
    return SourceRevision(
        revision=body["revision"],
        source=body["source"],
        obtained_at=body["obtained_at"],
        available_at=body["available_at"],
    )


def credit_policy_from_config(config: object) -> CreditPolicy:
    """Parse one complete policy config; missing and unknown fields both fail."""

    body = _mapping(config, "policy")
    _exact_keys(body, set(_POLICY_CONFIG_FIELDS), "policy")

    eligibility_raw = _mapping(body["eligibility"], "eligibility")
    _exact_keys(eligibility_raw, {"evidence", "entries"}, "eligibility")
    eligibility_items = _bounded_list(
        eligibility_raw["entries"], "eligibility.entries", max_items=MAX_POLICY_ITEMS
    )
    eligibility_entries = []
    for index, raw in enumerate(eligibility_items):
        entry = _mapping(raw, f"eligibility.entries[{index}]")
        _exact_keys(entry, {"instrument_id", "financing_eligible", "short_eligible"}, f"eligibility.entries[{index}]")
        eligibility_entries.append(EligibilityEntry(**entry))

    inventory_raw = _mapping(body["stock_loan_inventory"], "stock_loan_inventory")
    _exact_keys(inventory_raw, {"revision", "source", "obtained_at", "available_at", "items"}, "stock_loan_inventory")
    raw_inventory_items = _bounded_list(
        inventory_raw["items"], "stock_loan_inventory.items", max_items=MAX_POLICY_ITEMS
    )
    inventory_items = []
    for index, raw in enumerate(raw_inventory_items):
        item = _mapping(raw, f"stock_loan_inventory.items[{index}]")
        _exact_keys(item, {"instrument_id", "quantity"}, f"stock_loan_inventory.items[{index}]")
        inventory_items.append(StockLoanItem(**item))

    fee_raw = _mapping(body["fee_policy"], "fee_policy")
    _exact_keys(
        fee_raw,
        {"version", "currency", "day_count_basis", "financing_charge_basis",
         "stock_loan_charge_basis", "minimum_charge_days", "rounding_quantum",
         "rounding_mode", "source"},
        "fee_policy",
    )
    fee_policy = CreditFeePolicy(
        **{key: value for key, value in fee_raw.items() if key != "source"},
        source=_source_revision(fee_raw["source"], "fee_policy.source"),
    )

    permission_raw = _mapping(body["risk_disposition_permission"], "risk_disposition_permission")
    permission_fields = {
        "accepted_order_tail_while_paused", "debt_accrual_while_paused",
        "new_reducing_orders_while_paused", "forced_close_orders_while_paused",
    }
    _exact_keys(permission_raw, permission_fields, "risk_disposition_permission")

    equity_raw = _mapping(body["equity_coverage"], "equity_coverage")
    _exact_keys(
        equity_raw,
        {"evidence", "status", "covered_event_types", "unsupported_event_types"},
        "equity_coverage",
    )
    covered_raw = _bounded_list(
        equity_raw["covered_event_types"],
        "equity_coverage.covered_event_types",
        max_items=MAX_EQUITY_EVENT_TYPES,
    )
    unsupported_raw = _bounded_list(
        equity_raw["unsupported_event_types"],
        "equity_coverage.unsupported_event_types",
        max_items=MAX_EQUITY_EVENT_TYPES,
    )
    if len(covered_raw) + len(unsupported_raw) > MAX_EQUITY_EVENT_TYPES:
        raise CreditContractError("CREDIT_LIST_OUT_OF_BOUNDS", "equity_coverage.event_types")

    repayment_raw = body["repayment_order"]
    if type(repayment_raw) is not list:
        raise CreditContractError("CREDIT_LIST_INVALID", "repayment_order")

    return CreditPolicy(
        policy_id=body["policy_id"],
        policy_version=body["policy_version"],
        investor_category=body["investor_category"],
        financing_limit=body["financing_limit"],
        per_instrument_limit=body["per_instrument_limit"],
        stock_loan_inventory=StockLoanInventory(
            revision=inventory_raw["revision"], source=inventory_raw["source"],
            obtained_at=inventory_raw["obtained_at"], available_at=inventory_raw["available_at"],
            items=tuple(inventory_items),
        ),
        eligibility=EligibilityPolicy(
            evidence=_source_revision(eligibility_raw["evidence"], "eligibility.evidence"),
            entries=tuple(eligibility_entries),
        ),
        initial_financing_margin_ratio=body["initial_financing_margin_ratio"],
        initial_short_margin_ratio=body["initial_short_margin_ratio"],
        applicable_financing_margin_floor=body["applicable_financing_margin_floor"],
        applicable_short_margin_floor=body["applicable_short_margin_floor"],
        maintenance_warning_ratio=body["maintenance_warning_ratio"],
        maintenance_close_ratio=body["maintenance_close_ratio"],
        financing_annual_rate=body["financing_annual_rate"],
        stock_loan_annual_rate=body["stock_loan_annual_rate"],
        max_contract_days=body["max_contract_days"],
        fee_policy=fee_policy,
        repayment_order=tuple(repayment_raw),
        risk_disposition_permission=RiskDispositionPermission(**permission_raw),
        policy_source=_source_revision(body["policy_source"], "policy_source"),
        market_rules=_source_revision(body["market_rules"], "market_rules"),
        equity_coverage=EquityCoverage(
            evidence=_source_revision(equity_raw["evidence"], "equity_coverage.evidence"),
            status=equity_raw["status"],
            covered_event_types=_string_tuple(
                covered_raw, "equity_coverage.covered_event_types",
                allow_empty=True, max_items=MAX_EQUITY_EVENT_TYPES,
            ),
            unsupported_event_types=_string_tuple(
                unsupported_raw, "equity_coverage.unsupported_event_types",
                allow_empty=True, max_items=MAX_EQUITY_EVENT_TYPES,
            ),
        ),
    )


def _initial_credit_resources(policy: CreditPolicy) -> CreditResources:
    zero = "0.00"
    financing = DecimalResourceBalance(policy.financing_limit, policy.financing_limit, zero, zero)
    financing_by_instrument = tuple(
        FinancingInstrumentResource(
            entry.instrument_id,
            DecimalResourceBalance(policy.per_instrument_limit, policy.per_instrument_limit, zero, zero),
        )
        for entry in policy.eligibility.entries
        if entry.financing_eligible
    )
    stock_resources = tuple(
        StockLoanResource(
            item.instrument_id,
            policy.stock_loan_inventory.revision,
            policy.stock_loan_inventory.source,
            IntegerResourceBalance(item.quantity, item.quantity, 0, 0),
        )
        for item in policy.stock_loan_inventory.items
    )
    empty_cash = DecimalResourceBalance(zero, zero, zero, zero)
    return CreditResources(
        financing=financing,
        financing_by_instrument=financing_by_instrument,
        stock_loan_inventory=stock_resources,
        restricted_short_sale_proceeds=empty_cash,
        margin_cash=empty_cash,
    )


def initial_credit_state(*, account_id: object, initial_cash: object, policy: CreditPolicy) -> CreditInitialState:
    """Return a new, empty credit state without writing or enabling anything."""

    if type(policy) is not CreditPolicy:
        raise CreditContractError("CREDIT_POLICY_INVALID", "policy")
    account = _identifier(account_id, "account_id")
    cash = _initial_cash_text(initial_cash, "initial_cash")
    resources = _initial_credit_resources(policy)
    return CreditInitialState(
        account_id=account,
        initial_cash=cash,
        cash=cash,
        policy_id=policy.policy_id,
        policy_version=policy.policy_version,
        policy_digest=policy.digest,
        policy=policy,
        credit_resources=resources,
    )


__all__ = [
    "ACCOUNT_TYPE", "BUSINESS_SPECS", "CONTRACT_VERSION", "ORIGIN", "POLICY_SCHEMA",
    "STATE_SCHEMA", "BusinessSpec", "CreditContractError", "CreditInitialState",
    "CreditPolicy", "CreditResources", "DecimalResourceBalance", "EligibilityEntry",
    "EligibilityPolicy", "EquityCoverage", "FinancingInstrumentResource",
    "IntegerResourceBalance", "RiskDispositionPermission", "SourceRevision",
    "StockLoanInventory", "StockLoanItem", "StockLoanResource", "business_spec",
    "canonical_policy_bytes", "credit_policy_from_config", "initial_credit_state",
]
