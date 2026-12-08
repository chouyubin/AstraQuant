from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal, ROUND_DOWN
from enum import StrEnum
import hashlib
import json
from typing import Any


def now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def digest(value: Any) -> str:
    def normalize(obj: Any) -> Any:
        if isinstance(obj, Decimal): return str(obj)
        if isinstance(obj, (date, datetime)): return obj.isoformat()
        if isinstance(obj, StrEnum): return obj.value
        if hasattr(obj, "__dataclass_fields__"): return {k: normalize(v) for k, v in asdict(obj).items()}
        if isinstance(obj, dict): return {str(k): normalize(v) for k, v in sorted(obj.items(), key=lambda x: str(x[0]))}
        if isinstance(obj, (tuple, list)): return [normalize(v) for v in obj]
        return obj
    return hashlib.sha256(json.dumps(normalize(value), ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


class ActionBias(StrEnum):
    BUY = "BUY"
    HOLD = "HOLD"
    SELL = "SELL"


class Mode(StrEnum):
    PAPER = "PAPER"
    SHADOW = "SHADOW"


class SessionStatus(StrEnum):
    CREATED = "CREATED"
    RUNNING = "RUNNING"
    PAUSED = "PAUSED"
    STOPPED = "STOPPED"
    RESET = "RESET"
    INTERRUPTED = "INTERRUPTED"


class RiskStatus(StrEnum):
    PASS = "PASS"
    BLOCK = "BLOCK"


class PreTradeStatus(StrEnum):
    PASS = "PASS"
    BLOCK = "BLOCK"


@dataclass(frozen=True)
class Instrument:
    instrument_id: str
    symbol: str
    name: str
    exchange: str
    lot_size: int = 100
    currency: str = "CNY"


@dataclass(frozen=True)
class DailyBar:
    instrument_id: str
    trade_date: str
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int


@dataclass(frozen=True)
class DatasetRevision:
    dataset_revision_id: str
    provider_id: str
    coverage_start: str
    coverage_end: str
    price_basis: str
    digest: str
    immutable: bool = True


@dataclass(frozen=True)
class ProviderCapabilityProfile:
    provider_id: str
    daily: str = "HISTORICAL"
    execution_simulation: str = "LOCAL_REPLAY_ONLY"
    authority: str = "PAPER_SHADOW_REPLAY"


@dataclass(frozen=True)
class ProviderEnvelope:
    provider_id: str
    dataset_revision_id: str
    instrument_id: str
    as_of_time: str
    bars: tuple[DailyBar, ...]


@dataclass(frozen=True)
class DataQualityResult:
    status: str
    checks: tuple[str, ...]
    errors: tuple[str, ...] = ()


@dataclass(frozen=True)
class ResearchDecision:
    research_run_id: str
    instrument_id: str
    as_of_time: str
    dataset_revision_id: str
    fundamental_view: str
    technical_view: str
    news_view: str
    sentiment_view: str
    bull_thesis: str
    bear_thesis: str
    action_bias: ActionBias
    confidence: Decimal
    time_horizon: str
    invalidators: tuple[str, ...]
    evidence_refs: tuple[str, ...]
    model_manifest: dict[str, Any]
    prompt_manifest: dict[str, Any]
    analyst_reports: dict[str, str] = field(default_factory=dict)
    debate_history: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        required_text = {
            "research_run_id": self.research_run_id, "instrument_id": self.instrument_id,
            "as_of_time": self.as_of_time, "dataset_revision_id": self.dataset_revision_id,
            "fundamental_view": self.fundamental_view, "technical_view": self.technical_view,
            "news_view": self.news_view, "sentiment_view": self.sentiment_view,
            "bull_thesis": self.bull_thesis, "bear_thesis": self.bear_thesis,
        }
        missing = [name for name, value in required_text.items() if not str(value).strip()]
        if missing:
            raise ValueError(f"ResearchDecision MISSING fields: {','.join(missing)}")
        if not isinstance(self.action_bias, ActionBias):
            raise ValueError("ResearchDecision INVALID_ACTION")
        if not Decimal("0") <= self.confidence <= Decimal("1"):
            raise ValueError("ResearchDecision INVALID_CONFIDENCE")
        if not self.evidence_refs:
            raise ValueError("ResearchDecision MISSING evidence_refs")
        if not self.model_manifest or not self.prompt_manifest:
            raise ValueError("ResearchDecision MISSING model metadata")


@dataclass(frozen=True)
class TradeProposal:
    proposal_id: str
    research_run_id: str
    instrument_id: str
    side: str
    requested_quantity: int
    limit_price: Decimal
    account_id: str
    max_notional: Decimal
    risk_budget: Decimal
    rationale: str
    llm_can_override_risk: bool = False
    llm_can_override_pretrade: bool = False
    llm_can_submit_order: bool = False


@dataclass(frozen=True)
class RiskDecision:
    decision_id: str
    proposal_id: str
    status: RiskStatus
    approved_quantity: int
    reasons: tuple[str, ...]
    policy_version: str


@dataclass(frozen=True)
class PreTradeDecision:
    validation_id: str
    proposal_id: str
    risk_decision_id: str
    status: PreTradeStatus
    approved_quantity: int
    reasons: tuple[str, ...]
    rule_pack_id: str
    calendar_pack_id: str


@dataclass(frozen=True)
class Order:
    order_id: str
    proposal_id: str
    instrument_id: str
    side: str
    quantity: int
    limit_price: Decimal
    state: str
    created_date: str


@dataclass(frozen=True)
class Fill:
    fill_id: str
    order_id: str
    instrument_id: str
    side: str
    quantity: int
    price: Decimal
    fees: Decimal
    trade_date: str


@dataclass(frozen=True)
class Position:
    instrument_id: str
    quantity: int
    average_cost: Decimal


@dataclass(frozen=True)
class PaperLedger:
    account_id: str
    cash: Decimal
    equity: Decimal
    realized_pnl: Decimal
    unrealized_pnl: Decimal
    positions: tuple[Position, ...]


@dataclass(frozen=True)
class ShadowOutcome:
    shadow_outcome_id: str
    proposal_id: str
    label: str
    simulated_quantity: int
    simulated_price: Decimal | None
    reasons: tuple[str, ...]
    no_submit_lock: bool = True


@dataclass(frozen=True)
class SimulationSession:
    session_id: str
    mode: Mode
    instrument_id: str
    research_run_id: str
    status: SessionStatus
    created_at: str
    updated_at: str
    paper_order_ids: tuple[str, ...] = ()
    paper_fill_ids: tuple[str, ...] = ()
    shadow_outcome_ids: tuple[str, ...] = ()


def lot_quantity(cash: Decimal, price: Decimal, *, fraction: Decimal = Decimal("0.10"), lot_size: int = 100) -> int:
    if cash <= 0 or price <= 0: return 0
    raw = (cash * fraction / price).to_integral_value(rounding=ROUND_DOWN)
    return int(raw // lot_size * lot_size)
