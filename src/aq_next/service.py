from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
import json
import os
import sys
from pathlib import Path

from aq_next.contracts import Mode, PaperLedger, Position, SessionStatus, SimulationSession, digest
from aq_next.data.provider_registry import ProviderRegistry
from aq_next.execution.paper import PaperEngine
from aq_next.execution.pretrade import PreTradeValidator
from aq_next.execution.proposal import ProposalBuilder
from aq_next.execution.risk import DeterministicRisk
from aq_next.execution.shadow import ShadowEngine
from aq_next.persistence.repository import JsonRepository, encode
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.providers.secret_store import atomic_write
from aq_next.providers.settings import LLMSettingsStore
from aq_next.research.engine import ReplayResearchEngine
from aq_next.research.replay_provider import LocalReplayProvider
from aq_next.research.tradingagents_runner import TradingAgentsGraphRunner
from aq_next.session import SessionLifecycle


class AstraQuantNextService:
    def __init__(self, profile_dir: str | Path = "data/profile", *, profile_lease: ProfileLease):
        if type(profile_lease) is not ProfileLease:
            raise ProfileLeaseError("PROFILE_LEASE_REQUIRED", "legacy service requires the original profile lease")
        profile_lease.assert_owner()
        profile_root = Path(profile_dir).expanduser().absolute().resolve()
        if profile_root != profile_lease.profile_root.resolve():
            raise ProfileLeaseError("PROFILE_LEASE_MISMATCH", "legacy service profile does not match its lease")
        self.profile_lease = profile_lease
        self.provider = LocalReplayProvider(Path(profile_dir).parent / "replay")
        self.research = ReplayResearchEngine(self.provider)
        self.proposals = ProposalBuilder()
        self.risk = DeterministicRisk()
        self.pretrade = PreTradeValidator()
        self.paper = PaperEngine()
        self.shadow = ShadowEngine()
        self.lifecycle = SessionLifecycle()
        self.repo = JsonRepository(profile_dir, profile_lease=profile_lease)
        self.providers = ProviderRegistry(Path(profile_dir) / "providers.json", profile_lease=profile_lease)
        self.llm_settings = LLMSettingsStore(Path(profile_dir), profile_lease=profile_lease)
        self.session_path = self.repo.root / "session.json"
        self.ledger_path = self.repo.root / "paper-ledger.json"
        with profile_lease.operation():
            self.paper_ledger = self._load_ledger()
            self.current_session = self._load_session()

    @staticmethod
    def _empty_ledger() -> PaperLedger:
        return PaperLedger("paper-default", Decimal("1000000.00"), Decimal("1000000.00"), Decimal("0"), Decimal("0"), ())

    def _load_ledger(self) -> PaperLedger:
        path = self.profile_lease.assert_store_path(self.ledger_path)
        if not path.is_file():
            return self._empty_ledger()
        with self.profile_lease.operation():
            raw = json.loads(path.read_text(encoding="utf-8"))
        positions = tuple(Position(item["instrument_id"], int(item["quantity"]), Decimal(item["average_cost"])) for item in raw.get("positions", ()))
        return PaperLedger(
            str(raw["account_id"]), Decimal(raw["cash"]), Decimal(raw["equity"]),
            Decimal(raw["realized_pnl"]), Decimal(raw["unrealized_pnl"]), positions,
        )

    def _save_ledger(self) -> None:
        raw = json.dumps(encode(self.paper_ledger), ensure_ascii=False, indent=2).encode("utf-8")
        atomic_write(self.ledger_path, raw, profile_lease=self.profile_lease)

    def _load_session(self) -> SimulationSession | None:
        path = self.profile_lease.assert_store_path(self.session_path)
        if not path.is_file():
            return None
        with self.profile_lease.operation():
            raw = json.loads(path.read_text(encoding="utf-8"))
        return SimulationSession(raw["session_id"], Mode(raw["mode"]), raw["instrument_id"], raw["research_run_id"], SessionStatus(raw["status"]), raw["created_at"], raw["updated_at"], tuple(raw.get("paper_order_ids", ())), tuple(raw.get("paper_fill_ids", ())), tuple(raw.get("shadow_outcome_ids", ())))

    def _save_session(self) -> None:
        if self.current_session:
            raw = json.dumps(encode(self.current_session), ensure_ascii=False, indent=2).encode("utf-8")
            atomic_write(self.session_path, raw, profile_lease=self.profile_lease)

    def _research_decision(self, symbol: str, direction: str, envelope) :
        config = self.llm_settings.config()
        if config.provider_type == "offline-demo":
            return self.research.run(symbol, direction=direction)
        raise RuntimeError("LEGACY_REAL_PROVIDER_RETIRED_USE_BUDGETED_RUNTIME")

    def run(self, symbol: str = "600519.SH", mode: Mode = Mode.PAPER, direction: str = "") -> dict:
        with self.profile_lease.operation():
            return self._run_under_lease(symbol, mode, direction)

    def _run_under_lease(self, symbol: str = "600519.SH", mode: Mode = Mode.PAPER, direction: str = "") -> dict:
        envelope = self.provider.envelope(symbol)
        decision = self._research_decision(symbol, direction, envelope)
        bars = envelope.bars
        initial = self.paper_ledger
        proposal = self.proposals.build(decision, account_id=initial.account_id, cash=initial.cash, reference_price=bars[-1].close)
        risk = self.risk.evaluate(proposal, initial)
        validation = self.pretrade.validate(proposal, risk, current_price=bars[-1].close, bar_date=bars[-1].trade_date, dataset_revision_id=envelope.dataset_revision_id, data_quality_status=self.provider.quality(envelope).status)
        session = self.lifecycle.start(self.lifecycle.create(session_id="SS-" + digest({"run": decision.research_run_id, "mode": mode})[:20], mode=mode, instrument_id=decision.instrument_id, research_run_id=decision.research_run_id))
        self.current_session = session
        self._save_session()
        order = fill = shadow_outcome = None
        ledger = initial
        if mode is Mode.PAPER and validation.status.value == "PASS":
            order, fill, ledger = self.paper.submit_and_match(proposal, validation, decision_bar=bars[-2], next_bar=bars[-1], ledger=initial)
            self.paper_ledger = ledger
            self._save_ledger()
        elif mode is Mode.SHADOW:
            shadow_outcome = self.shadow.simulate(proposal, next_open=bars[-1].open, next_close=bars[-1].close)
        trace = [{"role": "SYSTEM", "name": "研究主持人", "status": "done", "text": f"开始研究 {symbol}，数据版本 {decision.dataset_revision_id}"}]
        trace.extend({"role": "ANALYST", "name": name.title(), "status": "done", "text": text} for name, text in decision.analyst_reports.items())
        trace.extend(({"role": "DEBATE", "name": "Bull", "status": "done", "text": decision.bull_thesis}, {"role": "DEBATE", "name": "Bear", "status": "done", "text": decision.bear_thesis}, {"role": "MANAGER", "name": "Research Manager", "status": "done", "text": f"收敛为 {decision.action_bias}，置信度 {decision.confidence}"}))
        if direction: trace.insert(1, {"role": "USER", "name": "你的研究方向", "status": "done", "text": direction})
        if order is not None or fill is not None or shadow_outcome is not None:
            self.current_session = replace(
                session,
                paper_order_ids=((order.order_id,) if order is not None else ()),
                paper_fill_ids=((fill.fill_id,) if fill is not None else ()),
                shadow_outcome_ids=((shadow_outcome.shadow_outcome_id,) if shadow_outcome is not None else ()),
            )
            session = self.current_session
            self._save_session()
        record = {"research_decision": decision, "research_trace": trace, "trade_proposal": proposal, "risk": risk, "pretrade": validation, "session": session, "order": order, "fill": fill, "ledger": ledger, "shadow_outcome": shadow_outcome, "safety": {"BROKER_ENABLED": False, "LIVE_ENABLED": False, "REAL_SUBMIT_AUTHORIZED": False, "LLM_CAN_PROPOSE": True, "LLM_CAN_OVERRIDE_RISK": False, "LLM_CAN_OVERRIDE_PRETRADE": False, "LLM_CAN_SUBMIT_ORDER": False}}
        self.repo.save_run(record)
        return record

    def control_session(self, action: str) -> SimulationSession:
        with self.profile_lease.operation():
            return self._control_session_under_lease(action)

    def _control_session_under_lease(self, action: str) -> SimulationSession:
        if self.current_session is None: raise ValueError("no SimulationSession exists")
        action = action.lower()
        transitions = {"pause": self.lifecycle.pause, "resume": self.lifecycle.resume, "stop": self.lifecycle.stop, "reset": self.lifecycle.reset}
        if action not in transitions: raise ValueError(f"unknown session action: {action}")
        self.current_session = transitions[action](self.current_session)
        if action == "reset":
            self.paper_ledger = self._empty_ledger()
            self._save_ledger()
        self._save_session()
        return self.current_session
