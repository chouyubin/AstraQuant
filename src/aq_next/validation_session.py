"""Bounded engineering validation session for the trusted synthetic Paper path.

This is a local mechanism check.  Its fixed responses are marked TEST_SERVER and
do not attest a real model, market source, strategy quality, or user acceptance.
"""

from __future__ import annotations

from dataclasses import asdict
from datetime import datetime
from decimal import Decimal
import json
from pathlib import Path
import tempfile
from threading import RLock
from typing import Any

from aq_next.core import Charge, FeeLine, FeeProfile, FeeScope, FeeUniverse, Fixed, Rounding
from aq_next.data.snapshots import SCHEMA_VERSION, SnapshotStore
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.finite_policy import SimulationRule, SyntheticFinitePolicy
from aq_next.persistence.ledger import ClockReading, LedgerError, PaperLedgerStore, TERMINAL
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.paper_scheduler import PaperScheduler, ScheduleManifest
from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetState,
    BudgetStore,
    BudgetedModelClient,
    BudgetedProviderError,
    EvidenceOrigin,
    ModelLocation,
    ModelServiceEvidence,
)
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.runtime import ApplicationRuntime, ApplicationRuntimeError, RuntimeResearchResult


_INSTRUMENT_ID = "CN.SH.600519"
_SYMBOL = "600519.SH"
_POLICY_ID = "validation-policy@1"
_CALENDAR_ID = "validation-calendar@1"
_STRATEGY_ID = "VALIDATION-SYNTHETIC@1"
_GRANT_ID = "validation-test-calls@1"
_SCENARIO = (
    ("BUY", "2026-09-15"),
    ("ADD", "2026-09-16"),
    ("REDUCE", "2026-09-17"),
    ("EXIT", "2026-09-18"),
    ("HOLD", "2026-09-19"),
)
_CALENDAR = tuple(day for _, day in _SCENARIO)
_INITIAL_TIME = "2026-09-14T18:01:00+08:00"


class ValidationSessionError(ValueError):
    def __init__(self, code: str, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code


class _ValidationClock:
    def __init__(self) -> None:
        self._value = datetime.fromisoformat(_INITIAL_TIME)
        self._lock = RLock()

    def __call__(self) -> ClockReading:
        with self._lock:
            return ClockReading(self._value, self._value, "SYNTHETIC_VALIDATION_CLOCK")

    def isoformat(self) -> str:
        with self._lock:
            return self._value.isoformat()

    def advance_to_event(self, target_date: str) -> None:
        candidate = datetime.fromisoformat(target_date + "T16:01:00+08:00")
        with self._lock:
            if candidate < self._value:
                raise ValidationSessionError("CLOCK_ROLLBACK", "validation clock cannot move backwards")
            self._value = candidate


class _FixedResponse:
    def __init__(self, raw: bytes, url: str):
        self._raw = raw
        self._url = url

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def read(self, limit: int = -1) -> bytes:
        return self._raw if limit < 0 else self._raw[:limit]

    def geturl(self) -> str:
        return self._url


class _ValidationTestServer:
    """Injected TEST_SERVER transport; it owns no socket and performs no I/O."""

    def __init__(self) -> None:
        self._allowed: dict[str, str] = {}
        self._closed = False
        self._lock = RLock()

    def allow(self, task_id: str, action: str) -> None:
        with self._lock:
            previous = self._allowed.setdefault(task_id, action)
            if previous != action:
                raise ValidationSessionError("TEST_SERVER_CONFLICT", "task action binding changed")

    def __call__(self, request, *, timeout: float):  # noqa: ANN001
        del timeout
        with self._lock:
            if self._closed:
                raise BudgetedProviderError("TEST_SERVER_CLOSED", "validation test server is closed")
            try:
                outgoing = json.loads(request.data.decode("utf-8"))
                binding = json.loads(outgoing["messages"][1]["content"].split("\n", 1)[0])
                task_id = binding["task_id"]
                action = self._allowed[task_id]
                if tuple(binding["instruments"]) != (_INSTRUMENT_ID,):
                    raise KeyError("instrument scope")
                evidence_refs = binding["evidence_refs"]
                if not isinstance(evidence_refs, list) or not evidence_refs:
                    raise KeyError("evidence refs")
            except (AttributeError, KeyError, TypeError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise BudgetedProviderError(
                    "TEST_SERVER_BINDING_INVALID", "validation request did not match its fixed task"
                ) from exc
            content = json.dumps(
                {
                    "task_id": task_id,
                    "snapshot_id": binding["snapshot_id"],
                    "strategy_version": binding["strategy_version"],
                    "intents": [
                        {
                            "instrument_id": _INSTRUMENT_ID,
                            "action": action,
                            "rationale": "固定测试响应仅验证机制，不代表真实模型或策略质量",
                            "evidence_refs": [evidence_refs[0]],
                            "counter_evidence": ["固定合成输入不能证明真实市场有效性"],
                            "invalidation_conditions": ["快照、策略、账本版本或控制状态改变"],
                        }
                    ],
                },
                ensure_ascii=False,
                separators=(",", ":"),
            )
            raw = json.dumps(
                {
                    "choices": [{"message": {"content": content}}],
                    "usage": {"completion_tokens": 32},
                },
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode("utf-8")
            return _FixedResponse(raw, request.full_url)

    def close(self) -> None:
        with self._lock:
            self._closed = True


def _fee_profile(side: str) -> FeeProfile:
    scope = FeeScope(("SYNTHETIC",), ("SYNTHETIC_EQUITY",), side, "CNY", "SYNTHETIC_ONLY")
    universe = FeeUniverse(scope, "2026-09-14", "2026-09-21", ("TOTAL",), ("total",))
    return FeeProfile(
        "validation-fee-" + side.lower() + "@1",
        scope,
        "2026-09-14",
        "2026-09-21",
        "2026-09-14T17:00:00+08:00",
        ("TOTAL",),
        universe,
        (FeeLine("total", "TOTAL", Charge(("TOTAL",), Fixed("0.00"), Rounding("0.01", "EXACT"))),),
        (),
        Rounding("0.01", "EXACT"),
    )


def _policy() -> SyntheticFinitePolicy:
    return SyntheticFinitePolicy(
        _POLICY_ID,
        _fee_profile("BUY"),
        _fee_profile("SELL"),
        (SimulationRule(_INSTRUMENT_ID, "10.00", "10.20", 100, 100, 200),),
        "2026-09-14T17:00:00+08:00",
        "1.00",
    )


def _snapshot_bytes(session_id: str) -> bytes:
    price = {
        "instrument_id": _INSTRUMENT_ID,
        "trade_date": "2026-09-14",
        "available_at": "2026-09-14T17:00:00+08:00",
        "open": "10.00",
        "high": "10.00",
        "low": "10.00",
        "close": "10.00",
        "volume": 10000,
    }
    payload = {
        "schema": SCHEMA_VERSION,
        "snapshot_id": "validation-" + session_id,
        "revision_id": "validation-r1",
        "supersedes": None,
        "snapshot_at": "2026-09-14T18:00:00+08:00",
        "timezone": "Asia/Shanghai",
        "source": {
            "provider_id": "VALIDATION_SYNTHETIC_ISSUER",
            "origin": "SYNTHETIC",
            "locator": "embedded-validation-fixture",
        },
        "instruments": [
            {
                "instrument_id": _INSTRUMENT_ID,
                "symbol": _SYMBOL,
                "name": "验证会话合成标的",
                "exchange": "SSE",
            }
        ],
        "calendar": [
            {
                "exchange": "SSE",
                "trade_date": "2026-09-14",
                "is_trading_day": True,
                "available_at": "2026-09-13T18:00:00+08:00",
            }
        ],
        "prices": {
            "raw": [price],
            "research_adjusted": [{**price, "adjustment_version": "VALIDATION-QFQ@1"}],
        },
        "financials": [
            {
                "instrument_id": _INSTRUMENT_ID,
                "period_end": "2026-06-30",
                "published_at": "2026-08-30T18:00:00+08:00",
                "available_at": "2026-08-30T18:01:00+08:00",
                "fields": {"revenue": "100.00", "net_profit": "10.00"},
            }
        ],
        "event_responses": [
            {
                "instrument_id": _INSTRUMENT_ID,
                "status": "NO_EVENT",
                "available_at": "2026-09-14T18:00:00+08:00",
                "coverage_start": "2026-09-14",
                "coverage_end": "2026-09-14",
                "events": [],
            }
        ],
    }
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _event(target_date: str) -> dict[str, Any]:
    return {
        "origin": "SYNTHETIC",
        "instrument_id": _INSTRUMENT_ID,
        "target_date": target_date,
        "price_basis": "RAW",
        "policy_id": _POLICY_ID,
        "available_at": target_date + "T16:00:00+08:00",
        "kind": "EVENT",
        "price": "10.00",
        "definition": "FIRST_COMPETITIVE_TRADE_OF_TARGET_DAY",
        "fee_resolution": "DETERMINED",
        "fee_parameters": {},
    }


def _budget_json(state: BudgetState) -> dict[str, Any]:
    return {
        "grant_id": state.grant_id,
        "kind": state.kind.value,
        "limit_origin": "TEST_CALL",
        "total_limit": format(state.total_limit, "f"),
        "reserved_cost": format(state.reserved_cost, "f"),
        "remaining_cost": format(state.remaining_cost, "f"),
        "used_calls": state.used_calls,
        "remaining_calls": state.remaining_calls,
        "max_calls": state.used_calls + state.remaining_calls,
        "max_output_tokens": 128,
        "active": state.active,
    }


class ValidationSession:
    """One isolated, fixed-input mechanism-validation state machine."""

    def __init__(
        self,
        *,
        session_id: str,
        profile_dir: Path,
        runtime: ApplicationRuntime,
        snapshot,
        budget_store: BudgetStore,
        clock: _ValidationClock,
        test_server: _ValidationTestServer,
        profile_lease: ProfileLease,
        scheduler: PaperScheduler,
    ) -> None:
        self.session_id = session_id
        self.profile_dir = profile_dir
        self.runtime = runtime
        self._snapshot = snapshot
        self._budget_store = budget_store
        self._clock = clock
        self._test_server = test_server
        self._profile_lease = profile_lease
        self._scheduler = scheduler
        self._step = 0
        self._attempt = 0
        self._phase = "RESEARCH"
        self._result: RuntimeResearchResult | None = None
        self._acceptance: dict[str, Any] | None = None
        self._accepted_requests: set[tuple[str, str]] = set()
        self._advanced_orders: set[str] = set()
        self._closed = False
        self._lock = RLock()

    @property
    def complete(self) -> bool:
        with self._lock:
            return self._step == len(_SCENARIO)

    @property
    def profile_lease(self) -> ProfileLease:
        """Return the live lease capability for the trusted desktop host."""
        self._profile_lease.assert_owner()
        return self._profile_lease

    def _status_unlocked(self) -> dict[str, Any]:
        complete = self._step == len(_SCENARIO)
        action = "COMPLETE" if complete else _SCENARIO[self._step][0]
        target_date = _SCENARIO[-1][1] if complete else _SCENARIO[self._step][1]
        return {
            "session_id": self.session_id,
            "evidence_origin": "TEST_SERVER",
            "data_origin": "SYNTHETIC",
            "real_ai_verified": False,
            "step": self._step,
            "attempt": self._attempt,
            "action": action,
            "phase": "COMPLETE" if complete else self._phase,
            "target_date": target_date,
            "budget": _budget_json(self._budget_store.state(_GRANT_ID)),
            "result": asdict(self._result) if self._result is not None else None,
            "acceptance": (
                json.loads(json.dumps(self._acceptance, ensure_ascii=False))
                if self._acceptance is not None
                else None
            ),
            "complete": complete,
        }

    def status(self) -> dict[str, Any]:
        with self._lock:
            return self._status_unlocked()

    @staticmethod
    def _payload(payload: Any, keys: set[str]) -> dict[str, Any]:
        if type(payload) is not dict or set(payload) != keys:
            raise ValidationSessionError("PAYLOAD_INVALID", "validation action payload has a fixed schema")
        try:
            encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, allow_nan=False)
            if len(encoded.encode("utf-8")) > 4096:
                raise ValidationSessionError("PAYLOAD_INVALID", "validation action payload is too large")
            return json.loads(encoded)
        except (TypeError, ValueError, OverflowError) as exc:
            if isinstance(exc, ValidationSessionError):
                raise
            raise ValidationSessionError("PAYLOAD_INVALID", "validation action payload must be JSON") from exc

    def _check_open(self) -> None:
        if self._closed:
            raise ValidationSessionError("SESSION_CLOSED", "validation session is closed")

    def _research(self, payload: Any) -> dict[str, Any]:
        data = self._payload(payload, {"step", "attempt"})
        step, attempt = data["step"], data["attempt"]
        if type(step) is not int or type(attempt) is not int or step < 0 or attempt < 0:
            raise ValidationSessionError("CURSOR_INVALID", "step and attempt must be non-negative integers")
        if step < self._step or (step == self._step and attempt < self._attempt):
            return self._status_unlocked()
        if step > self._step or (step == self._step and attempt > self._attempt):
            raise ValidationSessionError("CURSOR_FUTURE", "future validation cursor is not authorized")
        if self.complete:
            return self._status_unlocked()
        if self._phase in {"ACCEPT", "CONFIRM"}:
            return self._status_unlocked()
        if self._phase != "RESEARCH":
            raise ValidationSessionError("PHASE_INVALID", "validation research is unavailable in this phase")
        ledger = self.runtime.read_ledger()
        if not ledger["new_enabled"] or ledger["hard_lock"] or ledger.get("timing_pending"):
            raise ValidationSessionError("SESSION_PAUSED", "validation ledger must be explicitly resumed before research")
        budget = self._budget_store.state(_GRANT_ID)
        if not budget.active or budget.remaining_calls < 1 or budget.remaining_cost < Decimal("1"):
            raise ValidationSessionError("BUDGET_EXHAUSTED", "finite TEST_CALL budget is exhausted")
        action, target_date = _SCENARIO[self._step]
        task_id = f"validation:{self.session_id}:{self._step}:{self._attempt}"
        self._test_server.allow(task_id, action)
        try:
            result = self.runtime.research_snapshot(
                self._snapshot,
                task_id=task_id,
                expires_at=datetime.fromisoformat(target_date + "T09:15:00+08:00"),
                symbols=(_SYMBOL,),
                mode="PAPER",
            )
        except Exception:
            self._attempt += 1
            raise
        if result.intent_for(_INSTRUMENT_ID).action != action:
            self._attempt += 1
            raise ValidationSessionError("TEST_SERVER_ACTION_INVALID", "fixed response returned the wrong action")
        self._result = result
        self._acceptance = None
        self._phase = "ACCEPT"
        return self._status_unlocked()

    def _invalidate_result(self) -> None:
        self._result = None
        self._acceptance = None
        self._phase = "RESEARCH"
        self._attempt += 1

    def _accept(self, payload: Any) -> dict[str, Any]:
        data = self._payload(payload, {"result_id", "instrument_id"})
        if not isinstance(data["result_id"], str) or not isinstance(data["instrument_id"], str):
            raise ValidationSessionError("PAYLOAD_INVALID", "result_id and instrument_id must be strings")
        request_key = (data["result_id"], data["instrument_id"])
        if request_key in self._accepted_requests:
            return self._status_unlocked()
        if self.complete or self._phase != "ACCEPT" or self._result is None:
            raise ValidationSessionError("PHASE_INVALID", "there is no current research result to accept")
        if data["result_id"] != self._result.result_id or data["instrument_id"] != _INSTRUMENT_ID:
            raise ValidationSessionError("RESULT_BINDING_INVALID", "acceptance must name the current fixed result")
        action, target_date = _SCENARIO[self._step]
        try:
            accepted = self.runtime.accept_intent(
                self._result,
                instrument_id=_INSTRUMENT_ID,
                target_date=target_date,
                policy_id=_POLICY_ID,
                calendar_id=_CALENDAR_ID,
            )
        except ApplicationRuntimeError as exc:
            if exc.code == "ACCEPTANCE_RESULT_UNKNOWN":
                raise ValidationSessionError(
                    "ACCEPTANCE_RESULT_UNKNOWN", "acceptance outcome is unknown; retry the exact result"
                ) from exc
            if (
                exc.code in {
                    "ACCEPTANCE_NOT_COMMITTED",
                    "LEDGER_VERSION_CHANGED",
                    "LEDGER_CHANGED_DURING_RESEARCH",
                }
                or not self._result.acceptable_for_paper
            ):
                self._invalidate_result()
                raise ValidationSessionError(
                    "RESEARCH_INVALIDATED", "ledger control or state changed after research; run a new attempt"
                ) from exc
            raise
        if accepted.get("state") != ("HOLD" if action == "HOLD" else "ACCEPTED"):
            raise ValidationSessionError("ACCEPTANCE_INVALID", "runtime returned an unexpected validation state")
        self._acceptance = accepted
        self._accepted_requests.add(request_key)
        if action == "HOLD":
            self._step = len(_SCENARIO)
            self._attempt = 0
            self._phase = "COMPLETE"
        else:
            self._phase = "CONFIRM"
        return self._status_unlocked()

    def _advance(self, payload: Any) -> dict[str, Any]:
        data = self._payload(payload, {"order_id"})
        order_id = data["order_id"]
        if not isinstance(order_id, str) or not order_id:
            raise ValidationSessionError("PAYLOAD_INVALID", "order_id must be a non-empty string")
        if order_id in self._advanced_orders:
            return self._status_unlocked()
        if self.complete or self._phase != "CONFIRM" or self._acceptance is None:
            raise ValidationSessionError("PHASE_INVALID", "there is no accepted order to advance")
        if order_id != self._acceptance.get("order_id"):
            raise ValidationSessionError("ORDER_BINDING_INVALID", "advance must name the current accepted order")
        _, target_date = _SCENARIO[self._step]
        expected_event = _event(target_date)
        before_event = self.runtime.read_ledger()["orders"].get(order_id)
        if before_event is None or before_event["state"] in TERMINAL:
            # A pre-freeze pause/stop can cancel the order.  Detect that before
            # moving the virtual clock beyond this step's research expiry.
            if (
                before_event is not None
                and before_event["state"] == "FILLED"
                and before_event.get("result", {}).get("evidence") == expected_event
            ):
                return self._finish_advance(order_id)
            expiry = datetime.fromisoformat(target_date + "T09:15:00+08:00")
            if self._clock().upper < expiry:
                self._invalidate_result()
                raise ValidationSessionError(
                    "ORDER_INVALIDATED", "the validation order was terminated; run a new attempt after explicit resume"
                )
            self._acceptance = {
                "order_id": order_id,
                "state": before_event["state"] if before_event is not None else "MISSING",
                "validation_restart_required": True,
            }
            raise ValidationSessionError(
                "SESSION_RESTART_REQUIRED", "the step is past expiry; create a new validation session"
            )
        self._clock.advance_to_event(target_date)
        try:
            confirmed = self.runtime.confirm(
                f"validation-confirm:{self.session_id}:{self._step}:{self._attempt}",
                order_id,
                expected_event,
            )
        except (ApplicationRuntimeError, LedgerError) as exc:
            ledger = self.runtime.read_ledger()
            order = ledger["orders"].get(order_id)
            if (
                order is not None
                and order["state"] == "FILLED"
                and order.get("result", {}).get("evidence") == expected_event
            ):
                return self._finish_advance(order_id)
            if order is not None and order["state"] in TERMINAL:
                self._acceptance = {
                    "order_id": order_id,
                    "state": order["state"],
                    "validation_restart_required": True,
                }
                raise ValidationSessionError(
                    "SESSION_RESTART_REQUIRED",
                    "the order terminated after event time advanced; create a new validation session",
                ) from exc
            raise
        if confirmed.get("state") != "FILLED":
            raise ValidationSessionError("CONFIRMATION_INVALID", "fixed validation event did not fill the order")
        return self._finish_advance(order_id)

    def _finish_advance(self, order_id: str) -> dict[str, Any]:
        self._advanced_orders.add(order_id)
        self._step += 1
        self._attempt = 0
        self._phase = "RESEARCH"
        self._result = None
        self._acceptance = None
        return self._status_unlocked()

    def execute(self, action: str, payload: Any) -> dict[str, Any]:
        with self._lock:
            self._check_open()
            if action == "validation_research":
                return self._research(payload)
            if action == "validation_accept":
                return self._accept(payload)
            if action == "validation_advance":
                return self._advance(payload)
            raise ValidationSessionError("ACTION_INVALID", "unsupported validation action")

    def control(self, action: str, key: str) -> dict[str, Any]:
        """Serialize trusted UI controls with validation clock transitions."""
        with self._lock:
            self._check_open()
            if not isinstance(key, str) or not key.strip():
                raise ValidationSessionError("CONTROL_KEY_INVALID", "control key must be a non-empty string")
            if action == "pause":
                return self.runtime.pause(key)
            if action == "stop":
                return self.runtime.stop(key)
            if action == "resume":
                return self.runtime.resume(key)
            raise ValidationSessionError("CONTROL_INVALID", "control action must be pause, stop or resume")

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._test_server.close()
                self._closed = True
                # The scheduler owns a journal handle inside the profile, so it
                # must exit before the lease that pins those paths.
                try:
                    self._scheduler.close()
                finally:
                    self._profile_lease.close()


def create_validation_session(parent: Path) -> ValidationSession:
    """Create one unique profile containing only bounded synthetic evidence."""

    if not isinstance(parent, Path):
        raise ValidationSessionError("PARENT_INVALID", "parent must be an explicit Path")
    parent.mkdir(parents=True, exist_ok=True)
    if not parent.is_dir():
        raise ValidationSessionError("PARENT_INVALID", "parent must be a directory")
    profile = Path(tempfile.mkdtemp(prefix="aqn-validation-", dir=str(parent))).resolve()
    session_id = profile.name
    lease = ProfileLease.acquire(profile)
    try:
        clock = _ValidationClock()
        budget_store = BudgetStore(
            profile / "model-budget.sqlite3", profile_lease=lease
        )
        budget_store.register_grant(
            BudgetGrant(
                _GRANT_ID,
                1,
                "validation-test-account",
                BudgetKind.MODEL,
                "TEST_CALL",
                Decimal("10"),
                Decimal("1"),
                10,
                128,
            )
        )
        test_server = _ValidationTestServer()
        client = BudgetedModelClient(
            store=budget_store,
            grant_id=_GRANT_ID,
            provider_config=LLMProviderConfig(
                "openai-compatible", "http://127.0.0.1:1/v1", "validation-fixture@1", "validation-fixture@1", 1, 0
            ),
            api_key=None,
            evidence=ModelServiceEvidence(
                EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "AQN_VALIDATION_TEST_SERVER"
            ),
            request_worst_cost="1",
            max_output_tokens=128,
            timeout_seconds=1,
            opener=test_server,
            max_response_bytes=65536,
        )
        policy = _policy()
        ledger = PaperLedgerStore(
            profile / "paper.sqlite3",
            policies={_POLICY_ID: policy},
            calendars={_CALENDAR_ID: _CALENDAR},
            clock=clock,
            profile_lease=lease,
        )
        ledger.initialize("validation-paper-" + session_id, "10000.00", origin="SYNTHETIC")
        ledger.control("validation-initial-resume:" + session_id, 0, "resume")
        coordinator = PaperCoordinator(
            ledger, profile / "jobs.sqlite3", profile_lease=lease
        )
        coordinator.initialize_storage()
        # ``ApplicationRuntime`` refuses every trading-surface call until an
        # original ``PaperScheduler`` on this exact lease answers whether the
        # durable emergency latch is set, because that latch lives in the
        # scheduler journal.  A session built without one could never research
        # or trade, so the fixed scenario gets its own scheduler over
        # ``_CALENDAR``.  The scheduler is closed before the lease in
        # ``ValidationSession.close``.
        scheduler = PaperScheduler.create(
            profile,
            profile_lease=lease,
            manifest=ScheduleManifest(
                schedule_id="validation-synthetic",
                version=1,
                calendar_id=_CALENDAR_ID,
                trading_days=_CALENDAR,
                run_times=("09:00:00",),
                window_start="08:55:00",
                window_end="15:00:00",
                freeze_time="15:05:00",
            ),
            command_key="validation-synthetic-create",
            runner=lambda _task: {},
        )
        runtime = ApplicationRuntime(
            profile_dir=profile,
            snapshot_store=SnapshotStore(profile / "imports", profile_lease=lease),
            budget_client=client,
            ledger=ledger,
            coordinator=coordinator,
            strategy_version=_STRATEGY_ID,
            research_clock=clock.isoformat,
        )
        runtime.bind_emergency_control_owner(scheduler)
        snapshot = runtime.import_snapshot(
            _snapshot_bytes(session_id),
            cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
            synthetic=True,
        )
        return ValidationSession(
            session_id=session_id,
            profile_dir=profile,
            runtime=runtime,
            snapshot=snapshot,
            budget_store=budget_store,
            clock=clock,
            test_server=test_server,
            profile_lease=lease,
            scheduler=scheduler,
        )
    except BaseException:
        try:
            scheduler.close()
        except BaseException:
            pass
        lease.close()
        raise


__all__ = ["ValidationSession", "ValidationSessionError", "create_validation_session"]
