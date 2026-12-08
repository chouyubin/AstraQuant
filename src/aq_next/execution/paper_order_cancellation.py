"""Exact-owner local Paper cancellation capabilities for accepted /9 orders.

The capability authorizes only a local reduction of an already accepted
order's remaining reservation. It does not represent an exchange-host cancel
acknowledgement, an order terminal event, or a market-data/source capability.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, time
import hashlib
import json
import re
from typing import Any
from zoneinfo import ZoneInfo

from aq_next.persistence.ledger import (
    ClockReading, OrderTerms, SHANGHAI, canonical,
    canonical_instrument_identity,
)


PAPER_ORDER_CANCELLATION_SCHEMA_ID = "AQN-PAPER-ORDER-CANCELLATION/1"
PAPER_ORDER_CANCELLATION_RESOLUTION_SCHEMA_ID = "AQN-PAPER-ORDER-CANCELLATION-RESOLUTION/1"
PAPER_ORDER_CANCELLATION_RECEIPT_SCHEMA_ID = "AQN-PAPER-ORDER-CANCELLATION-RECEIPT/1"
_DIGEST_RE = re.compile(r"[0-9a-f]{64}\Z")
_FACTORY_TOKEN = object()
_CN = ZoneInfo("Asia/Shanghai")


class PaperOrderCancellationError(RuntimeError):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def _digest(value: Any) -> bool:
    return type(value) is str and _DIGEST_RE.fullmatch(value) is not None


def _sha(value: Any) -> str:
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class PaperOrderCancellationRequest:
    schema_id: str
    action_kind: str
    account_id: str
    order_id: str
    expected_ledger_version: int
    command_key_digest: str
    profile_binding_digest: str
    lease_generation_digest: str
    terms_digest: str
    execution_policy_digest: str
    phase_manifest_digest: str
    accepted_at: str
    phase_accept_sequence: int
    remaining_quantity: int
    confirmed_fill_history_digest: str
    instrument_id: str
    target_date: str
    trusted_clock_reading_digest: str

    def __post_init__(self) -> None:
        if (
            self.schema_id != PAPER_ORDER_CANCELLATION_SCHEMA_ID
            or self.action_kind not in {"CANCEL", "REPLACE_OLD"}
            or type(self.account_id) is not str or not self.account_id
            or type(self.order_id) is not str or not self.order_id
            or type(self.expected_ledger_version) is not int or self.expected_ledger_version < 0
            or any(not _digest(value) for value in (
                self.command_key_digest, self.profile_binding_digest,
                self.lease_generation_digest, self.terms_digest,
                self.execution_policy_digest, self.phase_manifest_digest,
                self.confirmed_fill_history_digest, self.trusted_clock_reading_digest,
            ))
            or type(self.accepted_at) is not str
            or type(self.phase_accept_sequence) is not int or self.phase_accept_sequence < 1
            or type(self.remaining_quantity) is not int or self.remaining_quantity < 1
            or type(self.instrument_id) is not str or not self.instrument_id
            or type(self.target_date) is not str
        ):
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_REQUEST_INVALID")


@dataclass(frozen=True, init=False)
class QualifiedPaperOrderCancellationCapability:
    request_digest: str
    context_digest: str
    _owner: Any = field(repr=False, compare=False)
    _application: Any = field(repr=False, compare=False)
    _resources: Any = field(repr=False, compare=False)
    _profile_lease: Any = field(repr=False, compare=False)
    _runtime: Any = field(repr=False, compare=False)
    _ledger: Any = field(repr=False, compare=False)
    _request: PaperOrderCancellationRequest = field(repr=False, compare=False)
    _reading: ClockReading = field(repr=False, compare=False)
    _legal_window_id: str = field(repr=False, compare=False)
    _cancel_before: datetime = field(repr=False, compare=False)
    _token: object = field(repr=False, compare=False)

    def __init__(self, **_values: Any) -> None:
        raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_CAPABILITY_CONSTRUCTOR_PRIVATE")


@dataclass(frozen=True)
class PaperOrderCancellationResolution:
    schema_id: str
    status: str
    request_digest: str
    context_digest: str | None
    capability: QualifiedPaperOrderCancellationCapability | None
    code: str

    def __post_init__(self) -> None:
        if (
            self.schema_id != PAPER_ORDER_CANCELLATION_RESOLUTION_SCHEMA_ID
            or self.status not in {"QUALIFIED", "NOT_READY", "UNKNOWN", "ERROR"}
            or not _digest(self.request_digest)
            or (self.context_digest is not None and not _digest(self.context_digest))
            or type(self.code) is not str or not re.fullmatch(r"[A-Z0-9_]{1,96}", self.code)
            or (self.status == "QUALIFIED") != (type(self.capability) is QualifiedPaperOrderCancellationCapability)
        ):
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_RESOLUTION_INVALID")


class PaperOrderCancellationOwner:
    """Private composite owner bound to one factory-issued Application."""

    def __init__(
        self, *, application: Any, resources: Any, profile_lease: Any,
        _token: object,
    ) -> None:
        if _token is not _FACTORY_TOKEN:
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_OWNER_PRIVATE")
        from aq_next.paper_application import PaperApplication
        from aq_next.paper_runtime_resources import PaperRuntimeResources
        from aq_next.persistence.profile_lease import ProfileLease

        if (
            type(application) is not PaperApplication
            or type(resources) is not PaperRuntimeResources
            or type(profile_lease) is not ProfileLease
            or getattr(application, "_runtime_qualification_resources", None) is not resources
            or getattr(application, "_profile_lease", None) is not profile_lease
            or getattr(resources, "event_resolver", None) is not getattr(application, "_event_resolver", None)
        ):
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_OWNER_MISMATCH")
        self._application = application
        self._resources = resources
        self._profile_lease = profile_lease
        self._runtime = application._runtime
        self._ledger = application._runtime._ledger
        self._issued: dict[int, QualifiedPaperOrderCancellationCapability] = {}
        self._revoked: set[int] = set()
        self._generation = 0

    @classmethod
    def _from_application(cls, application: Any, resources: Any, profile_lease: Any):
        return cls(
            application=application, resources=resources,
            profile_lease=profile_lease, _token=_FACTORY_TOKEN,
        )

    @staticmethod
    def _fill_history(order: dict[str, Any]) -> tuple[int, str]:
        terms = order.get("terms")
        if type(terms) is not dict:
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_ORDER_INVALID")
        progress = order.get("fill_progress")
        if progress is None:
            remaining = terms.get("quantity")
            history: Any = {"fills": [], "observations": []}
        elif type(progress) is dict:
            remaining = progress.get("remaining_quantity")
            history = {
                "fills": progress.get("fills"),
                "phase_observations": progress.get("phase_observations", []),
                "event_observations": progress.get("event_observations", []),
                "filled_quantity": progress.get("filled_quantity"),
                "cancelled_quantity": progress.get("cancelled_quantity"),
                "cumulative_gross": progress.get("cumulative_gross"),
                "cumulative_fees": progress.get("cumulative_fees"),
            }
        else:
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_FILL_HISTORY_INVALID")
        if type(remaining) is not int or remaining < 1:
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_ORDER_NOT_PENDING")
        return remaining, _sha({
            "schema_id": "AQN-PAPER-CONFIRMED-FILL-HISTORY/1",
            "order_id": order.get("order_id"),
            "terms_digest": _sha(terms),
            "accepted_quantity": terms.get("quantity"),
            "remaining_quantity": remaining,
            "history": history,
        })

    def _assert_owner(self) -> None:
        app = self._application
        runtime = self._runtime
        lease = self._profile_lease
        resources = self._resources
        # Attribute linkage is not proof that the App came from the original
        # factory: callers can assemble matching ``object.__new__`` facades.
        # The cancellation capability is only issued/revalidated after the
        # original in-process issuer registry recognizes this exact live App.
        try:
            from aq_next.paper_application import require_issued_paper_application

            require_issued_paper_application(app)
        except Exception as exc:
            raise PaperOrderCancellationError(
                "PAPER_ORDER_CANCELLATION_APPLICATION_NOT_ISSUED",
            ) from exc
        if (
            getattr(app, "_closed", True) or getattr(app, "_closing", True)
            or getattr(app, "_runtime", None) is not runtime
            or getattr(runtime, "_ledger", None) is not self._ledger
            or getattr(app, "_runtime_qualification_resources", None) is not resources
            or getattr(app, "_profile_lease", None) is not lease
            or getattr(app, "_spec", None) is None
            or getattr(resources, "event_resolver", None) is not getattr(app, "_event_resolver", None)
            or getattr(resources, "ledger_clock", None) is not getattr(self._ledger, "clock", None)
        ):
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_OWNER_MISMATCH")
        try:
            lease.assert_owner()
        except Exception as exc:
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_LEASE_NOT_CURRENT") from exc
        if (
            getattr(lease, "_close_generation", None) is not None
            and getattr(lease, "_close_state", None) != "RELEASED"
        ):
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_LEASE_CLOSING")

    def _phase_cancel_window(
        self, terms: OrderTerms, reading: ClockReading,
    ) -> tuple[str, datetime]:
        if type(reading) is not ClockReading or reading.lower > reading.upper:
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_CLOCK_UNTRUSTED")
        lower, upper = reading.lower.astimezone(_CN), reading.upper.astimezone(_CN)
        try:
            target = datetime.fromisoformat(terms.target_date).date()
        except (TypeError, ValueError) as exc:
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_DATE_INVALID") from exc
        if lower.date() != target or upper.date() != target:
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_CLOCK_DATE_MISMATCH")
        phase = terms.phase_id
        if phase == "OPEN_AUCTION":
            start = datetime.combine(target, time(9, 15), _CN)
            end = datetime.combine(target, time(9, 20), _CN)
            window_id = "OPEN_AUCTION_CANCEL_BEFORE_09_20"
        elif phase == "CLOSE_AUCTION":
            # A discrete close-auction order is accepted in the 14:57–15:00
            # match window, which is itself the published cancellation freeze.
            raise PaperOrderCancellationError("CANCELLATION_NOT_ACCEPTED_IN_AUCTION")
        elif phase == "FIXED_PRICE_MATCH":
            instrument = terms.instrument_id
            try:
                identity = canonical_instrument_identity(instrument)
                _country, exchange, code = identity.split(".", 2)
                if exchange == "SH":
                    if code.startswith(("600", "601", "603", "605", "688", "689")):
                        board = "SSE"
                        morning_start = time(9, 30)
                    else:
                        raise ValueError
                elif exchange == "SZ":
                    if code.startswith(("000", "001", "002", "003", "300", "301")):
                        board = "SZSE"
                        morning_start = time(9, 15)
                    else:
                        raise ValueError
                else:
                    raise ValueError
            except (AttributeError, ValueError) as exc:
                raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_INSTRUMENT_INVALID") from exc
            segments = (
                ("AM", datetime.combine(target, morning_start, _CN), datetime.combine(target, time(11, 30), _CN)),
                ("PM", datetime.combine(target, time(13, 0), _CN), datetime.combine(target, time(15, 30), _CN)),
            )
            for segment, start, end in segments:
                if start <= lower <= upper < end:
                    return f"{board}_PAF_{segment}_CANCEL", end
            deadline = datetime.combine(target, time(15, 30), _CN)
            if lower < deadline <= upper or lower == deadline or upper == deadline:
                raise PaperOrderCancellationError("FIXED_PRICE_15_30_EVENT_SEMANTICS_UNVERIFIED")
            if lower < datetime.combine(target, time(13, 0), _CN) and upper >= datetime.combine(target, time(11, 30), _CN):
                raise PaperOrderCancellationError("CLOCK_PHASE_UNCERTAIN")
            raise PaperOrderCancellationError("CANCELLATION_WINDOW_CLOSED")
        else:
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_PHASE_UNSUPPORTED")
        if start <= lower <= upper < end:
            return window_id, end
        if lower < end <= upper:
            raise PaperOrderCancellationError("CLOCK_PHASE_UNCERTAIN")
        raise PaperOrderCancellationError("CANCELLATION_WINDOW_CLOSED")

    def _request_from_state(
        self, *, state: dict[str, Any], command_key: str, order_id: str,
        action_kind: str, reading: ClockReading,
    ) -> tuple[PaperOrderCancellationRequest, str, datetime]:
        from aq_next.persistence.ledger import (
            _phase_v2_order,
            phase_continuous_source_capability,
        )

        self._assert_owner()
        order = state.get("orders", {}).get(order_id)
        if type(order) is not dict:
            raise PaperOrderCancellationError("ORDER_NOT_PENDING")
        terms_raw = order.get("terms")
        try:
            terms = OrderTerms(**terms_raw)
        except (TypeError, ValueError) as exc:
            raise PaperOrderCancellationError("ORDER_TERMS_INVALID") from exc
        if not _phase_v2_order(terms):
            raise PaperOrderCancellationError("PAPER_PHASE_CANCELLATION_NOT_REQUIRED")
        if order.get("state") not in {"ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED"}:
            raise PaperOrderCancellationError("ORDER_NOT_PENDING")
        if type(command_key) is not str or not command_key or action_kind not in {"CANCEL", "REPLACE_OLD"}:
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_REQUEST_INVALID")
        if state.get("origin") != "PAPER_DEFAULT" or state.get("account_type") == "PAPER_CREDIT":
            raise PaperOrderCancellationError("PAPER_DEFAULT_ACCOUNT_REQUIRED")
        remaining, fill_digest = self._fill_history(order)
        accepted = order.get("accepted_at")
        sequence = order.get("phase_accept_sequence")
        if type(accepted) is not str or type(sequence) is not int or sequence < 1:
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_ACCEPTANCE_INVALID")
        policy_raw = state.get("policy_bindings", {}).get(terms.policy_id)
        if type(policy_raw) is not str:
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_POLICY_INVALID")
        try:
            policy_manifest = json.loads(policy_raw)
            if canonical(policy_manifest) != policy_raw:
                raise ValueError
            policy_digest = hashlib.sha256(policy_raw.encode("utf-8")).hexdigest()
        except (TypeError, ValueError) as exc:
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_POLICY_INVALID") from exc
        if (
            order.get("execution_policy_digest") != policy_digest
            or terms.phase_manifest_digest is None
        ):
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_POLICY_BINDING_INVALID")
        phase_source = phase_continuous_source_capability(policy_manifest)
        if (
            phase_source is None
            or phase_source.get("phase_manifest_digest") != terms.phase_manifest_digest
        ):
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_POLICY_BINDING_INVALID")
        if type(reading) is not ClockReading:
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_CLOCK_UNTRUSTED")
        window_id, cancel_before = self._phase_cancel_window(terms, reading)
        lease = self._profile_lease
        config_digest = getattr(self._application, "_account_configuration_digest", None)
        if not _digest(config_digest):
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_PROFILE_BINDING_INVALID")
        lease_generation_digest = _sha([
            "AQN-PROFILE-LEASE-GENERATION/1", id(lease),
            list(lease._root_identity), id(lease._close_lease_nonce),
            lease._close_generation_sequence, lease._snapshot_generation,
        ])
        profile_binding_digest = _sha([
            "AQN-PAPER-PROFILE-BINDING/1", state.get("account_id"),
            config_digest, lease_generation_digest,
        ])
        clock_digest = _sha({
            "schema_id": "AQN-PAPER-TRUSTED-CLOCK-READING/1",
            "lower": reading.lower.isoformat(), "upper": reading.upper.isoformat(),
            "origin": reading.origin,
        })
        request = PaperOrderCancellationRequest(
            schema_id=PAPER_ORDER_CANCELLATION_SCHEMA_ID,
            action_kind=action_kind,
            account_id=state.get("account_id"),
            order_id=order_id,
            expected_ledger_version=state.get("version"),
            command_key_digest=hashlib.sha256(command_key.encode("utf-8")).hexdigest(),
            profile_binding_digest=profile_binding_digest,
            lease_generation_digest=lease_generation_digest,
            terms_digest=hashlib.sha256(canonical(terms_raw).encode("utf-8")).hexdigest(),
            execution_policy_digest=policy_digest,
            phase_manifest_digest=terms.phase_manifest_digest,
            accepted_at=accepted,
            phase_accept_sequence=sequence,
            remaining_quantity=remaining,
            confirmed_fill_history_digest=fill_digest,
            instrument_id=terms.instrument_id,
            target_date=terms.target_date,
            trusted_clock_reading_digest=clock_digest,
        )
        exchange = (
            "SSE" if canonical_instrument_identity(terms.instrument_id).split(".")[1] == "SH"
            else "SZSE"
        )
        context_digest = _sha({
            "schema_id": "AQN-PAPER-ORDER-CANCELLATION-CONTEXT/1",
            "request_digest": _sha(request.__dict__),
            "legal_window_id": window_id,
            "cancel_before": cancel_before.isoformat(),
            "clock_reading_digest": clock_digest,
            "phase_id": terms.phase_id,
            "exchange": exchange,
            "account_id": state.get("account_id"),
        })
        return request, context_digest, cancel_before

    def issue_paper_order_cancellation(
        self, *, command_key: str, order_id: str, expected_version: int,
        action_kind: str = "CANCEL",
    ) -> PaperOrderCancellationResolution:
        self._assert_owner()
        state = self._ledger.snapshot()
        if state.get("version") != expected_version:
            raise PaperOrderCancellationError("VERSION_CONFLICT")
        reading = self._ledger._read_clock(state)
        request, context_digest, cancel_before = self._request_from_state(
            state=state, command_key=command_key, order_id=order_id,
            action_kind=action_kind, reading=reading,
        )
        request_digest = _sha(request.__dict__)
        capability = object.__new__(QualifiedPaperOrderCancellationCapability)
        for name, value in {
            "request_digest": request_digest,
            "context_digest": context_digest,
            "_owner": self,
            "_application": self._application,
            "_resources": self._resources,
            "_profile_lease": self._profile_lease,
            "_runtime": self._runtime,
            "_ledger": self._ledger,
            "_request": request,
            "_reading": reading,
            "_legal_window_id": "BOUND_IN_CONTEXT_DIGEST",
            "_cancel_before": cancel_before,
            "_token": _FACTORY_TOKEN,
        }.items():
            object.__setattr__(capability, name, value)
        self._issued[id(capability)] = capability
        self._generation += 1
        return PaperOrderCancellationResolution(
            PAPER_ORDER_CANCELLATION_RESOLUTION_SCHEMA_ID, "QUALIFIED",
            request_digest, context_digest, capability, "PAPER_CANCEL_WINDOW_ALLOWED",
        )

    def revalidate_paper_order_cancellation(
        self, capability: QualifiedPaperOrderCancellationCapability,
        exact_request: PaperOrderCancellationRequest, exact_context_digest: str,
        *, state: dict[str, Any], command_key: str,
        current_state: dict[str, Any] | None = None,
    ) -> QualifiedPaperOrderCancellationCapability:
        if (
            type(capability) is not QualifiedPaperOrderCancellationCapability
            or capability._token is not _FACTORY_TOKEN
            or capability._owner is not self
            or capability._application is not self._application
            or capability._resources is not self._resources
            or capability._profile_lease is not self._profile_lease
            or capability._runtime is not self._runtime
            or capability._ledger is not self._ledger
            or self._issued.get(id(capability)) is not capability
            or id(capability) in self._revoked
            or exact_request is not capability._request
            or type(exact_context_digest) is not str
            or exact_context_digest != capability.context_digest
            or _sha(exact_request.__dict__) != capability.request_digest
            or exact_request.command_key_digest != hashlib.sha256(command_key.encode("utf-8")).hexdigest()
        ):
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_CAPABILITY_NOT_CURRENT")
        self._assert_owner()
        # Rebuild the exact order/version/fill binding using the issue-time
        # reading; then observe the current original Ledger clock in this CAS.
        rebuilt, _ctx, _deadline = self._request_from_state(
            state=state, command_key=command_key,
            order_id=exact_request.order_id,
            action_kind=exact_request.action_kind,
            reading=capability._reading,
        )
        if rebuilt != exact_request:
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_BINDING_MISMATCH")
        clock_state = state if current_state is None else current_state
        if type(clock_state) is not dict:
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_BINDING_MISMATCH")
        current = self._ledger._read_clock(clock_state)
        if (
            current.lower < capability._reading.lower
            or current.upper < capability._reading.upper
            or current.lower > current.upper
            or current.upper >= capability._cancel_before
            or current.lower.astimezone(_CN).date() != capability._reading.lower.astimezone(_CN).date()
        ):
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_CLOCK_WINDOW_CHANGED")
        window_id, deadline = self._phase_cancel_window(
            OrderTerms(**state["orders"][exact_request.order_id]["terms"]), current,
        )
        if deadline != capability._cancel_before:
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_WINDOW_CHANGED")
        return capability

    def revoke_paper_order_cancellation(
        self, capability: QualifiedPaperOrderCancellationCapability,
    ) -> None:
        if self._issued.get(id(capability)) is not capability:
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_CAPABILITY_NOT_ISSUED")
        self._revoked.add(id(capability))

    @staticmethod
    def receipt_projection(
        resolution: PaperOrderCancellationResolution,
    ) -> dict[str, str]:
        if (
            type(resolution) is not PaperOrderCancellationResolution
            or resolution.status != "QUALIFIED"
            or type(resolution.capability) is not QualifiedPaperOrderCancellationCapability
        ):
            raise PaperOrderCancellationError("PAPER_ORDER_CANCELLATION_NOT_QUALIFIED")
        return {
            "schema_id": PAPER_ORDER_CANCELLATION_RECEIPT_SCHEMA_ID,
            "request_digest": resolution.request_digest,
            "context_digest": resolution.context_digest,
        }


__all__ = [
    "PAPER_ORDER_CANCELLATION_SCHEMA_ID",
    "PAPER_ORDER_CANCELLATION_RESOLUTION_SCHEMA_ID",
    "PAPER_ORDER_CANCELLATION_RECEIPT_SCHEMA_ID",
    "PaperOrderCancellationError",
    "PaperOrderCancellationRequest",
    "PaperOrderCancellationResolution",
    "QualifiedPaperOrderCancellationCapability",
    "PaperOrderCancellationOwner",
]
