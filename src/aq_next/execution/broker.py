from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol


@dataclass(frozen=True)
class BrokerCapabilityProfile:
    broker_enabled: bool = False
    live_enabled: bool = False
    real_submit_authorized: bool = False


@dataclass(frozen=True)
class AdapterManifest:
    adapter_id: str = "LOCKED_BROKER_ADAPTER"
    version: str = "phase1"
    certification_status: str = "NOT_CERTIFIED"


@dataclass(frozen=True)
class AdapterCertificationRecord:
    status: str = "NOT_CERTIFIED"
    certified_by: str = ""
    certified_at: str = ""
    evidence_ref: str = ""


@dataclass(frozen=True)
class AccountBinding:
    account_id: str = "paper-default"
    broker_account_id: str = ""
    mode: str = "PAPER"


@dataclass(frozen=True)
class ExecutionAuthorization:
    authorized: bool = False
    reason: str = "BROKER_LOCKED"


@dataclass(frozen=True)
class BrokerSubmissionAck:
    status: str = "BROKER_LOCKED"
    external_call_count: int = 0
    broker_order_id: str = ""


@dataclass(frozen=True)
class BrokerOrderState:
    status: str = "BROKER_LOCKED"
    broker_order_id: str = ""


@dataclass(frozen=True)
class BrokerFillState:
    status: str = "BROKER_LOCKED"
    broker_fill_id: str = ""


@dataclass(frozen=True)
class ReconciliationResult:
    status: str = "BROKER_LOCKED"
    external_call_count: int = 0
    differences: tuple[str, ...] = ()


class BrokerAdapter(Protocol):
    profile: BrokerCapabilityProfile

    def submit(self, request: Any) -> dict[str, Any]: ...

    def cancel(self, order_id: str) -> dict[str, Any]: ...


class LockedBrokerAdapter:
    profile = BrokerCapabilityProfile()
    manifest = AdapterManifest()
    certification = AdapterCertificationRecord()
    authorization = ExecutionAuthorization()

    def submit(self, *_args, **_kwargs):
        return {"status": "BROKER_LOCKED", "external_call_count": 0}

    def cancel(self, *_args, **_kwargs):
        return {"status": "BROKER_LOCKED", "external_call_count": 0}
