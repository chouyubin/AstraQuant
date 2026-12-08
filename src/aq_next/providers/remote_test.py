"""Explicit, bounded remote model capability for integration tests.

This module deliberately refuses to infer a model id, API protocol, reasoning
field, or spend limit.  The service's public pages identify a third-party
gateway, but do not publish the account-specific GPT-5.6 Luna route.  Those
non-secret values therefore have to come from the local test configuration;
the credential is read only from ``AQN_TEST_LLM_API_KEY``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
import os
from typing import Any
from urllib.parse import urlparse

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetStore,
    BudgetedModelClient,
    EvidenceOrigin,
    ModelLocation,
    ModelServiceEvidence,
)
from aq_next.providers.openai_compatible import LLMProviderConfig


REMOTE_PROVIDER_ID = "kekeshop_remote_test"
REMOTE_SERVICE_ORIGIN = "https://kekeshop.top"
REMOTE_BUDGET_UNIT = "REMOTE_TEST_BUDGET_UNITS"
TARGET_MODEL_LABEL = "GPT-5.6 Luna"
REQUESTED_REASONING_EFFORT = "high"


class RemoteTestProviderError(RuntimeError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code


def _required(name: str) -> str:
    value = os.environ.get(name, "")
    if not value.strip():
        raise RemoteTestProviderError("REMOTE_CONFIGURATION_MISSING", name)
    return value.strip()


def _positive_decimal(name: str) -> Decimal:
    raw = _required(name)
    try:
        value = Decimal(raw)
    except InvalidOperation as exc:
        raise RemoteTestProviderError("REMOTE_BUDGET_INVALID", name) from exc
    if not value.is_finite() or value <= 0:
        raise RemoteTestProviderError("REMOTE_BUDGET_INVALID", name)
    return value


def _positive_int(name: str) -> int:
    raw = _required(name)
    try:
        value = int(raw)
    except ValueError as exc:
        raise RemoteTestProviderError("REMOTE_BUDGET_INVALID", name) from exc
    if value < 1:
        raise RemoteTestProviderError("REMOTE_BUDGET_INVALID", name)
    return value


@dataclass(frozen=True)
class RemoteTestContract:
    """Non-secret contract for one account-isolated remote test capability."""

    base_url: str
    model_id: str
    protocol: str
    reasoning_effort: str
    api_key: str = field(repr=False)
    total_budget_units: Decimal
    max_request_units: Decimal
    max_calls: int
    max_output_tokens: int
    max_input_bytes: int = 64_000
    api_key_ref: str = "AQN_TEST_LLM_API_KEY"
    target_model_label: str = TARGET_MODEL_LABEL

    def __post_init__(self) -> None:
        parsed = urlparse(self.base_url.rstrip("/"))
        if parsed.scheme != "https" or parsed.hostname != "kekeshop.top":
            raise RemoteTestProviderError("REMOTE_ENDPOINT_NOT_ALLOWED", "base_url must be HTTPS kekeshop.top")
        if parsed.username or parsed.password or parsed.query or parsed.fragment:
            raise RemoteTestProviderError("REMOTE_ENDPOINT_INVALID", "base_url contains forbidden URL data")
        if not self.model_id or self.model_id == TARGET_MODEL_LABEL:
            raise RemoteTestProviderError(
                "REMOTE_MODEL_ID_UNVERIFIED",
                "set the exact model id advertised for the target account; the display label is not an id",
            )
        if self.protocol != "openai-chat-completions":
            raise RemoteTestProviderError(
                "REMOTE_PROTOCOL_UNSUPPORTED",
                "only an explicitly verified OpenAI Chat Completions contract is currently implemented",
            )
        if self.reasoning_effort != REQUESTED_REASONING_EFFORT:
            raise RemoteTestProviderError(
                "REMOTE_REASONING_EFFORT_MISMATCH",
                "the integration test is fixed to the requested high reasoning effort",
            )
        if not self.api_key:
            raise RemoteTestProviderError("REMOTE_CREDENTIAL_MISSING", self.api_key_ref)

    @classmethod
    def from_environment(cls) -> "RemoteTestContract":
        """Load only a local credential and explicit, non-secret test settings."""
        key = _required("AQN_TEST_LLM_API_KEY")
        base_url = _required("AQN_TEST_LLM_BASE_URL")
        model_id = _required("AQN_TEST_LLM_MODEL_ID")
        protocol = _required("AQN_TEST_LLM_PROTOCOL")
        effort = _required("AQN_TEST_LLM_REASONING_EFFORT")
        return cls(
            base_url=base_url,
            model_id=model_id,
            protocol=protocol,
            reasoning_effort=effort,
            api_key=key,
            total_budget_units=_positive_decimal("AQN_TEST_LLM_BUDGET_UNITS"),
            max_request_units=_positive_decimal("AQN_TEST_LLM_MAX_REQUEST_UNITS"),
            max_calls=_positive_int("AQN_TEST_LLM_MAX_CALLS"),
            max_output_tokens=_positive_int("AQN_TEST_LLM_MAX_OUTPUT_TOKENS"),
            max_input_bytes=_positive_int("AQN_TEST_LLM_MAX_INPUT_BYTES")
            if os.environ.get("AQN_TEST_LLM_MAX_INPUT_BYTES")
            else 64_000,
        )

    def public_status(self) -> dict[str, Any]:
        """Return a safe status view; never return the key or request headers."""
        return {
            "provider_id": REMOTE_PROVIDER_ID,
            "service_origin": REMOTE_SERVICE_ORIGIN,
            "base_url": self.base_url,
            "target_model_label": self.target_model_label,
            "actual_model_id": self.model_id,
            "protocol": self.protocol,
            "requested_reasoning_effort": self.reasoning_effort,
            "api_key_ref": self.api_key_ref,
            "api_key_set": bool(self.api_key),
            "budget_currency": REMOTE_BUDGET_UNIT,
            "total_budget_units": str(self.total_budget_units),
            "max_request_units": str(self.max_request_units),
            "max_calls": self.max_calls,
            "max_output_tokens": self.max_output_tokens,
            "max_input_bytes": self.max_input_bytes,
            "model_execution": "REMOTE_API",
            "verified": False,
        }

    def client(
        self,
        profile_dir: str,
        *,
        profile_lease: ProfileLease,
        account_id: str,
        grant_id: str,
        grant_version: int = 1,
    ) -> BudgetedModelClient:
        """Create one bounded client after an explicit task budget was configured."""
        from pathlib import Path

        store = BudgetStore(
            Path(profile_dir) / "remote-test-model-budget.sqlite3",
            profile_lease=profile_lease,
        )
        store.register_grant(
            BudgetGrant(
                grant_id=grant_id,
                grant_version=grant_version,
                account_id=account_id,
                kind=BudgetKind.MODEL,
                currency=REMOTE_BUDGET_UNIT,
                total_limit=self.total_budget_units,
                max_request_cost=self.max_request_units,
                max_calls=self.max_calls,
                max_output_tokens=self.max_output_tokens,
                max_input_bytes=self.max_input_bytes,
            )
        )
        config = LLMProviderConfig(
            provider_type="openai-compatible",
            base_url=self.base_url,
            quick_model=self.model_id,
            deep_model=self.model_id,
            timeout=30.0,
            max_retries=0,
        )
        return BudgetedModelClient(
            store=store,
            grant_id=grant_id,
            provider_config=config,
            api_key=self.api_key,
            evidence=ModelServiceEvidence(
                EvidenceOrigin.REMOTE_TEST_SERVICE,
                ModelLocation.REMOTE,
                REMOTE_PROVIDER_ID,
            ),
            request_worst_cost=self.max_request_units,
            max_output_tokens=self.max_output_tokens,
            timeout_seconds=30.0,
            request_options={"reasoning_effort": self.reasoning_effort},
        )


def remote_test_configuration_status() -> dict[str, Any]:
    """Report whether the remote path is configured without exposing secrets."""
    try:
        return {"status": "CONFIGURED", **RemoteTestContract.from_environment().public_status()}
    except RemoteTestProviderError as exc:
        return {
            "status": "NOT_CONFIGURED",
            "code": exc.code,
            "detail": str(exc).split(": ", 1)[-1],
            "provider_id": REMOTE_PROVIDER_ID,
            "service_origin": REMOTE_SERVICE_ORIGIN,
            "target_model_label": TARGET_MODEL_LABEL,
            "api_key_ref": "AQN_TEST_LLM_API_KEY",
            "model_execution": "REMOTE_API",
            "verified": False,
        }


__all__ = [
    "REMOTE_BUDGET_UNIT",
    "REMOTE_PROVIDER_ID",
    "REMOTE_SERVICE_ORIGIN",
    "REQUESTED_REASONING_EFFORT",
    "RemoteTestContract",
    "RemoteTestProviderError",
    "remote_test_configuration_status",
]
