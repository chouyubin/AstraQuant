from __future__ import annotations

from dataclasses import dataclass

import pytest

from aq_next.paper_runtime_resources import PaperRuntimeResourceError, _verify_model_inference


@dataclass(frozen=True)
class _Completion:
    content: str = "READY"


class _IdempotentProbeClient:
    """Model the budget client's durable request-id cache at the probe seam."""

    def __init__(self, *, failing: bool) -> None:
        self.failing = failing
        self.transport_calls: list[str] = []
        self.attempts: list[str] = []
        self._cached: dict[str, _Completion | Exception] = {}

    def complete(self, request_id, messages):
        del messages
        self.attempts.append(request_id)
        outcome = self._cached.get(request_id)
        if outcome is None:
            self.transport_calls.append(request_id)
            outcome = RuntimeError("provider unavailable") if self.failing else _Completion()
            self._cached[request_id] = outcome
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def test_failed_readiness_probe_does_not_poison_the_next_start_attempt() -> None:
    client = _IdempotentProbeClient(failing=True)

    with pytest.raises(PaperRuntimeResourceError):
        _verify_model_inference(client, "TEST_PROVIDER")
    client.failing = False
    _verify_model_inference(client, "TEST_PROVIDER")

    assert len(client.transport_calls) == 2
    assert len(set(client.attempts)) == 2
    assert all(value.startswith("model-readiness-probe:TEST_PROVIDER:") for value in client.attempts)


def test_successful_readiness_probe_does_not_mask_the_next_start_failure() -> None:
    client = _IdempotentProbeClient(failing=False)

    _verify_model_inference(client, "TEST_PROVIDER")
    client.failing = True
    with pytest.raises(PaperRuntimeResourceError):
        _verify_model_inference(client, "TEST_PROVIDER")

    assert len(client.transport_calls) == 2
    assert len(set(client.attempts)) == 2

