"""Role-observation bounds: the widened budget stays inside local deployments.

The product must let a pinned/configured *local* text model finish a 60-second
role under the user's own machine budget, while a remote route keeps the
historical 60-second ceiling and the 512-output-token bounded ceiling.
"""
from __future__ import annotations

from dataclasses import asdict

import pytest

from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.providers.team_model_config import default_team_model_config
from aq_next.research.observation import ObservationModelDispatcher, ResearchObservationError
from aq_next.research.team_capacity import build_config4_team_role_routes

_MAX_RESPONSE_BYTES = 2_000_000


class _Client:
    """Only the four attributes the bounds gate reads."""

    def __init__(
        self,
        *,
        max_input_bytes: int = 64_000,
        max_output_tokens: int = 512,
        max_response_bytes: int = _MAX_RESPONSE_BYTES,
        timeout_seconds: float = 60.0,
    ) -> None:
        self.max_input_bytes = max_input_bytes
        self.max_output_tokens = max_output_tokens
        self.max_response_bytes = max_response_bytes
        self.timeout_seconds = timeout_seconds


def _route(
    *,
    deployment: str | None,
    timeout_seconds: float,
    output_tokens: int = 512,
    max_input_bytes: int = 64_000,
    max_response_bytes: int = _MAX_RESPONSE_BYTES,
) -> dict:
    route = {
        "timeout_seconds": timeout_seconds,
        "capacity": {
            "output_tokens": output_tokens,
            "max_input_bytes": max_input_bytes,
            "max_response_bytes": max_response_bytes,
        },
    }
    if deployment is not None:
        route["deployment"] = deployment
    return route


def _bound(route, client, *, wire_length: int = 0) -> None:
    ObservationModelDispatcher._assert_observation_bounds(route, client, wire_length=wire_length)


@pytest.mark.parametrize("deployment", ["USER_CONFIGURED_REMOTE", None])
def test_remote_and_unknown_deployments_keep_the_sixty_second_ceiling(deployment):
    _bound(_route(deployment=deployment, timeout_seconds=60.0), _Client(timeout_seconds=60.0))
    for rejected in (60.000001, 61.0, 240.0):
        with pytest.raises(ResearchObservationError) as refusal:
            _bound(_route(deployment=deployment, timeout_seconds=rejected), _Client(timeout_seconds=rejected))
        assert refusal.value.code == "ROLE_OBSERVATION_BOUNDS_INVALID"


@pytest.mark.parametrize("deployment", ["USER_CONFIGURED_LOCAL", "PROJECT_PINNED_LOCAL"])
def test_local_deployments_admit_the_widened_role_budget(deployment):
    _bound(
        _route(deployment=deployment, timeout_seconds=240.0, output_tokens=1536),
        _Client(timeout_seconds=240.0, max_output_tokens=1536),
    )
    with pytest.raises(ResearchObservationError) as refusal:
        _bound(
            _route(deployment=deployment, timeout_seconds=240.000001, output_tokens=1536),
            _Client(timeout_seconds=240.000001, max_output_tokens=1536),
        )
    assert refusal.value.code == "ROLE_OBSERVATION_BOUNDS_INVALID"


def test_local_widening_never_raises_the_output_or_input_bounds():
    for output_tokens, max_input_bytes in ((2049, 64_000), (1536, 64_001)):
        with pytest.raises(ResearchObservationError) as refusal:
            _bound(
                _route(
                    deployment="USER_CONFIGURED_LOCAL",
                    timeout_seconds=240.0,
                    output_tokens=output_tokens,
                    max_input_bytes=max_input_bytes,
                ),
                _Client(
                    timeout_seconds=240.0,
                    max_output_tokens=output_tokens,
                    max_input_bytes=max_input_bytes,
                ),
            )
        assert refusal.value.code == "ROLE_OBSERVATION_BOUNDS_INVALID"


def test_client_timeout_must_match_the_route_even_when_local():
    with pytest.raises(ResearchObservationError) as refusal:
        _bound(
            _route(deployment="USER_CONFIGURED_LOCAL", timeout_seconds=240.0),
            _Client(timeout_seconds=60.0),
        )
    assert refusal.value.code == "ROLE_OBSERVATION_BOUNDS_INVALID"


def _config(deployment: str) -> LLMProviderConfig:
    remote = deployment == "USER_CONFIGURED_REMOTE"
    return LLMProviderConfig(
        provider_type="openai-compatible",
        base_url="https://api.example.com/v1" if remote else "http://127.0.0.1:18998/v1",
        quick_model="role-bounds-model",
        deep_model="role-bounds-model",
        timeout=240.0,
        max_retries=0,
        protocol="openai-chat-completions",
        deployment=deployment,
        api_key_ref="ROLE_BOUNDS_KEY_REF",
        max_output_tokens=1536,
        max_input_bytes=32_000,
        compatibility_profile="CONTROLLED_TEST",
    )


def test_local_role_routes_carry_the_raised_output_ceiling():
    rows = build_config4_team_role_routes(
        asdict(_config("USER_CONFIGURED_LOCAL")),
        default_team_model_config(),
        max_input_bytes=32_000,
        max_output_tokens=1536,
        timeout_seconds=240,
        unknown_observed_at="2026-12-01T00:00:00+00:00",
    )
    for row in rows:
        assert row["primary"]["deployment"] == "USER_CONFIGURED_LOCAL"
        assert row["primary"]["timeout_seconds"] == 240.0
        assert row["primary"]["capacity"]["output_tokens"] == 1536


def test_remote_role_routes_keep_the_512_output_ceiling():
    rows = build_config4_team_role_routes(
        asdict(_config("USER_CONFIGURED_REMOTE")),
        default_team_model_config(),
        max_input_bytes=32_000,
        max_output_tokens=1536,
        timeout_seconds=240,
        unknown_observed_at="2026-12-01T00:00:00+00:00",
    )
    for row in rows:
        assert row["primary"]["deployment"] == "USER_CONFIGURED_REMOTE"
        assert row["primary"]["capacity"]["output_tokens"] == 512
