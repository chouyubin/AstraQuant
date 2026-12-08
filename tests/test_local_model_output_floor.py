"""A local deployment keeps a complete-answer output budget.

The 512 token envelope is a remote-shaped default: on a loopback deployment it
cut the market analyst answer at ``analysis-source:…`` before the JSON contract
was complete (``LIMITED_ANALYSIS_OUTPUT_INVALID``), even though the answer
already carried the real open/high/low/close series.  The floor therefore lives
where saved settings are normalized, so the usage grant, the role route and the
client all carry the same effective number and a saved ``max_output_tokens: 512``
cannot truncate every role response.
"""
from dataclasses import asdict

from aq_next.providers.openai_compatible import (
    LOCAL_DEPLOYMENT_IDS,
    LOCAL_OUTPUT_TOKEN_CEILING,
    LOCAL_OUTPUT_TOKEN_FLOOR,
    LLMProviderConfig,
    effective_output_tokens,
)
from aq_next.providers.settings import LLMSettingsStore
from aq_next.providers.team_model_config import default_team_model_config
from aq_next.research import team_capacity
from aq_next.research.team_capacity import build_config4_team_role_routes


def _raw(**overrides):
    return {
        "provider_type": "openai-compatible",
        "base_url": "http://127.0.0.1:18998/v1",
        "quick_model": "qwen3-4b-local",
        "deep_model": "qwen3-4b-local",
        "timeout": 240.0,
        "max_retries": 0,
        "protocol": "openai-chat-completions",
        "deployment": "USER_CONFIGURED_LOCAL",
        "max_output_tokens": 512,
        **overrides,
    }


def _routes(**overrides):
    config = LLMSettingsStore._config(_raw(**overrides))
    rows = build_config4_team_role_routes(
        {**asdict(config), "max_input_bytes": config.max_input_bytes},
        default_team_model_config(),
        max_input_bytes=64_000,
        max_output_tokens=config.max_output_tokens,
        timeout_seconds=240,
    )
    return config, rows


def test_the_floor_only_applies_to_a_local_deployment():
    assert LOCAL_OUTPUT_TOKEN_FLOOR == 1_536
    assert LOCAL_DEPLOYMENT_IDS == frozenset({"USER_CONFIGURED_LOCAL"})

    # Explicit 512 on a local deployment: raised, because one structured answer
    # does not fit the remote-shaped envelope.
    assert effective_output_tokens(512, "USER_CONFIGURED_LOCAL") == 1_536
    # An operator who already saved a wider budget keeps it.
    assert effective_output_tokens(4096, "USER_CONFIGURED_LOCAL") == 4096
    # Remote deployments keep exactly what the operator pays for.
    assert effective_output_tokens(512, "USER_CONFIGURED_REMOTE") == 512
    assert effective_output_tokens(512, "TEST_REMOTE") == 512
    # MANAGED_LOCAL is outside the local department set that owns the ceiling,
    # so its saved budget is returned unchanged instead of crossing the ceiling.
    assert effective_output_tokens(512, "MANAGED_LOCAL") == 512
    # A budget at or above the floor, and the degenerate zero case, are verbatim.
    assert effective_output_tokens(1_536, "USER_CONFIGURED_LOCAL") == 1_536
    assert effective_output_tokens(0, "USER_CONFIGURED_LOCAL") == 0


def test_saved_local_settings_normalize_to_the_floor_and_remote_stays():
    local = LLMSettingsStore._config(_raw(max_output_tokens=512))
    assert local.max_output_tokens == 1_536
    assert asdict(local)["max_output_tokens"] == 1_536

    wider = LLMSettingsStore._config(_raw(max_output_tokens=4096))
    assert wider.max_output_tokens == 4096

    remote = LLMSettingsStore._config(_raw(
        deployment="USER_CONFIGURED_REMOTE", base_url="https://api.example.com/v1",
        max_output_tokens=512))
    assert remote.max_output_tokens == 512


def test_local_route_carries_the_floor_while_remote_route_keeps_512():
    assert team_capacity._LOCAL_OUTPUT_TOKENS == LOCAL_OUTPUT_TOKEN_FLOOR

    # Explicit 512 + local deployment -> the route really carries 1536.
    local, local_routes = _routes(max_output_tokens=512)
    assert local.max_output_tokens == 1_536
    assert local_routes[0]["primary"]["capacity"]["output_tokens"] == 1_536
    assert local_routes[0]["primary"]["capacity"]["admission_mode"] == "BOUNDED"

    # A wider saved budget is not eroded by the floor: 2 048 is the widest a
    # bounded role route may carry (``aq_next.research.observation`` bound), and
    # 4 096 lands on that bound rather than back at 512.
    widest, widest_routes = _routes(max_output_tokens=2048)
    assert widest.max_output_tokens == 2_048
    assert widest_routes[0]["primary"]["capacity"]["output_tokens"] == 2_048
    over, over_routes = _routes(max_output_tokens=4096)
    assert over.max_output_tokens == 4_096
    assert over_routes[0]["primary"]["capacity"]["output_tokens"] == (
        LOCAL_OUTPUT_TOKEN_CEILING
    ) == 2_048

    # Remote 512 -> unchanged.
    _remote, remote_routes = _routes(
        deployment="USER_CONFIGURED_REMOTE", base_url="https://api.example.com/v1",
        max_output_tokens=512)
    assert remote_routes[0]["primary"]["capacity"]["output_tokens"] == 512


def test_config_default_still_documents_the_remote_shaped_budget():
    """The dataclass default stays 512; normalization raises a local deployment."""
    assert LLMProviderConfig().max_output_tokens == 512
    assert effective_output_tokens(LLMProviderConfig().max_output_tokens, "OFFLINE") == 512
