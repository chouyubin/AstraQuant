from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timezone
from decimal import Decimal
import json

import pytest

from aq_next.contracts import digest
from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetStore,
    ConsumptionPolicy,
)
from aq_next.providers.configured_model import (
    _role_client_credential_binding_code,
    load_configured_model,
    public_connection_digest,
)
from aq_next.providers.model_fallback_discovery import (
    ModelFallbackDiscovery,
    ModelFallbackDiscoveryError,
    create_discovered_role_usage_client,
    route_service_digest,
)
from aq_next.providers.model_directory import list_configured_route_model_directory
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.providers.settings import LLMSettingsStore
from aq_next.providers.team_model_config import (
    MODEL_ROLE_IDS,
    default_team_model_config,
    normalize_team_model_config,
)
from aq_next.research.team_binding import build_team_binding
from test_team_role_router import (
    _FailingOpener,
    _MESSAGES,
    _Opener,
    _RESPONSE_FORMAT,
    _binding,
    _create_request,
    _make_router,
    _route as _fixture_route,
)


_NOW = datetime(2026, 10, 19, 3, 0, tzinfo=timezone.utc)


def _route(
    model_id: str = "primary-model", *, endpoint: str = "https://models.example.test/v1",
    provider_id: str = "USER_CONFIGURED_OPENAI_COMPATIBLE",
):
    return {
        "provider_id": provider_id,
        "public_connection_digest": public_connection_digest(
            provider_id=provider_id,
            endpoint=endpoint,
            protocol="openai-chat-completions",
            deployment="USER_CONFIGURED_REMOTE",
            credential_ref="controlled-configured-key",
        ),
        "endpoint_identity": endpoint,
        "protocol": "openai-chat-completions",
        "deployment": "USER_CONFIGURED_REMOTE",
        "credential_ref": "controlled-configured-key",
        "requested_model_id": model_id,
        "request_options": {},
        "capacity": {
            "context_tokens": 8192,
            "output_tokens": 64,
            "max_input_bytes": 64_000,
            "max_response_bytes": 65_536,
            "capacity_basis": {
                "kind": "CONSERVATIVE_UNKNOWN",
                "source_ref": "model-capacity-not-verified",
                "observed_at": _NOW.isoformat(),
            },
            "token_count_method": {
                "method_id": "TOKEN_COUNT_NOT_ESTIMATED",
                "source_ref": "no-local-tokenizer-using-request-byte-and-output-bounds",
            },
            "admission_mode": "BOUNDED",
        },
        "timeout_seconds": 10,
        "concurrency_limit": 1,
    }


def _role_routes(primary=None, fallback_rows=None):
    primary = _route() if primary is None else primary
    fallback_rows = [] if fallback_rows is None else fallback_rows
    return [
        {"role_id": role_id, "primary": dict(primary), "fallbacks": [dict(r) for r in fallback_rows]}
        for role_id in MODEL_ROLE_IDS
    ]


def _discovery(loader, *, clock=None, **kwargs):
    route = _route()
    return ModelFallbackDiscovery(
        loader,
        monotonic_clock=(clock or (lambda: 0.0)),
        utc_clock=lambda: _NOW,
        **kwargs,
    ), route, {digest(route): object()}


def test_auto_discovery_accepts_high_and_unknown_prices_and_deduplicates_service():
    calls = []

    def loader(_capability, *, timeout_seconds):
        calls.append(timeout_seconds)
        return {
            "status": "MODELS_LISTED",
            "model_details": [
                {"id": "high-price", "pricing": {"currency": "USD", "per_million": 900}},
                {"id": "unknown-price", "pricing": None},
                {"id": "primary-model", "pricing": None},
            ],
        }

    discovery, route, capabilities = _discovery(loader)
    result = discovery.discover(
        account_id="acct-1",
        configuration_digest="config-1",
        role_routes=_role_routes(route),
        route_capabilities=capabilities,
    )

    assert calls == [8.0]
    assert result.service_count == 1
    assert result.candidate_count == 10  # two new models for each of five roles
    market = result.routes_by_role["market_analyst"]
    assert [row["requested_model_id"] for row in market] == ["high-price", "unknown-price"]
    assert market[0]["selection_evidence"]["price_status"] == "PROVIDER_REPORTED"
    assert market[0]["selection_evidence"]["price_per_million_usd"] == 900.0
    assert market[1]["selection_evidence"]["price_status"] == "UNKNOWN"
    assert market[1]["selection_evidence"]["price_per_million_usd"] is None
    assert all(route_service_digest(row) == route_service_digest(route) for row in market)


def test_restricted_mode_requires_allowlist_and_rejects_unknown_or_over_cap_prices():
    def loader(_capability, *, timeout_seconds):
        return {
            "status": "MODELS_LISTED",
            "model_details": [
                {"id": "provider-cheap", "pricing": {"currency": "USD", "per_million": 1.5}},
                {"id": "provider-expensive", "pricing": {"currency": "USD", "per_million": 12}},
                {"id": "provider-unknown", "pricing": None},
                {"id": "manual-cheap", "pricing": None},
                {"id": "manual-expensive", "pricing": None},
                {"id": "not-allowlisted", "pricing": {"currency": "USD", "per_million": 0}},
            ],
        }

    discovery, route, capabilities = _discovery(loader)
    service = route_service_digest(route)
    result = discovery.discover(
        account_id="acct-1",
        configuration_digest="config-1",
        role_routes=_role_routes(route),
        route_capabilities=capabilities,
        policy={
            "mode": "RESTRICTED",
            "allowed_models": [
                "provider-cheap", "provider-expensive", "provider-unknown",
                "manual-cheap", "manual-expensive",
            ],
            "max_price_per_million_usd": 10,
        },
        manual_prices={(service, "manual-cheap"): 2, (service, "manual-expensive"): 11},
    )

    market = result.routes_by_role["market_analyst"]
    assert [row["requested_model_id"] for row in market] == ["manual-cheap", "provider-cheap"]
    assert [row["selection_evidence"]["price_status"] for row in market] == [
        "MANUAL_ESTIMATE", "PROVIDER_REPORTED",
    ]
    assert all(row["selection_evidence"]["price_per_million_usd"] <= 10 for row in market)


def test_legacy_settings_shape_stays_unchanged_until_fallback_policy_is_saved():
    legacy = default_team_model_config()
    assert "fallback_policy" not in normalize_team_model_config(legacy)

    legacy["roles"][0]["override"] = {"manual_price_per_million_usd": 4.25}
    legacy["fallback_policy"] = {
        "mode": "RESTRICTED",
        "allowed_models": ["model-a"],
        "max_price_per_million_usd": 5,
    }
    saved = normalize_team_model_config(legacy)
    assert saved["fallback_policy"] == legacy["fallback_policy"]
    assert saved["roles"][0]["override"]["manual_price_per_million_usd"] == 4.25


def test_discovery_cache_is_bounded_and_scoped_to_account_and_configuration():
    calls = []

    def loader(_capability, *, timeout_seconds):
        calls.append(timeout_seconds)
        raise RuntimeError("controlled directory failure")

    tick = [0.0]
    discovery, route, capabilities = _discovery(loader, clock=lambda: tick[0])
    common = {
        "role_routes": _role_routes(route),
        "route_capabilities": capabilities,
    }

    first = discovery.discover(account_id="acct-1", configuration_digest="config-1", **common)
    tick[0] = 5.0
    cached = discovery.discover(account_id="acct-1", configuration_digest="config-1", **common)
    other_config = discovery.discover(account_id="acct-1", configuration_digest="config-2", **common)
    other_account = discovery.discover(account_id="acct-2", configuration_digest="config-1", **common)
    tick[0] = 21.0
    expired = discovery.discover(account_id="acct-1", configuration_digest="config-1", **common)

    assert len(calls) == 4
    assert first.status == cached.status == other_config.status == other_account.status == "UNAVAILABLE"
    assert first.reason == "MODEL_DIRECTORY_UNAVAILABLE"
    assert cached.service_count == 1
    assert expired.service_count == 1


def test_discovered_client_reuses_configured_credential_and_model_usage_grant(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    import aq_next.providers.budgeted as budgeted_module
    import aq_next.providers.openai_compatible as openai_compatible_module
    import aq_next.providers.secret_store as secret_store

    marker = b"CONTROLLED-FALLBACK-TEST-ENVELOPE\0"

    def controlled_crypt(raw: bytes, *, decrypt: bool) -> bytes:
        if decrypt:
            if not raw.startswith(marker):
                raise ValueError("controlled fallback envelope mismatch")
            return raw[len(marker):]
        return marker + raw

    class Response:
        def __init__(self, body, url):
            self.raw = json.dumps(body).encode("utf-8")
            self.url = url

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self, limit=-1):
            return self.raw if limit < 0 else self.raw[:limit]

        def geturl(self):
            return self.url

    calls = []
    directory_calls = []

    def controlled_transport(request, *, timeout):
        if request.get_method() == "GET":
            directory_calls.append((request.full_url, timeout))
            return Response({
                "data": [{"id": "directory-model", "context_window": 4096}],
            }, request.full_url)
        body = json.loads(request.data)
        calls.append((body["model"], timeout))
        return Response({
            "model": "backend:discovered-model",
            "choices": [{"message": {"content": "{}"}}],
            "usage": {"prompt_tokens": 7, "completion_tokens": 3},
        }, request.full_url)

    monkeypatch.setattr(secret_store, "_crypt", controlled_crypt)
    monkeypatch.setattr(budgeted_module, "_default_opener", controlled_transport)
    monkeypatch.setattr(openai_compatible_module, "_DEFAULT_OPENER", controlled_transport)
    profile = tmp_path / "fallback-credential-profile"
    lease = isolated_profile_lease_factory(profile)
    config = LLMProviderConfig(
        provider_type="openai-compatible",
        base_url="https://models.example.test/v1",
        quick_model="primary-model",
        deep_model="primary-model",
        protocol="openai-chat-completions",
        deployment="USER_CONFIGURED_REMOTE",
        api_key_ref="controlled-configured-key",
        timeout=10,
        max_retries=0,
        max_output_tokens=32,
        max_input_bytes=4096,
        enabled=True,
    )
    try:
        settings = LLMSettingsStore(profile, profile_lease=lease)
        settings.save({**asdict(config), "api_key": "CONTROLLED-TEST-KEY"})
        capability = load_configured_model(
            profile, expected_model=config.deep_model, profile_lease=lease,
        )
        directory = list_configured_route_model_directory(
            capability, timeout_seconds=7.5,
        )
        assert directory["models"] == ["directory-model"]
        assert directory["model_details"][0]["context_window"] == 4096
        assert directory["model_details"][0]["pricing"] is None
        assert "CONTROLLED-TEST-KEY" not in json.dumps(directory)
        assert len(directory_calls) == 1
        assert directory_calls[0][1] <= 7.5
        route = {
            "provider_id": capability.provider_id,
            "public_connection_digest": public_connection_digest(
                provider_id=capability.provider_id,
                endpoint=config.base_url.rstrip("/"),
                protocol=config.protocol,
                deployment=config.deployment,
                credential_ref=config.api_key_ref,
            ),
            "endpoint_identity": config.base_url.rstrip("/"),
            "protocol": config.protocol,
            "deployment": config.deployment,
            "credential_ref": config.api_key_ref,
            "requested_model_id": "primary-model",
            "request_options": {},
            "capacity": {
                "context_tokens": 8192,
                "output_tokens": 32,
                "max_input_bytes": 4096,
                "max_response_bytes": 65_536,
                "capacity_basis": {
                    "kind": "CONSERVATIVE_UNKNOWN",
                    "source_ref": "model-capacity-not-verified",
                    "observed_at": _NOW.isoformat(),
                },
                "token_count_method": {
                    "method_id": "TOKEN_COUNT_NOT_ESTIMATED",
                    "source_ref": "no-local-tokenizer-using-request-byte-and-output-bounds",
                },
            },
            "timeout_seconds": 10,
            "concurrency_limit": 1,
        }
        routes = [
            {"role_id": role_id, "primary": route, "fallbacks": []}
            for role_id in MODEL_ROLE_IDS
        ]
        source_config = {"team_role_routes": routes}
        store = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
        store.register_grant(BudgetGrant(
            "fallback-model@1", 1, "fallback-account", BudgetKind.MODEL,
            "USER_MODEL_CALL_UNITS", Decimal("5"), Decimal("1"), 5, 32, 4096,
            ConsumptionPolicy.LIMITED,
        ))
        store.ensure_model_usage_grant(
            "fallback-model@1", 1, "fallback-account",
            source_config=source_config,
            max_output_tokens=32,
            max_input_bytes=4096,
        )
        capability.create_role_usage_client(
            route,
            store=store,
            grant_id="fallback-model@1",
            grant_version=1,
            account_id="fallback-account",
            usage_profile_lease=lease,
            usage_policy_source_config=source_config,
        )
        candidate = ModelFallbackDiscovery(
            lambda _cap, **_kwargs: {
                "status": "MODELS_LISTED",
                "model_details": [{"id": "discovered-model"}],
            },
            utc_clock=lambda: _NOW,
        ).discover(
            account_id="fallback-account",
            configuration_digest="f" * 64,
            role_routes=routes,
            route_capabilities={digest(route): capability},
        ).routes_by_role["market_analyst"][0]

        client = create_discovered_role_usage_client(
            capability,
            candidate,
            store=store,
            grant_id="fallback-model@1",
            grant_version=1,
            account_id="fallback-account",
            usage_profile_lease=lease,
            usage_policy_source_config=source_config,
        )
        messages = [{"role": "user", "content": "controlled request"}]
        prepared = client.prepare_request(messages)
        receipt = client.complete_with_metadata(
            "discovered-model-usage-receipt",
            messages,
            expected_body_digest=prepared.body_digest,
        ).receipt

        assert client.model_id == "discovered-model"
        assert client.usage_grant_identity == (
            "fallback-model@1", 1, "fallback-account", BudgetKind.MODEL,
        )
        assert _role_client_credential_binding_code(client, profile_lease=lease) is None
        assert calls and calls[0][0] == "discovered-model"
        assert receipt.output_tokens == 3
        assert store.state("fallback-model@1").used_calls == 1

        settings.save({**asdict(config), "api_key": "CONTROLLED-REPLACEMENT-KEY"})
        with pytest.raises(ModelFallbackDiscoveryError) as stale_credential:
            create_discovered_role_usage_client(
                capability,
                candidate,
                store=store,
                grant_id="fallback-model@1",
                grant_version=1,
                account_id="fallback-account",
                usage_profile_lease=lease,
                usage_policy_source_config=source_config,
            )
        assert stale_credential.value.code == "PAPER_MODEL_FALLBACK_OWNER_NOT_READY"
        assert len(calls) == 1
    finally:
        lease.close()


def test_total_timeout_budget_is_shared_across_at_most_two_services():
    first = _route(endpoint="https://first.example.test/v1")
    second = _route(endpoint="https://second.example.test/v1", provider_id="USER_CONFIGURED_OPENAI_COMPATIBLE")
    third = _route(endpoint="https://third.example.test/v1", provider_id="USER_CONFIGURED_OPENAI_COMPATIBLE")
    ticks = [0.0]
    timeouts = []

    def loader(_capability, *, timeout_seconds):
        timeouts.append(timeout_seconds)
        ticks[0] += 7.0
        return {"status": "MODELS_NOT_EXPOSED", "model_details": []}

    discovery = ModelFallbackDiscovery(
        loader,
        monotonic_clock=lambda: ticks[0],
        utc_clock=lambda: _NOW,
    )
    routes = _role_routes(first)
    routes[1]["primary"] = dict(second)
    routes[2]["primary"] = dict(third)
    result = discovery.discover(
        account_id="acct-1",
        configuration_digest="config-1",
        role_routes=routes,
        route_capabilities={digest(route): object() for route in (first, second, third)},
    )

    assert timeouts == [8.0, 1.0]
    assert result.service_count == 2
    assert result.candidate_count == 0


def test_discovered_fallback_runs_after_primary_and_user_configured_fallback(tmp_path, *, isolated_profile_lease_factory):
    base = _binding(fallback=False)
    primary = base["roles"][0]["primary"]
    loader = lambda _capability, *, timeout_seconds: {
        "status": "MODELS_LISTED",
        "model_details": [{"id": "discovered-model", "context_window": 4096}],
    }
    discovery = ModelFallbackDiscovery(loader, utc_clock=lambda: _NOW)
    discovered = discovery.discover(
        account_id="acct-1",
        configuration_digest="config-1",
        role_routes=_role_routes(primary),
        route_capabilities={digest(primary): object()},
    ).routes_by_role["market_analyst"][0]
    discovered["capacity"].pop("admission_mode", None)

    configured = _fixture_route(
        "user-configured-fallback", endpoint="http://127.0.0.1:9912/v1",
        provider="fake-configured-fallback",
    )
    binding_payload = {key: value for key, value in base.items() if key != "binding_hash"}
    binding_payload["roles"][0]["fallbacks"] = [configured, discovered]
    binding = build_team_binding(binding_payload)
    primary_digest = digest(binding["roles"][0]["primary"])
    configured_digest = digest(binding["roles"][0]["fallbacks"][0])
    discovered_digest = digest(binding["roles"][0]["fallbacks"][1])
    primary_failure = _FailingOpener()
    configured_failure = _FailingOpener()
    discovered_success = _Opener(content='{"discovered":true}')
    binding, records, budget, router, clients, _openers = _make_router(
        tmp_path,
        binding_override=binding,
        opener_overrides={
            primary_digest: primary_failure,
            configured_digest: configured_failure,
            discovered_digest: discovered_success,
        },
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    request, preflight = _create_request(binding, records, router)
    assert [row["status"] for row in preflight["routes"]] == [
        "QUALIFIED", "QUALIFIED", "QUALIFIED",
    ]

    completion = router.complete_role(
        "market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT,
    )

    journal = records.list_requests(binding["run_id"])[0]
    assert [row["start"]["route_index"] for row in journal["attempts"]] == [0, 1, 2]
    assert [row["result"]["status"] for row in journal["attempts"]] == [
        "FAILED", "FAILED", "SUCCEEDED",
    ]
    assert [json.loads(opener.calls[0][0].data)["model"] for opener in (
        primary_failure, configured_failure, discovered_success,
    )] == ["model.quick", "user-configured-fallback", "discovered-model"]
    assert completion.selected_attempt_id == journal["attempts"][2]["start"]["attempt_id"]
    assert journal["attempts"][2]["result"]["output_tokens"] == 5
    assert binding["roles"][0]["fallbacks"][1]["selection_evidence"]["source"] == "MODEL_DIRECTORY"
    assert budget.state("model-usage@1").used_calls == 3

