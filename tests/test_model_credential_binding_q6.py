"""CONTROLLED/SYNTHETIC checks for same-Lease configured-model key revocation."""

from __future__ import annotations

from dataclasses import asdict
import json

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import BudgetStore, BudgetedProviderError, ReservationStatus
from aq_next.providers.configured_model import (
    ConfiguredModelError,
    _role_client_credential_binding_code,
    _role_client_credential_dispatch_fence,
    load_configured_model,
    public_connection_digest,
)
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.providers.settings import LLMSettingsStore


def _setup(tmp_path, monkeypatch):
    import aq_next.providers.budgeted as budgeted
    import aq_next.providers.secret_store as secret_store

    profile = tmp_path / "credential-binding-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    calls = []

    marker = b"CONTROLLED-CREDENTIAL-ENVELOPE\0"

    def controlled_crypt(raw: bytes, *, decrypt: bool) -> bytes:
        if decrypt:
            if not raw.startswith(marker):
                raise ValueError("controlled envelope mismatch")
            return raw[len(marker):]
        return marker + raw

    def forbidden_transport(*args, **kwargs):
        del args, kwargs
        calls.append("dispatch")
        raise AssertionError("stale credential reached the model transport")

    monkeypatch.setattr(secret_store, "_crypt", controlled_crypt)
    monkeypatch.setattr(budgeted, "_default_opener", forbidden_transport)

    config = LLMProviderConfig(
        provider_type="openai-compatible",
        base_url="http://127.0.0.1:9/v1",
        quick_model="q6-controlled-model",
        deep_model="q6-controlled-model",
        timeout=2.0,
        max_retries=0,
        protocol="openai-chat-completions",
        deployment="USER_CONFIGURED_LOCAL",
        api_key_ref="Q6_CONTROLLED_KEY_REF",
        max_output_tokens=1_536,
        max_input_bytes=4096,
        enabled=True,
    )
    original_envelope = json.dumps(
        {"schema": "AQN-CONNECTION/1", "config": asdict(config), "api_key": "CONTROLLED-KEY-A"},
        ensure_ascii=False,
    )
    settings = LLMSettingsStore(profile, profile_lease=lease)
    settings.save({**asdict(config), "api_key": "CONTROLLED-KEY-A"})
    capability = load_configured_model(
        profile, expected_model=config.deep_model, profile_lease=lease,
    )

    route = {
        "provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "endpoint_identity": config.base_url.rstrip("/"),
        "protocol": config.protocol,
        "deployment": config.deployment,
        "credential_ref": config.api_key_ref,
        "requested_model_id": config.deep_model,
        "request_options": {},
        "capacity": {
            "context_tokens": 8192,
            "output_tokens": 1_536,
            "max_input_bytes": 4096,
            "max_response_bytes": 65536,
            "capacity_basis": {
                "kind": "CONTROLLED_TEST_ONLY",
                "source_ref": "controlled://q6/capacity",
                "observed_at": "2026-10-06T00:00:00+00:00",
            },
            "token_count_method": {
                "method_id": "CONTROLLED_TEST_ONLY",
                "source_ref": "controlled://q6/tokenizer",
            },
        },
        "timeout_seconds": 2.0,
        "concurrency_limit": 1,
    }
    route["public_connection_digest"] = public_connection_digest(
        provider_id=route["provider_id"],
        endpoint=route["endpoint_identity"],
        protocol=route["protocol"],
        deployment=route["deployment"],
        credential_ref=route["credential_ref"],
    )
    budget = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
    source_config = settings.config()
    assert source_config == config
    budget.ensure_model_usage_grant(
        "q6-model@1", 1, "q6-account",
        source_config=source_config,
        max_output_tokens=1_536, max_input_bytes=4096,
    )
    client = capability.create_role_usage_client(
        route, store=budget, grant_id="q6-model@1", grant_version=1,
        account_id="q6-account",
    )
    return profile, lease, config, settings, client, original_envelope, calls


def test_same_connection_clear_revokes_old_client_before_transport(tmp_path, monkeypatch):
    profile, lease, config, settings, client, _original, calls = _setup(tmp_path, monkeypatch)
    try:
        assert _role_client_credential_binding_code(client, profile_lease=lease) is None

        # A saved clear under the same endpoint and credential reference still
        # advances the private owner revision and retires the old in-memory key.
        settings.save({**asdict(config), "clear_api_key": True})

        assert _role_client_credential_binding_code(client, profile_lease=lease) == (
            "PAPER_MODEL_CREDENTIAL_BINDING_CHANGED"
        )
        with pytest.raises(ConfiguredModelError) as rejected:
            with _role_client_credential_dispatch_fence(client):
                client.complete("stale-client-clear", [{"role": "user", "content": "controlled"}])
        assert rejected.value.code == "PAPER_MODEL_CREDENTIAL_BINDING_CHANGED"
        assert calls == []
        assert client.budget_status()["used_calls"] == 0
    finally:
        lease.close()


def test_same_endpoint_and_reference_key_replacement_revokes_old_client(tmp_path, monkeypatch):
    _profile, lease, config, settings, client, _original, calls = _setup(tmp_path, monkeypatch)
    try:
        assert _role_client_credential_binding_code(client, profile_lease=lease) is None
        settings.save({**asdict(config), "api_key": "CONTROLLED-KEY-B"})

        # The public endpoint and credential reference are unchanged; only the
        # owner-held secret revision distinguishes the replaced key.
        assert settings.config() == config
        assert _role_client_credential_binding_code(client, profile_lease=lease) == (
            "PAPER_MODEL_CREDENTIAL_BINDING_CHANGED"
        )
        with pytest.raises(ConfiguredModelError) as rejected:
            with _role_client_credential_dispatch_fence(client):
                client.complete("stale-client-replace", [{"role": "user", "content": "controlled"}])
        assert rejected.value.code == "PAPER_MODEL_CREDENTIAL_BINDING_CHANGED"
        assert calls == []
        assert client.budget_status()["used_calls"] == 0
    finally:
        lease.close()


def test_direct_secret_store_save_and_restore_cannot_revive_old_client(tmp_path, monkeypatch):
    profile, lease, _config, settings, client, original_envelope, calls = _setup(tmp_path, monkeypatch)
    try:
        assert _role_client_credential_binding_code(client, profile_lease=lease) is None

        # This is the original owner Store API, bypassing LLMSettingsStore.save.
        # The ciphertext digest and same-Lease revision are both revalidated.
        settings.secret_store.save(json.dumps(
            {"schema": "AQN-CONNECTION/1", "config": asdict(_config), "api_key": "CONTROLLED-KEY-B"},
            ensure_ascii=False,
        ))
        assert _role_client_credential_binding_code(client, profile_lease=lease) == (
            "PAPER_MODEL_CREDENTIAL_BINDING_CHANGED"
        )

        # Restoring the original envelope bytes/content does not restore its
        # issuance generation; the previous client remains permanently stale.
        settings.secret_store.save(original_envelope)
        assert _role_client_credential_binding_code(client, profile_lease=lease) == (
            "PAPER_MODEL_CREDENTIAL_BINDING_CHANGED"
        )
        with pytest.raises(ConfiguredModelError) as rejected:
            with _role_client_credential_dispatch_fence(client):
                client.complete("stale-client-restore", [{"role": "user", "content": "controlled"}])
        assert rejected.value.code == "PAPER_MODEL_CREDENTIAL_BINDING_CHANGED"
        assert calls == []
        assert client.budget_status()["used_calls"] == 0
    finally:
        lease.close()


def test_wrong_and_closed_lease_reject_before_transport(tmp_path, monkeypatch):
    _profile, lease, _config, _settings, client, _original, calls = _setup(tmp_path, monkeypatch)
    foreign_root = tmp_path / "foreign-profile"
    foreign_root.mkdir()
    foreign_lease = ProfileLease.acquire(foreign_root)
    try:
        assert _role_client_credential_binding_code(
            client, profile_lease=foreign_lease,
        ) == "PAPER_MODEL_CREDENTIAL_BINDING_MISMATCH"
    finally:
        foreign_lease.close()

    try:
        lease.close()
        with pytest.raises(ConfiguredModelError) as rejected:
            with _role_client_credential_dispatch_fence(client):
                client.complete("closed-lease", [{"role": "user", "content": "controlled"}])
        assert rejected.value.code == "PAPER_MODEL_CREDENTIAL_BINDING_NOT_READY"
        assert calls == []
    finally:
        lease.close()


def test_product_router_rejects_replaced_key_before_role_dispatch(tmp_path, monkeypatch, request):
    """The real user-configured Router rechecks its private receipt per attempt."""
    from datetime import datetime, timedelta, timezone
    from decimal import Decimal

    import aq_next.providers.budgeted as budgeted_module
    import aq_next.providers.secret_store as secret_store_module
    from aq_next.contracts import digest
    from aq_next.persistence.ledger import ClockReading
    from aq_next.providers.budgeted import BudgetGrant, BudgetKind
    from aq_next.research.team_records import TeamRecordStore
    from aq_next.research.team_router import (
        CapacityQualification, TeamRoleRouterError, TrustedCapacityRegistry,
        TrustedTeamRoleRouter,
    )
    import test_team_role_router as router_fixture

    profile = tmp_path / "router-credential-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    request.addfinalizer(lease.close)
    transport_calls = []
    marker = b"CONTROLLED-ROUTER-CREDENTIAL\0"

    def controlled_crypt(raw: bytes, *, decrypt: bool) -> bytes:
        if decrypt:
            if not raw.startswith(marker):
                raise ValueError("controlled credential envelope mismatch")
            return raw[len(marker):]
        return marker + raw

    def forbidden_transport(*_args, **_kwargs):
        transport_calls.append("dispatch")
        raise AssertionError("stale credential must be rejected before transport")

    monkeypatch.setattr(secret_store_module, "_crypt", controlled_crypt)
    monkeypatch.setattr(budgeted_module, "_default_opener", forbidden_transport)
    source_binding = router_fixture._binding()
    binding_payload = {
        key: value for key, value in source_binding.items() if key != "binding_hash"
    }
    from aq_next.research.team_binding import build_team_binding

    for role in binding_payload["roles"]:
        for bound_route in [role["primary"], *role["fallbacks"]]:
            # Keep the controlled fixture's router/counter path, while making
            # its route identity match the product-configured client issuer.
            bound_route["provider_id"] = "USER_CONFIGURED_OPENAI_COMPATIBLE"
            bound_route["credential_ref"] = "Q6_CONTROLLED_KEY_REF"
            bound_route["public_connection_digest"] = public_connection_digest(
                provider_id=bound_route["provider_id"],
                endpoint=bound_route["endpoint_identity"],
                protocol=bound_route["protocol"],
                deployment=bound_route["deployment"],
                credential_ref=bound_route["credential_ref"],
            )
    binding = build_team_binding(binding_payload)
    route = binding["roles"][0]["primary"]
    capacity = route["capacity"]
    config = LLMProviderConfig(
        provider_type="openai-compatible",
        base_url=route["endpoint_identity"],
        quick_model=route["requested_model_id"],
        deep_model=route["requested_model_id"],
        timeout=route["timeout_seconds"],
        max_retries=0,
        protocol=route["protocol"],
        deployment=route["deployment"],
        api_key_ref=route["credential_ref"],
        max_output_tokens=capacity["output_tokens"],
        max_input_bytes=capacity["max_input_bytes"],
        enabled=True,
    )
    settings = LLMSettingsStore(profile, profile_lease=lease)
    settings.save({**asdict(config), "api_key": "CONTROLLED-KEY-A"})
    capability = load_configured_model(
        profile, expected_model=config.deep_model, profile_lease=lease,
    )
    grant_id = binding["usage_grant"]["grant_id"]
    grant_version = binding["usage_grant"]["version"]
    grant_account = binding["usage_grant"]["account_id"]
    budget = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
    budget.register_grant(BudgetGrant(
        grant_id, grant_version, grant_account, BudgetKind.MODEL, "CONTROLLED_USAGE_ONLY",
        Decimal("100"), Decimal("1"), 100,
        capacity["output_tokens"], capacity["max_input_bytes"],
    ))
    client = capability.create_role_usage_client(
        route, store=budget, grant_id=grant_id, grant_version=grant_version,
        account_id=grant_account,
    )
    client._opener = forbidden_transport
    records = TeamRecordStore(profile, profile_lease=lease)
    records.put_binding(binding)
    qualification = CapacityQualification.for_bound_route(route, lambda _wire: 1)
    now = datetime(2026, 10, 4, 10, 30, tzinfo=timezone(timedelta(hours=8)))
    router = TrustedTeamRoleRouter(
        binding=binding,
        record_store=records,
        route_clients={digest(route): client},
        capacity_registry=TrustedCapacityRegistry([qualification]),
        clock=lambda: ClockReading(now, now, "CONTROLLED_CREDENTIAL_CLOCK"),
        clock_ready=lambda: True,
        require_model_credential_binding=True,
    )
    request, preflight = router_fixture._create_request(
        binding, records, router, role_id="market_analyst",
        request_id="q6-credential-stale-attempt",
    )
    assert preflight["routes"][0]["status"] == "QUALIFIED"
    assert _role_client_credential_binding_code(client, profile_lease=lease) is None

    # Keep endpoint and API-key reference constant; direct setting replacement
    # increments the private revision and makes this constructed Router stale.
    settings.save({**asdict(config), "api_key": "CONTROLLED-KEY-B"})
    with pytest.raises(TeamRoleRouterError) as rejected:
        router.complete_role(
            request["role_id"], request["request_id"],
            request["messages"], request["response_format"],
        )
    assert rejected.value.args == ("PAPER_MODEL_CREDENTIAL_BINDING_CHANGED",)
    assert transport_calls == []
    assert budget.state(grant_id).used_calls == 0


def test_credential_fence_preserves_controlled_provider_unknown_and_usage_receipt(tmp_path, monkeypatch):
    _profile, lease, _config, _settings, client, _original, calls = _setup(tmp_path, monkeypatch)
    try:
        def controlled_provider_failure(_request, *, timeout):
            del timeout
            calls.append("controlled-provider-attempt")
            raise OSError("CONTROLLED_SYNTHETIC_PROVIDER_FAILURE")

        # Replacing this private opener only in the temporary test process
        # exercises the original BudgetedModelClient error/usage path; no socket
        # or real model endpoint is used.
        client._opener = controlled_provider_failure
        with pytest.raises(BudgetedProviderError) as failure:
            with _role_client_credential_dispatch_fence(client):
                client.complete(
                    "controlled-provider-unknown",
                    [{"role": "user", "content": "controlled request"}],
                )
        assert failure.value.code == "RESULT_UNKNOWN"
        receipt = client.reservation("controlled-provider-unknown")
        assert receipt is not None
        assert receipt.status is ReservationStatus.INDETERMINATE
        assert receipt.error_code == "RESULT_UNKNOWN"
        assert client.budget_status()["used_calls"] == 1
        assert calls == ["controlled-provider-attempt"]
    finally:
        lease.close()


def test_product_team_factory_requires_private_credential_receipt_each_prepare(
    tmp_path, monkeypatch,
):
    """CONTROLLED Config/6 factory wiring passes the owner gate each prepare."""
    from datetime import datetime, timedelta, timezone

    from test_paper_application_config6_static_open import _make_account
    import aq_next.research.team_factory as factory_module
    from aq_next.persistence.ledger import ClockReading
    from aq_next.providers.budgeted import BudgetKind
    from aq_next.research.decision_pipeline import ResearchTask
    from aq_next.research.team_factory import PaperTeamRunnerFactory
    from aq_next.research.team_records import TeamRecordStore
    from aq_next.research.team_router import TrustedCapacityRegistry

    profile, lease, bootstrap, configuration = _make_account(
        tmp_path, monkeypatch, "q6-credential-factory", explicit_grant=True,
    )
    now = datetime(2026, 10, 6, 9, tzinfo=timezone(timedelta(hours=8)))
    router_calls = []

    class RouterSpy:
        def __init__(self, **kwargs):
            router_calls.append(kwargs)

    class RunnerSpy:
        def __init__(self, **_kwargs):
            pass

    monkeypatch.setattr(factory_module, "TrustedTeamRoleRouter", RouterSpy)
    monkeypatch.setattr(factory_module, "ResearchTeamRunner", RunnerSpy)
    try:
        factory = PaperTeamRunnerFactory(
            profile_dir=profile,
            configuration=configuration,
            record_store=TeamRecordStore(profile, profile_lease=lease),
            route_clients={},
            capacity_registry=TrustedCapacityRegistry(),
            clock=lambda: ClockReading(now, now, "CONTROLLED_FACTORY_CLOCK"),
            clock_ready=lambda: True,
        )
        for index in range(2):
            task = ResearchTask(
                task_id=f"controlled-credential-factory-{index}",
                snapshot_id=f"controlled-snapshot-{index}",
                strategy_version=configuration["strategy_version"],
                instrument_ids=tuple(configuration["symbols"]),
                evidence_refs=(), created_at=now.isoformat(),
                expires_at=(now + timedelta(minutes=20)).isoformat(),
                data_origin="CONTROLLED_SOURCE_FIXTURE",
                decision_schema_version=2,
            )
            factory.prepare(
                task, {"snapshot_hash": "a" * 64}, (),
                trusted_runtime_identity={
                    "account_id": configuration["account_id"],
                    "profile_id": "paper-profile:controlled-credential-factory",
                    "account_profile_binding_id": "paper-account-binding:controlled-credential-factory",
                },
                model_grant_identity=(
                    configuration["model_grant_id"],
                    configuration["model_grant_version"],
                    configuration["model_account_id"],
                    BudgetKind.MODEL,
                ),
            )
        assert len(router_calls) == 2
        assert [item.get("require_model_credential_binding") for item in router_calls] == [True, True]
    finally:
        bootstrap.close()
        lease.close()


def test_same_credential_dispatch_readers_can_overlap(tmp_path, monkeypatch):
    """Credential admission is shared; the Router still owns route capacity."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from time import monotonic

    _profile, lease, _config, _settings, client, _original, calls = _setup(tmp_path, monkeypatch)
    entrants = Barrier(2)

    def hold_reader():
        with _role_client_credential_dispatch_fence(
            client, deadline_monotonic=monotonic() + 2.0,
        ):
            entrants.wait(timeout=1.0)
            return True

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            left = pool.submit(hold_reader)
            right = pool.submit(hold_reader)
            assert left.result(timeout=2.0) is True
            assert right.result(timeout=2.0) is True
        assert calls == []
    finally:
        lease.close()


def test_credential_writer_drains_active_dispatch_and_deadlines_new_reader(
    tmp_path, monkeypatch,
):
    """A queued credential mutation blocks new attempts without RPC serialization."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from time import monotonic

    import aq_next.providers.secret_store as secret_store_module

    _profile, lease, config, settings, client, _original, calls = _setup(tmp_path, monkeypatch)
    gate = secret_store_module._credential_dispatch_gate(lease)
    active = Event()
    release = Event()
    writer_requested = Event()
    writer_entered = Event()

    def active_reader():
        with _role_client_credential_dispatch_fence(
            client, deadline_monotonic=monotonic() + 3.0,
        ):
            active.set()
            if not release.wait(timeout=3.0):
                raise AssertionError("controlled dispatch reader did not release")

    replacement_envelope = json.dumps(
        {"schema": "AQN-CONNECTION/1", "config": asdict(config), "api_key": "CONTROLLED-KEY-C"},
        ensure_ascii=False,
    )

    def mutate_credentials():
        writer_requested.set()
        with secret_store_module._credential_mutation_fence(lease):
            writer_entered.set()
            # Nested mutation ownership is required because the original
            # SecretStore atomic writer owns the generation advance.
            settings.secret_store.save(replacement_envelope)

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            reader_future = pool.submit(active_reader)
            assert active.wait(timeout=1.0)
            writer_future = pool.submit(mutate_credentials)
            assert writer_requested.wait(timeout=1.0)

            wait_deadline = monotonic() + 1.0
            with gate._condition:
                while gate._waiting_writers < 1:
                    remaining = wait_deadline - monotonic()
                    if remaining <= 0:
                        raise AssertionError("credential mutation did not queue")
                    gate._condition.wait(timeout=remaining)

            from aq_next.providers.budgeted import PreDispatchGuardRejected

            with pytest.raises(PreDispatchGuardRejected) as timed_out:
                with _role_client_credential_dispatch_fence(
                    client, deadline_monotonic=monotonic() + 0.05,
                ):
                    calls.append("unexpected-dispatch")
            assert timed_out.value.code == "REQUEST_TIMEOUT_BUDGET_EXHAUSTED"
            assert not writer_entered.is_set()
            assert calls == []

            release.set()
            reader_future.result(timeout=1.0)
            writer_future.result(timeout=1.0)
        assert writer_entered.is_set()
        assert _role_client_credential_binding_code(client, profile_lease=lease) == (
            "PAPER_MODEL_CREDENTIAL_BINDING_CHANGED"
        )
        assert calls == []
    finally:
        release.set()
        lease.close()
