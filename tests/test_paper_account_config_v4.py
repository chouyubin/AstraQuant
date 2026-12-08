from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import sqlite3
from pathlib import Path

import pytest

import aq_next.paper_account_config as account_config
import aq_next.paper_runtime_resources as runtime_resources
from aq_next.paper_application import spec_from_account_configuration
from aq_next.paper_application import PaperApplicationError
from aq_next.paper_bootstrap import (
    BootstrapApplicationError,
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.paper_runtime_resources import (
    PaperRuntimeResourceError,
    UnavailableModelClient,
    build_product_runtime_resources,
)
from aq_next.persistence.ledger import ClockReading
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.providers.budgeted import BudgetStore, BudgetedProviderError
from aq_next.data.snapshots import SnapshotStore

import os


import _lease_support


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    """Publish one real Lease for this test's own tmp_path root.

    The live Lease is held process-wide by ``_lease_support`` rather than in a
    module global: a helper defined in *another* test module must still resolve
    the running test's lease when it is called across module boundaries.
    """
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


_SOURCE_ID = "CONTROLLED_MINUTE_SOURCE@1"


def _route(model: str = "quick-model") -> dict:
    return {
        "provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "public_connection_digest": "1" * 64,
        "endpoint_identity": "https://models.example.invalid/v1",
        "protocol": "openai-chat-completions",
        "deployment": "USER_CONFIGURED_REMOTE",
        "credential_ref": "CONTROLLED_KEY_REF",
        "requested_model_id": model,
        "request_options": {},
        "capacity": {
            "context_tokens": 4096,
            "output_tokens": 128,
            "max_input_bytes": 8192,
            "max_response_bytes": 4096,
            "capacity_basis": {
                "kind": "CONSERVATIVE_UNKNOWN",
                "source_ref": "controlled-test-only",
                "observed_at": "2026-10-04T00:00:00+00:00",
            },
            "token_count_method": {
                "method_id": "controlled-unknown",
                "source_ref": "controlled-test-only",
            },
        },
        "timeout_seconds": 5,
        "concurrency_limit": 1,
    }


def _routes() -> list[dict]:
    from aq_next.research.team_binding import MODEL_ROLE_IDS

    return [
        {"role_id": role, "primary": _route(), "fallbacks": []}
        for role in MODEL_ROLE_IDS
    ]


def _minimal(**overrides) -> dict:
    from aq_next.research.team_binding import ROLE_SPEC_VERSION

    value = {
        "symbols": ["600000.SH"],
        "strategy_version": "paper-default@1",
        "model_name": "quick-model",
        "model_provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "trading_days": [
            (datetime.now(timezone.utc).date() + timedelta(days=20)).isoformat(),
            (datetime.now(timezone.utc).date() + timedelta(days=21)).isoformat(),
        ],
        "data_binding_id": "LOCAL_REPLAY",
        "clock_binding_id": "system-clock",
        "research_team_role_spec_version": ROLE_SPEC_VERSION,
        "minute_bar_source_provider_contract_ids": [_SOURCE_ID],
        "team_role_routes": _routes(),
    }
    value.update(overrides)
    return value


class _FixedClock:
    def __call__(self) -> ClockReading:
        point = datetime(2026, 10, 4, 9, 0, tzinfo=timezone(timedelta(hours=8)))
        return ClockReading(point, point, "CONTROLLED_CONFIG4_TEST")

class _ContinuousFixedClock(_FixedClock):
    def __call__(self) -> ClockReading:
        point = datetime(2026, 10, 4, 10, 0, tzinfo=timezone(timedelta(hours=8)))
        return ClockReading(point, point, "CONTROLLED_CONFIG4_TEST")

    def commit_reading(self) -> ClockReading:
        return self()


def _config4_controlled_disclosure_registry():
    """Build a real registered producer fixture for the historical NEWS path."""
    import test_equity_disclosure_coverage as fixture

    from aq_next.data.equity_disclosures import (
        DisclosureCoverageRequest,
        DisclosureProviderContract,
        EquityDisclosureProviderRegistry,
        REMOTE_MODEL_INPUT,
        REQUIRED_LOCAL_USES,
        REVISION_LEDGER_SCHEMA,
    )

    cutoff = "2026-09-14T18:00:00+08:00"
    request = DisclosureCoverageRequest(
        instrument_id="CN.SH.600519",
        issuer_ref="issuer:pub:600519",
        knowledge_cutoff=cutoff,
        scope_ref="controlled-config4:CN.SH.600519:20260914",
        start_at="2026-09-01T00:00:00+08:00",
        end_at=cutoff,
        document_types=("ANNUAL_REPORT", "NOTICE"),
    )
    repository = fixture.FakeEvidenceRepository()
    revision = {
        "schema_id": REVISION_LEDGER_SCHEMA,
        "provider_contract_id": fixture.CONTRACT_ID,
        "instrument_id": request.instrument_id,
        "issuer_ref": request.issuer_ref,
        "complete_through": "2026-10-04T09:00:00+08:00",
        "revisions": [],
    }

    class Config4FakeDisclosureAdapter(fixture.FakeDisclosureAdapter):
        def fetch_disclosures(self, selected_request):
            batch = super().fetch_disclosures(selected_request)
            query_digest = fixture._sha_text(
                fixture._canonical(selected_request.query_identity())
            )
            self.repository.put_receipt(
                batch.issuer_mapping_receipt_ref,
                "ISSUER_MAPPING",
                {
                    "query_digest": query_digest,
                    "instrument_id": selected_request.instrument_id,
                    "issuer_ref": selected_request.issuer_ref,
                    "effective_from": "2020-01-01T00:00:00+08:00",
                    "effective_until": None,
                },
            )
            permitted = sorted((*REQUIRED_LOCAL_USES, REMOTE_MODEL_INPUT))
            limitations = ["NONCOMMERCIAL_LOCAL_RESEARCH_ONLY"]
            basis_ref = "receipt:rights-basis:config4-controlled"
            self.repository.put_receipt(
                basis_ref,
                "RIGHTS_BASIS",
                {
                    "basis_id": "CONTROLLED_CONFIG4_TEST_ONLY",
                    "permitted_uses": permitted,
                    "limitations": limitations,
                },
            )
            self.repository.put_receipt(
                batch.rights_receipt_ref,
                "RIGHTS",
                {
                    "query_digest": query_digest,
                    "basis_refs": [basis_ref],
                    "permitted_uses": permitted,
                    "limitations": limitations,
                },
            )
            if batch.revision_ledger_receipt_ref is not None:
                original = self.repository.receipts[
                    batch.revision_ledger_receipt_ref
                ].payload()
                original["instrument_id"] = selected_request.instrument_id
                original["issuer_ref"] = selected_request.issuer_ref
                self.repository.put_receipt(
                    batch.revision_ledger_receipt_ref,
                    "REVISION_LEDGER",
                    original,
                )
            return batch

    adapter = Config4FakeDisclosureAdapter(
        repository,
        request,
        records=[],
        source_as_of="2026-10-04T09:00:00+08:00",
        revision=revision,
    )

    def record_acquisition(reading, query_digest):
        reference = "receipt:acquisition:config4-controlled"
        repository.put_receipt(
            reference,
            "ACQUISITION",
            {
                "query_digest": query_digest,
                "lower": reading.lower.isoformat(),
                "upper": reading.upper.isoformat(),
                "origin": reading.origin,
            },
        )
        return reference

    registration = DisclosureProviderContract(
        provider_contract_id=fixture.CONTRACT_ID,
        adapter_type=Config4FakeDisclosureAdapter,
        adapter=adapter,
        read_evidence=repository.read_evidence,
        read_artifact=repository.read_artifact,
        extract_text=lambda raw: raw.decode("utf-8"),
        extractor_contract_id="SSE-TEXT-EXTRACT/1",
        verify_trusted_clock=lambda reading: (
            type(reading) is ClockReading
            and reading.origin == "CONTROLLED_CONFIG4_TEST"
        ),
        record_acquisition=record_acquisition,
        resolve_request=lambda instrument_id, knowledge_cutoff: (
            request
            if instrument_id == request.instrument_id
            and knowledge_cutoff == request.knowledge_cutoff
            else None
        ),
    )
    return EquityDisclosureProviderRegistry((registration,)), adapter, repository


def _open_bootstrap(profile: Path, resource_factory=None, catalog_provider_factory=None):
    profile.mkdir(parents=True, exist_ok=True)
    lease = _lease_support.at(profile)
    try:
        bootstrap = create_bootstrap_application(
            profile, lease, resource_factory=resource_factory,
            catalog_provider_factory=catalog_provider_factory,
        )
    except BaseException:
        lease.close()
        raise
    return bootstrap, lease, bootstrap_workbench_for(bootstrap)


def _assembled_config4(profile: Path, monkeypatch):
    # This SOURCE fixture models a settings and source registry that have
    # already approved the test binding. It does not grant production source
    # or capacity qualifications.
    monkeypatch.setattr(
        account_config, "validate_config4_current_bindings", lambda *_args, **_kwargs: None
    )

    def resources(profile_path, configuration, *, profile_lease):
        return build_product_runtime_resources(
            profile_path,
            configuration, profile_lease=profile_lease,
            clock_override=_FixedClock(),
            trusted_clock_ready_override=False,
        )

    bootstrap, lease, workbench = _open_bootstrap(profile, resources)
    # The default temporary profile uses the legacy offline-demo placeholder.
    # CONFIG/4 derives routes through the current model-settings owner, so seed
    # an explicit supported test connection before exercising account setup.
    _controlled_model_binding(profile, profile_lease=lease)
    workbench.execute(
        "initialize_account",
        {"command_key": "config4-init", "initial_cash": "100000.00"},
    )
    derived = workbench.execute(
        "derive_account_configuration", {"minimal": _minimal()}
    )["configuration"]
    saved = workbench.execute(
        "configure_account",
        {"command_key": "config4-save", "configuration": derived},
    )
    workbench.execute("assemble_account", {"command_key": "config4-assemble"})
    return bootstrap, lease, workbench, saved, derived


def _remove_owned_budget_files(profile: Path) -> None:
    root = profile.resolve(strict=True)
    for path in (root / "model-budget.sqlite3", root / "model-budget.sqlite3-wal",
                 root / "model-budget.sqlite3-shm", root / "model-budget.sqlite3-journal"):
        if path.exists():
            assert path.resolve(strict=False).parent == root
            path.unlink()


def test_config4_uses_a_separate_static_schema_and_binds_model_grant_to_ledger_account():
    account_id = "PAPER-ACCOUNT-TEST-01"
    payload = account_config.derive_account_request(
        _minimal(), account_id=account_id, initial_cash="100000.00"
    )
    expected_grant = "paper-model-grant-" + hashlib.sha256(
        account_id.encode("utf-8")
    ).hexdigest()[:24]
    assert payload["model_account_id"] == account_id
    assert payload["model_grant_id"] == expected_grant
    assert payload["model_grant_version"] == 1
    body = account_config._build_body(command_key="config4-save", request={
        **account_config._normalize_request(
            payload, account_id=account_id, initial_cash="100000.00"
        ),
        "account_id": account_id,
        "initial_cash": "100000.00",
    })
    assert body["schema"] == account_config.SCHEMA_V4
    raw = (account_config._canonical(body) + "\n").encode("utf-8")
    parsed = account_config._parse_body(raw)
    assert parsed["team_role_routes"] == payload["team_role_routes"]
    assert parsed["digest"] == body["digest"]

    assert account_config.SCHEMA == "AQN-PAPER-ACCOUNT-CONFIG/3"
    legacy_minimal = {
        key: value for key, value in _minimal().items()
        if key not in account_config._CONFIG_V4_FIELDS
    }
    legacy_payload = account_config.derive_account_request(
        legacy_minimal, account_id=account_id, initial_cash="100000.00"
    )
    legacy_request = account_config._normalize_request(
        legacy_payload, account_id=account_id, initial_cash="100000.00"
    )
    legacy_body = account_config._build_body(
        command_key="legacy-save",
        request={
            **legacy_request,
            "account_id": account_id,
            "initial_cash": "100000.00",
        },
    )
    assert legacy_body["schema"] == account_config.SCHEMA
    assert not (account_config._CONFIG_V4_FIELDS & set(legacy_body))
    legacy_roundtrip = account_config._parse_body(
        (account_config._canonical(legacy_body) + "\n").encode("utf-8")
    )
    assert legacy_roundtrip["schema"] == account_config.SCHEMA
    assert legacy_roundtrip["digest"] == legacy_body["digest"]

    with pytest.raises(account_config.PaperAccountConfigError) as wrong_account:
        account_config._normalize_request(
            {**payload, "model_account_id": "other-account"},
            account_id=account_id,
            initial_cash="100000.00",
        )
    assert wrong_account.value.code == "ACCOUNT_CONFIG_MODEL_ACCOUNT_BINDING_MISMATCH"

    with pytest.raises(account_config.PaperAccountConfigError) as partial_v4:
        account_config._normalize_request(
            {key: value for key, value in payload.items()
             if key != "team_role_routes"},
            account_id=account_id,
            initial_cash="100000.00",
        )
    assert partial_v4.value.code == "ACCOUNT_CONFIG_V4_FIELDS_INCOMPLETE"


def test_missing_config4_grant_restores_without_creating_budget_or_enabling_model(tmp_path, monkeypatch):
    profile = tmp_path / "profile"
    bootstrap, lease, workbench, saved, _derived = _assembled_config4(profile, monkeypatch)
    try:
        _remove_owned_budget_files(profile)
        before_opener: list[object] = []
        monkeypatch.setattr(
            "aq_next.providers.budgeted._default_opener",
            lambda *args, **kwargs: before_opener.append((args, kwargs)),
        )

        opened = workbench.execute(
            "open_paper_application", {"command_key": "config4-open-missing-budget"}
        )
        assert opened["status"] == "NOT_READY"
        assert "MODEL_CAPABILITY_NOT_READY" in opened["reasons"]
        assert opened["research_team"]["enabled"] is False
        assert opened["research_team"]["readiness"] == "PAPER_MODEL_GRANT_MISSING"
        assert not (profile / "model-budget.sqlite3").exists()
        assert before_opener == []

        resources = bootstrap._paper_resources
        assert type(resources.budget_client) is UnavailableModelClient
        assert resources.model_ready is False
        assert resources.research_team_runner_factory is None
        assert resources.research_team_readiness == "PAPER_MODEL_GRANT_MISSING"
        operations = (
            ("identity", lambda: resources.budget_client.usage_grant_identity),
            ("active", resources.budget_client.assert_usage_grant_active),
            ("prepare", lambda: resources.budget_client.prepare_request("r", [])),
            ("complete", lambda: resources.budget_client.complete("r", [])),
            ("readiness", resources.ensure_model_ready),
        )
        for name, operation in operations:
            if name == "readiness":
                calls: list[object] = []
                resources.model_readiness_probe = lambda: calls.append("called")
            with pytest.raises((BudgetedProviderError, PaperRuntimeResourceError)) as failure:
                operation()
            assert getattr(failure.value, "code", None) == "PAPER_MODEL_GRANT_NOT_READY"
            if name == "readiness":
                assert calls == []
        assert not (profile / "model-budget.sqlite3").exists()
        assert before_opener == []

        app = bootstrap._paper_application
        from aq_next.paper_runtime_resources import PaperRuntimeReadinessCapability

        with pytest.raises(PaperApplicationError) as forged_ready:
            app._publish_model_readiness(PaperRuntimeReadinessCapability(
                model_ready=True,
                data_ready=False,
                trusted_clock_ready=False,
                model_evidence="CONTROLLED_FAKE",
                data_evidence="NONE",
                clock_evidence="NONE",
            ))
        assert forged_ready.value.code == "PAPER_MODEL_GRANT_NOT_READY"
        assert app.status()["status"] == "NOT_READY"
        assert app.status()["runtime"]["ledger"]["new_enabled"] is False
        assert not (profile / "model-budget.sqlite3").exists()
        assert before_opener == []

        started = workbench.execute(
            "start_paper_application", {"command_key": "config4-start-missing"}
        )
        assert started["status"] == "NOT_READY"
        assert started["broker_capability"] is False
        assert started["live_capability"] is False
        assert app.status()["runtime"]["ledger"]["new_enabled"] is False
        assert not (profile / "model-budget.sqlite3").exists()
        assert before_opener == []
    finally:
        bootstrap.close()
        lease.close()


def test_config4_revoked_grant_is_not_recreated_on_same_command_replay(tmp_path, monkeypatch):
    profile = tmp_path / "profile"
    bootstrap, lease, workbench, saved, derived = _assembled_config4(profile, monkeypatch)
    try:
        store = BudgetStore(profile / "model-budget.sqlite3", profile_lease=_lease_support.for_path(profile / 'model-budget.sqlite3'))
        store.revoke_grant(saved["model_grant_id"])
        with pytest.raises(BudgetedProviderError) as revoked:
            store.assert_active(saved["model_grant_id"])
        assert revoked.value.code == "GRANT_REVOKED"

        # A same-key replay may repair an absent grant, but ensure() must leave
        # this existing revocation intact.
        replay = workbench.execute(
            "configure_account",
            {"command_key": "config4-save", "configuration": derived},
        )
        assert replay == saved
        with pytest.raises(BudgetedProviderError) as still_revoked:
            store.assert_active(saved["model_grant_id"])
        assert still_revoked.value.code == "GRANT_REVOKED"

        opened = workbench.execute(
            "open_paper_application", {"command_key": "config4-open-revoked"}
        )
        assert opened["status"] == "NOT_READY"
        assert opened["research_team"]["enabled"] is False
        assert opened["research_team"]["readiness"] == "PAPER_MODEL_GRANT_REVOKED"
        assert type(bootstrap._paper_resources.budget_client) is UnavailableModelClient
        assert bootstrap._paper_resources.model_ready is False
    finally:
        bootstrap.close()
        lease.close()


def test_config4_corrupt_existing_budget_database_is_not_misclassified_as_missing(tmp_path, monkeypatch):
    profile = tmp_path / "profile"
    bootstrap, lease, workbench, _saved, _derived = _assembled_config4(profile, monkeypatch)
    try:
        _remove_owned_budget_files(profile)
        database = profile / "model-budget.sqlite3"
        with sqlite3.connect(database) as connection:
            connection.execute("CREATE TABLE unrelated(value TEXT)")
        before = database.read_bytes()
        with pytest.raises(PaperRuntimeResourceError) as corrupt:
            build_product_runtime_resources(
                profile,
                bootstrap.account_configuration()["configuration"],
                profile_lease=lease,
                clock_override=_FixedClock(),
                trusted_clock_ready_override=False,
            )
        assert corrupt.value.code == "PAPER_MODEL_BUDGET_CORRUPT"
        assert database.read_bytes() == before
    finally:
        bootstrap.close()
        lease.close()


def test_unavailable_client_cannot_enter_direct_create_or_accept_a_forged_ready_flag(
    tmp_path, monkeypatch
):
    profile = tmp_path / "profile"
    bootstrap, lease, workbench, saved, _derived = _assembled_config4(profile, monkeypatch)
    with pytest.raises(TypeError):
        UnavailableModelClient(
            model_name="quick-model", provider_id="USER_CONFIGURED_OPENAI_COMPATIBLE",
            grant_id="grant-v4", grant_version=1, account_id="account-v4",
            configuration_digest="a" * 64, profile_path=profile,
            budget_path=profile / "model-budget.sqlite3",
            reason="PAPER_MODEL_GRANT_MISSING", _token=object(),
        )
    try:
        config = bootstrap.account_configuration()["configuration"]
        client = runtime_resources._unavailable_config4_client(
            profile, config, "PAPER_MODEL_GRANT_MISSING"
        )
        spec = spec_from_account_configuration(
            config,
            model_grant_id=config["model_grant_id"],
            model_grant_version=config["model_grant_version"],
            model_account_id=config["model_account_id"],
            model_name=config["model_name"],
            model_provider_id=config["model_provider_id"],
        )
        with pytest.raises(PaperApplicationError) as failure:
            from aq_next.paper_application import create_paper_application

            create_paper_application(
                profile_dir=profile,
                profile_lease=lease,
                spec=spec,
                snapshot_store=SnapshotStore(profile / "imports", profile_lease=_lease_support.for_import_dir(profile / 'imports')),
                budget_client=client,
                ledger_clock=_FixedClock(),
                research_clock=lambda: _FixedClock()().upper,
                snapshot_resolver=lambda _task: None,
            )
        assert getattr(failure.value, "code", None) == "PAPER_APPLICATION_BUDGET_CLIENT_TYPE_INVALID"
    finally:
        bootstrap.close()
        lease.close()


def _controlled_model_binding(
    profile: Path, *, profile_lease, model_id: str = "quick-model",
    base_url: str = "https://models.example.invalid/v1",
) -> tuple[dict, object]:
    """Save a temporary protected test connection and derive its exact route."""
    from aq_next.providers.configured_model import public_connection_digest
    from aq_next.providers.openai_compatible import LLMProviderConfig
    from aq_next.providers.settings import LLMSettingsStore

    config = LLMProviderConfig(
        provider_type="openai-compatible",
        base_url=base_url,
        quick_model=model_id,
        deep_model="deep-model",
        timeout=5.0,
        max_retries=0,
        protocol="openai-chat-completions",
        deployment="USER_CONFIGURED_REMOTE",
        api_key_ref="CONTROLLED_KEY_REF",
        max_output_tokens=128,
        max_input_bytes=200_000,
        display_name="Isolated CONFIG4 fixture",
        enabled=True,
    )
    # This is only a temporary test profile. No user profile or external
    # credential is read, and the value is never included in evidence output.
    LLMSettingsStore(profile, profile_lease=_lease_support.at(profile)).save({
        "provider_type": config.provider_type,
        "base_url": config.base_url,
        "quick_model": config.quick_model,
        "deep_model": config.deep_model,
        "timeout": config.timeout,
        "max_retries": config.max_retries,
        "protocol": config.protocol,
        "deployment": config.deployment,
        "api_key_ref": config.api_key_ref,
        "max_output_tokens": config.max_output_tokens,
        "max_input_bytes": config.max_input_bytes,
        "display_name": config.display_name,
        "enabled": config.enabled,
        "api_key": "controlled-test-only-secret",
    })
    from aq_next.providers.configured_model import load_configured_model

    capability = load_configured_model(
        profile, expected_model=model_id, profile_lease=profile_lease
    )
    route = {
        "provider_id": capability.provider_id,
        "public_connection_digest": public_connection_digest(
            provider_id=capability.provider_id,
            endpoint=config.base_url,
            protocol=config.protocol,
            deployment=config.deployment,
            credential_ref=config.api_key_ref,
        ),
        "endpoint_identity": config.base_url,
        "protocol": config.protocol,
        "deployment": config.deployment,
        "credential_ref": config.api_key_ref,
        "requested_model_id": config.quick_model,
        "request_options": {},
        "capacity": {
            "context_tokens": 32_000,
            "output_tokens": 128,
            "max_input_bytes": 200_000,
            "max_response_bytes": 64_000,
            "capacity_basis": {
                "kind": "RELIABLE_MANUAL",
                "source_ref": "CONTROLLED_CONFIG4_TEST_CAPACITY",
                "observed_at": "2026-10-04T09:00:00+08:00",
            },
            "token_count_method": {
                "method_id": "controlled-whitespace-counter@1",
                "source_ref": "tests/test_paper_account_config_v4.py",
            },
        },
        "timeout_seconds": 5,
        "concurrency_limit": 1,
    }
    return route, capability


def _install_controlled_source_qualifications(
    monkeypatch, routes_for_registry: list[dict], *, configuration_schema: str,
    account_id: str,
) -> None:
    """Inject CONTROLLED/SYNTHETIC issuer rows for isolated route fixtures."""
    from types import MappingProxyType
    from aq_next.research import team_capacity

    synthetic_rows = {}
    for route in routes_for_registry:
        capacity = route["capacity"]
        basis = capacity["capacity_basis"]
        method = capacity["token_count_method"]
        source = team_capacity._AuditedCapacitySource(
            source_id="CONTROLLED_SYNTHETIC_CONFIG4_TEST_ONLY",
            provider_id=route["provider_id"],
            requested_model_id=route["requested_model_id"],
            protocol=route["protocol"],
            endpoint_identity=route["endpoint_identity"],
            deployment=route["deployment"],
            basis_kind=basis["kind"],
            basis_source_ref=basis["source_ref"],
            basis_observed_at=basis["observed_at"],
            method_id=method["method_id"],
            method_source_ref=method["source_ref"],
            max_context_tokens=capacity["context_tokens"],
            max_output_tokens=capacity["output_tokens"],
            max_input_bytes=capacity["max_input_bytes"],
            max_response_bytes=capacity["max_response_bytes"],
            generation=1,
            counter=lambda data: len(data.decode("utf-8").split()),
            revalidate=lambda: 1,
            configuration_schema=configuration_schema,
            account_id=account_id,
        )
        synthetic_rows[team_capacity.TeamCapacityOwner._source_key(route)] = source
    monkeypatch.setattr(
        team_capacity, "_AUDITED_CAPACITY_SOURCES", MappingProxyType(synthetic_rows),
    )


def _install_controlled_minute_source_registration(monkeypatch, *, registered: bool) -> None:
    """Set only the explicit test registration before CFG4 validation runs."""
    from aq_next.data import paper_market_data

    monkeypatch.setattr(
        paper_market_data,
        "registered_minute_bar_source_provider_contract_ids",
        lambda: (_SOURCE_ID,) if registered else (),
    )


def _assert_controlled_config4_capacity(resources) -> None:
    """Keep the old five-role transport exercise visibly synthetic and scoped."""
    from aq_next.contracts import digest
    from aq_next.research.team_capacity import TeamCapacityOwner
    from aq_next.research.team_router import TrustedCapacityRegistry

    factory = resources.research_team_runner_factory
    registry = factory._capacity_registry
    owner = registry.capacity_owner
    assert type(registry) is TrustedCapacityRegistry
    assert type(owner) is TeamCapacityOwner
    assert owner._configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/4"
    for route_hash, route in owner._routes.items():
        status = owner.inspect_route(
            route, owner._clients[route_hash],
            configuration_digest=owner.configuration_digest,
            grant_identity=owner._grant_identity,
        )
        assert route_hash == digest(route)
        assert status.state == "VERIFIED"
        assert status.source_id == "CONTROLLED_SYNTHETIC_CONFIG4_TEST_ONLY"
        assert owner._issued[route_hash].source.configuration_schema == owner._configuration_schema
        assert owner._issued[route_hash].source.account_id == owner._account_id


class _FakeOpenAIResponse:
    def __init__(self, body: bytes, url: str):
        self._body = body
        self._url = url
        self._read = False

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return None

    def geturl(self):
        return self._url

    def read1(self, size: int = -1) -> bytes:
        if self._read:
            return b""
        self._read = True
        return self._body if size < 0 else self._body[:size]


def _configured_self_selected_runtime(
    tmp_path: Path, monkeypatch, *, activate_ledger_before_assembly: bool = False,
    minimal_request: dict | None = None, catalog_provider_factory=None,
    minute_source_registered: bool = True,
    catalog_supported_model: bool = False,
    clock_override=None,
):
    import json
    from types import SimpleNamespace

    from aq_next.providers import budgeted
    import aq_next.paper_runtime_resources as runtime_resources_module
    from aq_next.providers.budgeted import BudgetStore
    from aq_next.research.team_binding import MODEL_ROLE_IDS

    profile = tmp_path / "profile"
    profile.mkdir(parents=True, exist_ok=True)
    model_id = "mimo-v2.6-flash" if catalog_supported_model else "quick-model"
    endpoint = (
        "https://api.xiaomimimo.com/v1"
        if catalog_supported_model else "https://models.example.invalid/v1"
    )
    controlled_clock = _FixedClock() if clock_override is None else clock_override
    route, _capability = _controlled_model_binding(
        profile, profile_lease=_lease_support.at(profile),
        model_id=model_id, base_url=endpoint,
    )
    routes = [
        {"role_id": role_id, "primary": route, "fallbacks": []}
        for role_id in MODEL_ROLE_IDS
    ]
    # CONFIG/4's owner validation runs during derive/configure/assemble, before
    # ResourceFactory. Make the controlled minute source present through that
    # original path; capacity authority remains injected later, once the
    # exact schema and account are supplied to ResourceFactory.
    _install_controlled_minute_source_registration(monkeypatch, registered=True)

    class ControlledObservedMarket:
        provider_id = "CONTROLLED_CONFIG4_MARKET_SOURCE"
        last_error = None

        def __init__(self, _symbols, _clock, *, provider_factories=None, **_kwargs):
            assert provider_factories
            self.provider = SimpleNamespace(
                provider_id=self.provider_id,
                supports_bounded_valuation=False,
            )

        def probe(self):
            return True

        def bind_runtime(self, _runtime):
            return None

        def snapshot(self, *_args, **_kwargs):
            raise AssertionError("the controlled e2e imports its captured snapshot directly")

        def price_for(self, *_args, **_kwargs):
            raise AssertionError("the controlled e2e does not submit or fill orders")

        def resolve_order(self, *_args, **_kwargs):
            raise AssertionError("the controlled e2e does not submit or fill orders")

    monkeypatch.setattr(
        runtime_resources_module, "ObservedPaperMarketData", ControlledObservedMarket
    )

    resources_built: list[object] = []
    disclosure_sources: list[tuple[object, object, object]] = []
    application_refs: list[object] = []

    def controlled_valuation(instrument_ids, target_date):
        if not application_refs:
            raise AssertionError("the controlled valuation fixture requires the original opened runtime")
        import hashlib
        import json

        state = application_refs[0]._runtime._ledger.snapshot()
        marks = [{
            "instrument_id": instrument_id,
            "price": "10.00",
            "provider_id": "CONTROLLED_SOURCE_VALUATION",
            "price_basis": "RAW",
            "event_time": target_date + "T14:59:00+08:00",
            "raw_row_digest": hashlib.sha256(instrument_id.encode("utf-8")).hexdigest(),
        } for instrument_id in instrument_ids]
        unsigned = {
            "schema": "AQN-PAPER-VALUATION-MARKS/1",
            "account_id": state["account_id"],
            "ledger_version": state["version"],
            "target_date": target_date,
            "instrument_ids": list(instrument_ids),
            "marks": marks,
            "provider_id": "CONTROLLED_SOURCE_VALUATION",
            "clock_origin": "CONTROLLED_CONFIG4_TEST",
        }
        payload = json.dumps(
            unsigned, ensure_ascii=False, sort_keys=True,
            separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")
        return {**unsigned, "digest": hashlib.sha256(payload).hexdigest()}

    def resource_factory(profile_path, configuration, *, profile_lease):
        _install_controlled_source_qualifications(
            monkeypatch,
            [
                route
                for role in configuration["team_role_routes"]
                for route in (role["primary"], *role["fallbacks"])
            ],
            configuration_schema=configuration["schema"],
            account_id=configuration["account_id"],
        )
        registry, adapter, repository = _config4_controlled_disclosure_registry()
        # The production resources constructor deliberately starts with an
        # empty registry. This test injects a real, exact registered SOURCE
        # provider at that constructor seam; Runtime and the original factory
        # still issue and consume the qualified coverage normally.
        registry_type = runtime_resources_module.EquityDisclosureProviderRegistry
        monkeypatch.setattr(
            runtime_resources_module,
            "EquityDisclosureProviderRegistry",
            lambda _registrations: registry,
        )
        try:
            resource = build_product_runtime_resources(
                profile_path,
                configuration, profile_lease=profile_lease,
                paper_provider_factories=(lambda: object(),),
                clock_override=controlled_clock,
                trusted_clock_ready_override=True,
            )
        finally:
            monkeypatch.setattr(
                runtime_resources_module,
                "EquityDisclosureProviderRegistry",
                registry_type,
            )
        resource.valuation_resolver = controlled_valuation
        resources_built.append(resource)
        disclosure_sources.append((registry, adapter, repository))
        return resource

    bootstrap, lease, workbench = _open_bootstrap(
        profile, resource_factory, catalog_provider_factory=catalog_provider_factory,
    )
    workbench.execute(
        "initialize_account",
        {"command_key": "config4-e2e-init", "initial_cash": "100000.00"},
    )

    grant_ensures: list[tuple[str, int, str]] = []
    original_ensure = BudgetStore.ensure_model_usage_grant

    def recording_ensure(store, grant_id, grant_version, account_id, **kwargs):
        grant_ensures.append((grant_id, grant_version, account_id))
        return original_ensure(
            store, grant_id, grant_version, account_id, **kwargs
        )

    monkeypatch.setattr(BudgetStore, "ensure_model_usage_grant", recording_ensure)
    if minimal_request is None:
        derive_request = _minimal(
            data_binding_id="CONTROLLED_SOURCE_FIXTURE",
            team_role_routes=routes,
            model_provider_id="USER_CONFIGURED_OPENAI_COMPATIBLE",
            model_name=model_id,
        )
    else:
        derive_request = dict(minimal_request)
        derive_request.setdefault("data_binding_id", "CONTROLLED_SOURCE_FIXTURE")
        derive_request.setdefault("clock_binding_id", "system-clock")
        if derive_request.get("universe_mode") != "ALL_MARKET":
            derive_request.setdefault("model_provider_id", "USER_CONFIGURED_OPENAI_COMPATIBLE")
        derive_request["team_role_routes"] = routes
        derive_request["minute_bar_source_provider_contract_ids"] = [_SOURCE_ID]
        if catalog_supported_model:
            derive_request["model_name"] = model_id
        from aq_next.research.team_binding import ROLE_SPEC_VERSION

        derive_request["research_team_role_spec_version"] = ROLE_SPEC_VERSION
    derived = workbench.execute("derive_account_configuration", {
        "minimal": derive_request,
    })["configuration"]
    saved = workbench.execute("configure_account", {
        "command_key": "config4-e2e-save", "configuration": derived,
    })
    if activate_ledger_before_assembly:
        # The original Paper runtime requires its verified session to be
        # created against the active Ledger state. This mirrors the supported
        # active-ledger/session initialization test path without bypassing an
        # already-open Application's Start gate.
        from aq_next.persistence.ledger import PaperLedgerStore

        ledger = PaperLedgerStore(
            profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={}, calendars={}, clock=_FixedClock(),
        )
        state = ledger.snapshot()
        ledger.control("config4-controlled-initial-resume", state["version"], "resume")
    workbench.execute("assemble_account", {"command_key": "config4-e2e-assemble"})
    if not minute_source_registered:
        # Keep the normal CONFIG/4 guard intact through all configuration
        # commits, then model the missing source at the assembled Resources
        # graph boundary. This isolates the diagnostic without bypassing
        # derive/configure/assemble validation.
        _install_controlled_minute_source_registration(monkeypatch, registered=False)

    calls: list[dict] = []
    role_order = list(MODEL_ROLE_IDS)

    def fake_opener(request, *, timeout):
        from test_research_team_v2_five_roles import _response

        request_body = json.loads(request.data.decode("utf-8"))
        is_readiness = "response_format" not in request_body
        role_id = "model_readiness" if is_readiness else role_order[
            sum(call["role_id"] != "model_readiness" for call in calls)
        ]
        content = "READY" if is_readiness else _response(role_id, request_body["messages"], None)
        if role_id == "synthesizer":
            parsed = json.loads(content)
            parsed["intents"][0]["action"] = "HOLD"
            parsed["intents"][0]["target_weight_bps"] = 0
            content = json.dumps(parsed, ensure_ascii=False, separators=(",", ":"))
        response = json.dumps({
            "model": route["requested_model_id"],
            "choices": [{"message": {"content": content}}],
            "usage": {"prompt_tokens": 37, "completion_tokens": max(1, len(content.split()))},
        }, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        calls.append({
            "role_id": role_id,
            "timeout": timeout,
            "request_body": request_body,
            "request_bytes": request.data,
            "authorization_present": any(
                key.casefold() == "authorization" for key, _value in request.header_items()
            ),
            "response_bytes": response,
        })
        return _FakeOpenAIResponse(response, request.full_url)

    monkeypatch.setattr(budgeted, "_default_opener", fake_opener)
    opened = workbench.execute("open_paper_application", {
        "command_key": "config4-e2e-open",
    })
    application_refs.append(bootstrap.paper_application)
    return {
        "profile": profile,
        "bootstrap": bootstrap,
        "lease": lease,
        "workbench": workbench,
        "saved": saved,
        "derived": derived,
        "opened": opened,
        "resources": resources_built[-1],
        "calls": calls,
        "disclosure_sources": disclosure_sources,
        "grant_ensures": grant_ensures,
    }


def test_config4_normal_original_runtime_factory_router_budget_and_session_chain(tmp_path, monkeypatch):
    import json

    import test_runtime_chain as runtime_fixtures

    from aq_next.research.team_binding import MODEL_ROLE_IDS
    from aq_next.research.team_runtime import expected_team_run_id

    ordinary = _configured_self_selected_runtime(
        tmp_path / "ordinary", monkeypatch, catalog_supported_model=True,
    )
    try:
        assert ordinary["saved"]["schema"] == account_config.SCHEMA_V4
        assert ordinary["opened"]["host_origin"] == "OPENED_NOW"
        ordinary_resources = ordinary["resources"]
        ordinary_app = ordinary["bootstrap"].paper_application
        _assert_controlled_config4_capacity(ordinary_resources)
        assert type(ordinary_resources.research_team_runner_factory).__name__ == "PaperTeamRunnerFactory"
        assert ordinary_app._runtime._team_runner_factory is ordinary_resources.research_team_runner_factory
        assert ordinary_app._runtime._team_record_store is ordinary_resources.research_team_record_store
        assert ordinary_app._runtime._decision_schema_version == 2
        assert ordinary_resources.paper_fill_ready is False
        assert ordinary_resources.readiness_capability.paper_fill_ready is False
        assert len(ordinary["grant_ensures"]) == 1
        assert ordinary["grant_ensures"] == [(
            ordinary["saved"]["model_grant_id"],
            ordinary["saved"]["model_grant_version"],
            ordinary["saved"]["model_account_id"],
        )]
        ordinary_clients = ordinary_resources.research_team_runner_factory._route_clients.values()
        assert all(client.budget_store is ordinary_resources.budget_client.budget_store
                   for client in ordinary_clients)
        assert ordinary_resources.research_team_record_store is ordinary_app._runtime._team_record_store
        assert ordinary["calls"] == []
        started = ordinary["workbench"].execute(
            "start_paper_application", {"command_key": "config4-e2e-start"}
        )
        assert started["status"] == "NOT_READY"
        assert ordinary["bootstrap"].paper_application.status()["status"] == "NOT_READY"
        assert ordinary["calls"] == []
    finally:
        ordinary["bootstrap"].close()
        ordinary["lease"].close()

    # The normal App Start path above correctly remains closed. A separate
    # isolated CONFIG/4 account exercises the original Runtime/Session chain
    # with its session created after the Ledger is already active, as in the
    # existing supported runtime integration fixture.
    chain = _configured_self_selected_runtime(
        tmp_path / "active-runtime", monkeypatch,
        activate_ledger_before_assembly=True,
        catalog_supported_model=True,
        clock_override=_ContinuousFixedClock(),
    )
    try:
        resources = chain["resources"]
        app = chain["bootstrap"].paper_application
        runtime = app._runtime
        _assert_controlled_config4_capacity(resources)
        assert runtime._ledger.snapshot()["new_enabled"] is True
        assert type(resources.research_team_runner_factory).__name__ == "PaperTeamRunnerFactory"
        assert runtime._team_runner_factory is resources.research_team_runner_factory
        assert runtime._team_record_store is resources.research_team_record_store
        assert resources.paper_fill_ready is False
        assert resources.readiness_capability.paper_fill_ready is False
        assert len(chain["grant_ensures"]) == 1
        assert chain["grant_ensures"] == [(
            chain["saved"]["model_grant_id"],
            chain["saved"]["model_grant_version"],
            chain["saved"]["model_account_id"],
        )]
        clients = resources.research_team_runner_factory._route_clients.values()
        shared_budget_store = resources.budget_client.budget_store
        assert all(client.budget_store is shared_budget_store for client in clients)
        assert resources.research_team_record_store is runtime._team_record_store
        assert chain["calls"] == []

        snapshot = runtime.import_snapshot(
            runtime_fixtures._snapshot_bytes(),
            cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
            synthetic=True,
        )
        result = runtime.research_snapshot(
            snapshot,
            task_id="config4-normal-chain-task",
            expires_at=datetime.fromisoformat("2026-10-04T10:15:00+08:00"),
            symbols=("600519.SH",),
            mode="PAPER",
        )

        assert result.task.decision_schema_version == 2
        registry, disclosure_adapter, disclosure_repository = next(
            item for item in reversed(chain["disclosure_sources"])
            if item[0] is resources.equity_disclosure_registry
        )
        assert registry.provider_contract_ids == (
            "SSE-ISSUER-DISCLOSURE-CONTROLLED/1",
        )
        assert disclosure_adapter.calls == 1
        assert disclosure_repository.reads
        assert any(
            ref.startswith(f"news_announcement:{snapshot.content_hash}:CN.SH.600519:")
            for ref in result.task.evidence_refs
        )
        role_calls = [call for call in chain["calls"] if call["role_id"] != "model_readiness"]
        assert len(role_calls) == 5
        assert [call["role_id"] for call in role_calls] == list(MODEL_ROLE_IDS)
        timeouts = [call["timeout"] for call in role_calls]
        assert all(0 < timeout <= 5 for timeout in timeouts)
        assert all(
            call["request_body"]["model"] == chain["saved"]["model_name"]
            for call in role_calls
        )
        assert all(call["request_bytes"] for call in role_calls)
        assert all(call["authorization_present"] for call in role_calls)
        assert all(
            "Authorization" not in call["request_body"] and "api_key" not in call["request_body"]
            for call in role_calls
        )
        assert result.intents[0].action == "HOLD"

        run_id = expected_team_run_id(result.task)
        assert result.team_run_id == run_id
        assert result.team_binding_hash == resources.research_team_record_store.get_binding(run_id)["binding_hash"]
        journals = resources.research_team_record_store.list_requests(run_id)
        assert len(journals) == 5
        calls_by_body_digest = {
            hashlib.sha256(call["request_bytes"]).hexdigest(): call for call in role_calls
        }
        for journal in journals:
            assert journal["result"]["status"] == "SUCCEEDED"
            assert len(journal["attempts"]) == 1
            start = journal["attempts"][0]["start"]
            assert start["record_schema"] == "AQN-TEAM-ROLE-ATTEMPT-START/3"
            call = calls_by_body_digest[start["body_digest"]]
            assert start["wire_body"] == call["request_body"]
            assert hashlib.sha256(call["request_bytes"]).hexdigest() == start["body_digest"]
            assert start["wire_body"]["thinking"] == {"type": "disabled"}
            assert start["budget_request_identity_hash"]
        state = shared_budget_store.state(chain["saved"]["model_grant_id"])
        assert state.used_calls == 5
        for journal in journals:
            start = journal["attempts"][0]["start"]
            call = calls_by_body_digest[start["body_digest"]]
            reservation = shared_budget_store.reservation(
                chain["saved"]["model_grant_id"], start["attempt_id"]
            )
            assert journal["attempts"][0]["result"]["status"] == "SUCCEEDED"
            assert reservation.status.value == "SUCCEEDED"
            assert call["request_body"]["response_format"]["type"] == "json_schema"

        metadata, session_rows = runtime._session_store.load()
        handle = next(row for row in session_rows if row[0] == "research:" + result.result_id)
        assert handle[2]["result"]["team_run_id"] == result.team_run_id
        assert handle[2]["result"]["team_binding_hash"] == result.team_binding_hash
        assert handle[2]["binding"]["team_run_id"] == result.team_run_id
        assert handle[2]["binding"]["team_binding_hash"] == result.team_binding_hash
        assert runtime.team_reference_for_result(result.result_id) == (
            result.team_run_id, result.team_binding_hash,
        )
        assert metadata["configuration_digest"] == chain["saved"]["digest"]
    finally:
        chain["bootstrap"].close()
        chain["lease"].close()


def test_missing_minute_registration_does_not_hide_config4_model_graph(tmp_path, monkeypatch):
    """Static source gaps stay distinct from the original model-resource graph."""
    from aq_next.research.team_capacity import TeamCapacityOwner

    isolated = _configured_self_selected_runtime(
        tmp_path / "minute-source-gap", monkeypatch,
        minute_source_registered=False, catalog_supported_model=True,
    )
    try:
        resources = isolated["resources"]
        factory = resources.research_team_runner_factory
        assert type(factory).__name__ == "PaperTeamRunnerFactory"
        assert resources.research_team_readiness == "PAPER_TEAM_MINUTE_SOURCE_NOT_READY"
        assert resources.research_team_record_store is factory.record_store
        assert resources.model_ready is False
        assert isolated["calls"] == []

        registry = factory._capacity_registry
        owner = registry.capacity_owner
        assert type(owner) is TeamCapacityOwner
        assert owner._configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/4"
        assert len(factory._route_clients) == 1
        assert len(owner._issued) == 1
        only_route_hash = next(iter(factory._route_clients))
        assert owner._issued[only_route_hash].source.source_id == (
            "CONTROLLED_SYNTHETIC_CONFIG4_TEST_ONLY"
        )
    finally:
        isolated["bootstrap"].close()
        isolated["lease"].close()


def test_config4_all_market_layered_uses_same_team_factory_and_stays_not_ready(
    tmp_path, monkeypatch,
):
    import test_all_market_directory_binding as directory_fixtures

    today = datetime.now(timezone.utc).date()
    minimal = {
        "universe_mode": "ALL_MARKET",
        "research_mode": "LAYERED",
        "model_name": "quick-model",
        "trading_days": [
            (today + timedelta(days=20)).isoformat(),
            (today + timedelta(days=21)).isoformat(),
        ],
    }
    provider = directory_fixtures._provider([directory_fixtures._row("000001")])
    chain = _configured_self_selected_runtime(
        tmp_path / "all-market-layered", monkeypatch,
        minimal_request=minimal,
        catalog_provider_factory=lambda: provider,
    )
    try:
        config = chain["saved"]
        assert config["universe_mode"] == "ALL_MARKET"
        assert config["research_mode"] == "LAYERED"
        assert config["symbols"] == ["000001.SZ"]
        assert config["research_team_role_spec_version"]
        assert config["minute_bar_source_provider_contract_ids"] == [_SOURCE_ID]

        app = chain["bootstrap"].paper_application
        resources = chain["resources"]
        assert app._spec.universe_mode == "ALL_MARKET"
        assert app._spec.research_mode == "LAYERED"
        assert app._runtime._team_runner_factory is resources.research_team_runner_factory
        assert app._runtime._team_record_store is resources.research_team_record_store
        assert type(resources.research_team_runner_factory).__name__ == "PaperTeamRunnerFactory"
        assert resources.research_scope_resolver is not None
        assert resources.paper_fill_ready is False
        assert resources.readiness_capability.paper_fill_ready is False
        assert len(chain["grant_ensures"]) == 1
        assert all(
            client.budget_store is resources.budget_client.budget_store
            for client in resources.research_team_runner_factory._route_clients.values()
        )
        assert chain["opened"]["host_origin"] == "OPENED_NOW"
        assert app.status()["status"] == "NOT_READY"
        assert chain["calls"] == []
        started = chain["workbench"].execute(
            "start_paper_application", {"command_key": "config4-all-market-start"}
        )
        assert started["status"] == "NOT_READY"
        assert chain["calls"] == []
    finally:
        chain["bootstrap"].close()
        chain["lease"].close()
