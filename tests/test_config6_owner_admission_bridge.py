from __future__ import annotations

from dataclasses import asdict
from types import MappingProxyType

import pytest

from aq_next.data import equity_disclosures, paper_market_data, paper_phase_evidence
from aq_next.data.equity_disclosures import EquityDisclosureProviderRegistry
from aq_next.paper_account_config import (
    CONFIG6_CONFIGURE_REQUEST_SCHEMA,
    CONFIG6_DERIVATION_REQUEST_SCHEMA,
)
from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.providers.team_model_config import (
    default_team_model_config,
    resolve_team_model_routes,
    route_binding_identity,
)
from aq_next.execution import paper_default_policy
from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT
from aq_next.persistence.ledger import (
    ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    PAPER_MINUTE_PARTICIPATION,
    PAPER_PARTIAL_FILL,
    PAPER_SIMULATED_COMMIT_DEADLINE,
    PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
)
from aq_next.research import team_capacity


def _choices(closeout_choice: str) -> dict[str, object]:
    return {
        "model_name": "controlled-config6-model",
        "max_cash_fraction": "0.20",
        "max_position_lots": 1,
        "research_interval_minutes": 15,
        "market_observation_interval_seconds": 60,
        "closeout_choice": closeout_choice,
    }


def _install_controlled_original_owners(monkeypatch, application, *, route_projection):
    """Populate only original static owner catalogs with CONTROLLED test rows."""
    from test_config6_calendar_generation import (
        _calendar,
        _controlled_directory,
        _provider,
    )
    from test_config6_news_rights_generation import _contract, _controlled_source
    from test_config6_phase_generation import _controlled_selection_registry

    # CALENDAR and DIRECTORY use one retained producer/provider pair. The fetch
    # callback returns a synthetic directory object and is never used by derive.
    directory_provider = _provider(_controlled_directory())

    def directory_factory(*, minimum_listing_calendar_months):
        assert minimum_listing_calendar_months == 12
        return directory_provider

    monkeypatch.setattr(application, "_catalog_provider_factory", directory_factory)
    calendar_owner = application._config6_calendar_owner_instance(
        minimum_listing_calendar_months=12,
    )
    directory_provider.fetch_directory()
    calendar_owner._write_cache(_calendar(days=22))

    # PHASE_SOURCE receives its complete catalog through the original guarded
    # module writer. Admission and generation observation do not call callbacks.
    phase_calls: list[str] = []
    phase_registry = _controlled_selection_registry(
        paper_phase_evidence,
        phase_calls,
        phase_ids=tuple(paper_phase_evidence._PHASE_SPEC),
        exchanges=("SSE", "SZSE"),
    )
    phase_entry = phase_registry._selection_entry
    phase_contract = phase_entry.provider_contract
    phase_registration = paper_phase_evidence._AuditedPhaseSourceFactoryRegistration(
        provider_id=phase_contract.provider_id,
        provider_contract_id=phase_contract.provider_contract_id,
        contract_identity_sha256=(
            paper_phase_evidence._phase_provider_contract_identity_digest(
                phase_contract,
            )
        ),
        exchanges=phase_contract.exchanges,
        phase_ids=phase_contract.phase_ids,
        factory_version="controlled-config6@1",
        factory=paper_phase_evidence._phase_provider_contract_identity_digest,
        _token=paper_phase_evidence._PHASE_SOURCE_FACTORY_REGISTRATION_TOKEN,
    )
    prior_phase_catalog = paper_phase_evidence._AUDITED_PHASE_SOURCE_CATALOG
    prior_phase_factories = paper_phase_evidence._AUDITED_PHASE_SOURCE_FACTORY_CATALOG
    with paper_phase_evidence._phase_source_catalog_mutation():
        paper_phase_evidence._AUDITED_PHASE_SOURCE_FACTORY_CATALOG = MappingProxyType({
            phase_contract.provider_contract_id: phase_registration,
        })

    # MINUTE_SOURCE uses a controlled exact-type registration. No provider
    # instance is constructed or called during admission, observation, or pin.
    minute_registration = MappingProxyType({
        type("ControlledConfig6MinuteProvider", (), {}): (
            "controlled.config6.minute",
            "controlled.config6.minute.contract",
        ),
    })
    minute_state = paper_market_data._MINUTE_SOURCE_OWNER_STATE
    prior_minute_registry = minute_state.registry
    prior_minute_compat = paper_market_data._REGISTERED_PARTIAL_SOURCE_PROVIDERS
    monkeypatch.setattr(minute_state, "registry", minute_registration)
    monkeypatch.setattr(
        paper_market_data,
        "_REGISTERED_PARTIAL_SOURCE_PROVIDERS",
        minute_registration,
    )

    # PIT_RIGHTS is represented by the original static rights factory. Its
    # binding callback is forbidden: CONFIG/6 admission only projects rights.
    def no_pit_bind(*_args, **_kwargs):
        raise AssertionError("CONFIG/6 admission attempted to bind PIT rights")

    pit_probe_owner = paper_market_data.ObservedPaperMarketData(
        (), lambda: (_ for _ in ()).throw(AssertionError("clock sampled")),
        provider_factories=(),
    )
    pit_contract_id = "controlled.config6.pit.contract"
    pit_factory = paper_market_data._PITSourceRightsOwnerFactory._admit(
        issuer_token=paper_market_data._PIT_RIGHTS_OWNER_FACTORY_TOKEN,
        provider_contract_id=pit_contract_id,
        provider_id="controlled.config6.pit",
        adapter_type=type(pit_probe_owner),
        qualification="SOURCE",
        bind_owner=no_pit_bind,
    )
    monkeypatch.setattr(
        paper_market_data,
        "_AUDITED_PIT_SOURCE_RIGHTS_CATALOG",
        MappingProxyType({pit_contract_id: pit_factory}),
    )

    # NEWS_RIGHTS needs the same original registry contract and static catalog
    # entry that runtime research would consume; their callbacks stay unused.
    news_calls: list[str] = []
    news_contract = _contract(news_calls)
    original_registry_init = EquityDisclosureProviderRegistry.__init__

    def controlled_registry_init(self, _contracts):
        original_registry_init(self, (news_contract,))

    monkeypatch.setattr(
        EquityDisclosureProviderRegistry, "__init__", controlled_registry_init,
    )
    monkeypatch.setattr(
        equity_disclosures,
        "_AUDITED_STATIC_MODEL_QUALIFICATION_SOURCES",
        MappingProxyType({
            news_contract.provider_contract_id: _controlled_source(
                news_contract.provider_contract_id,
                qualification="SOURCE",
            ),
        }),
    )

    # TEAM_CAPACITY is the exact original audited catalog. Every resolved role
    # route must have one matching entry; counter callbacks are not dispatched.
    public_projection = route_projection["projection"]
    connection = public_projection["connection"]
    roles = resolve_team_model_routes(
        connection, public_projection["team_model_config"],
    )
    controlled_sources = {}
    capacity_callbacks: list[str] = []

    def counter(_payload: bytes) -> int:
        capacity_callbacks.append("counter")
        return 1

    def revalidate() -> int:
        capacity_callbacks.append("revalidate")
        return 1

    for role in roles:
        for configured in (role["primary"], *role["fallbacks"]):
            identity = route_binding_identity(configured)
            key = (
                identity["provider_id"],
                identity["requested_model_id"],
                identity["protocol"],
                identity["endpoint_identity"],
                identity["deployment"],
            )
            if key in controlled_sources:
                continue
            controlled_sources[key] = team_capacity._AuditedCapacitySource(
                source_id="controlled-config6-capacity-source",
                provider_id=identity["provider_id"],
                requested_model_id=identity["requested_model_id"],
                protocol=identity["protocol"],
                endpoint_identity=identity["endpoint_identity"],
                deployment=identity["deployment"],
                basis_kind="RELIABLE_MANUAL",
                basis_source_ref="controlled://config6/capacity",
                basis_observed_at="2026-10-14T00:00:00+08:00",
                method_id="CONTROLLED_TEST_COUNTER",
                method_source_ref="controlled://config6/counter",
                max_context_tokens=4096,
                max_output_tokens=64,
                max_input_bytes=4096,
                max_response_bytes=4096,
                generation=1,
                counter=counter,
                revalidate=revalidate,
            )

    capacity_state = team_capacity._CONFIG6_CAPACITY_OWNER_STATE
    prior_capacity_catalog = capacity_state.catalog
    with team_capacity._config6_capacity_catalog_mutation():
        capacity_state.catalog = MappingProxyType(controlled_sources)

    def restore_phase_catalogs() -> None:
        with paper_phase_evidence._phase_source_catalog_mutation():
            paper_phase_evidence._AUDITED_PHASE_SOURCE_CATALOG = prior_phase_catalog
            paper_phase_evidence._AUDITED_PHASE_SOURCE_FACTORY_CATALOG = (
                prior_phase_factories
            )

    def restore_capacity_catalog() -> None:
        with team_capacity._config6_capacity_catalog_mutation():
            capacity_state.catalog = prior_capacity_catalog

    return {
        "calendar_owner": calendar_owner,
        "directory_provider": directory_provider,
        "restore": (restore_phase_catalogs, restore_capacity_catalog),
        "callbacks": (phase_calls, news_calls, capacity_callbacks),
        "prior_minute": (prior_minute_registry, prior_minute_compat),
    }


def _controlled_workbench(tmp_path, isolated_profile_lease_factory, monkeypatch):
    import aq_next.providers.secret_store as secret_store

    # A disposable CONTROLLED credential allows the ordinary settings-save
    # witness path to run. No key is decrypted or sent to a provider.
    monkeypatch.setattr(secret_store, "_crypt", lambda raw, *, decrypt: raw)
    profile = tmp_path / "profile"
    profile.mkdir(parents=True)
    lease = isolated_profile_lease_factory(profile)
    application = create_bootstrap_application(profile, lease)
    workbench = bootstrap_workbench_for(application)
    initialized = workbench.execute("initialize_account", {
        "command_key": "initialize-config6-owner-flow",
        "initial_cash": "100000.00",
    })
    assert initialized["status"] == "INITIALIZED"

    config = asdict(LLMProviderConfig(
        provider_type="openai-compatible",
        base_url="https://api.example.invalid/v1",
        quick_model="controlled-config6-model",
        deep_model="controlled-config6-model",
        timeout=2.0,
        max_retries=0,
        protocol="openai-chat-completions",
        deployment="USER_CONFIGURED_REMOTE",
        api_key_ref="CONTROLLED_CONFIG6_KEY_REF",
        max_output_tokens=32,
        max_input_bytes=4096,
        enabled=True,
    ))
    # Capacity observations are internal route metadata, not fields accepted
    # by the saved-settings command. Keep this fixture on the same public
    # request shape as the settings UI.
    config = {
        key: value for key, value in config.items()
        if not key.startswith("capacity_context_")
    }
    saved_route = workbench.execute("save_model_settings", {
        "command_key": "save-config6-owner-flow-route",
        "config": {
            **config,
            "team_model_config": default_team_model_config(),
            "api_key": "CONTROLLED-TEST-KEY-ONLY",
        },
    })
    assert saved_route["status"] == "SAVED"
    route_store = application._config6_model_route_store
    assert route_store is not None
    route_projection = route_store.public_model_route_projection()
    assert route_projection["state"] == "READY"

    controlled = _install_controlled_original_owners(
        monkeypatch, application, route_projection=route_projection,
    )
    return profile, lease, application, workbench, route_store, controlled


def _model_settings(*, model_name="controlled-config6-model", base_url="https://api.example.invalid/v1"):
    return asdict(LLMProviderConfig(
        provider_type="openai-compatible",
        base_url=base_url,
        quick_model=model_name,
        deep_model=model_name,
        timeout=2.0,
        max_retries=0,
        protocol="openai-chat-completions",
        deployment="USER_CONFIGURED_REMOTE",
        api_key_ref="CONTROLLED_CONFIG6_KEY_REF",
        max_output_tokens=32,
        max_input_bytes=4096,
        enabled=True,
    ))


@pytest.mark.parametrize(
    ("closeout_choice", "selected_closeout"),
    (
        ("AFTER_WINDOW_PLUS_2_MINUTES", PAPER_SIMULATED_COMMIT_DEADLINE),
        ("WINDOW_EVIDENCE_ONLY", None),
    ),
)
def test_controlled_original_owners_preview_confirm_save_and_assemble_for_both_closeout_choices(
    tmp_path, isolated_profile_lease_factory, monkeypatch, closeout_choice,
    selected_closeout,
):
    import aq_next.providers.budgeted as budgeted
    from aq_next.paper_account_config import FILE_NAME

    profile, lease, application, workbench, route_store, controlled = (
        _controlled_workbench(tmp_path, isolated_profile_lease_factory, monkeypatch)
    )
    model_calls = []

    def forbidden_opener(*_args, **_kwargs):
        model_calls.append("provider")
        raise AssertionError("CONFIG/6 confirmation and assembly must not call a model provider")

    monkeypatch.setattr(budgeted, "_default_opener", forbidden_opener)
    try:
        policy_admissions = []
        original_policy_admit = paper_default_policy.admit_candidate

        def capture_policy_admission(candidate, *, subject):
            admission = original_policy_admit(candidate, subject=subject)
            policy_admissions.append(admission)
            return admission

        monkeypatch.setattr(
            paper_default_policy, "admit_candidate", capture_policy_admission,
        )
        derive_request = {
            "schema": CONFIG6_DERIVATION_REQUEST_SCHEMA,
            "command_key": f"derive-config6-controlled-owner-flow-{closeout_choice}",
            "choices": _choices(closeout_choice),
        }
        preview = workbench.execute(
            "derive_config6_account_configuration", derive_request,
        )
        assert preview["schema"] == "AQN-PAPER-CONFIG6-DERIVATION-RESULT/2"
        assert preview["status"] == "PREVIEW_AVAILABLE"
        assert len(preview["derivation_ref"]) == 43
        assert preview["expires_in_seconds"] == 300
        assert len(policy_admissions) == 1
        projected_builder = policy_admissions[0]["source_projection"]["builder_inputs"]
        assert projected_builder["simulation_closeout_policy_id"] == (
            selected_closeout
        )
        assert projected_builder["quantity_contract_id"] == A_SHARE_QUANTITY_CONTRACT
        assert projected_builder["partial_fill_policy_id"] == PAPER_PARTIAL_FILL
        assert projected_builder["capacity_policy_id"] == PAPER_MINUTE_PARTICIPATION
        assert projected_builder["participation_rate"] == "0.10"
        assert projected_builder["fee_policy_id"] == ORDER_CUMULATIVE_GROSS_FEE_DELTA
        assert not (profile / FILE_NAME).exists()
        assert not (profile / "model-budget.sqlite3").exists()

        replay = workbench.execute(
            "derive_config6_account_configuration", derive_request,
        )
        assert replay["status"] == "PREVIEW_AVAILABLE"
        assert replay["derivation_ref"] == preview["derivation_ref"]
        assert replay["summary"] == preview["summary"]
        assert workbench.execute(
            "derive_config6_account_configuration", derive_request,
        )["derivation_ref"] == preview["derivation_ref"]
        conflicting_retry = workbench.execute(
            "derive_config6_account_configuration",
            {
                **derive_request,
                "choices": _choices(
                    "WINDOW_EVIDENCE_ONLY"
                    if closeout_choice == "AFTER_WINDOW_PLUS_2_MINUTES"
                    else "AFTER_WINDOW_PLUS_2_MINUTES"
                ),
            },
        )
        assert conflicting_retry["status"] == "REJECTED"
        assert conflicting_retry["code"] == "ACCOUNT_CONFIG_DERIVATION_COMMAND_KEY_CONFLICT"

        configure_request = {
            "schema": CONFIG6_CONFIGURE_REQUEST_SCHEMA,
            "command_key": f"configure-config6-controlled-{closeout_choice}",
            "derivation_ref": preview["derivation_ref"],
        }
        configured = workbench.execute("configure_account", configure_request)
        assert configured == {
            "schema": "AQN-PAPER-CONFIG6-CONFIGURE-RESULT/1",
            "status": "CONFIGURED",
            "command_key": configure_request["command_key"],
            "account_configuration_status": "CONFIGURED",
            "account_configuration_schema": "AQN-PAPER-ACCOUNT-CONFIG/6",
        }
        assert workbench.execute("configure_account", configure_request) == configured
        assert "minute_setup" not in workbench.status()["account_configuration"]
        used = workbench.execute("configure_account", {
            **configure_request,
            "command_key": f"configure-config6-used-{closeout_choice}",
        })
        assert used["status"] == "REJECTED"
        assert used["code"] == "ACCOUNT_CONFIG_DERIVATION_REF_USED"

        import json
        body = json.loads((profile / FILE_NAME).read_text(encoding="utf-8"))
        manifest = body["execution_bundle"]["policy_manifest"]
        assert body["simulation_closeout_policy_id"] == selected_closeout
        assert "selected_closeout_policy_id" in manifest
        assert manifest["selected_closeout_policy_id"] == selected_closeout
        assert manifest["simulation_closeout"]["policy_id"] == (
            PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
        )
        assembly = workbench.execute("assemble_account", {
            "command_key": f"assemble-config6-controlled-{closeout_choice}",
        })
        assert assembly["configuration_digest"] == body["digest"]
        assert model_calls == []
        assert application._config6_model_route_store is route_store
        assert application._config6_calendar_producer is controlled["calendar_owner"]
    finally:
        for restore in controlled["restore"]:
            restore()
        application.close()
        lease.close()


@pytest.mark.parametrize("failure", ("stale", "expired"))
def test_controlled_positive_preview_ref_stale_and_expired_states_are_terminal(
    tmp_path, isolated_profile_lease_factory, monkeypatch, failure,
):
    import aq_next.paper_bootstrap as bootstrap_module

    profile, lease, application, workbench, route_store, controlled = (
        _controlled_workbench(tmp_path, isolated_profile_lease_factory, monkeypatch)
    )
    try:
        clock = {"now": 100.0}
        if failure == "expired":
            monkeypatch.setattr(bootstrap_module, "monotonic", lambda: clock["now"])
        preview = workbench.execute(
            "derive_config6_account_configuration",
            {
                "schema": CONFIG6_DERIVATION_REQUEST_SCHEMA,
                "command_key": f"derive-config6-{failure}-ref",
                "choices": _choices("WINDOW_EVIDENCE_ONLY"),
            },
        )
        assert preview["status"] == "PREVIEW_AVAILABLE"

        if failure == "expired":
            clock["now"] += 300.001
            expected_code = "ACCOUNT_CONFIG_DERIVATION_REF_EXPIRED"
        else:
            changed = _model_settings(model_name="controlled-config6-model-after-preview")
            changed["api_key"] = "CONTROLLED-TEST-KEY-ONLY"
            changed["team_model_config"] = default_team_model_config()
            saved = workbench.execute("save_model_settings", {
                "command_key": "save-config6-route-after-preview",
                "config": changed,
            })
            assert saved["status"] == "SAVED"
            assert application._config6_model_route_store is route_store
            expected_code = "ACCOUNT_CONFIG_DERIVATION_REF_STALE_GENERATION"

        request = {
            "schema": CONFIG6_CONFIGURE_REQUEST_SCHEMA,
            "command_key": f"configure-config6-{failure}-ref",
            "derivation_ref": preview["derivation_ref"],
        }
        rejected = workbench.execute("configure_account", request)
        assert rejected["status"] == "REJECTED"
        assert rejected["code"] == expected_code
        assert workbench.execute("configure_account", request) == rejected
        another_key = workbench.execute("configure_account", {
            **request,
            "command_key": f"configure-config6-{failure}-ref-second-key",
        })
        assert another_key["status"] == "REJECTED"
        assert another_key["code"] == expected_code
        assert not (profile / "paper-account-config.json").exists()
    finally:
        for restore in controlled["restore"]:
            restore()
        application.close()
        lease.close()


def test_config6_grant_and_save_failures_recover_without_duplicate_grant_or_reference_reuse(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    import aq_next.paper_account_config as account_config
    from aq_next.providers.budgeted import BudgetedProviderError

    profile, lease, application, workbench, _route_store, controlled = (
        _controlled_workbench(tmp_path, isolated_profile_lease_factory, monkeypatch)
    )
    try:
        first_preview = workbench.execute(
            "derive_config6_account_configuration",
            {
                "schema": CONFIG6_DERIVATION_REQUEST_SCHEMA,
                "command_key": "derive-config6-grant-failure",
                "choices": _choices("AFTER_WINDOW_PLUS_2_MINUTES"),
            },
        )
        assert first_preview["status"] == "PREVIEW_AVAILABLE"
        first_issued = application._config6_references[first_preview["derivation_ref"]]
        budget_owner = first_issued["budget_owner"]
        original_ensure = budget_owner.ensure_config6_model_usage_grant
        ensure_calls = []
        ensure_results = []

        def fail_first_grant(*args, **kwargs):
            ensure_calls.append("called")
            if len(ensure_calls) == 1:
                raise BudgetedProviderError(
                    "PAPER_MODEL_GRANT_NOT_READY", "controlled pre-create failure",
                )
            result = original_ensure(*args, **kwargs)
            ensure_results.append(getattr(result, "status", None))
            return result

        monkeypatch.setattr(
            budget_owner, "ensure_config6_model_usage_grant", fail_first_grant,
        )
        grant_failure_request = {
            "schema": CONFIG6_CONFIGURE_REQUEST_SCHEMA,
            "command_key": "configure-config6-grant-failure",
            "derivation_ref": first_preview["derivation_ref"],
        }
        grant_failure = workbench.execute("configure_account", grant_failure_request)
        assert grant_failure["status"] == "NOT_READY"
        assert grant_failure["blockers"] == [{
            "owner": "MODEL_GRANT", "code": "PAPER_MODEL_GRANT_NOT_READY",
        }]
        assert application._config6_references[first_preview["derivation_ref"]]["state"] == "STALE"
        assert workbench.execute("configure_account", grant_failure_request) == grant_failure
        stale_retry = workbench.execute("configure_account", {
            **grant_failure_request,
            "command_key": "configure-config6-grant-failure-stale-retry",
        })
        assert stale_retry["code"] == "ACCOUNT_CONFIG_DERIVATION_REF_STALE_GENERATION"
        assert not (profile / "model-budget.sqlite3").exists()

        second_preview = workbench.execute(
            "derive_config6_account_configuration",
            {
                "schema": CONFIG6_DERIVATION_REQUEST_SCHEMA,
                "command_key": "derive-config6-save-failure-recovery",
                "choices": _choices("WINDOW_EVIDENCE_ONLY"),
            },
        )
        assert second_preview["status"] == "PREVIEW_AVAILABLE"
        original_save = account_config.save_account_configuration
        save_attempts = []

        def fail_first_save(*args, **kwargs):
            save_attempts.append("called")
            if len(save_attempts) == 1:
                raise account_config.PaperAccountConfigError(
                    "CONTROLLED_SAVE_FAILURE",
                )
            return original_save(*args, **kwargs)

        monkeypatch.setattr(account_config, "save_account_configuration", fail_first_save)
        first_save_request = {
            "schema": CONFIG6_CONFIGURE_REQUEST_SCHEMA,
            "command_key": "configure-config6-save-failure",
            "derivation_ref": second_preview["derivation_ref"],
        }
        save_failure = workbench.execute("configure_account", first_save_request)
        assert save_failure["status"] == "REJECTED"
        assert save_failure["code"] == "CONTROLLED_SAVE_FAILURE"
        second_issued = application._config6_references[second_preview["derivation_ref"]]
        assert second_issued["state"] == "ISSUED"
        assert second_issued["own_commit_continuation"] is not None
        assert workbench.execute("configure_account", first_save_request) == save_failure

        recovered = workbench.execute("configure_account", {
            **first_save_request,
            "command_key": "configure-config6-save-failure-retry",
        })
        assert recovered["status"] == "CONFIGURED"
        assert ensure_calls == ["called", "called", "called"]
        assert ensure_results == ["CREATED", "EXACT_REPLAY"]
        assert len(save_attempts) == 2
        assert second_issued["state"] == "USED"
        assert (profile / "paper-account-config.json").exists()
    finally:
        for restore in controlled["restore"]:
            restore()
        application.close()
        lease.close()
