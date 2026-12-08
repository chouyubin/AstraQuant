"""CONTROLLED original CONFIG/7 assembly/open path; no network or Paper UAT."""
from copy import deepcopy
import json

import pytest

import aq_next.paper_runtime_resources as resources_module
from aq_next.account_catalog import AccountCatalog
from aq_next.paper_account_assembly import assemble_account_siblings
from aq_next.paper_account_config import save_account_configuration
from aq_next.paper_application import PaperApplicationError
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.paper_profile import FILE_NAME as PAPER_PROFILE_FILE
from aq_next.research.team_binding import MODEL_ROLE_IDS
from test_daily_account_config import request
from test_paper_account_config_v4 import _controlled_model_binding
import _lease_support


def test_original_daily_assembly_open_keeps_funds_and_reports_missing_qualification(tmp_path, monkeypatch):
    catalog = AccountCatalog(tmp_path / "controlled-catalog")
    created = catalog.create_account(
        name="CONTROLLED daily open", initial_cash="100000.00", command_key="controlled-create",
    )
    profile = catalog.profile_path(created["account_id"])
    assert profile.resolve().is_relative_to(tmp_path.resolve())
    lease = _lease_support.open_for(profile)
    bootstrap = None
    try:
        route, _ = _controlled_model_binding(profile, profile_lease=lease)
        routes = [{"role_id": role, "primary": deepcopy(route), "fallbacks": []} for role in MODEL_ROLE_IDS]
        body = save_account_configuration(
            profile, profile_lease=lease, command_key="controlled-save",
            configuration=request(created["account_id"], routes=routes),
        )
        ledger_before = (profile / "paper.sqlite3").read_bytes()
        receipt = assemble_account_siblings(profile, lease, command_key="controlled-assemble")
        assert receipt["configuration_digest"] == body["digest"]
        assert (profile / "paper.sqlite3").read_bytes() == ledger_before

        calls = []

        def forbidden(*_args, **_kwargs):
            calls.append("provider")
            raise AssertionError("static daily opening must not call a data/model provider")

        def unavailable_clock(**_kwargs):
            raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

        monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)
        monkeypatch.setattr(resources_module, "_paper_provider_factories", lambda *_a, **_k: (forbidden,))
        monkeypatch.setattr(resources_module, "_verify_model_inference", forbidden)
        monkeypatch.setattr(resources_module.ObservedPaperMarketData, "probe", forbidden)
        bootstrap = create_bootstrap_application(profile, lease)
        status = bootstrap.open_paper_application(command_key="controlled-open")
        app = bootstrap.paper_application
        resources = bootstrap._paper_resources
        assert status["host_origin"] == "OPENED_NOW"
        assert status["status"] == "NOT_READY"
        assert app.spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"
        assert json.loads(json.dumps(app.spec.policy.manifest())) == body["daily_execution_bundle"]["policy_manifest"]
        assert json.loads(app.spec.execution_bundle_json) == body["daily_execution_bundle"]
        assert app.spec.phase_execution_binding_json is None
        assert app._runtime._decision_schema_version == 2
        assert app._runtime._daily_research_spec is app.spec
        assert resources.research_team_readiness == "PAPER_MODEL_GRANT_MISSING"
        assert resources.readiness_capability.data_evidence == "PAPER_DAILY_SOURCE_NOT_QUALIFIED"
        assert resources.readiness_capability.model_evidence == "PAPER_MODEL_GRANT_MISSING"
        assert not resources.model_ready and not resources.data_ready and not resources.paper_fill_ready
        assert resources.event_resolver is None
        market = resources.snapshot_resolver.__self__
        assert resources.valuation_resolver.__self__ is market
        assert resources.valuation_resolver.__func__ is resources_module.ObservedPaperMarketData.daily_decision_valuation_marks
        assert market._runtime is app._runtime
        assert app._runtime_qualification_resources is resources
        assert resources.runtime_qualification_binding()["schema"] == body["schema"]
        assert resources.model_readiness_probe is None
        assert not (profile / "model-budget.sqlite3").exists()
        assert calls == []
        state = app._runtime._ledger.snapshot()
        assert state["cash"] == "100000.00" and state["orders"] == {} and state["lots"] == []
        assert (profile / "paper.sqlite3").read_bytes() == ledger_before
        bound = bootstrap.bind_execution_policy(command_key="controlled-bind")
        assert bound["status"] == "BOUND"
        state = app._runtime._ledger.snapshot()
        assert json.loads(state["policy_bindings"][body["policy_id"]]) == body["daily_execution_bundle"]["policy_manifest"]
        assert state["cash"] == "100000.00" and state["orders"] == {}
    finally:
        if bootstrap is not None:
            bootstrap.close()
        _lease_support.clear()


def test_original_daily_open_binds_existing_role_grants_without_model_or_data_calls(tmp_path, monkeypatch):
    catalog = AccountCatalog(tmp_path / "controlled-granted-catalog")
    created = catalog.create_account(
        name="CONTROLLED granted daily", initial_cash="100000.00", command_key="controlled-granted-create",
    )
    profile = catalog.profile_path(created["account_id"])
    assert profile.resolve().is_relative_to(tmp_path.resolve())
    lease = _lease_support.open_for(profile)
    bootstrap = None
    try:
        route, _ = _controlled_model_binding(profile, profile_lease=lease)
        routes = [{"role_id": role, "primary": deepcopy(route), "fallbacks": []} for role in MODEL_ROLE_IDS]
        bootstrap = create_bootstrap_application(profile, lease)
        payload = request(created["account_id"], routes=routes)
        bootstrap.issue_derived_configuration(payload)
        body = bootstrap.configure_account(command_key="controlled-granted-save", configuration=payload)
        assemble_account_siblings(profile, lease, command_key="controlled-granted-assemble")
        budget_before = (profile / "model-budget.sqlite3").read_bytes()
        ledger_before = (profile / "paper.sqlite3").read_bytes()
        calls = []

        def forbidden(*_a, **_k):
            calls.append("provider")
            raise AssertionError("configured role binding cannot dispatch a model or source")

        monkeypatch.setattr(resources_module, "WindowsNtpClock", lambda **_k: (
            _ for _ in ()
        ).throw(resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")))
        monkeypatch.setattr(resources_module, "_paper_provider_factories", lambda *_a, **_k: ())
        monkeypatch.setattr(resources_module, "_verify_model_inference", forbidden)
        monkeypatch.setattr(resources_module.ObservedPaperMarketData, "probe", forbidden)
        status = bootstrap.open_paper_application(command_key="controlled-granted-open")
        resources = bootstrap._paper_resources
        factory = resources.research_team_runner_factory
        assert factory is not None
        assert json.loads(factory._configuration_json) == body
        assert [role["role_id"] for role in body["team_role_routes"]] == list(MODEL_ROLE_IDS)
        assert factory._route_clients
        assert factory._capacity_registry.capacity_owner._configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"
        assert resources.research_team_readiness == "PAPER_TEAM_DAILY_SOURCE_NOT_QUALIFIED"
        assert resources.model_readiness_probe is None
        assert status["status"] == "NOT_READY" and not resources.model_ready and not resources.paper_fill_ready
        assert calls == []
        assert (profile / "model-budget.sqlite3").read_bytes() == budget_before
        assert (profile / "paper.sqlite3").read_bytes() == ledger_before
    finally:
        if bootstrap is not None:
            bootstrap.close()
        _lease_support.clear()


@pytest.mark.parametrize(
    "bound_manifest", [False, True], ids=["derived-config", "manifest-present"],
)
def test_config7_host_recovery_identity_route(
    tmp_path, monkeypatch, bound_manifest,
):
    from types import SimpleNamespace
    from test_personal_research_source import personal_source

    source_request = SimpleNamespace(param={"mode": "PERSONAL_LOCAL_RESEARCH"})
    generator = personal_source.__wrapped__(tmp_path, monkeypatch, source_request)
    case = next(generator)
    try:
        app = case.app
        profile = case.lease.profile_root
        assert app.spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"
        assert app._account_configuration_digest == app.spec.account_configuration_digest
        assert app._profile_manifest is None
        assert not (profile / PAPER_PROFILE_FILE).exists()
        ledger_before = app._runtime._ledger.snapshot()
        configuration_digest_before = app._account_configuration_digest
        if bound_manifest:
            app._profile_manifest = object()
            with pytest.raises(PaperApplicationError) as error:
                app._host_recovery_preflight()
            assert error.value.code == "PAPER_APPLICATION_PROFILE_MANIFEST_INVALID"
        else:
            with pytest.raises(PaperApplicationError) as error:
                app._host_recovery_preflight()
            assert error.value.code == "PAPER_HOST_RECOVERY_CLOCK_NOT_READY"
        assert not (profile / PAPER_PROFILE_FILE).exists()
        assert app._runtime._ledger.snapshot() == ledger_before
        assert app._account_configuration_digest == configuration_digest_before
    finally:
        generator.close()
