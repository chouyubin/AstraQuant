"""Original PIT_RIGHTS prospective generation tests; no provider/network reads."""

from __future__ import annotations

import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys
import threading
import uuid

from types import MappingProxyType

import pytest

import aq_next.data.paper_market_data as market_data_module
import aq_next.paper_runtime_resources as resources_module
from aq_next.paper_account_config import (
    Config6ProspectiveSubject,
    build_config6_prospective_candidate_v2,
    build_config6_prospective_subject,
)
from aq_next.data.paper_market_data import (
    ObservedPaperMarketData,
    PaperMarketDataError,
    PaperMarketQualificationSourceRights,
    _PITSourceRightsOwnerContract,
    _PITSourceRightsOwnerFactory,
    _PITSourceRightsOwnerGrant,
)
from test_paper_application_config6_static_open import _make_account


ACCOUNT_ID = "paper-account-stage24-pit-rights"


def _seed(account_id: str = ACCOUNT_ID) -> dict[str, object]:
    grant_id = "paper-model-grant-" + hashlib.sha256(
        account_id.encode("utf-8")
    ).hexdigest()[:24]
    return {
        "schema": "AQN-PAPER-CONFIG6-PROSPECTIVE-CANDIDATE/2",
        "account_id": account_id,
        "initial_cash_minor": 10_000_000,
        "profile_binding_hash": "a" * 64,
        "profile_lease_instance_nonce": "b" * 64,
        "profile_lease_lifecycle_generation": 3,
        "canonical_choices": {
            "model_name": "mimo-v2.6-pro",
            "max_cash_fraction": "0.20",
            "max_position_lots": 2,
            "research_interval_minutes": 15,
            "market_observation_interval_seconds": 60,
            "closeout_choice": "AFTER_WINDOW_PLUS_2_MINUTES",
        },
        "public_model_route_projection_digest": "c" * 64,
        "public_model_route_generation": 4,
        "server_defaults": {
            "universe_mode": "ALL_MARKET",
            "research_mode": "LAYERED",
            "strategy_version": "paper-default@1",
            "schedule_id": "paper-default-schedule",
            "schedule_version": 2,
            "calendar_id": "CN-TRADE-DAYS-2026",
            "calendar_digest": "d" * 64,
            "trading_days": ["2026-10-14", "2026-10-15"],
            "trusted_clock_display_name": "可信系统时钟",
        },
        "planned_grant_identity": {
            "account_id": account_id,
            "model_grant_id": grant_id,
            "model_grant_version": 1,
            "model_account_id": account_id,
        },
        "selected_source_route_scope_projection": {
            "provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
            "requested_model_id": "mimo-v2.6-pro",
            "route_scope": {"endpoint_identity": "https://example.invalid/v1"},
        },
    }


@pytest.fixture
def subject() -> Config6ProspectiveSubject:
    candidate = build_config6_prospective_candidate_v2(seed_payload=_seed())
    return build_config6_prospective_subject(candidate)


@pytest.fixture
def other_subject() -> Config6ProspectiveSubject:
    candidate = build_config6_prospective_candidate_v2(
        seed_payload=_seed("paper-account-stage24-pit-rights-other"),
    )
    return build_config6_prospective_subject(candidate)


@pytest.fixture
def module():
    return market_data_module


def _load_module(source: Path, module_name: str):
    spec = importlib.util.spec_from_file_location(module_name, source)
    assert spec is not None and spec.loader is not None
    loaded = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = loaded
    try:
        spec.loader.exec_module(loaded)
    except BaseException:
        sys.modules.pop(module_name, None)
        raise
    return loaded


@pytest.fixture
def reload_module():
    candidate_root = Path(__file__).resolve().parents[1]
    source = candidate_root / "src" / "aq_next" / "data" / "paper_market_data.py"
    module_name = f"_stage24_pit_rights_reload_{uuid.uuid4().hex}"
    loaded = _load_module(source, module_name)
    try:
        yield loaded
    finally:
        sys.modules.pop(module_name, None)


def _new_owner(module):
    def forbidden_clock():
        raise AssertionError("PIT_RIGHTS observation must not read the clock")

    def forbidden_factory():
        raise AssertionError("PIT_RIGHTS observation must not construct a provider")

    return module.ObservedPaperMarketData(
        (), forbidden_clock, provider_factories=(forbidden_factory,),
    )


def _blockers(observation):
    return tuple((item.owner, item.code) for item in observation.blockers)


def _stale(module, owner, observation, code="PAPER_CONFIG6_PIT_SOURCE_GENERATION_STALE"):
    with pytest.raises(module.PaperMarketDataError) as error:
        with owner.pin_config6_generation(observation):
            pass
    assert error.value.code == code


def test_actual_pytest_process_hash_binding(module):
    expected_source_hash = os.environ["AQ_STAGE24_EXPECTED_MARKET_SOURCE_SHA256"]
    expected_test_hash = os.environ["AQ_STAGE24_EXPECTED_GENERATION_TEST_SHA256"]
    source_path = Path(module.__file__).resolve(strict=True)
    test_path = Path(__file__).resolve(strict=True)
    source_hash = hashlib.sha256(source_path.read_bytes()).hexdigest()
    test_hash = hashlib.sha256(test_path.read_bytes()).hexdigest()
    expected_source_path = (
        test_path.parents[1] / "src" / "aq_next" / "data" / "paper_market_data.py"
    )
    assert source_path == expected_source_path.resolve(strict=True)
    assert source_hash == expected_source_hash
    assert test_hash == expected_test_hash

    imports = {}
    for name in (
        "aq_next.data.paper_market_data",
        "aq_next.paper_account_config",
    ):
        imported = sys.modules[name]
        imported_path = Path(imported.__file__).resolve(strict=True)
        imports[name] = {
            "path": str(imported_path),
            "sha256": hashlib.sha256(imported_path.read_bytes()).hexdigest(),
            "cached_path": getattr(imported, "__cached__", None),
        }
    report = {
        "schema": "AQN-STAGE24-PYTEST-SOURCE-BINDING/1",
        "source": {"path": str(source_path), "sha256": source_hash},
        "test": {"path": str(test_path), "sha256": test_hash},
        "imports": imports,
        "process_id": os.getpid(),
        "working_directory": str(Path.cwd().resolve()),
    }
    data_dir = Path(os.environ["AQ_NEXT_DATA_DIR"]).resolve(strict=True)
    (data_dir / "stage24-actual-pytest-source-binding.json").write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8",
    )


def test_empty_production_catalog_has_stable_generation_and_no_side_effects(
    subject, module,
):
    assert module._AUDITED_PIT_SOURCE_RIGHTS_CATALOG == {}
    calls: list[str] = []

    class CallbackProvider:
        @property
        def provider_id(self):
            calls.append("provider_id")
            return "controlled.pit"

        def partial_bar_evidence_contract(self):
            calls.append("partial_contract")
            return {}

        def minute_bar_source_contract(self):
            calls.append("minute_contract")
            return {}

    owner = _new_owner(module)
    provider = CallbackProvider()
    assert module._minute_source_select_provider(owner, provider) is True
    before = {
        "catalog": module._AUDITED_PIT_SOURCE_RIGHTS_CATALOG,
        "rights_generation": owner._qualification_source_rights_generation,
        "rights_issued": dict(owner._qualification_source_rights_issued),
        "rights_revoked": set(owner._qualification_source_rights_revoked),
        "history_issued": dict(owner._historical_lineage_issued),
        "history_revoked": set(owner._historical_lineage_revoked),
        "manual_generation": owner._manual_quote_generation,
        "provider": owner.provider,
    }

    first = owner.observe_config6_generation(subject=subject)
    second = owner.observe_config6_generation(subject=subject)
    candidate = build_config6_prospective_candidate_v2(seed_payload=_seed())
    admission = owner.admit_candidate(candidate, subject=subject)
    assert admission["owner"] == "PIT_RIGHTS"
    assert admission["state"] == "NOT_READY"
    assert admission["code"] == "PAPER_CONFIG6_PIT_SOURCE_RESOLVER_NOT_READY"
    assert admission["source_projection"] is None
    assert first.owner_id == "PIT_RIGHTS"
    assert first.observation_generation == 1
    assert len(first.owner_instance_nonce) == 64
    assert first.owner_instance_nonce == first.owner_instance_nonce.lower()
    assert second.owner_instance_nonce == first.owner_instance_nonce
    assert second.observation_generation == first.observation_generation
    assert second.source_state_digest == first.source_state_digest
    assert len(first.source_state_digest) == 64
    assert first.subject_digest == subject.prospective_candidate_digest
    assert first.state == second.state == "NOT_READY"
    assert _blockers(first) == (
        ("PIT_RIGHTS", "PAPER_CONFIG6_PIT_SOURCE_RESOLVER_NOT_READY"),
        ("PIT_RIGHTS", "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_READY"),
    )
    with owner.pin_config6_generation(first):
        pass

    minute = module.observe_config6_generation(subject=subject)
    assert minute.owner_id == "MINUTE_SOURCE"
    with module.pin_config6_generation(minute):
        pass
    assert calls == []
    assert module._AUDITED_PIT_SOURCE_RIGHTS_CATALOG is before["catalog"]
    assert owner._qualification_source_rights_generation == before["rights_generation"]
    assert owner._qualification_source_rights_issued == before["rights_issued"]
    assert owner._qualification_source_rights_revoked == before["rights_revoked"]
    assert owner._historical_lineage_issued == before["history_issued"]
    assert owner._historical_lineage_revoked == before["history_revoked"]
    assert owner._manual_quote_generation == before["manual_generation"]
    assert owner.provider is before["provider"] is provider
    assert owner._runtime is None


def test_exact_observation_identity_subject_and_continuation_are_enforced(
    subject, other_subject, module,
):
    owner = _new_owner(module)
    foreign_owner = _new_owner(module)
    observed = owner.observe_config6_generation(subject=subject)
    other = owner.observe_config6_generation(subject=other_subject)
    foreign = foreign_owner.observe_config6_generation(subject=subject)
    assert other.subject_digest == other_subject.prospective_candidate_digest
    assert other.source_state_digest == observed.source_state_digest
    assert other.observation_generation == observed.observation_generation == 1
    assert observed.subject_digest != other.subject_digest

    with owner.pin_config6_generation(observed):
        pass
    with owner.pin_config6_generation(other):
        pass
    _stale(module, owner, copy.copy(observed), "PAPER_CONFIG6_PIT_SOURCE_OBSERVATION_INVALID")
    _stale(module, owner, foreign, "PAPER_CONFIG6_PIT_SOURCE_OBSERVATION_INVALID")

    tampered = copy.copy(observed)
    object.__setattr__(tampered, "source_state_digest", "0" * 64)
    _stale(module, owner, tampered, "PAPER_CONFIG6_PIT_SOURCE_OBSERVATION_INVALID")
    tampered_subject = copy.copy(observed)
    object.__setattr__(
        tampered_subject, "subject_digest", other_subject.prospective_candidate_digest,
    )
    _stale(module, owner, tampered_subject, "PAPER_CONFIG6_PIT_SOURCE_OBSERVATION_INVALID")

    with pytest.raises(module.PaperMarketDataError) as continuation_error:
        with owner.pin_config6_generation(observed, own_commit_continuation=object()):
            pass
    assert continuation_error.value.code == (
        "PAPER_CONFIG6_PIT_SOURCE_OWN_COMMIT_CONTINUATION_UNSUPPORTED"
    )
    with pytest.raises(module.PaperMarketDataError) as subject_error:
        owner.observe_config6_generation(subject=object())
    assert subject_error.value.code == "PAPER_CONFIG6_PIT_SOURCE_SUBJECT_INVALID"

    copied_owner = copy.copy(owner)
    with pytest.raises(module.PaperMarketDataError) as owner_copy_error:
        copied_owner.observe_config6_generation(subject=subject)
    assert owner_copy_error.value.code == "PAPER_CONFIG6_PIT_SOURCE_OWNER_STATE_INVALID"


def test_source_selection_and_foreign_catalog_drift_stale_not_ready_tickets(
    subject, module, monkeypatch,
):
    owner = _new_owner(module)
    before = owner.observe_config6_generation(subject=subject)
    assert module._minute_source_select_provider(owner, object()) is True
    selected = owner.observe_config6_generation(subject=subject)
    assert selected.observation_generation == before.observation_generation + 1
    assert selected.source_state_digest != before.source_state_digest
    assert selected.state == "NOT_READY"
    _stale(module, owner, before)
    with owner.pin_config6_generation(selected):
        pass

    unverified_catalog = {"foreign-contract": object()}
    monkeypatch.setattr(
        module, "_AUDITED_PIT_SOURCE_RIGHTS_CATALOG",
        MappingProxyType(unverified_catalog),
    )
    foreign = owner.observe_config6_generation(subject=subject)
    assert foreign.observation_generation == selected.observation_generation + 1
    assert foreign.source_state_digest != selected.source_state_digest
    assert foreign.state == "NOT_READY"
    assert _blockers(foreign) == (
        ("PIT_RIGHTS", "PAPER_CONFIG6_PIT_SOURCE_RESOLVER_NOT_READY"),
        ("PIT_RIGHTS", "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_READY"),
    )
    _stale(module, owner, selected)
    with owner.pin_config6_generation(foreign):
        pass


@pytest.fixture
def configured_owner_for_rights_revoke(tmp_path, monkeypatch):
    def unavailable_clock(**_kwargs):
        raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)
    _profile, lease, bootstrap, body = _make_account(
        tmp_path, monkeypatch, "stage24-pit-rights-generation",
    )
    bootstrap.open_paper_application(command_key="stage24-pit-rights-open")
    bootstrap.bind_execution_policy(command_key="stage24-pit-rights-policy")
    application = bootstrap.paper_application
    application._scheduler_stop.set()
    application._scheduler_wake.set()
    application._research_stop.set()
    application._research_wake.set()
    for worker in (application._scheduler_thread, application._research_thread):
        if worker is not None:
            worker.join(10)
            assert not worker.is_alive()
    resources = bootstrap._paper_resources
    owner = getattr(resources.snapshot_resolver, "__self__", None)
    assert type(owner) is ObservedPaperMarketData
    scope = resources.model_qualification_probe_scope(
        application=application, profile_lease=lease,
        execution_policy=application.spec.policy,
    )
    inputs = {
        "resources": resources,
        "application": application,
        "profile_lease": lease,
        "execution_policy": application.spec.policy,
        "configuration_digest": body["digest"],
        "resource_binding_digest": scope.resource_binding_digest,
        "qualified_scope_digest": scope.qualified_scope_digest,
        "symbols": scope.symbols,
        "purpose": "MODEL_QUALIFICATION",
    }
    try:
        yield owner, inputs
    finally:
        bootstrap.close()
        lease.close()


def _request_digest(request):
    body = dict(request)
    if type(body.get("symbols")) is tuple:
        body["symbols"] = list(body["symbols"])
    return hashlib.sha256(json.dumps(
        body, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")).hexdigest()


def test_controlled_rights_issue_and_revoke_drift_never_makes_pit_ready(
    subject, module, configured_owner_for_rights_revoke, monkeypatch,
):
    owner, inputs = configured_owner_for_rights_revoke
    contract_id = "AQN-PAPER-PIT-SOURCE-USE/1"
    state = {"revoked": set(), "revocation_generation": 1, "grants": set()}
    holder = {}
    callbacks: list[str] = []
    evidence_digest = hashlib.sha256(b"stage24-controlled-static-rights").hexdigest()

    def issue_grant(actual_owner, request):
        callbacks.append("issue")
        grant = _PITSourceRightsOwnerGrant._issue(
            issuer_token=module._PIT_RIGHTS_OWNER_CONTRACT_TOKEN,
            provider_contract_id=contract_id,
            request_digest=_request_digest(request),
            source_generation=1,
            rights_generation=1,
            revocation_generation=state["revocation_generation"],
            qualification="CONTROLLED",
            evidence_digest=evidence_digest,
            _contract=holder["contract"],
            _owner=actual_owner,
            _issuer_token=module._PIT_RIGHTS_OWNER_CONTRACT_TOKEN,
        )
        state["grants"].add(id(grant))
        return grant

    def revalidate_grant(actual_owner, grant, request):
        callbacks.append("revalidate")
        if (
            actual_owner is not owner or id(grant) not in state["grants"]
            or id(grant) in state["revoked"]
            or grant.request_digest != _request_digest(request)
        ):
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT")
        return grant

    def revoke_grant(actual_owner, grant):
        callbacks.append("revoke")
        if actual_owner is not owner or id(grant) not in state["grants"]:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_ISSUED")
        state["revoked"].add(id(grant))
        state["revocation_generation"] += 1

    def bind_owner(actual_owner, _request):
        callbacks.append("bind")
        if actual_owner is not owner:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_MISMATCH")
        contract = _PITSourceRightsOwnerContract._admit(
            issuer_token=module._PIT_RIGHTS_OWNER_CONTRACT_TOKEN,
            provider_contract_id=contract_id,
            provider_id="CONTROLLED_STAGE24_OWNER",
            market_owner=actual_owner,
            qualification="CONTROLLED",
            issue_owner_grant=issue_grant,
            revalidate_owner_grant=revalidate_grant,
            revoke_owner_grant=revoke_grant,
        )
        holder["contract"] = contract
        return contract

    factory = _PITSourceRightsOwnerFactory._admit(
        issuer_token=module._PIT_RIGHTS_OWNER_FACTORY_TOKEN,
        provider_contract_id=contract_id,
        provider_id="CONTROLLED_STAGE24_OWNER",
        adapter_type=ObservedPaperMarketData,
        qualification="CONTROLLED",
        bind_owner=bind_owner,
    )
    monkeypatch.setattr(
        module, "_AUDITED_PIT_SOURCE_RIGHTS_CATALOG",
        MappingProxyType({contract_id: factory}),
    )

    before_issue = owner.observe_config6_generation(subject=subject)
    assert before_issue.state == "NOT_READY"
    assert before_issue.observation_generation == 1
    assert _blockers(before_issue) == (
        ("PIT_RIGHTS", "PAPER_CONFIG6_PIT_SOURCE_RESOLVER_NOT_READY"),
        ("PIT_RIGHTS", "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_READY"),
    )
    capability = owner.issue_qualification_source_rights(**inputs)
    assert type(capability) is PaperMarketQualificationSourceRights
    assert capability.qualification == "CONTROLLED"
    after_issue = owner.observe_config6_generation(subject=subject)
    assert after_issue.observation_generation == before_issue.observation_generation + 1
    assert after_issue.state == "NOT_READY"
    assert _blockers(after_issue) == _blockers(before_issue)
    _stale(module, owner, before_issue)

    calls_before_pin = tuple(callbacks)
    with owner.pin_config6_generation(after_issue):
        pass
    assert tuple(callbacks) == calls_before_pin

    before_revoke = owner.observe_config6_generation(subject=subject)
    owner.revoke_qualification_source_rights(capability)
    after_revoke = owner.observe_config6_generation(subject=subject)
    assert after_revoke.observation_generation == before_revoke.observation_generation + 1
    assert after_revoke.state == "NOT_READY"
    assert _blockers(after_revoke) == _blockers(before_revoke)
    assert "revoke" in callbacks
    _stale(module, owner, before_revoke)
    with owner.pin_config6_generation(after_revoke):
        pass

    stable = owner.observe_config6_generation(subject=subject)
    owner.revoke_all_qualification_source_rights()
    unchanged = owner.observe_config6_generation(subject=subject)
    assert unchanged.observation_generation == stable.observation_generation
    assert unchanged.source_state_digest == stable.source_state_digest


def test_compound_pin_order_and_cross_thread_fences(subject, module):
    owner = _new_owner(module)
    pit = owner.observe_config6_generation(subject=subject)
    minute = module.observe_config6_generation(subject=subject)

    with module.pin_config6_generation(minute):
        with owner.pin_config6_generation(pit):
            pass
    with owner.pin_config6_generation(pit):
        with pytest.raises(module.PaperMarketDataError) as order_error:
            with module.pin_config6_generation(minute):
                pass
    assert order_error.value.code == "PAPER_MINUTE_SOURCE_OWNER_LOCK_ORDER_INVALID"

    with owner.pin_config6_generation(pit):
        with pytest.raises(module.PaperMarketDataError) as mutation_error:
            module._minute_source_select_provider(owner, object())
        assert mutation_error.value.code == "PAPER_MINUTE_SOURCE_OWNER_PINNED"
        loader = module.__spec__.loader
        assert loader is not None
        with pytest.raises(RuntimeError, match="PAPER_MINUTE_SOURCE_RELOAD_DURING_PIN"):
            loader.exec_module(module)

    pin_started = threading.Event()
    pin_finished = threading.Event()
    pin_errors: list[BaseException] = []

    def cross_thread_pin():
        pin_started.set()
        try:
            with owner.pin_config6_generation(pit):
                pin_finished.set()
        except BaseException as exc:
            pin_errors.append(exc)
            pin_finished.set()

    worker = threading.Thread(target=cross_thread_pin, daemon=True)
    with owner.pin_config6_generation(pit):
        worker.start()
        assert pin_started.wait(1)
        assert not pin_finished.wait(0.1)
    worker.join(timeout=3)
    assert not worker.is_alive()
    assert pin_finished.is_set()
    assert pin_errors == []

    mutation_started = threading.Event()
    mutation_finished = threading.Event()
    mutation_result: list[bool] = []
    mutation_errors: list[BaseException] = []

    def cross_thread_mutation():
        mutation_started.set()
        try:
            mutation_result.append(module._minute_source_select_provider(owner, object()))
        except BaseException as exc:
            mutation_errors.append(exc)
        finally:
            mutation_finished.set()

    worker = threading.Thread(target=cross_thread_mutation, daemon=True)
    with owner.pin_config6_generation(pit):
        worker.start()
        assert mutation_started.wait(1)
        assert not mutation_finished.wait(0.1)
    worker.join(timeout=3)
    assert not worker.is_alive()
    assert mutation_finished.is_set()
    assert mutation_errors == []
    assert mutation_result == [True]
    _stale(module, owner, pit)


def test_reconstruction_process_mismatch_and_reload_revoke_old_ticket(
    subject, reload_module,
):
    module = reload_module
    owner = _new_owner(module)
    observed = owner.observe_config6_generation(subject=subject)
    reconstructed = _new_owner(module)
    fresh = reconstructed.observe_config6_generation(subject=subject)
    assert fresh.observation_generation == 1
    assert fresh.owner_instance_nonce != observed.owner_instance_nonce

    broken = _new_owner(module)
    broken_observation = broken.observe_config6_generation(subject=subject)
    state = object.__getattribute__(broken, "_pit_rights_config6_owner_state")
    state.process_id += 1
    with pytest.raises(module.PaperMarketDataError) as process_error:
        broken.observe_config6_generation(subject=subject)
    assert process_error.value.code == "PAPER_CONFIG6_PIT_SOURCE_OWNER_PROCESS_MISMATCH"
    with pytest.raises(module.PaperMarketDataError):
        with broken.pin_config6_generation(broken_observation):
            pass

    owner_class = module.ObservedPaperMarketData
    error_class = module.PaperMarketDataError
    loader = module.__spec__.loader
    assert loader is not None
    loader.exec_module(module)
    assert module.ObservedPaperMarketData is owner_class
    assert module.PaperMarketDataError is error_class
    assert type(owner) is owner_class
    current = owner.observe_config6_generation(subject=subject)
    assert current.observation_generation == 1
    assert current.owner_instance_nonce != observed.owner_instance_nonce
    _stale(
        module, owner, observed,
        "PAPER_CONFIG6_PIT_SOURCE_OBSERVATION_INVALID",
    )
    with owner.pin_config6_generation(current):
        pass


def test_admit_candidate_projects_static_pit_catalog_without_binding_or_reading(
    reload_module, monkeypatch,
):
    module = reload_module
    candidate = build_config6_prospective_candidate_v2(seed_payload=_seed())
    subject = build_config6_prospective_subject(candidate)
    owner = _new_owner(module)
    calls: list[str] = []

    def forbidden_bind(*_args, **_kwargs):
        calls.append("bind_owner")
        raise AssertionError("candidate admission must not bind owner rights")

    contract_id = "controlled.config6.pit.contract"
    factory = module._PITSourceRightsOwnerFactory._admit(
        issuer_token=module._PIT_RIGHTS_OWNER_FACTORY_TOKEN,
        provider_contract_id=contract_id,
        provider_id="controlled.config6.pit",
        adapter_type=type(owner),
        qualification="SOURCE",
        bind_owner=forbidden_bind,
    )
    monkeypatch.setattr(
        module,
        "_AUDITED_PIT_SOURCE_RIGHTS_CATALOG",
        MappingProxyType({contract_id: factory}),
    )

    result = owner.admit_candidate(candidate, subject=subject)

    assert result["owner"] == "PIT_RIGHTS"
    assert result["state"] == "ADMISSIBLE"
    assert result["prospective_candidate_digest"] == candidate.prospective_candidate_digest
    assert result["owner_generation"] >= 1
    assert result["revocation_generation"] == 0
    assert result["code"] is None
    observed = owner.observe_config6_generation(subject=subject)
    assert observed.state == "READY"
    assert observed.blockers == ()
    assert observed.observation_generation == result["owner_generation"]
    projection = result["source_projection"]
    assert observed.source_state_digest == projection["owner_source_state_digest"]
    assert set(projection) == {
        "pit_source_provider_contract_ids",
        "owner_source_state_digest",
    }
    assert projection["pit_source_provider_contract_ids"] == [
        contract_id,
    ]
    assert len(projection["owner_source_state_digest"]) == 64
    assert calls == []
    with owner.pin_config6_generation(observed):
        pass

    monkeypatch.setattr(module, "_AUDITED_PIT_SOURCE_RIGHTS_CATALOG", MappingProxyType({}))
    changed_observation = owner.observe_config6_generation(subject=subject)
    changed_admission = owner.admit_candidate(candidate, subject=subject)
    assert changed_observation.state == "NOT_READY"
    assert changed_observation.observation_generation == observed.observation_generation + 1
    assert _blockers(changed_observation) == (
        ("PIT_RIGHTS", "PAPER_CONFIG6_PIT_SOURCE_RESOLVER_NOT_READY"),
        ("PIT_RIGHTS", "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_READY"),
    )
    assert changed_admission["state"] == "NOT_READY"
    assert changed_admission["code"] == "PAPER_CONFIG6_PIT_SOURCE_RESOLVER_NOT_READY"
    with pytest.raises(module.PaperMarketDataError) as stale:
        with owner.pin_config6_generation(observed):
            pass
    assert stale.value.code == "PAPER_CONFIG6_PIT_SOURCE_GENERATION_STALE"

