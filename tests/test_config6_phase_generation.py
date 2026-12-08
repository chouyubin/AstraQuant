from __future__ import annotations

import dataclasses
import hashlib
import importlib
import importlib.util
import inspect
import json
import os
from dataclasses import replace
from pathlib import Path
import sys
import threading
import uuid

import pytest

from aq_next.paper_account_config import (
    Config6ProspectiveSubject,
    build_config6_prospective_candidate_v2,
    build_config6_prospective_subject,
)


ACCOUNT_ID = "paper-account-0123456789"


def _seed() -> dict[str, object]:
    import hashlib

    grant_id = "paper-model-grant-" + hashlib.sha256(
        ACCOUNT_ID.encode("utf-8")
    ).hexdigest()[:24]
    return {
        "schema": "AQN-PAPER-CONFIG6-PROSPECTIVE-CANDIDATE/2",
        "account_id": ACCOUNT_ID,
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
            "account_id": ACCOUNT_ID,
            "model_grant_id": grant_id,
            "model_grant_version": 1,
            "model_account_id": ACCOUNT_ID,
        },
        "selected_source_route_scope_projection": {
            "provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
            "requested_model_id": "mimo-v2.6-pro",
            "route_scope": {"endpoint_identity": "https://example.invalid/v1"},
        },
    }


@pytest.fixture
def phase_module():
    candidate_root = Path(__file__).resolve().parents[1]
    source = candidate_root / "src" / "aq_next" / "data" / "paper_phase_evidence.py"
    module_name = f"_stage22_phase_evidence_{uuid.uuid4().hex}"
    spec = importlib.util.spec_from_file_location(module_name, source)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    try:
        yield module
    finally:
        sys.modules.pop(module_name, None)


@pytest.fixture
def subject() -> Config6ProspectiveSubject:
    candidate = build_config6_prospective_candidate_v2(seed_payload=_seed())
    return build_config6_prospective_subject(candidate)


def test_stage22_actual_pytest_process_hash_binding(phase_module):
    expected_source_hash = os.environ.get("AQ_STAGE22_EXPECTED_PHASE_SOURCE_SHA256")
    expected_test_hash = os.environ.get("AQ_STAGE22_EXPECTED_GENERATION_TEST_SHA256")
    if not expected_source_hash or not expected_test_hash:
        pytest.skip("canonical Stage22 runner did not provide expected source hashes")

    source_path = Path(phase_module.__file__).resolve(strict=True)
    test_path = Path(__file__).resolve(strict=True)
    source_hash = hashlib.sha256(source_path.read_bytes()).hexdigest()
    test_hash = hashlib.sha256(test_path.read_bytes()).hexdigest()
    expected_source_path = test_path.resolve().parents[1] / "src" / "aq_next" / "data" / "paper_phase_evidence.py"
    assert source_path == expected_source_path.resolve(strict=True)
    assert source_hash == expected_source_hash
    assert test_hash == expected_test_hash

    data_dir = Path(os.environ["AQ_NEXT_DATA_DIR"]).resolve(strict=True)
    report = {
        "schema": "AQN-STAGE22-PYTEST-SOURCE-BINDING/1",
        "source": {"path": str(source_path), "sha256": source_hash},
        "test": {"path": str(test_path), "sha256": test_hash},
        "process_id": os.getpid(),
        "working_directory": str(Path.cwd().resolve()),
    }
    (data_dir / "stage22-actual-pytest-source-binding.json").write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def _controlled_selection_registry(
    module, calls: list[str], phase_ids=("CLOSE_AUCTION",),
    exchanges=("SSE",),
):
    def read_evidence(_request):
        calls.append("read_evidence")
        return {}

    def read_artifact(_reference, _digest):
        calls.append("read_artifact")
        return None

    def read_selection(_request):
        calls.append("read_selection")
        return None

    def preflight(_request):
        calls.append("preflight")
        return None

    def revalidate(*_args):
        calls.append("revalidate")
        return None

    def revoke(_capability):
        calls.append("revoke")

    contract = module.PhaseEvidenceProviderContract(
        provider_id="stage22.controlled.phase",
        provider_contract_id="stage22.controlled.phase.contract",
        adapter_type=object,
        adapter=object(),
        exchanges=tuple(sorted(exchanges)),
        phase_ids=tuple(sorted(phase_ids)),
        issuer_resolver_contract_id="stage22.controlled.issuer",
        evidence_schema_id=module.PHASE_EVIDENCE_SCHEMA,
        source_evidence_contract_id=module.PHASE_CONTRACT_ID,
        rights_contract_id="stage22.controlled.rights",
        revision_contract_id="stage22.controlled.revisions",
        volume_semantics=("AUCTION_TOTAL_SHARE",),
        read_evidence=read_evidence,
        read_artifact=read_artifact,
        acquisition_authority=object(),
        read_phase_selection_context=read_selection,
    )
    registry = module._controlled_phase_selection_registry_for_tests(
        contract,
        owner_identity=object(),
        preflight=preflight,
        revalidate=revalidate,
        revoke=revoke,
        _test_token=module._CONTROLLED_TEST_TOKEN,
    )
    return registry


def test_preview_and_runtime_select_the_same_isolated_phase_factory(
    phase_module, tmp_path,
):
    from aq_next.paper_runtime_resources import WindowsNtpClock
    from aq_next.persistence.profile_lease import ProfileLease
    module = phase_module
    candidate = build_config6_prospective_candidate_v2(seed_payload=_seed())
    subject = build_config6_prospective_subject(candidate)
    calls: list[str] = []
    registry = _controlled_selection_registry(
        module,
        calls,
        phase_ids=tuple(module._PHASE_SPEC),
        exchanges=("SSE", "SZSE"),
    )
    entry = registry._selection_entry
    contract = entry.provider_contract
    module._isolated_factory_calls = []
    exec(
        "def _isolated_factory(**kwargs):\n"
        "    _isolated_factory_calls.append(kwargs)\n",
        module.__dict__,
    )
    registration = module._AuditedPhaseSourceFactoryRegistration(
        provider_id=contract.provider_id,
        provider_contract_id=contract.provider_contract_id,
        contract_identity_sha256=module._phase_provider_contract_identity_digest(
            contract,
        ),
        exchanges=contract.exchanges,
        phase_ids=contract.phase_ids,
        factory_version="controlled-config6@1",
        factory=module._isolated_factory,
        _token=module._PHASE_SOURCE_FACTORY_REGISTRATION_TOKEN,
    )
    with module._phase_source_catalog_mutation():
        module._AUDITED_PHASE_SOURCE_FACTORY_CATALOG = module.MappingProxyType({
            registration.provider_contract_id: registration,
        })

    result = module.admit_candidate(candidate, subject=subject)

    assert result["schema"] == "AQN-PAPER-CONFIG6-CANDIDATE-ADMISSION/1"
    assert result["owner"] == "PHASE_SOURCE"
    assert result["state"] == "ADMISSIBLE"
    assert result["prospective_candidate_digest"] == candidate.prospective_candidate_digest
    assert result["owner_generation"] >= 1
    assert result["revocation_generation"] >= 0
    assert result["code"] is None
    observed = module.observe_config6_generation(subject=subject)
    assert observed.state == "READY"
    assert observed.blockers == ()
    assert observed.observation_generation == result["owner_generation"]
    assert observed.source_state_digest == result["source_projection"][
        "owner_source_state_digest"
    ]
    assert set(result["source_projection"]) == {
        "phase_source_provider_contract_ids",
        "phase_source_exchanges",
        "phase_source_phase_ids",
        "owner_source_state_digest",
    }
    assert result["source_projection"]["phase_source_provider_contract_ids"] == [
        contract.provider_contract_id,
    ]
    assert result["source_projection"]["phase_source_exchanges"] == ["SSE", "SZSE"]
    assert result["source_projection"]["phase_source_phase_ids"] == sorted(
        module._PHASE_SPEC,
    )
    assert len(result["source_projection"]["owner_source_state_digest"]) == 64
    assert calls == []
    with module.pin_config6_generation(observed):
        assert module._isolated_factory_calls == []

    source_clock = object.__new__(WindowsNtpClock).commit_reading
    lease = ProfileLease.acquire(tmp_path / "isolated-phase-preview-runtime")
    try:
        # The isolated factory logs dispatch and returns no evidence owner.
        with pytest.raises(module.PhaseEvidenceError) as rejected:
            module.PhaseEvidenceProviderRegistry._from_runtime_resources(
                profile_lease=lease,
                runtime_configuration={
                    "schema": "AQN-PAPER-ACCOUNT-CONFIG/6",
                    "account_id": candidate.account_id,
                    "digest": "b" * 64,
                },
                source_clock=source_clock,
                data_usage_capability_factory=lambda **_kwargs: pytest.fail("no rights should issue"),
            )
        assert rejected.value.code == "PHASE_SOURCE_RUNTIME_FACTORY_PRODUCT_INVALID"
        runtime_call, = module._isolated_factory_calls
        assert runtime_call["registration"] is registration
        assert runtime_call["profile_lease"] is lease
        assert runtime_call["source_clock"] is source_clock
    finally:
        lease.close()

    with module._phase_source_catalog_mutation():
        module._AUDITED_PHASE_SOURCE_CATALOG = module.MappingProxyType({type(entry): entry})
    legacy_admission = module.admit_candidate(candidate, subject=subject)
    assert legacy_admission["code"] == "PHASE_PROVIDER_NOT_READY"
    with pytest.raises(module.PhaseEvidenceError) as legacy:
        module.PhaseEvidenceProviderRegistry._from_runtime_resources()
    assert legacy.value.code == "PHASE_SOURCE_STATIC_OWNER_FORBIDDEN"
    assert module._isolated_factory_calls == [runtime_call]

    with module._phase_source_catalog_mutation():
        module._AUDITED_PHASE_SOURCE_CATALOG = module.MappingProxyType({})
        module._AUDITED_PHASE_SOURCE_FACTORY_CATALOG = module.MappingProxyType({})

    changed_admission = module.admit_candidate(candidate, subject=subject)
    changed_observation = module.observe_config6_generation(subject=subject)
    assert changed_admission["state"] == "NOT_READY"
    assert changed_admission["code"] == "PHASE_PROVIDER_NOT_READY"
    assert changed_observation.state == "NOT_READY"
    assert changed_observation.observation_generation == observed.observation_generation + 2
    with pytest.raises(module.PhaseEvidenceError) as stale:
        with module.pin_config6_generation(observed):
            pass
    assert stale.value.code == "PHASE_SOURCE_GENERATION_STALE"


def test_empty_production_catalog_has_stable_real_generation_without_runtime(subject, phase_module):
    module = phase_module
    candidate_root = Path(__file__).resolve().parents[1]
    assert Path(module.__file__).resolve() == (
        candidate_root / "src" / "aq_next" / "data" / "paper_phase_evidence.py"
    )
    first = module.observe_config6_generation(subject=subject)
    second = module.observe_config6_generation(subject=subject)
    candidate = build_config6_prospective_candidate_v2(seed_payload=_seed())
    admission = module.admit_candidate(candidate, subject=subject)

    assert first.owner_id == "PHASE_SOURCE"
    assert first.observation_generation == 1
    assert len(first.owner_instance_nonce) == 64
    assert first.owner_instance_nonce == first.owner_instance_nonce.lower()
    assert second.owner_instance_nonce == first.owner_instance_nonce
    assert second.observation_generation == 1
    assert second.source_state_digest == first.source_state_digest
    assert first.subject_digest == subject.prospective_candidate_digest
    assert first.state == "NOT_READY"
    assert admission["owner"] == "PHASE_SOURCE"
    assert admission["state"] == "NOT_READY"
    assert admission["code"] == "PHASE_PROVIDER_NOT_READY"
    assert admission["source_projection"] is None
    assert [(item.owner, item.code) for item in first.blockers] == [
        ("PHASE_SOURCE", "PHASE_PROVIDER_NOT_READY"),
    ]
    assert module._PHASE_SOURCE_OWNER_STATE.source_catalog is module._AUDITED_PHASE_SOURCE_CATALOG
    assert module._PHASE_SOURCE_OWNER_STATE.factory_catalog is module._AUDITED_PHASE_SOURCE_FACTORY_CATALOG
    with pytest.raises(module.PhaseEvidenceError) as invalid_subject_error:
        module.observe_config6_generation(subject=replace(subject))
    assert invalid_subject_error.value.code == "PHASE_SOURCE_SUBJECT_INVALID"

    empty_registry = module.PhaseEvidenceProviderRegistry._from_runtime_resources()
    assert empty_registry._identity is module._PRODUCTION_REGISTRY_ID
    assert empty_registry.contracts == ()
    public_registry = module.PhaseEvidenceProviderRegistry()
    assert public_registry._identity is not module._PRODUCTION_REGISTRY_ID
    with module.pin_config6_generation(first):
        pass


def test_copy_tamper_foreign_subject_and_continuation_are_rejected(subject, phase_module):
    module = phase_module
    observed = module.observe_config6_generation(subject=subject)

    with pytest.raises(module.PhaseEvidenceError) as copied_error:
        with module.pin_config6_generation(replace(observed)):
            pass
    assert copied_error.value.code == "PHASE_SOURCE_GENERATION_STALE"

    tampered = module.observe_config6_generation(subject=subject)
    object.__setattr__(tampered, "source_state_digest", "f" * 64)
    with pytest.raises(module.PhaseEvidenceError) as tampered_error:
        with module.pin_config6_generation(tampered):
            pass
    assert tampered_error.value.code == "PHASE_SOURCE_GENERATION_STALE"

    changed_subject = replace(observed, subject_digest="e" * 64)
    with pytest.raises(module.PhaseEvidenceError) as subject_error:
        with module.pin_config6_generation(changed_subject):
            pass
    assert subject_error.value.code == "PHASE_SOURCE_GENERATION_STALE"

    foreign_module = _load_second_module(module)
    try:
        foreign = foreign_module.observe_config6_generation(subject=subject)
        with pytest.raises(module.PhaseEvidenceError) as foreign_error:
            with module.pin_config6_generation(foreign):
                pass
        assert foreign_error.value.code == "PHASE_SOURCE_GENERATION_STALE"
    finally:
        sys.modules.pop(foreign_module.__name__, None)

    with pytest.raises(module.PhaseEvidenceError) as continuation_error:
        with module.pin_config6_generation(observed, own_commit_continuation=object()):
            pass
    assert continuation_error.value.code == "PHASE_SOURCE_OWN_COMMIT_CONTINUATION_UNSUPPORTED"


def _load_second_module(module):
    module_name = f"_stage22_phase_foreign_{uuid.uuid4().hex}"
    spec = importlib.util.spec_from_file_location(module_name, Path(module.__file__))
    assert spec is not None and spec.loader is not None
    foreign = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = foreign
    spec.loader.exec_module(foreign)
    return foreign


def test_catalog_coverage_digest_and_controlled_entry_revocation_stay_not_ready(
    subject, phase_module,
):
    module = phase_module
    calls: list[str] = []
    initial = module.observe_config6_generation(subject=subject)
    controlled_registry = _controlled_selection_registry(module, calls)
    entry = controlled_registry._selection_entry
    assert entry._controlled is True
    assert controlled_registry._identity is not module._PRODUCTION_REGISTRY_ID
    assert controlled_registry._is_registered_selection_entry(entry) is True

    with module._phase_source_catalog_mutation():
        module._AUDITED_PHASE_SOURCE_CATALOG = module.MappingProxyType({type(entry): entry})
    covered = module.observe_config6_generation(subject=subject)
    assert covered.observation_generation == initial.observation_generation + 1
    assert covered.source_state_digest != initial.source_state_digest
    assert covered.state == "NOT_READY"
    assert [(item.owner, item.code) for item in covered.blockers] == [
        ("PHASE_SOURCE", "PHASE_PROVIDER_NOT_READY"),
    ]

    with pytest.raises(module.PhaseEvidenceError) as controlled_error:
        module.PhaseEvidenceProviderRegistry._from_audited_selection_entry(
            (entry.provider_contract,), entry,
            _token=module._PHASE_SELECTION_REGISTRY_FACTORY_TOKEN,
        )
    assert controlled_error.value.code == "PHASE_SELECTION_SOURCE_OWNER_NOT_REGISTERED"

    wider_registry = _controlled_selection_registry(
        module, calls, phase_ids=("CLOSE_AUCTION", "OPEN_AUCTION"),
    )
    wider_entry = wider_registry._selection_entry
    with module._phase_source_catalog_mutation():
        module._AUDITED_PHASE_SOURCE_CATALOG = module.MappingProxyType(
            {type(wider_entry): wider_entry},
        )
    wider = module.observe_config6_generation(subject=subject)
    assert wider.observation_generation == covered.observation_generation + 1
    assert wider.source_state_digest != covered.source_state_digest
    assert wider.state == "NOT_READY"

    with pytest.raises(module.PhaseEvidenceError) as removed_error:
        with module.pin_config6_generation(wider):
            with module._phase_source_catalog_mutation():
                module._AUDITED_PHASE_SOURCE_CATALOG = module.MappingProxyType({})
    assert removed_error.value.code == "PHASE_SOURCE_GENERATION_PIN_HELD"
    with module._phase_source_catalog_mutation():
        module._AUDITED_PHASE_SOURCE_CATALOG = module.MappingProxyType({})
    after_revoke = module.observe_config6_generation(subject=subject)
    assert after_revoke.observation_generation == wider.observation_generation + 1
    assert after_revoke.source_state_digest != wider.source_state_digest
    assert after_revoke.state == "NOT_READY"
    assert module._PHASE_SOURCE_OWNER_STATE.revocation_generation == 2
    assert calls == []

    with pytest.raises(module.PhaseEvidenceError) as stale_error:
        with module.pin_config6_generation(wider):
            pass
    assert stale_error.value.code == "PHASE_SOURCE_GENERATION_STALE"


def test_factory_catalog_observation_does_not_dispatch_factory(subject, phase_module):
    module = phase_module
    calls: list[str] = []
    module._stage22_factory_calls = calls
    exec(
        "def _stage22_factory(**kwargs):\n"
        "    _stage22_factory_calls.append('factory')\n"
        "    raise AssertionError('factory must not run during generation observation')\n",
        module.__dict__,
    )
    registration = module._AuditedPhaseSourceFactoryRegistration(
        provider_id="stage22.phase.provider",
        provider_contract_id="stage22.phase.provider.contract",
        contract_identity_sha256="a" * 64,
        exchanges=("SSE",),
        phase_ids=("CONTINUOUS",),
        factory_version="stage22-test@1",
        factory=module._stage22_factory,
        _token=module._PHASE_SOURCE_FACTORY_REGISTRATION_TOKEN,
    )
    with module._phase_source_catalog_mutation():
        module._AUDITED_PHASE_SOURCE_FACTORY_CATALOG = module.MappingProxyType(
            {registration.provider_contract_id: registration},
        )

    observed = module.observe_config6_generation(subject=subject)
    with module.pin_config6_generation(observed):
        pass
    assert observed.state == "NOT_READY"
    assert [(item.owner, item.code) for item in observed.blockers] == [
        ("PHASE_SOURCE", "PHASE_PROVIDER_NOT_READY"),
    ]
    with pytest.raises(module.PhaseEvidenceError) as rejected:
        module.PhaseEvidenceProviderRegistry._from_runtime_resources()
    assert rejected.value.code == "PHASE_PROVIDER_NOT_READY"
    assert calls == []

    with module._phase_source_catalog_mutation():
        module._AUDITED_PHASE_SOURCE_FACTORY_CATALOG = module.MappingProxyType({})
    current = module.observe_config6_generation(subject=subject)
    assert current.observation_generation == observed.observation_generation + 1
    with pytest.raises(module.PhaseEvidenceError) as stale_error:
        with module.pin_config6_generation(observed):
            pass
    assert stale_error.value.code == "PHASE_SOURCE_GENERATION_STALE"
    assert module._PHASE_SOURCE_OWNER_STATE.revocation_generation == 1
    assert calls == []


def test_pin_fences_same_thread_and_cross_thread_catalog_mutation(subject, phase_module):
    module = phase_module
    calls: list[str] = []
    controlled_registry = _controlled_selection_registry(module, calls)
    entry = controlled_registry._selection_entry
    observed = module.observe_config6_generation(subject=subject)
    attempting = threading.Event()
    acquired = threading.Event()
    mutation_errors: list[BaseException] = []

    def mutate() -> None:
        attempting.set()
        try:
            with module._phase_source_catalog_mutation():
                module._AUDITED_PHASE_SOURCE_CATALOG = module.MappingProxyType(
                    {type(entry): entry},
                )
                acquired.set()
        except BaseException as exc:  # surfaced in the main test thread
            mutation_errors.append(exc)

    worker = threading.Thread(target=mutate, daemon=True)
    with module.pin_config6_generation(observed):
        with pytest.raises(module.PhaseEvidenceError) as nested_error:
            with module._phase_source_catalog_mutation():
                pass
        assert nested_error.value.code == "PHASE_SOURCE_GENERATION_PIN_HELD"
        with pytest.raises(module.PhaseEvidenceError) as revoke_error:
            controlled_registry.revoke_phase_order_selection(object())
        assert revoke_error.value.code == "PHASE_SOURCE_GENERATION_PIN_HELD"
        worker.start()
        assert attempting.wait(2)
        assert not acquired.wait(0.1)

    worker.join(timeout=3)
    assert not worker.is_alive()
    assert not mutation_errors
    assert acquired.is_set()
    current = module.observe_config6_generation(subject=subject)
    assert current.observation_generation == observed.observation_generation + 1
    assert current.state == "NOT_READY"
    assert calls == []


def test_reload_uses_same_fence_rotates_nonce_and_stales_observation(subject, phase_module):
    module = phase_module
    observed = module.observe_config6_generation(subject=subject)
    state = module._PHASE_SOURCE_OWNER_STATE
    owner_lock = state.lock
    loader = module.__spec__.loader
    assert loader is not None

    with module.pin_config6_generation(observed):
        with pytest.raises(RuntimeError, match="PHASE_SOURCE_RELOAD_DURING_PIN"):
            loader.exec_module(module)
        attempting = threading.Event()
        completed = threading.Event()
        errors: list[BaseException] = []

        def reload_module() -> None:
            attempting.set()
            try:
                loader.exec_module(module)
            except BaseException as exc:
                errors.append(exc)
            finally:
                completed.set()

        worker = threading.Thread(target=reload_module, daemon=True)
        worker.start()
        assert attempting.wait(2)
        assert not completed.wait(0.1)

    worker.join(timeout=5)
    assert not worker.is_alive()
    assert not errors
    assert completed.is_set()
    assert state is module._PHASE_SOURCE_OWNER_STATE
    assert state.lock is owner_lock
    current = module.observe_config6_generation(subject=subject)
    assert current.owner_instance_nonce != observed.owner_instance_nonce
    assert current.observation_generation == observed.observation_generation + 1
    with pytest.raises(module.PhaseEvidenceError) as stale_error:
        with module.pin_config6_generation(observed):
            pass
    assert stale_error.value.code == "PHASE_SOURCE_GENERATION_STALE"


def test_supported_reload_preserves_original_registry_and_consumer_identity(subject):
    module = importlib.import_module("aq_next.data.paper_phase_evidence")
    consumer = importlib.import_module("aq_next.data.paper_market_data")
    original_registry_class = module.PhaseEvidenceProviderRegistry
    original_registry_identity = module._PRODUCTION_REGISTRY_ID
    original_module_classes = {
        name: value
        for name, value in vars(module).items()
        if type(value) is type and value.__module__ == module.__name__
    }
    original_factory_method = original_registry_class._from_runtime_resources.__func__
    original_registry = original_registry_class._from_runtime_resources()
    original_observation = module.observe_config6_generation(subject=subject)
    prior_reload_count = module._PHASE_SOURCE_OWNER_STATE.reload_count
    consumer_post_init = inspect.getsource(consumer.PhaseOrderResolution.__post_init__)
    assert "from aq_next.data.paper_phase_evidence import" in consumer_post_init
    assert "type(self.registry) is not PhaseEvidenceProviderRegistry" in consumer_post_init

    previous_trace = sys.gettrace()
    importlib.reload(module)

    assert sys.gettrace() is previous_trace
    current_registry_class = module.PhaseEvidenceProviderRegistry
    current_registry = current_registry_class._from_runtime_resources()
    current_observation = module.observe_config6_generation(subject=subject)
    for name, original_class in original_module_classes.items():
        assert getattr(module, name) is original_class, name
    assert current_registry_class is original_registry_class
    assert current_registry_class._from_runtime_resources.__func__ is not original_factory_method
    assert type(original_registry) is current_registry_class
    assert original_registry._identity is original_registry_identity
    assert module._PRODUCTION_REGISTRY_ID is original_registry_identity
    assert type(current_registry) is current_registry_class
    assert current_registry._identity is original_registry_identity
    assert module._PHASE_SOURCE_OWNER_STATE.registry_class is original_registry_class
    assert module._PHASE_SOURCE_OWNER_STATE.registry_identity is original_registry_identity
    assert module._PHASE_SOURCE_OWNER_STATE.reload_count == prior_reload_count + 1
    assert current_observation.owner_instance_nonce != original_observation.owner_instance_nonce
    assert current_observation.observation_generation == original_observation.observation_generation + 1
    with pytest.raises(module.PhaseEvidenceError) as stale_error:
        with module.pin_config6_generation(original_observation):
            pass
    assert stale_error.value.code == "PHASE_SOURCE_GENERATION_STALE"


@pytest.mark.parametrize("failed_class", ("PhaseEvidenceRequest", "PhasePhysicalScopeDecision"))
def test_reload_body_error_clears_issued_observations_and_requires_successful_retry(
    failed_class, subject, phase_module, monkeypatch,
):
    module = phase_module
    original_registry_class = module.PhaseEvidenceProviderRegistry
    original_registry_identity = module._PRODUCTION_REGISTRY_ID
    prior = module.observe_config6_generation(subject=subject)
    state = module._PHASE_SOURCE_OWNER_STATE
    loader = module.__spec__.loader
    assert loader is not None
    assert id(prior) in state.observations
    owner_lock = state.lock
    prior_reload_count = state.reload_count
    prior_abort_count = state.reload_abort_count
    original_factory_method = original_registry_class._from_runtime_resources.__func__
    previous_trace = sys.gettrace()
    original_dataclass = dataclasses.dataclass

    def fail_at_phase_request(_cls=None, **kwargs):
        def decorate(cls):
            if cls.__name__ == failed_class:
                raise RuntimeError(f"stage22-injected-reload-body-error:{failed_class}")
            return original_dataclass(cls, **kwargs)

        return decorate if _cls is None else decorate(_cls)

    monkeypatch.setattr(dataclasses, "dataclass", fail_at_phase_request)
    with pytest.raises(
        RuntimeError, match=f"stage22-injected-reload-body-error:{failed_class}",
    ):
        loader.exec_module(module)

    assert sys.gettrace() is previous_trace
    assert state.lock is owner_lock
    assert owner_lock.acquire(timeout=0.5)
    owner_lock.release()
    assert state.healthy is False
    assert state.reloading is False
    assert state.reload_failed is True
    assert state.reload_count == prior_reload_count
    assert state.reload_abort_count == prior_abort_count + 1
    assert state.pending_registry_class is None
    assert state.observations == {}
    assert state.nonce is None
    assert state.last_digest is None
    assert module.PhaseEvidenceProviderRegistry is original_registry_class
    assert module._PRODUCTION_REGISTRY_ID is original_registry_identity
    assert original_registry_class._from_runtime_resources.__func__ is original_factory_method
    with pytest.raises(module.PhaseEvidenceError) as unhealthy_error:
        module.observe_config6_generation(subject=subject)
    assert unhealthy_error.value.code == "PHASE_SOURCE_OWNER_STATE_UNAVAILABLE"

    monkeypatch.setattr(dataclasses, "dataclass", original_dataclass)
    loader.exec_module(module)
    current = module.observe_config6_generation(subject=subject)
    assert state.healthy is True
    assert state.reloading is False
    assert state.reload_failed is False
    assert state.reload_count == prior_reload_count + 1
    assert state.reload_abort_count == prior_abort_count + 1
    assert current.owner_instance_nonce != prior.owner_instance_nonce
    assert current.observation_generation == prior.observation_generation + 1
    assert id(prior) not in state.observations
    assert type(module.PhaseEvidenceProviderRegistry._from_runtime_resources()) is original_registry_class
