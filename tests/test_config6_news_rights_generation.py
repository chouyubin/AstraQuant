from __future__ import annotations

import copy
import hashlib
import importlib
import json
import os
from pathlib import Path
import sys
import threading
from types import MappingProxyType, SimpleNamespace

import pytest

import aq_next
import aq_next.data.equity_disclosures as disclosures
import aq_next.paper_runtime_resources as resources_module
from aq_next.data.equity_disclosures import EquityDisclosureProviderRegistry as IMPORTED_REGISTRY
from aq_next.paper_account_config import (
    Config6ProspectiveSubject,
    build_config6_prospective_candidate_v2,
    build_config6_prospective_subject,
)
from aq_next.paper_runtime_resources import PaperRuntimeResources
from test_paper_application_config6_static_open import _make_account


ACCOUNT_ID = "paper-account-stage25-news-rights"


def test_product_resources_keeps_public_notice_host_separate_from_formal_news(
    configured_news_owner, monkeypatch,
):
    from aq_next.data.cninfo_disclosure_adapter import CNInfoPublicObservationAcquirer, CNInfoPublicNoticeService
    from test_disclosure_source_archive import _FakeCNInfoPublicSource, _public_page

    profile, lease, _bootstrap, _body, _application, resources = configured_news_owner
    source = _FakeCNInfoPublicSource({1: _public_page(0, [])})
    monkeypatch.setattr(CNInfoPublicObservationAcquirer, "_open_https", staticmethod(source))
    assert type(resources.cninfo_public_notices) is CNInfoPublicNoticeService
    assert resources.cninfo_public_notices._profile_lease is lease
    before = dict(resources.equity_disclosure_readiness)
    assert before["state"] == "NOT_READY"
    result = resources.cninfo_public_notices.query_notices({
        "instrument_id": "CN.SH.600519",
        "start_at": "2026-10-09T00:00:00+08:00",
        "end_at": "2026-10-10T00:00:00+08:00",
    })
    assert result["data_status"] == "EMPTY_OBSERVATION"
    assert result["coverage_status"] == "UNKNOWN" and result["model_input_authorized"] is False
    assert resources.equity_disclosure_registry.provider_contract_ids == ()
    assert resources.equity_disclosure_readiness == before
    assert resources.cninfo_public_notices.read_notices({"receipt_ref": result["receipt_ref"]}) == result
    assert len(source.requests) == 2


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


def _subject(account_id: str = ACCOUNT_ID) -> Config6ProspectiveSubject:
    candidate = build_config6_prospective_candidate_v2(seed_payload=_seed(account_id))
    return build_config6_prospective_subject(candidate)


def _error_code(call, expected: str) -> None:
    with pytest.raises(disclosures.DisclosureCoverageError) as rejected:
        call()
    assert rejected.value.code == expected


def _blocker_pairs(observation) -> tuple[tuple[str, str], ...]:
    return tuple((item.owner, item.code) for item in observation.blockers)


def _contract(calls: list[str]) -> disclosures.DisclosureProviderContract:
    class Adapter:
        def fetch_disclosures(self, *_args, **_kwargs):
            calls.append("provider")
            raise AssertionError("generation observation invoked the provider")

    def forbidden(name: str):
        def invoke(*_args, **_kwargs):
            calls.append(name)
            raise AssertionError(f"generation observation invoked {name}")
        return invoke

    return disclosures.DisclosureProviderContract(
        provider_contract_id="CONTROLLED_STAGE25_NEWS/1",
        adapter_type=Adapter,
        adapter=Adapter(),
        read_evidence=forbidden("evidence_reader"),
        read_artifact=forbidden("artifact_reader"),
        extract_text=forbidden("text_extractor"),
        extractor_contract_id="CONTROLLED_STAGE25_EXTRACTOR/1",
        verify_trusted_clock=forbidden("clock_reader"),
        record_acquisition=forbidden("acquisition_writer"),
    )


def _controlled_source(
    provider_contract_id: str,
    *,
    source_generation: int = 1,
    rights_generation: int = 1,
    evidence_digest: str = "e" * 64,
    qualification: str = "CONTROLLED",
):
    return disclosures._StaticModelQualificationRightsSource(
        provider_contract_id=provider_contract_id,
        source_generation=source_generation,
        rights_generation=rights_generation,
        evidence_digest=evidence_digest,
        permitted_uses=(disclosures.REMOTE_MODEL_INPUT,),
        supports_all_configured_equities=True,
        qualification=qualification,
        _token=disclosures._STATIC_MODEL_RIGHTS_SOURCE_TOKEN,
    )


@pytest.fixture
def configured_news_owner(tmp_path, monkeypatch):
    def unavailable_clock(**_kwargs):
        raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)
    profile, lease, bootstrap, body = _make_account(
        tmp_path, monkeypatch, "stage25-controlled-rights", explicit_grant=True,
    )
    try:
        bootstrap.open_paper_application(command_key="stage25-news-open")
        bootstrap.bind_execution_policy(command_key="stage25-news-bind")
        application = bootstrap.paper_application
        resources = bootstrap._paper_resources
        assert application is not None and resources is not None
        application._scheduler_stop.set()
        application._scheduler_wake.set()
        application._research_stop.set()
        application._research_wake.set()
        for worker in (application._scheduler_thread, application._research_thread):
            if worker is not None:
                worker.join(10)
                assert not worker.is_alive()
        yield profile, lease, bootstrap, body, application, resources
    finally:
        bootstrap.close()
        lease.close()


def _rights_inputs(resources, application, lease) -> dict[str, object]:
    scope = PaperRuntimeResources.model_qualification_probe_scope(
        resources,
        application=application,
        profile_lease=lease,
        execution_policy=application.spec.policy,
    )
    return {
        "resources": resources,
        "application": application,
        "profile_lease": lease,
        "execution_policy": application.spec.policy,
        "configuration_digest": scope.configuration_digest,
        "resource_binding_digest": scope.resource_binding_digest,
        "qualified_scope_digest": scope.qualified_scope_digest,
        "symbols": scope.symbols,
        "purpose": "MODEL_QUALIFICATION",
    }


def _install_controlled_rights(registry, monkeypatch, calls):
    contract = _contract(calls)
    registry._contracts = MappingProxyType({contract.provider_contract_id: contract})
    source = _controlled_source(contract.provider_contract_id)
    monkeypatch.setattr(
        disclosures, "_AUDITED_STATIC_MODEL_QUALIFICATION_SOURCES",
        MappingProxyType({contract.provider_contract_id: source}),
    )
    return contract


def test_actual_pytest_process_hash_binding(tmp_path):
    candidate_root = Path(__file__).resolve().parents[1]
    source_path = Path(disclosures.__file__).resolve(strict=True)
    test_path = Path(__file__).resolve(strict=True)
    expected_source_path = (
        candidate_root / "src" / "aq_next" / "data" / "equity_disclosures.py"
    ).resolve(strict=True)
    expected_test_path = (
        candidate_root / "tests" / "test_config6_news_rights_generation.py"
    ).resolve(strict=True)
    source_sha256 = hashlib.sha256(source_path.read_bytes()).hexdigest()
    test_sha256 = hashlib.sha256(test_path.read_bytes()).hexdigest()
    assert source_path == expected_source_path
    assert test_path == expected_test_path
    assert Path(aq_next.__file__).resolve(strict=True).is_relative_to(candidate_root)
    assert source_sha256 == os.environ["AQ_STAGE25_EXPECTED_NEWS_RIGHTS_SOURCE_SHA256"]
    assert test_sha256 == os.environ["AQ_STAGE25_EXPECTED_GENERATION_TEST_SHA256"]

    data_dir = Path(os.environ["AQ_NEXT_DATA_DIR"]).resolve(strict=True)
    report = {
        "schema": "AQN-STAGE25-PYTEST-SOURCE-BINDING/1",
        "source": {"path": str(source_path), "sha256": source_sha256},
        "test": {"path": str(test_path), "sha256": test_sha256},
        "package": {"path": str(Path(aq_next.__file__).resolve(strict=True))},
        "process_id": os.getpid(),
        "working_directory": str(Path.cwd().resolve()),
        "pythonpath": os.environ.get("PYTHONPATH", ""),
        "pycache_prefix": sys.pycache_prefix,
        "dont_write_bytecode": sys.dont_write_bytecode,
    }
    (data_dir / "stage25-actual-pytest-source-binding.json").write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8",
    )


def test_empty_original_registry_is_stable_read_only_and_not_ready(tmp_path):
    registry = disclosures.EquityDisclosureProviderRegistry(())
    subject = _subject()
    before = tuple(tmp_path.rglob("*"))

    first = registry.observe_config6_generation(subject=subject)
    second = registry.observe_config6_generation(subject=subject)
    candidate = build_config6_prospective_candidate_v2(seed_payload=_seed())
    admission = registry.admit_candidate(candidate, subject=subject)
    assert admission["owner"] == "NEWS_RIGHTS"
    assert admission["state"] == "NOT_READY"
    assert admission["code"] == "PAPER_CONFIG6_NEWS_SOURCE_NOT_READY"
    assert admission["source_projection"] is None

    expected = (
        ("NEWS_RIGHTS", "PAPER_CONFIG6_NEWS_SOURCE_NOT_READY"),
        ("NEWS_RIGHTS", "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY"),
    )
    assert first.state == second.state == "NOT_READY"
    assert first.observation_generation == second.observation_generation == 1
    assert first.owner_instance_nonce == second.owner_instance_nonce
    assert first.source_state_digest == second.source_state_digest
    assert first.subject_digest == subject.prospective_candidate_digest
    assert _blocker_pairs(first) == _blocker_pairs(second) == expected
    assert tuple(tmp_path.rglob("*")) == before
    with registry.pin_config6_generation(first):
        pass


def test_registered_metadata_drift_advances_original_owner_generation():
    calls: list[str] = []
    contract = _contract(calls)
    registry = disclosures.EquityDisclosureProviderRegistry((contract,))
    subject = _subject()
    first = registry.observe_config6_generation(subject=subject)
    assert first.state == "NOT_READY"
    assert _blocker_pairs(first) == (
        ("NEWS_RIGHTS", "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY"),
    )
    assert calls == []

    # The original contract catalog is immutable and has no public register API.
    # Exercise a controlled registration-set transition under its original RLock.
    with registry._static_model_rights_lock:
        registry._contracts = MappingProxyType({})
    empty = registry.observe_config6_generation(subject=subject)
    assert empty.observation_generation == first.observation_generation + 1
    assert empty.source_state_digest != first.source_state_digest
    assert _blocker_pairs(empty) == (
        ("NEWS_RIGHTS", "PAPER_CONFIG6_NEWS_SOURCE_NOT_READY"),
        ("NEWS_RIGHTS", "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY"),
    )
    _error_code(
        lambda: _pin(registry, first),
        "PAPER_CONFIG6_NEWS_SOURCE_GENERATION_STALE",
    )

    with registry._static_model_rights_lock:
        registry._contracts = MappingProxyType({contract.provider_contract_id: contract})
    restored = registry.observe_config6_generation(subject=subject)
    assert restored.observation_generation == empty.observation_generation + 1
    assert _blocker_pairs(restored) == _blocker_pairs(first)
    assert calls == []


def _pin(registry, observation):
    with registry.pin_config6_generation(observation):
        return None


def test_static_rights_catalog_drift_advances_generation_without_qualifying(
    monkeypatch,
):
    calls: list[str] = []
    contract = _contract(calls)
    registry = disclosures.EquityDisclosureProviderRegistry((contract,))
    subject = _subject()
    before = registry.observe_config6_generation(subject=subject)
    legacy_generation = registry._static_model_rights_generation

    # These immutable CONTROLLED mappings exercise original catalog projection
    # drift without asserting SOURCE qualification or changing a production API.
    first_source = _controlled_source(contract.provider_contract_id)
    with registry._static_model_rights_lock:
        monkeypatch.setattr(
            disclosures, "_AUDITED_STATIC_MODEL_QUALIFICATION_SOURCES",
            MappingProxyType({contract.provider_contract_id: first_source}),
        )
    first_catalog = registry.observe_config6_generation(subject=subject)
    assert first_catalog.observation_generation == before.observation_generation + 1
    assert first_catalog.source_state_digest != before.source_state_digest
    assert first_catalog.state == "NOT_READY"
    assert _blocker_pairs(first_catalog) == (
        ("NEWS_RIGHTS", "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY"),
    )
    _error_code(
        lambda: _pin(registry, before),
        "PAPER_CONFIG6_NEWS_SOURCE_GENERATION_STALE",
    )

    second_source = _controlled_source(
        contract.provider_contract_id,
        source_generation=2,
        rights_generation=2,
        evidence_digest="f" * 64,
    )
    with registry._static_model_rights_lock:
        monkeypatch.setattr(
            disclosures, "_AUDITED_STATIC_MODEL_QUALIFICATION_SOURCES",
            MappingProxyType({contract.provider_contract_id: second_source}),
        )
    second_catalog = registry.observe_config6_generation(subject=subject)
    assert second_catalog.observation_generation == first_catalog.observation_generation + 1
    assert second_catalog.source_state_digest != first_catalog.source_state_digest
    assert second_catalog.state == "NOT_READY"
    assert registry._static_model_rights_generation == legacy_generation


def test_admit_candidate_projects_static_news_catalog_without_callbacks(monkeypatch):
    calls: list[str] = []
    candidate = build_config6_prospective_candidate_v2(seed_payload=_seed())
    subject = build_config6_prospective_subject(candidate)
    registry = disclosures.EquityDisclosureProviderRegistry(())
    contract = _contract(calls)
    contract_catalog = MappingProxyType({contract.provider_contract_id: contract})
    with registry._static_model_rights_lock:
        registry._contracts = contract_catalog
    source = _controlled_source(
        contract.provider_contract_id,
        qualification="SOURCE",
    )
    monkeypatch.setattr(
        disclosures,
        "_AUDITED_STATIC_MODEL_QUALIFICATION_SOURCES",
        MappingProxyType({contract.provider_contract_id: source}),
    )

    result = registry.admit_candidate(candidate, subject=subject)

    assert result["owner"] == "NEWS_RIGHTS"
    assert result["state"] == "ADMISSIBLE"
    assert result["prospective_candidate_digest"] == candidate.prospective_candidate_digest
    assert result["owner_generation"] >= 1
    assert result["revocation_generation"] == 0
    assert result["code"] is None
    observed = registry.observe_config6_generation(subject=subject)
    projection = result["source_projection"]
    assert observed.state == "READY"
    assert observed.blockers == ()
    assert observed.observation_generation == result["owner_generation"]
    assert observed.source_state_digest == projection["owner_source_state_digest"]
    assert set(projection) == {
        "news_source_provider_contract_ids",
        "owner_source_state_digest",
    }
    assert projection["news_source_provider_contract_ids"] == [
        contract.provider_contract_id,
    ]
    assert len(projection["owner_source_state_digest"]) == 64
    assert calls == []
    assert calls == []
    with registry.pin_config6_generation(observed):
        pass


def test_observation_requires_exact_issuer_subject_and_untampered_object():
    registry = disclosures.EquityDisclosureProviderRegistry(())
    foreign = disclosures.EquityDisclosureProviderRegistry(())
    subject = _subject()
    observation = registry.observe_config6_generation(subject=subject)

    assert observation.subject_digest == subject.prospective_candidate_digest
    with registry.pin_config6_generation(observation):
        pass
    _error_code(
        lambda: registry.observe_config6_generation(subject=copy.copy(subject)),
        "PAPER_CONFIG6_NEWS_SOURCE_SUBJECT_INVALID",
    )
    _error_code(
        lambda: registry.observe_config6_generation(subject=object()),
        "PAPER_CONFIG6_NEWS_SOURCE_SUBJECT_INVALID",
    )
    _error_code(
        lambda: _pin(registry, copy.copy(observation)),
        "PAPER_CONFIG6_NEWS_SOURCE_OBSERVATION_INVALID",
    )
    _error_code(
        lambda: _pin(foreign, observation),
        "PAPER_CONFIG6_NEWS_SOURCE_OBSERVATION_INVALID",
    )
    with pytest.raises(disclosures.DisclosureCoverageError) as continuation:
        with registry.pin_config6_generation(
            observation, own_commit_continuation=object(),
        ):
            pass
    assert continuation.value.code == (
        "PAPER_CONFIG6_NEWS_SOURCE_OWN_COMMIT_CONTINUATION_UNSUPPORTED"
    )

    object.__setattr__(observation, "subject_digest", "f" * 64)
    _error_code(
        lambda: _pin(registry, observation),
        "PAPER_CONFIG6_NEWS_SOURCE_OBSERVATION_INVALID",
    )


def test_owner_reconstruction_and_process_mismatch_fail_closed(monkeypatch):
    subject = _subject()
    original = disclosures.EquityDisclosureProviderRegistry(())
    observation = original.observe_config6_generation(subject=subject)
    reconstructed = disclosures.EquityDisclosureProviderRegistry(())
    _error_code(
        lambda: _pin(reconstructed, observation),
        "PAPER_CONFIG6_NEWS_SOURCE_OBSERVATION_INVALID",
    )

    state = disclosures._news_rights_owner_state(original)
    object.__setattr__(reconstructed, disclosures._NEWS_RIGHTS_OWNER_STATE_ATTR, state)
    _error_code(
        lambda: reconstructed.observe_config6_generation(subject=subject),
        "PAPER_CONFIG6_NEWS_SOURCE_OWNER_STATE_INVALID",
    )

    other = disclosures.EquityDisclosureProviderRegistry(())
    other.observe_config6_generation(subject=subject)
    current_pid = disclosures.os.getpid()
    monkeypatch.setattr(
        disclosures, "os", SimpleNamespace(getpid=lambda: current_pid + 1),
    )
    _error_code(
        lambda: other.observe_config6_generation(subject=subject),
        "PAPER_CONFIG6_NEWS_SOURCE_OWNER_PROCESS_MISMATCH",
    )


def test_same_thread_mutation_is_rejected_and_cross_thread_mutation_waits_for_pin():
    registry = disclosures.EquityDisclosureProviderRegistry(())
    subject = _subject()
    first = registry.observe_config6_generation(subject=subject)
    attempted = threading.Event()
    finished = threading.Event()
    errors: list[BaseException] = []

    def revoke_from_other_thread():
        attempted.set()
        try:
            registry.revoke_all_static_model_qualification_rights()
        except BaseException as exc:
            errors.append(exc)
        finally:
            finished.set()

    worker = threading.Thread(target=revoke_from_other_thread, daemon=True)
    with registry.pin_config6_generation(first):
        nested = registry.observe_config6_generation(subject=subject)
        assert nested.observation_generation == first.observation_generation
        _error_code(
            registry.revoke_all_static_model_qualification_rights,
            "PAPER_CONFIG6_NEWS_SOURCE_OWNER_PINNED",
        )
        worker.start()
        assert attempted.wait(5)
        assert not finished.wait(0.1)

    worker.join(10)
    assert not worker.is_alive()
    assert errors == []
    after = registry.observe_config6_generation(subject=subject)
    assert after.observation_generation == first.observation_generation + 1
    assert after.source_state_digest != first.source_state_digest
    _error_code(
        lambda: _pin(registry, first),
        "PAPER_CONFIG6_NEWS_SOURCE_GENERATION_STALE",
    )


def test_static_rights_issue_revalidate_and_revoke_advance_news_generation(
    configured_news_owner, monkeypatch,
):
    _profile, lease, _bootstrap, _body, application, resources = configured_news_owner
    registry = resources.equity_disclosure_registry
    assert type(registry) is IMPORTED_REGISTRY
    calls: list[str] = []
    _install_controlled_rights(registry, monkeypatch, calls)
    inputs = _rights_inputs(resources, application, lease)
    subject = _subject()

    before = registry.observe_config6_generation(subject=subject)
    assert before.state == "NOT_READY"
    assert _blocker_pairs(before) == (
        ("NEWS_RIGHTS", "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY"),
    )
    legacy_generation = registry._static_model_rights_generation
    capability = IMPORTED_REGISTRY.issue_static_model_qualification_rights(
        registry, **inputs,
    )
    assert type(capability) is disclosures.StaticQualifiedDisclosureRightsCapability
    issued = registry.observe_config6_generation(subject=subject)
    assert issued.observation_generation == before.observation_generation + 1
    assert issued.source_state_digest != before.source_state_digest
    assert registry._static_model_rights_generation == legacy_generation
    assert issued.state == "NOT_READY"
    assert _blocker_pairs(issued) == (
        ("NEWS_RIGHTS", "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY"),
    )
    _error_code(
        lambda: _pin(registry, before),
        "PAPER_CONFIG6_NEWS_SOURCE_GENERATION_STALE",
    )

    with registry.pin_config6_generation(issued):
        assert IMPORTED_REGISTRY.revalidate_static_model_qualification_rights(
            registry, capability, **inputs,
        ) is capability
        _error_code(
            lambda: IMPORTED_REGISTRY.revoke_static_model_qualification_rights(
                registry, capability,
            ),
            "PAPER_CONFIG6_NEWS_SOURCE_OWNER_PINNED",
        )

    IMPORTED_REGISTRY.revoke_static_model_qualification_rights(registry, capability)
    revoked = registry.observe_config6_generation(subject=subject)
    assert revoked.observation_generation == issued.observation_generation + 1
    assert revoked.source_state_digest != issued.source_state_digest
    assert registry._static_model_rights_generation == legacy_generation
    assert registry._static_model_rights_revocation_generation == 1
    assert revoked.state == "NOT_READY"
    assert calls == []


def test_failed_reload_is_refused_while_pinned_and_successful_reload_stales_ticket():
    registry = disclosures.EquityDisclosureProviderRegistry(())
    subject = _subject()
    observation = registry.observe_config6_generation(subject=subject)
    retained_class = IMPORTED_REGISTRY

    with registry.pin_config6_generation(observation):
        with pytest.raises(RuntimeError, match="NEWS_RIGHTS_RELOAD_DURING_OWNER_OPERATION"):
            importlib.reload(disclosures)
        assert disclosures.EquityDisclosureProviderRegistry is retained_class

    with registry.pin_config6_generation(observation):
        pass
    importlib.reload(disclosures)
    assert disclosures.EquityDisclosureProviderRegistry is retained_class
    assert type(registry) is retained_class
    _error_code(
        lambda: _pin(registry, observation),
        "PAPER_CONFIG6_NEWS_SOURCE_GENERATION_STALE",
    )
    refreshed = registry.observe_config6_generation(subject=subject)
    assert refreshed.observation_generation == 1
    assert refreshed.owner_instance_nonce != observation.owner_instance_nonce
