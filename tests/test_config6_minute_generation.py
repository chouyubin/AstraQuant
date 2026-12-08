from __future__ import annotations

import copy
import hashlib
import importlib.util
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import threading
from types import SimpleNamespace
import uuid

import pytest

from aq_next.paper_account_config import (
    Config6ProspectiveSubject,
    build_config6_prospective_candidate_v2,
    build_config6_prospective_subject,
)


ACCOUNT_ID = "paper-account-stage23-minute"


def _seed() -> dict[str, object]:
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
def subject() -> Config6ProspectiveSubject:
    candidate = build_config6_prospective_candidate_v2(seed_payload=_seed())
    return build_config6_prospective_subject(candidate)


def _load_minute_module(source: Path, module_name: str):
    spec = importlib.util.spec_from_file_location(module_name, source)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        sys.modules.pop(module_name, None)
        raise
    return module


@pytest.fixture
def minute_module():
    candidate_root = Path(__file__).resolve().parents[1]
    source = candidate_root / "src" / "aq_next" / "data" / "paper_market_data.py"
    module_name = f"_stage23_minute_source_{uuid.uuid4().hex}"
    module = _load_minute_module(source, module_name)
    try:
        yield module
    finally:
        sys.modules.pop(module_name, None)


def test_actual_pytest_process_hash_binding(minute_module):
    def required_setting(name):
        value = os.getenv(name)
        if not value:
            pytest.fail(f"Required test setting is missing: {name}", pytrace=False)
        return value

    expected_source_hash = required_setting("AQ_STAGE23_EXPECTED_MARKET_SOURCE_SHA256")
    expected_test_hash = required_setting("AQ_STAGE23_EXPECTED_GENERATION_TEST_SHA256")
    source_path = Path(minute_module.__file__).resolve(strict=True)
    test_path = Path(__file__).resolve(strict=True)
    source_hash = hashlib.sha256(source_path.read_bytes()).hexdigest()
    test_hash = hashlib.sha256(test_path.read_bytes()).hexdigest()
    expected_source_path = (
        test_path.resolve().parents[1]
        / "src" / "aq_next" / "data" / "paper_market_data.py"
    )
    assert source_path == expected_source_path.resolve(strict=True)
    if source_hash != expected_source_hash:
        pytest.fail("Market data source hash differs from the expected hash", pytrace=False)
    if test_hash != expected_test_hash:
        pytest.fail("Generation test hash differs from the expected hash", pytrace=False)

    data_dir = Path(required_setting("AQ_NEXT_DATA_DIR")).resolve(strict=True)
    report = {
        "schema": "AQN-STAGE23-PYTEST-SOURCE-BINDING/1",
        "source": {"path": str(source_path), "sha256": source_hash},
        "test": {"path": str(test_path), "sha256": test_hash},
        "process_id": os.getpid(),
        "working_directory": str(Path.cwd().resolve()),
    }
    (data_dir / "stage23-actual-pytest-source-binding.json").write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def test_empty_original_registry_has_stable_real_generation_and_blockers(
    subject, minute_module,
):
    module = minute_module
    assert module._REGISTERED_PARTIAL_SOURCE_PROVIDERS == {}
    assert module.registered_minute_bar_source_provider_contract_ids() == ()

    first = module.observe_config6_generation(subject=subject)
    second = module.observe_config6_generation(subject=subject)
    assert first.owner_id == "MINUTE_SOURCE"
    assert first.observation_generation == 1
    assert len(first.owner_instance_nonce) == 64
    assert first.owner_instance_nonce == first.owner_instance_nonce.lower()
    assert second.owner_instance_nonce == first.owner_instance_nonce
    assert second.observation_generation == first.observation_generation
    assert second.source_state_digest == first.source_state_digest
    assert first.subject_digest == subject.prospective_candidate_digest
    assert first.state == "NOT_READY"
    assert [(item.owner, item.code) for item in first.blockers] == [
        ("MINUTE_SOURCE", "ACCOUNT_CONFIG_MINUTE_SOURCE_NOT_READY"),
        ("MINUTE_SOURCE", "PAPER_PARTIAL_SOURCE_NOT_READY"),
    ]
    candidate = build_config6_prospective_candidate_v2(seed_payload=_seed())
    admission = module.admit_candidate(candidate, subject=subject)
    assert admission["owner"] == "MINUTE_SOURCE"
    assert admission["state"] == "NOT_READY"
    assert admission["code"] == "ACCOUNT_CONFIG_MINUTE_SOURCE_NOT_READY"
    assert admission["source_projection"] is None
    with module.pin_config6_generation(first):
        pass


def test_admit_candidate_projects_exact_controlled_minute_catalog_without_provider_calls(
    minute_module, monkeypatch,
):
    module = minute_module
    candidate = build_config6_prospective_candidate_v2(seed_payload=_seed())
    subject = build_config6_prospective_subject(candidate)
    provider_type = type("ControlledConfig6MinuteProvider", (), {})
    registration = module.MappingProxyType({
        provider_type: ("controlled.minute", "controlled.minute.contract"),
    })
    state = module._MINUTE_SOURCE_OWNER_STATE
    monkeypatch.setattr(state, "registry", registration)
    monkeypatch.setattr(module, "_REGISTERED_PARTIAL_SOURCE_PROVIDERS", registration)

    result = module.admit_candidate(candidate, subject=subject)

    assert result["owner"] == "MINUTE_SOURCE"
    assert result["state"] == "ADMISSIBLE"
    assert result["prospective_candidate_digest"] == candidate.prospective_candidate_digest
    assert result["owner_generation"] >= 1
    assert result["revocation_generation"] >= 0
    assert result["code"] is None
    projection = result["source_projection"]
    observed = module.observe_config6_generation(subject=subject)
    assert observed.state == "READY"
    assert observed.blockers == ()
    assert observed.observation_generation == result["owner_generation"]
    assert observed.source_state_digest == projection["owner_source_state_digest"]
    assert set(projection) == {
        "minute_bar_source_provider_contract_ids",
        "owner_source_state_digest",
    }
    assert projection["minute_bar_source_provider_contract_ids"] == [
        "controlled.minute.contract",
    ]
    assert len(projection["owner_source_state_digest"]) == 64
    assert state.registry is registration
    assert module._REGISTERED_PARTIAL_SOURCE_PROVIDERS is registration
    with module.pin_config6_generation(observed):
        pass


def test_observe_and_pin_do_not_touch_clock_factories_or_provider_callbacks(
    subject, minute_module,
):
    module = minute_module
    calls: list[str] = []

    class CallbackProvider:
        @property
        def provider_id(self):
            calls.append("provider_id")
            return "controlled.minute"

        def partial_bar_evidence_contract(self):
            calls.append("partial_contract")
            return {}

        def minute_bar_source_contract(self):
            calls.append("minute_contract")
            return {}

    def clock():
        calls.append("clock")
        raise AssertionError("minute generation must not acquire a clock")

    def factory():
        calls.append("factory")
        raise AssertionError("minute generation must not construct a provider")

    owner = module.ObservedPaperMarketData(
        (), clock, financials_provider=object(), provider_factories=(factory,),
    )
    provider = CallbackProvider()
    assert module._minute_source_select_provider(owner, provider) is True
    before = tuple(calls)
    observed = module.observe_config6_generation(subject=subject)
    with module.pin_config6_generation(observed):
        pass

    assert tuple(calls) == before == ()
    assert owner._manual_quote_generation == 1
    assert observed.state == "NOT_READY"
    assert module.registered_minute_bar_source_provider_contract_ids() == ()


def test_source_selection_changes_digest_and_stales_prior_ticket(subject, minute_module):
    module = minute_module
    owner = module.ObservedPaperMarketData(
        (), lambda: pytest.fail("clock must not run"),
        financials_provider=object(), provider_factories=(),
    )
    before = module.observe_config6_generation(subject=subject)
    provider = object()
    assert module._minute_source_select_provider(owner, provider) is True
    assert owner._manual_quote_generation == 1
    after = module.observe_config6_generation(subject=subject)

    assert after.observation_generation == before.observation_generation + 1
    assert after.source_state_digest != before.source_state_digest
    assert after.state == "NOT_READY"
    with pytest.raises(module.PaperMarketDataError) as stale_error:
        with module.pin_config6_generation(before):
            pass
    assert stale_error.value.code == "PAPER_MINUTE_SOURCE_GENERATION_STALE"

    with module.pin_config6_generation(after):
        with module.pin_config6_generation(after):
            pass
    assert module._minute_source_select_provider(owner, provider) is False
    assert owner._manual_quote_generation == 1
    stable = module.observe_config6_generation(subject=subject)
    assert stable.observation_generation == after.observation_generation
    assert module._minute_source_select_provider(owner, None) is True
    assert owner._manual_quote_generation == 2
    assert module.observe_config6_generation(subject=subject).observation_generation == (
        after.observation_generation + 1
    )


def test_probe_selection_uses_original_quote_generation_and_owner_fence(
    subject, minute_module,
):
    module = minute_module
    calls: list[str] = []
    now = datetime(2026, 10, 14, 10, 0, tzinfo=timezone(timedelta(hours=8)))

    class ProbeProvider:
        def snapshot_document(self, *_args, **_kwargs):
            calls.append("snapshot_document")

    provider = ProbeProvider()

    def factory():
        calls.append("provider_factory")
        return provider

    owner = module.ObservedPaperMarketData(
        ("600000.SH",), lambda: calls.append("clock"),
        financials_provider=object(), provider_factories=(factory,),
    )
    owner._now = lambda: now
    owner._reading = lambda: SimpleNamespace(upper=now, origin="CONTROLLED_CLOCK")
    owner._fetch = lambda *_args, **_kwargs: ((), (), ())
    owner._align_daily = lambda raw, adjusted, **_kwargs: (raw, adjusted)
    before = module.observe_config6_generation(subject=subject)

    assert owner.probe() is True
    assert owner.provider is provider
    assert owner._manual_quote_generation == 1
    assert calls == ["provider_factory", "snapshot_document"]
    after = module.observe_config6_generation(subject=subject)
    assert after.observation_generation == before.observation_generation + 1
    assert after.source_state_digest != before.source_state_digest
    assert after.state == "NOT_READY"
    assert calls == ["provider_factory", "snapshot_document"]


def test_copy_tamper_foreign_subject_and_continuation_are_rejected(subject, minute_module):
    module = minute_module
    observed = module.observe_config6_generation(subject=subject)
    copied = copy.copy(observed)
    with pytest.raises(module.PaperMarketDataError):
        with module.pin_config6_generation(copied):
            pass

    tampered = copy.copy(observed)
    object.__setattr__(tampered, "source_state_digest", "0" * 64)
    with pytest.raises(module.PaperMarketDataError):
        with module.pin_config6_generation(tampered):
            pass

    with pytest.raises(module.PaperMarketDataError):
        module.observe_config6_generation(subject=Config6ProspectiveSubject(**{
            field: getattr(subject, field)
            for field in subject.__dataclass_fields__
        }))

    foreign_name = f"_stage23_foreign_minute_source_{uuid.uuid4().hex}"
    foreign = _load_minute_module(Path(module.__file__), foreign_name)
    try:
        foreign_observation = foreign.observe_config6_generation(subject=subject)
        with pytest.raises(module.PaperMarketDataError):
            with module.pin_config6_generation(foreign_observation):
                pass
    finally:
        sys.modules.pop(foreign_name, None)

    with pytest.raises(module.PaperMarketDataError) as continuation_error:
        with module.pin_config6_generation(
            observed, own_commit_continuation=object(),
        ):
            pass
    assert continuation_error.value.code == (
        "PAPER_MINUTE_SOURCE_OWN_COMMIT_CONTINUATION_UNSUPPORTED"
    )


def test_same_and_cross_thread_pins_hold_original_owner_fence(subject, minute_module):
    module = minute_module
    observed = module.observe_config6_generation(subject=subject)
    attempting = threading.Event()
    completed = threading.Event()
    errors: list[BaseException] = []

    def pin_from_worker() -> None:
        attempting.set()
        try:
            with module.pin_config6_generation(observed):
                pass
        except BaseException as exc:
            errors.append(exc)
        finally:
            completed.set()

    worker = threading.Thread(target=pin_from_worker, daemon=True)
    with module.pin_config6_generation(observed):
        with module.pin_config6_generation(observed):
            pass
        worker.start()
        assert attempting.wait(2)
        assert not completed.wait(0.1)

    worker.join(timeout=3)
    assert not worker.is_alive()
    assert completed.is_set()
    assert not errors


def test_selection_mutation_waits_for_pin_and_rejects_same_thread_mutation(
    subject, minute_module,
):
    module = minute_module
    owner = module.ObservedPaperMarketData(
        (), lambda: pytest.fail("clock must not run"),
        financials_provider=object(), provider_factories=(),
    )
    observed = module.observe_config6_generation(subject=subject)
    attempting = threading.Event()
    completed = threading.Event()
    errors: list[BaseException] = []

    def select_from_worker() -> None:
        attempting.set()
        try:
            module._minute_source_select_provider(owner, object())
        except BaseException as exc:
            errors.append(exc)
        finally:
            completed.set()

    worker = threading.Thread(target=select_from_worker, daemon=True)
    with module.pin_config6_generation(observed):
        with pytest.raises(module.PaperMarketDataError) as nested_error:
            module._minute_source_select_provider(owner, object())
        assert nested_error.value.code == "PAPER_MINUTE_SOURCE_OWNER_PINNED"
        worker.start()
        assert attempting.wait(2)
        assert not completed.wait(0.1)

    worker.join(timeout=3)
    assert not worker.is_alive()
    assert not errors
    assert completed.is_set()
    assert owner.provider is not None
    assert owner._manual_quote_generation == 1


def test_controlled_registry_replacement_stays_not_ready_and_changes_digest(
    subject, minute_module, monkeypatch,
):
    module = minute_module
    first = module.observe_config6_generation(subject=subject)
    controlled_provider_type = type("ControlledMinuteProvider", (), {})
    replacement = module.MappingProxyType({
        controlled_provider_type: ("controlled.minute", "controlled.contract"),
    })
    monkeypatch.setattr(module, "_REGISTERED_PARTIAL_SOURCE_PROVIDERS", replacement)

    second = module.observe_config6_generation(subject=subject)
    assert second.observation_generation == first.observation_generation + 1
    assert second.source_state_digest != first.source_state_digest
    assert second.state == "NOT_READY"
    assert [(item.owner, item.code) for item in second.blockers] == [
        ("MINUTE_SOURCE", "ACCOUNT_CONFIG_MINUTE_SOURCE_NOT_READY"),
        ("MINUTE_SOURCE", "PAPER_PARTIAL_SOURCE_NOT_READY"),
    ]
    assert module.registered_minute_bar_source_provider_contract_ids() == (
        "controlled.contract",
    )


def test_process_identity_loss_invalidates_owner_until_full_reload(subject, minute_module):
    module = minute_module
    observed = module.observe_config6_generation(subject=subject)
    state = module._MINUTE_SOURCE_OWNER_STATE
    loader = module.__spec__.loader
    assert loader is not None

    state.process_id = os.getpid() + 1
    with pytest.raises(module.PaperMarketDataError) as process_error:
        module.observe_config6_generation(subject=subject)
    assert process_error.value.code == "PAPER_MINUTE_SOURCE_OWNER_PROCESS_MISMATCH"
    assert state.healthy is False
    state.process_id = os.getpid()

    loader.exec_module(module)
    current = module.observe_config6_generation(subject=subject)
    assert state.process_id == os.getpid()
    assert state.healthy is True
    assert current.owner_instance_nonce != observed.owner_instance_nonce
    assert current.observation_generation == observed.observation_generation + 1


def test_supported_reload_preserves_classes_rotates_nonce_and_revokes_ticket(
    subject, minute_module,
):
    module = minute_module
    observed = module.observe_config6_generation(subject=subject)
    owner = module.ObservedPaperMarketData(
        (), lambda: pytest.fail("clock must not run"),
        financials_provider=object(), provider_factories=(),
    )
    state = module._MINUTE_SOURCE_OWNER_STATE
    original_lock = state.lock
    original_registry = module._REGISTERED_PARTIAL_SOURCE_PROVIDERS
    original_owner_class = module.ObservedPaperMarketData
    original_error_class = module.PaperMarketDataError
    original_instance_class = type(owner)
    loader = module.__spec__.loader
    assert loader is not None

    previous_trace = sys.gettrace()
    with module.pin_config6_generation(observed):
        with pytest.raises(RuntimeError, match="PAPER_MINUTE_SOURCE_RELOAD_DURING_PIN"):
            loader.exec_module(module)
    loader.exec_module(module)

    assert sys.gettrace() is previous_trace
    current = module.observe_config6_generation(subject=subject)
    assert module._MINUTE_SOURCE_OWNER_STATE is state
    assert state.lock is original_lock
    assert module._REGISTERED_PARTIAL_SOURCE_PROVIDERS is original_registry
    assert module.ObservedPaperMarketData is original_owner_class
    assert module.PaperMarketDataError is original_error_class
    assert type(owner) is original_instance_class
    assert current.owner_instance_nonce != observed.owner_instance_nonce
    assert current.observation_generation == observed.observation_generation + 1
    with pytest.raises(module.PaperMarketDataError) as stale_error:
        with module.pin_config6_generation(observed):
            pass
    assert stale_error.value.code == "PAPER_MINUTE_SOURCE_GENERATION_STALE"


def test_failed_reload_revokes_tickets_and_full_retry_recovers(subject, minute_module, monkeypatch):
    module = minute_module
    observed = module.observe_config6_generation(subject=subject)
    state = module._MINUTE_SOURCE_OWNER_STATE
    owner_class = module.ObservedPaperMarketData
    previous_trace = sys.gettrace()
    loader = module.__spec__.loader
    assert loader is not None

    def unavailable_nonce(*_args, **_kwargs):
        raise RuntimeError("controlled nonce failure")

    with monkeypatch.context() as patcher:
        patcher.setattr(module.secrets, "token_hex", unavailable_nonce)
        with pytest.raises(module.PaperMarketDataError) as reload_error:
            loader.exec_module(module)
        assert reload_error.value.code == "PAPER_MINUTE_SOURCE_OWNER_NONCE_UNAVAILABLE"

    assert sys.gettrace() is previous_trace
    assert module.ObservedPaperMarketData is owner_class
    assert state.healthy is False
    assert state.reloading is False
    assert state.reload_failed is True
    assert state.nonce is None
    with pytest.raises(module.PaperMarketDataError) as unhealthy_error:
        module.observe_config6_generation(subject=subject)
    assert unhealthy_error.value.code == "PAPER_MINUTE_SOURCE_OWNER_UNHEALTHY"
    with pytest.raises(module.PaperMarketDataError):
        with module.pin_config6_generation(observed):
            pass

    loader.exec_module(module)
    recovered = module.observe_config6_generation(subject=subject)
    assert state.healthy is True
    assert state.reload_failed is False
    assert recovered.owner_instance_nonce != observed.owner_instance_nonce
    assert recovered.observation_generation == observed.observation_generation + 1
    with module.pin_config6_generation(recovered):
        pass
