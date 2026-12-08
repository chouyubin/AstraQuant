from __future__ import annotations

from dataclasses import replace
import ast
import importlib
import json
import os
import hashlib
import importlib.util
from pathlib import Path
import subprocess
import sys
import threading
import time
import uuid

import pytest

from aq_next.paper_account_config import (
    CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
    CONFIG6_PROSPECTIVE_SUBJECT_SCHEMA,
    Config6ProspectiveSubject,
    PaperAccountConfigError,
    build_config6_prospective_candidate_v2,
    build_config6_prospective_subject,
    validate_config6_prospective_subject,
)
from aq_next.research import team_capacity as imported_capacity


ACCOUNT_ID = "paper-account-0123456789"


def _seed() -> dict[str, object]:
    grant_id = "paper-model-grant-" + hashlib.sha256(
        ACCOUNT_ID.encode("utf-8")
    ).hexdigest()[:24]
    return {
        "schema": CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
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


def _run_isolated_reload_probe(source: str) -> subprocess.CompletedProcess[str]:
    """Exercise canonical importlib.reload without replacing pytest's classes."""
    candidate_root = Path(imported_capacity.__file__).resolve().parents[3]
    environment = os.environ.copy()
    environment["AQ_STAGE10_PROBE_SEED"] = json.dumps(_seed(), sort_keys=True)
    result = subprocess.run(
        [sys.executable, "-c", source], cwd=candidate_root, env=environment,
        capture_output=True, text=True, timeout=12, check=False,
    )
    assert result.returncode == 0, (
        f"isolated capacity reload probe failed ({result.returncode})\n"
        f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    )
    return result


@pytest.fixture
def capacity_module():
    module_name = f"_stage10_team_capacity_{uuid.uuid4().hex}"
    source = Path(imported_capacity.__file__)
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


def _audited_source(module, counter, revalidate):
    return module._AuditedCapacitySource(
        source_id="synthetic-test-source",
        provider_id="USER_CONFIGURED_OPENAI_COMPATIBLE",
        requested_model_id="test-model",
        protocol="openai-chat-completions",
        endpoint_identity="https://example.invalid/v1",
        deployment="test-deployment",
        basis_kind="TEST_ONLY",
        basis_source_ref="test://source",
        basis_observed_at="2026-10-14T00:00:00+08:00",
        method_id="TEST_ONLY",
        method_source_ref="test://counter",
        max_context_tokens=1000,
        max_output_tokens=100,
        max_input_bytes=4096,
        max_response_bytes=4096,
        generation=1,
        counter=counter,
        revalidate=revalidate,
    )


def test_subject_is_exact_validated_v2_seed_and_identity_issued(subject):
    candidate = build_config6_prospective_candidate_v2(seed_payload=_seed())
    assert subject.schema == CONFIG6_PROSPECTIVE_SUBJECT_SCHEMA
    assert subject.account_id == candidate.account_id
    assert subject.initial_cash_minor == candidate.initial_cash_minor
    assert subject.profile_binding_hash == candidate.profile_binding_hash
    assert subject.prospective_candidate_digest == candidate.prospective_candidate_digest
    assert validate_config6_prospective_subject(subject) is subject
    assert not hasattr(subject, "subject_digest")

    copied = replace(subject)
    with pytest.raises(PaperAccountConfigError) as caught:
        validate_config6_prospective_subject(copied)
    assert caught.value.code == "ACCOUNT_CONFIG_PROSPECTIVE_SUBJECT_INVALID"

    with pytest.raises(PaperAccountConfigError):
        build_config6_prospective_subject({"schema": "AQN-PAPER-CONFIG6-PROSPECTIVE-CANDIDATE/1"})


def test_empty_catalog_issues_real_generation_one_not_ready_and_repeat_is_stable(
    capacity_module, subject,
):
    first = capacity_module.observe_config6_generation(subject=subject)
    second = capacity_module.observe_config6_generation(subject=subject)

    assert first.owner_id == "TEAM_CAPACITY"
    assert tuple(first.__dataclass_fields__) == (
        "schema", "owner_id", "owner_instance_nonce", "observation_generation",
        "subject_digest", "source_state_digest", "state", "blockers",
    )
    assert tuple(first.blockers[0].__dataclass_fields__) == ("owner", "code")
    assert len(first.owner_instance_nonce) == 64
    assert first.owner_instance_nonce == first.owner_instance_nonce.lower()
    assert first.observation_generation == 1
    assert second.observation_generation == 1
    assert second.owner_instance_nonce == first.owner_instance_nonce
    assert second.source_state_digest == first.source_state_digest
    assert first.subject_digest == subject.prospective_candidate_digest
    assert first.state == "NOT_READY"
    assert [(item.owner, item.code) for item in first.blockers] == [
        ("TEAM_CAPACITY", "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED"),
    ]
    with capacity_module.pin_config6_generation(first):
        pass


def test_module_reload_reissues_nonce_and_rejects_prior_observation(
    capacity_module, subject,
):
    prior = capacity_module.observe_config6_generation(subject=subject)
    state = capacity_module._CONFIG6_CAPACITY_OWNER_STATE
    original_lock = state.lock
    original_pin_depth = state.pin_depth
    loader = capacity_module.__spec__.loader
    assert loader is not None
    loader.exec_module(capacity_module)

    current = capacity_module.observe_config6_generation(subject=subject)
    assert state is capacity_module._CONFIG6_CAPACITY_OWNER_STATE
    assert state.lock is original_lock
    assert state.pin_depth is original_pin_depth
    assert current.owner_instance_nonce != prior.owner_instance_nonce
    assert current.observation_generation == prior.observation_generation + 1
    with pytest.raises(capacity_module.TeamCapacityError) as stale_error:
        with capacity_module.pin_config6_generation(prior):
            pass
    assert stale_error.value.code == "PAPER_TEAM_CAPACITY_GENERATION_STALE"


def test_pin_rejects_copy_forgery_foreign_module_and_continuation(
    capacity_module, subject,
):
    observed = capacity_module.observe_config6_generation(subject=subject)
    copied = replace(observed)
    with pytest.raises(capacity_module.TeamCapacityError) as copied_error:
        with capacity_module.pin_config6_generation(copied):
            pass
    assert copied_error.value.code == "PAPER_TEAM_CAPACITY_GENERATION_STALE"

    changed_subject = replace(observed, subject_digest="f" * 64)
    with pytest.raises(capacity_module.TeamCapacityError) as forged_error:
        with capacity_module.pin_config6_generation(changed_subject):
            pass
    assert forged_error.value.code == "PAPER_TEAM_CAPACITY_GENERATION_STALE"

    with pytest.raises(capacity_module.TeamCapacityError) as continuation_error:
        with capacity_module.pin_config6_generation(
            observed, own_commit_continuation=object(),
        ):
            pass
    assert continuation_error.value.code == (
        "PAPER_TEAM_CAPACITY_OWN_COMMIT_CONTINUATION_UNSUPPORTED"
    )

    other_module_name = f"_stage10_team_capacity_other_{uuid.uuid4().hex}"
    spec = importlib.util.spec_from_file_location(
        other_module_name, Path(imported_capacity.__file__),
    )
    assert spec is not None and spec.loader is not None
    other_module = importlib.util.module_from_spec(spec)
    sys.modules[other_module_name] = other_module
    try:
        spec.loader.exec_module(other_module)
        foreign = other_module.observe_config6_generation(subject=subject)
        assert foreign.owner_instance_nonce != observed.owner_instance_nonce
        with pytest.raises(other_module.TeamCapacityError) as foreign_error:
            with other_module.pin_config6_generation(observed):
                pass
        assert foreign_error.value.code == "PAPER_TEAM_CAPACITY_GENERATION_STALE"
    finally:
        sys.modules.pop(other_module_name, None)


def test_catalog_change_advances_generation_and_stales_prior_observation(
    capacity_module, subject,
):
    observed = capacity_module.observe_config6_generation(subject=subject)
    callback_calls: list[str] = []

    def counter(_payload: bytes) -> int:
        callback_calls.append("counter")
        return 1

    def revalidate() -> int:
        callback_calls.append("revalidate")
        return 1

    key = ("provider", "model", "protocol", "endpoint", "deployment")
    source = _audited_source(capacity_module, counter, revalidate)
    with capacity_module._config6_capacity_catalog_mutation():
        capacity_module._CONFIG6_CAPACITY_OWNER_STATE.catalog = capacity_module.MappingProxyType(
            {key: source}
        )

    with pytest.raises(capacity_module.TeamCapacityError) as stale_error:
        with capacity_module.pin_config6_generation(observed):
            pass
    assert stale_error.value.code == "PAPER_TEAM_CAPACITY_GENERATION_STALE"

    current = capacity_module.observe_config6_generation(subject=subject)
    assert current.observation_generation == observed.observation_generation + 1
    assert current.source_state_digest != observed.source_state_digest
    assert current.state == "NOT_READY"
    assert callback_calls == []


def test_pin_excludes_other_thread_mutation_and_rejects_same_thread_mutation(
    capacity_module, subject,
):
    observed = capacity_module.observe_config6_generation(subject=subject)
    attempting = threading.Event()
    acquired = threading.Event()
    mutation_errors: list[BaseException] = []

    def mutate() -> None:
        attempting.set()
        try:
            with capacity_module._config6_capacity_catalog_mutation():
                acquired.set()
        except BaseException as exc:  # surfaced in the main test thread
            mutation_errors.append(exc)

    worker = threading.Thread(target=mutate, daemon=True)
    with capacity_module.pin_config6_generation(observed):
        with pytest.raises(capacity_module.TeamCapacityError) as nested_error:
            with capacity_module._config6_capacity_catalog_mutation():
                pass
        assert nested_error.value.code == "PAPER_TEAM_CAPACITY_PIN_HELD"
        worker.start()
        assert attempting.wait(2)
        assert not acquired.wait(0.1)

    worker.join(timeout=3)
    assert not worker.is_alive()
    assert not mutation_errors
    assert acquired.is_set()


def test_observe_and_pin_never_call_counter_revalidation_or_runtime_owner(
    capacity_module, subject, monkeypatch,
):
    calls: list[str] = []

    def counter(_payload: bytes) -> int:
        calls.append("counter")
        return 1

    def revalidate() -> int:
        calls.append("revalidate")
        return 1

    source = _audited_source(capacity_module, counter, revalidate)
    key = ("provider", "model", "protocol", "endpoint", "deployment")
    with capacity_module._config6_capacity_catalog_mutation():
        capacity_module._CONFIG6_CAPACITY_OWNER_STATE.catalog = capacity_module.MappingProxyType(
            {key: source}
        )

    def forbidden_init(*_args, **_kwargs):
        raise AssertionError("TeamCapacityOwner must not be constructed")

    monkeypatch.setattr(capacity_module.TeamCapacityOwner, "__init__", forbidden_init)
    observed = capacity_module.observe_config6_generation(subject=subject)
    with capacity_module.pin_config6_generation(observed):
        pass
    assert calls == []


def test_reload_inside_same_thread_pin_is_rejected_without_state_reset(
    subject,
):
    result = _run_isolated_reload_probe(r'''
import importlib
import json
import os
import threading
from aq_next.paper_account_config import build_config6_prospective_candidate_v2, build_config6_prospective_subject
from aq_next.research import team_capacity as module
candidate = build_config6_prospective_candidate_v2(seed_payload=json.loads(os.environ["AQ_STAGE10_PROBE_SEED"]))
subject = build_config6_prospective_subject(candidate)
observed = module.observe_config6_generation(subject=subject)
state = module._CONFIG6_CAPACITY_OWNER_STATE
original_lock, original_depth, original_nonce = state.lock, state.pin_depth, state.nonce
with module.pin_config6_generation(observed):
    try:
        importlib.reload(module)
    except RuntimeError as exc:
        assert str(exc) == "PAPER_TEAM_CAPACITY_RELOAD_DURING_PIN"
    else:
        raise AssertionError("same-thread reload entered during a pin")
    assert state.lock is original_lock and state.pin_depth is original_depth
    assert state.pin_depth[threading.get_ident()] == 1
    assert state.nonce == original_nonce
    with module.pin_config6_generation(observed):
        pass
assert threading.get_ident() not in state.pin_depth
current = module.observe_config6_generation(subject=subject)
assert current.owner_instance_nonce == observed.owner_instance_nonce
assert current.observation_generation == observed.observation_generation
with module.pin_config6_generation(observed):
    pass
print("AQ_STAGE10_RELOAD_PROBE=same_thread_rejected_and_state_preserved")
''')
    assert "AQ_STAGE10_RELOAD_PROBE=same_thread_rejected_and_state_preserved" in result.stdout


def test_cross_thread_reload_waits_for_original_pin_then_reissues_owner(
    subject,
):
    result = _run_isolated_reload_probe(r'''
import importlib
import json
import os
import threading
import time
from aq_next.paper_account_config import build_config6_prospective_candidate_v2, build_config6_prospective_subject
from aq_next.research import team_capacity as module
candidate = build_config6_prospective_candidate_v2(seed_payload=json.loads(os.environ["AQ_STAGE10_PROBE_SEED"]))
subject = build_config6_prospective_subject(candidate)
observed = module.observe_config6_generation(subject=subject)
state = module._CONFIG6_CAPACITY_OWNER_STATE
original_lock, original_depth = state.lock, state.pin_depth
reload_started, reload_finished, mutation_entered = threading.Event(), threading.Event(), threading.Event()
failures = []
def reload_then_mutate():
    reload_started.set()
    try:
        importlib.reload(module)
        reload_finished.set()
        with module._config6_capacity_catalog_mutation():
            mutation_entered.set()
    except BaseException as exc:
        failures.append(exc)
worker = threading.Thread(target=reload_then_mutate, daemon=True)
with module.pin_config6_generation(observed):
    worker.start()
    assert reload_started.wait(2)
    deadline = time.monotonic() + 2
    while state.reload_waiters < 1 and time.monotonic() < deadline:
        time.sleep(0.001)
    assert state.reload_waiters == 1
    assert not reload_finished.wait(0.05)
    assert not mutation_entered.is_set()
worker.join(timeout=3)
assert not worker.is_alive() and not failures
assert reload_finished.is_set() and mutation_entered.is_set()
assert state.lock is original_lock and state.pin_depth is original_depth
assert state.pin_depth == {} and state.reload_waiters == 0
assert state.nonce != observed.owner_instance_nonce
current = module.observe_config6_generation(subject=subject)
assert current.observation_generation == observed.observation_generation + 1
assert current.state == "NOT_READY"
try:
    with module.pin_config6_generation(observed):
        pass
except module.TeamCapacityError as exc:
    assert exc.code == "PAPER_TEAM_CAPACITY_GENERATION_STALE"
else:
    raise AssertionError("pre-reload observation remained pinnable")
print("AQ_STAGE10_RELOAD_PROBE=cross_thread_waited_then_reissued")
''')
    assert "AQ_STAGE10_RELOAD_PROBE=cross_thread_waited_then_reissued" in result.stdout


def test_pin_exception_exit_cleans_original_depth_and_releases_fence(
    capacity_module, subject,
):
    observed = capacity_module.observe_config6_generation(subject=subject)
    state = capacity_module._CONFIG6_CAPACITY_OWNER_STATE
    thread_id = threading.get_ident()
    with pytest.raises(ValueError, match="probe-exception"):
        with capacity_module.pin_config6_generation(observed):
            assert state.pin_depth[thread_id] == 1
            raise ValueError("probe-exception")
    assert thread_id not in state.pin_depth
    with capacity_module._config6_capacity_catalog_mutation():
        pass
    with capacity_module.pin_config6_generation(observed):
        pass


def test_private_catalog_alias_rebind_does_not_mutate_pinned_owner_state(
    capacity_module, subject,
):
    observed = capacity_module.observe_config6_generation(subject=subject)
    state = capacity_module._CONFIG6_CAPACITY_OWNER_STATE
    canonical_catalog = state.catalog
    key = ("rogue-provider", "rogue-model", "protocol", "endpoint", "deployment")
    source = _audited_source(capacity_module, lambda _body: 1, lambda: 1)

    with capacity_module.pin_config6_generation(observed):
        with pytest.raises(capacity_module.TeamCapacityError) as guarded:
            with capacity_module._config6_capacity_catalog_mutation():
                pass
        assert guarded.value.code == "PAPER_TEAM_CAPACITY_PIN_HELD"
        # Arbitrary Python rebinding of a private module alias is not an owner
        # catalog write: the original owner stores its canonical mapping in state.
        capacity_module._AUDITED_CAPACITY_SOURCES = capacity_module.MappingProxyType(
            {key: source}
        )
        assert state.catalog is canonical_catalog
        assert capacity_module._config6_capacity_state_digest_locked() == (
            observed.source_state_digest
        )
        assert state.generation == observed.observation_generation

    with capacity_module._config6_capacity_catalog_mutation():
        state.catalog = capacity_module.MappingProxyType({key: source})
    assert capacity_module._AUDITED_CAPACITY_SOURCES is state.catalog
    current = capacity_module.observe_config6_generation(subject=subject)
    assert current.observation_generation == observed.observation_generation + 1
    assert current.source_state_digest != observed.source_state_digest
    assert current.state == "NOT_READY"


def test_module_owner_writer_and_reload_catalog_paths_stay_under_original_fence(
    capacity_module,
):
    source_path = Path(capacity_module.__file__).resolve(strict=True)
    source_text = source_path.read_text(encoding="utf-8")
    tree = ast.parse(source_text)
    # The catalog is anchored in persistent module-owner state; module execution
    # that binds its compatibility view is inside the outer reload-fenced try.
    assert "catalog = _CONFIG6_CAPACITY_OWNER_STATE.catalog" in source_text
    assert "_AUDITED_CAPACITY_SOURCES: Mapping" in source_text
    assert "try:\n    from contextlib import contextmanager" in source_text
    assert "_reload_state.lock.acquire()" in source_text
    assert "_CONFIG6_CAPACITY_OWNER_STATE.lock" in source_text
    assert any(
        isinstance(node, ast.FunctionDef)
        and node.name == "_config6_capacity_catalog_mutation"
        for node in ast.walk(tree)
    )
    assert "state.pin_depth.get(thread_id, 0) or state.fork_active_pin_depth" in source_text


def _assert_candidate_import_manifest(*, include_owner_fixture: bool = False) -> list[dict[str, str]]:
    manifest_raw = os.environ.get("AQ_STAGE10_IMPORT_MANIFEST")
    manifest_sha = os.environ.get("AQ_STAGE10_IMPORT_MANIFEST_SHA256")
    assert manifest_raw and manifest_sha
    manifest_path = Path(manifest_raw).resolve(strict=True)
    raw_bytes = manifest_path.read_bytes()
    actual_manifest_sha = hashlib.sha256(raw_bytes).hexdigest()
    assert actual_manifest_sha == manifest_sha
    manifest = json.loads(raw_bytes.decode("utf-8"))
    candidate_root = Path(manifest["root"]).resolve(strict=True)
    expected_files = manifest["files"]
    module_rows = [
        (
            "paper_account_config",
            sys.modules.get("aq_next.paper_account_config"),
            "src/aq_next/paper_account_config.py",
        ),
        (
            "team_capacity",
            sys.modules.get("aq_next.research.team_capacity"),
            "src/aq_next/research/team_capacity.py",
        ),
        (
            "capacity_generation_test",
            sys.modules.get(__name__),
            "tests/test_config6_capacity_generation.py",
        ),
    ]
    if include_owner_fixture:
        module_rows.append((
            "team_capacity_owner_fixture",
            sys.modules.get("test_team_capacity_owner_q5"),
            "tests/test_team_capacity_owner_q5.py",
        ))
    evidence = []
    for name, module, relative_path in module_rows:
        assert module is not None
        actual_path = Path(module.__file__).resolve(strict=True)
        expected_path = candidate_root.joinpath(*relative_path.split("/")).resolve(strict=True)
        actual_sha = hashlib.sha256(actual_path.read_bytes()).hexdigest()
        assert actual_path == expected_path
        assert actual_sha == expected_files[relative_path]
        evidence.append({"name": name, "path": str(actual_path), "sha256": actual_sha})
    seen_paths = {row["path"] for row in evidence}
    for name, module in tuple(sys.modules.items()):
        module_file = getattr(module, "__file__", None)
        if type(module_file) is not str:
            continue
        try:
            actual_path = Path(module_file).resolve(strict=True)
            relative_path = actual_path.relative_to(candidate_root).as_posix()
        except (OSError, ValueError):
            continue
        if not relative_path.endswith(".py") or str(actual_path) in seen_paths:
            continue
        actual_sha = hashlib.sha256(actual_path.read_bytes()).hexdigest()
        assert actual_sha == expected_files.get(relative_path), (
            f"candidate-local imported source differs from full hash manifest: {relative_path}"
        )
        evidence.append({"name": name, "path": str(actual_path), "sha256": actual_sha})
        seen_paths.add(str(actual_path))
    print("AQ_STAGE10_R3_IMPORT_PROVENANCE=" + json.dumps({
        "candidate_root": str(candidate_root),
        "manifest_path": str(manifest_path),
        "manifest_sha256": actual_manifest_sha,
        "modules": evidence,
    }, sort_keys=True))
    return evidence


def test_pytest_process_binds_candidate_module_and_test_source_hashes():
    imported = _assert_candidate_import_manifest()
    assert {
        item["name"] for item in imported
    } >= {"paper_account_config", "team_capacity", "capacity_generation_test"}


def test_configured_owner_reload_preserves_identity_and_issued_capability(
    tmp_path, isolated_profile_lease_factory,
):
    candidate_root = Path(imported_capacity.__file__).resolve().parents[3]
    if os.environ.get("AQ_STAGE10_OWNER_RELOAD_CHILD") != "1":
        _assert_candidate_import_manifest()
        environment = os.environ.copy()
        environment["AQ_STAGE10_OWNER_RELOAD_CHILD"] = "1"
        child_basetemp = tmp_path / "configured-owner-reload-child"
        argv = [
            sys.executable, "-m", "pytest", "-c", str(candidate_root / "pyproject.toml"),
            "-o", "addopts=", "-p", "no:cacheprovider", "--basetemp", str(child_basetemp),
            "-q", "--tb=short", "-s",
            "tests/test_config6_capacity_generation.py::test_configured_owner_reload_preserves_identity_and_issued_capability",
        ]
        result = subprocess.run(
            argv, cwd=candidate_root, env=environment, capture_output=True,
            text=True, timeout=90, check=False,
        )
        assert result.returncode == 0, (
            f"configured owner reload child failed ({result.returncode})\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
        reload_reports = [
            line for line in result.stdout.splitlines()
            if line.startswith("AQ_STAGE10_R3_CONFIGURED_OWNER_RELOAD=")
        ]
        assert len(reload_reports) == 1
        print(reload_reports[0])
        print("AQ_STAGE10_R3_CONFIGURED_OWNER_CHILD=" + json.dumps({
            "argv": argv,
            "exit_code": result.returncode,
            "stdout_sha256": hashlib.sha256(result.stdout.encode("utf-8")).hexdigest(),
            "stderr_sha256": hashlib.sha256(result.stderr.encode("utf-8")).hexdigest(),
        }, sort_keys=True))
        return

    from test_team_capacity_owner_q5 import _capacity_context, _source
    from aq_next.research.team_router import TrustedCapacityRegistry
    _assert_candidate_import_manifest(include_owner_fixture=True)

    _binding, _records, _budget, clients, _openers, configuration, _empty_owner = _capacity_context(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    route = configuration["team_role_routes"][0]["primary"]
    route_hash = imported_capacity.digest(route)
    state = imported_capacity._CONFIG6_CAPACITY_OWNER_STATE
    original_catalog = state.catalog
    source_generation = [7]
    synthetic_source = _source(route, current_generation=source_generation)
    source_key = imported_capacity.TeamCapacityOwner._source_key(route)
    with imported_capacity._config6_capacity_catalog_mutation():
        state.catalog = imported_capacity.MappingProxyType({source_key: synthetic_source})

    try:
        owner = imported_capacity._create_team_capacity_owner(
            configuration, clients, _token=imported_capacity._OWNER_TOKEN,
        )
        original_registry = TrustedCapacityRegistry(_owner=owner)
        prior_status = owner.inspect_route(
            route, clients[route_hash], configuration_digest=configuration["digest"],
            grant_identity=owner._grant_identity,
        )
        prior_qualification = owner.qualification(route_hash)
        assert prior_status.state == "VERIFIED"
        assert prior_qualification is not None
        assert prior_qualification.counter(b"controlled frozen wire") == 17

        identity_types = {
            name: getattr(imported_capacity, name)
            for name in (
                "TeamCapacityError", "ModelCapacityCatalogEntry", "CapacityEvidenceCandidate",
                "TeamCapacityRouteStatus", "_AuditedCapacitySource", "_IssuedCapacity",
                "TeamCapacityOwner",
            )
        }
        issued_record = owner._issued[route_hash]
        assert type(issued_record) is identity_types["_IssuedCapacity"]
        assert type(issued_record.source) is identity_types["_AuditedCapacitySource"]

        candidate = build_config6_prospective_candidate_v2(seed_payload=_seed())
        subject = build_config6_prospective_subject(candidate)
        prior_observation = imported_capacity.observe_config6_generation(subject=subject)
        original_owner_lock = state.lock
        original_pin_depth = state.pin_depth
        owner_nonce = state.nonce
        owner_generation = state.generation
        prior_token = imported_capacity._OWNER_TOKEN

        importlib.reload(imported_capacity)

        preserved_types = {
            name: getattr(imported_capacity, name) is value
            for name, value in identity_types.items()
        }
        assert all(preserved_types.values()), f"reload replaced types: {preserved_types}"
        assert type(owner) is imported_capacity.TeamCapacityOwner
        assert type(prior_status) is imported_capacity.TeamCapacityRouteStatus
        assert type(issued_record) is imported_capacity._IssuedCapacity
        assert owner._issued[route_hash] is issued_record
        assert type(issued_record.source) is imported_capacity._AuditedCapacitySource
        assert state.lock is original_owner_lock
        assert state.pin_depth is original_pin_depth
        assert state.nonce != owner_nonce
        assert state.generation == owner_generation + 1
        assert imported_capacity._OWNER_TOKEN is not prior_token

        with pytest.raises(imported_capacity.TeamCapacityError) as stale_observation:
            with imported_capacity.pin_config6_generation(prior_observation):
                pass
        assert stale_observation.value.code == "PAPER_TEAM_CAPACITY_GENERATION_STALE"
        assert imported_capacity.is_team_capacity_owner(owner)
        assert original_registry.capacity_owner is owner
        new_registry = TrustedCapacityRegistry(_owner=owner)
        assert new_registry.capacity_owner is owner

        current_status = owner.inspect_route(
            route, clients[route_hash], configuration_digest=configuration["digest"],
            grant_identity=owner._grant_identity,
        )
        assert type(current_status) is identity_types["TeamCapacityRouteStatus"]
        assert current_status.state == "VERIFIED"
        assert prior_qualification.counter(b"controlled frozen wire") == 17

        with pytest.raises(imported_capacity.TeamCapacityError) as stale_token:
            imported_capacity._create_team_capacity_owner(
                configuration, clients, _token=prior_token,
            )
        assert stale_token.value.code == "PAPER_TEAM_CAPACITY_OWNER_PRIVATE"
        fresh_owner = imported_capacity._create_team_capacity_owner(
            configuration, clients, _token=imported_capacity._OWNER_TOKEN,
        )
        assert type(fresh_owner) is identity_types["TeamCapacityOwner"]
        assert fresh_owner._issued[route_hash].source is synthetic_source

        print("AQ_STAGE10_R3_CONFIGURED_OWNER_RELOAD=" + json.dumps({
            "type_identities_preserved": preserved_types,
            "existing_registry_keeps_owner": original_registry.capacity_owner is owner,
            "new_registry_accepts_existing_owner": new_registry.capacity_owner is owner,
            "existing_issued_record_preserved": owner._issued[route_hash] is issued_record,
            "existing_issued_counter_still_operates": prior_qualification.counter(b"controlled frozen wire") == 17,
            "existing_owner_still_operates": current_status.state,
            "stale_observation_rejected": stale_observation.value.code,
            "nonce_rotated": state.nonce != owner_nonce,
            "generation_advanced": state.generation == owner_generation + 1,
            "stale_private_token_rejected": stale_token.value.code,
            "fresh_factory_owner_exact_type": type(fresh_owner) is identity_types["TeamCapacityOwner"],
        }, sort_keys=True))
    finally:
        with imported_capacity._config6_capacity_catalog_mutation():
            state.catalog = original_catalog


def test_fork_child_reset_handler_rotates_ticket_and_preserves_active_pin_depth_synthetically(
    capacity_module, subject,
):
    observed = capacity_module.observe_config6_generation(subject=subject)
    state = capacity_module._CONFIG6_CAPACITY_OWNER_STATE
    thread_id = threading.get_ident()
    prior_lock = state.lock
    prior_depth_map = state.pin_depth
    state.pin_depth[thread_id] = 1
    state.forking_thread_id = thread_id

    capacity_module._config6_capacity_after_fork_child()

    assert state.lock is not prior_lock
    assert state.pin_depth is not prior_depth_map
    assert state.pin_depth == {thread_id: 1}
    assert state.fork_active_pin_depth == 1
    assert state.process_id == os.getpid()
    assert state.nonce != observed.owner_instance_nonce
    assert state.observations == {}
    with pytest.raises(capacity_module.TeamCapacityError) as guarded:
        with capacity_module._config6_capacity_catalog_mutation():
            pass
    assert guarded.value.code == "PAPER_TEAM_CAPACITY_PIN_HELD"
    with pytest.raises(capacity_module.TeamCapacityError) as stale:
        with capacity_module.pin_config6_generation(observed):
            pass
    assert stale.value.code == "PAPER_TEAM_CAPACITY_GENERATION_STALE"
    print("AQ_STAGE10_FORK_PROBE=synthetic_after_fork_handler;real_fork=" + str(hasattr(os, "fork")))


@pytest.mark.skipif(
    not hasattr(os, "fork") or not hasattr(os, "register_at_fork"),
    reason="real fork hooks are unavailable on this runtime; synthetic handler probe is separate",
)
def test_real_fork_child_rejects_parent_observation_and_cleans_active_pin():
    candidate = build_config6_prospective_candidate_v2(seed_payload=_seed())
    fork_subject = build_config6_prospective_subject(candidate)
    observed = imported_capacity.observe_config6_generation(subject=fork_subject)
    read_fd, write_fd = os.pipe()
    fork_pid = None
    child_result = None

    with imported_capacity.pin_config6_generation(observed):
        fork_pid = os.fork()
        if fork_pid == 0:
            os.close(read_fd)
            child_result = {}
            try:
                try:
                    with imported_capacity._config6_capacity_catalog_mutation():
                        child_result["mutation"] = "unexpectedly-entered"
                except imported_capacity.TeamCapacityError as exc:
                    child_result["mutation"] = exc.code
                try:
                    with imported_capacity.pin_config6_generation(observed):
                        child_result["old_observation"] = "unexpectedly-pinned"
                except imported_capacity.TeamCapacityError as exc:
                    child_result["old_observation"] = exc.code
            except BaseException as exc:
                child_result["error"] = type(exc).__name__ + ":" + str(exc)

    if fork_pid == 0:
        try:
            current = imported_capacity.observe_config6_generation(subject=fork_subject)
            child_result["new_nonce"] = current.owner_instance_nonce != observed.owner_instance_nonce
            child_result["new_generation"] = current.observation_generation
            payload = json.dumps(child_result, sort_keys=True).encode("utf-8")
            os.write(write_fd, payload)
            os.close(write_fd)
            os._exit(0 if "error" not in child_result else 1)
        except BaseException:
            os._exit(2)

    os.close(write_fd)
    _finished_pid, status = os.waitpid(fork_pid, 0)
    payload = os.read(read_fd, 4096)
    os.close(read_fd)
    assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0
    child_result = json.loads(payload.decode("utf-8"))
    assert child_result["mutation"] == "PAPER_TEAM_CAPACITY_PIN_HELD"
    assert child_result["old_observation"] == "PAPER_TEAM_CAPACITY_GENERATION_STALE"
    assert child_result["new_nonce"] is True
    assert child_result["new_generation"] == observed.observation_generation + 1

