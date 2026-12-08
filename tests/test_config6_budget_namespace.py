from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import secrets
import sys
from contextlib import closing, contextmanager

import pytest

import aq_next.providers.budgeted as budgeted
from aq_next.paper_account_config import (
    CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
    build_config6_prospective_candidate_v2,
    build_config6_prospective_subject,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import BudgetStore


ACCOUNT_ID = "paper-account-0123456789"


def _stable_grant_id(account_id: str) -> str:
    return "paper-model-grant-" + hashlib.sha256(account_id.encode("utf-8")).hexdigest()[:24]


def _prospective_seed(account_id: str, profile_binding_hash: str, lease: ProfileLease):
    lifecycle = lease.observe_lifecycle()
    return {
        "schema": CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
        "account_id": account_id,
        "initial_cash_minor": 10_000_000,
        "profile_binding_hash": profile_binding_hash,
        "profile_lease_instance_nonce": lifecycle.lease_instance_nonce,
        "profile_lease_lifecycle_generation": lifecycle.lifecycle_generation,
        "canonical_choices": {
            "model_name": "synthetic-model",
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
            "trusted_clock_display_name": "controlled clock",
        },
        "planned_grant_identity": {
            "account_id": account_id,
            "model_grant_id": _stable_grant_id(account_id),
            "model_grant_version": 1,
            "model_account_id": account_id,
        },
        "selected_source_route_scope_projection": {
            "provider_id": "CONTROLLED_TEST",
            "requested_model_id": "synthetic-model",
            "route_scope": {"endpoint_identity": "https://example.invalid/v1"},
        },
    }


def _config6_owner_fixture(
    tmp_path, isolated_profile_lease_factory, *, account_id=ACCOUNT_ID,
    existing_schema3=False, candidate_id=None, operation_id=None, candidate_nonce=None,
):
    lease = isolated_profile_lease_factory(tmp_path / "profile")
    path = lease.profile_root / "model-budget.sqlite3"
    if existing_schema3:
        BudgetStore(path, profile_lease=lease)
    owner = BudgetStore.acquire_config6_owner(path, profile_lease=lease)
    binding = BudgetStore.profile_binding_hash_for_path(path)
    prospective = build_config6_prospective_candidate_v2(
        seed_payload=_prospective_seed(account_id, binding, lease),
    )
    subject = build_config6_prospective_subject(prospective)
    namespace = owner.inspect_config6_candidate_namespace(account_id=account_id)
    observation = owner.observe_config6_generation(subject=subject)
    lifecycle = lease.observe_lifecycle()
    source_config = {"provider_id": "CONTROLLED_TEST", "model_id": "synthetic-model"}
    source_config_hash = budgeted._source_config_hash(source_config)
    policy_hash = hashlib.sha256(b"controlled-model-policy-v1").hexdigest()
    candidate_id = candidate_id or secrets.token_hex(16)
    operation_id = operation_id or secrets.token_hex(16)
    candidate_nonce = candidate_nonce or secrets.token_hex(32)
    owner_generations = (observation,)
    payload = {
        "schema": budgeted._CONFIG6_CANDIDATE_SCHEMA,
        "candidate_id": candidate_id,
        "operation_id": operation_id,
        "candidate_nonce": candidate_nonce,
        "prospective_candidate_digest": prospective.prospective_candidate_digest,
        "account_id": account_id,
        "profile_binding_hash": binding,
        "lease_instance_nonce": lifecycle.lease_instance_nonce,
        "lifecycle_generation": lifecycle.lifecycle_generation,
        "owner_generations": [budgeted._config6_owner_observation_payload(observation)],
        "budget_namespace": budgeted._config6_namespace_payload(namespace),
        "model_grant_id": _stable_grant_id(account_id),
        "model_grant_version": 1,
        "model_account_id": account_id,
        "source_config_hash": source_config_hash,
        "policy_hash": policy_hash,
        "planned_max_input_bytes": 4096,
        "planned_max_output_tokens": 16,
    }
    candidate = budgeted.Config6GrantCandidate(
        schema=budgeted._CONFIG6_CANDIDATE_SCHEMA,
        candidate_id=candidate_id,
        operation_id=operation_id,
        candidate_nonce=candidate_nonce,
        prospective_candidate_digest=prospective.prospective_candidate_digest,
        candidate_digest=budgeted._config6_domain_hash("AQN-PAPER-CONFIG6-CANDIDATE/2", payload),
        account_id=account_id,
        profile_binding_hash=binding,
        profile_lease=lifecycle,
        owner_generations=owner_generations,
        budget_namespace=namespace,
        model_grant_id=_stable_grant_id(account_id),
        model_grant_version=1,
        model_account_id=account_id,
        source_config_hash=source_config_hash,
        policy_hash=policy_hash,
        planned_max_input_bytes=4096,
        planned_max_output_tokens=16,
    )
    return lease, path, owner, subject, namespace, observation, candidate


@contextmanager
def _config6_owner_commit_pin(lease, owner, observation, **kwargs):
    """Acquire Lease scopes before pinning and confirming its owner state."""
    with lease.operation():
        with lease.commit_operation():
            with owner.pin_config6_generation(observation, **kwargs):
                yield


def test_file_absent_namespace_inspection_is_exact_and_never_opens_sqlite(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    profile = tmp_path / "profile"
    lease = isolated_profile_lease_factory(profile)
    path = lease.profile_root / "model-budget.sqlite3"
    owner = BudgetStore.acquire_config6_owner(path, profile_lease=lease)

    def forbidden_sqlite_open(*_args, **_kwargs):
        raise AssertionError("FILE_ABSENT inspection opened SQLite")

    monkeypatch.setattr(budgeted.sqlite3, "connect", forbidden_sqlite_open)
    observation = owner.inspect_config6_candidate_namespace(account_id=ACCOUNT_ID)

    assert type(observation) is budgeted.BudgetCandidateNamespaceObservation
    assert set(observation.__dataclass_fields__) == {
        "schema", "profile_binding_hash", "account_id", "grant_id",
        "namespace_state", "observed_schema_version", "namespace_generation",
        "state_digest", "blockers",
    }
    assert observation.schema == "AQN-PAPER-CONFIG6-BUDGET-NAMESPACE/1"
    assert observation.account_id == ACCOUNT_ID
    assert observation.grant_id == _stable_grant_id(ACCOUNT_ID)
    assert observation.namespace_state == "FILE_ABSENT"
    assert observation.observed_schema_version is None
    assert len(observation.namespace_generation) == 64
    assert len(observation.state_digest) == 64
    assert observation.blockers == ()
    assert not path.exists()
    assert not any(Path(str(path) + suffix).exists() for suffix in ("-journal", "-wal", "-shm"))


def test_absent_main_with_sidecar_is_partial_and_preserved(
    tmp_path, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path / "profile")
    path = lease.profile_root / "model-budget.sqlite3"
    owner = BudgetStore.acquire_config6_owner(path, profile_lease=lease)
    sidecar = Path(str(path) + "-wal")
    sidecar.write_bytes(b"controlled-sidecar")
    before = hashlib.sha256(sidecar.read_bytes()).hexdigest()

    observation = owner.inspect_config6_candidate_namespace(account_id=ACCOUNT_ID)

    assert observation.namespace_state == "PARTIAL"
    assert observation.observed_schema_version is None
    assert observation.blockers == (budgeted.AdmissionBlocker(
        owner="MODEL_GRANT", code="PAPER_MODEL_GRANT_NOT_READY",
    ),)
    assert not path.exists()
    assert hashlib.sha256(sidecar.read_bytes()).hexdigest() == before


def test_zero_byte_database_is_unsupported_and_preserved(
    tmp_path, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path / "profile")
    path = lease.profile_root / "model-budget.sqlite3"
    owner = BudgetStore.acquire_config6_owner(path, profile_lease=lease)
    path.write_bytes(b"")
    before = hashlib.sha256(path.read_bytes()).hexdigest()

    observation = owner.inspect_config6_candidate_namespace(account_id=ACCOUNT_ID)

    assert observation.namespace_state == "UNSUPPORTED"
    assert observation.observed_schema_version is None
    assert observation.blockers == (budgeted.AdmissionBlocker(
        owner="MODEL_GRANT", code="PAPER_MODEL_GRANT_NOT_READY",
    ),)
    assert path.stat().st_size == 0
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before


def _assert_candidate_import_manifest() -> list[dict[str, str]]:
    manifest_value = os.environ.get("AQ_STAGE12_IMPORT_MANIFEST")
    expected_sha = os.environ.get("AQ_STAGE12_IMPORT_MANIFEST_SHA256")
    assert manifest_value and expected_sha
    manifest_path = Path(manifest_value).resolve(strict=True)
    raw = manifest_path.read_bytes()
    actual_sha = hashlib.sha256(raw).hexdigest()
    assert actual_sha == expected_sha
    manifest = json.loads(raw.decode("utf-8"))
    candidate_root = Path(__file__).resolve().parents[1]
    assert Path(manifest["root"]).resolve() == candidate_root
    evidence: list[dict[str, str]] = []
    seen: set[str] = set()
    for name, module in tuple(sys.modules.items()):
        origin = getattr(module, "__file__", None)
        if not origin:
            continue
        path = Path(origin).resolve()
        if path.suffix == ".pyc":
            try:
                path = Path(__import__("importlib.util").util.source_from_cache(str(path))).resolve()
            except (ValueError, NotImplementedError):
                continue
        try:
            relative = path.relative_to(candidate_root).as_posix()
        except ValueError:
            continue
        if path.suffix != ".py" or not path.is_file():
            raise AssertionError(f"unexpected candidate import path: {path}")
        expected = manifest["files"].get(relative)
        assert expected is not None, f"candidate import is absent from manifest: {relative}"
        actual = hashlib.sha256(path.read_bytes()).hexdigest()
        assert actual == expected, f"candidate import hash mismatch: {relative}"
        key = f"{name}|{relative}"
        if key not in seen:
            evidence.append({"name": name, "path": str(path), "sha256": actual})
            seen.add(key)
    names = {item["name"] for item in evidence}
    assert "aq_next.providers.budgeted" in names
    assert "test_config6_budget_namespace" in names
    print("AQ_STAGE12_IMPORT_PROVENANCE=" + json.dumps({
        "pytest_pid": os.getpid(),
        "candidate_root": str(candidate_root),
        "manifest_path": str(manifest_path),
        "manifest_sha256": actual_sha,
        "modules": evidence,
    }, sort_keys=True))
    return evidence


def test_pytest_process_binds_candidate_imports_to_source_manifest():
    imported = _assert_candidate_import_manifest()
    assert imported


def test_v3_and_v4_namespace_inspection_is_read_only(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path / "profile")
    path = lease.profile_root / "model-budget.sqlite3"
    store = BudgetStore(path, profile_lease=lease)
    owner = store._config6_owner
    v3_before = hashlib.sha256(path.read_bytes()).hexdigest()
    v3 = owner.inspect_config6_candidate_namespace(account_id=ACCOUNT_ID)
    assert v3.namespace_state == "EXISTING_NO_GRANT"
    assert v3.observed_schema_version == 3
    assert hashlib.sha256(path.read_bytes()).hexdigest() == v3_before

    with closing(budgeted.sqlite3.connect(path)) as connection:
        connection.execute("BEGIN")
        for statement in budgeted._BUDGET_CONFIG6_CANDIDATE_BINDINGS_DDL.split(";"):
            if statement.strip():
                connection.execute(statement)
        connection.execute("PRAGMA user_version=4")
        store._config6_owner._verify_all(connection, schema_version=4)
        connection.commit()
    v4_before = hashlib.sha256(path.read_bytes()).hexdigest()
    v4 = owner.inspect_config6_candidate_namespace(account_id=ACCOUNT_ID)
    assert v4.namespace_state == "EXISTING_NO_GRANT"
    assert v4.observed_schema_version == 4
    assert hashlib.sha256(path.read_bytes()).hexdigest() == v4_before


def test_other_account_model_grant_does_not_occupy_target_namespace(
    tmp_path, isolated_profile_lease_factory,
):
    from decimal import Decimal
    from aq_next.providers.budgeted import BudgetGrant, BudgetKind, ConsumptionPolicy

    lease = isolated_profile_lease_factory(tmp_path / "profile")
    path = lease.profile_root / "model-budget.sqlite3"
    store = BudgetStore(path, profile_lease=lease)
    store.register_grant(BudgetGrant(
        "foreign-model-grant", 1, "another-paper-account", BudgetKind.MODEL,
        "CONTROLLED_MODEL_UNITS", Decimal("2"), Decimal("1"), 2, 16, 4096,
        ConsumptionPolicy.LIMITED,
    ))
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    observation = store._config6_owner.inspect_config6_candidate_namespace(account_id=ACCOUNT_ID)
    assert observation.namespace_state == "EXISTING_NO_GRANT"
    assert observation.observed_schema_version == 3
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before


def test_unsupported_schema_and_locked_database_fail_closed_without_writes(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    lease = isolated_profile_lease_factory(tmp_path / "profile")
    path = lease.profile_root / "model-budget.sqlite3"
    owner = BudgetStore.acquire_config6_owner(path, profile_lease=lease)
    with closing(budgeted.sqlite3.connect(path)) as connection:
        connection.execute("BEGIN")
        connection.execute("CREATE TABLE unsupported_fixture(value TEXT)")
        connection.execute("PRAGMA user_version=99")
        connection.commit()
    unsupported_before = hashlib.sha256(path.read_bytes()).hexdigest()
    unsupported = owner.inspect_config6_candidate_namespace(account_id=ACCOUNT_ID)
    assert unsupported.namespace_state == "UNSUPPORTED"
    assert hashlib.sha256(path.read_bytes()).hexdigest() == unsupported_before

    locked_lease = isolated_profile_lease_factory(tmp_path / "locked-profile")
    locked_path = locked_lease.profile_root / "model-budget.sqlite3"
    locked_store = BudgetStore(locked_path, profile_lease=locked_lease)
    locked_owner = locked_store._config6_owner
    locked_before = hashlib.sha256(locked_path.read_bytes()).hexdigest()
    original_connect = budgeted.sqlite3.connect
    locked_calls = []

    def locked_connect(database, *args, **kwargs):
        database_text = str(database).casefold()
        if database_text.startswith(locked_path.as_uri().casefold()):
            locked_calls.append(database_text)
            raise budgeted.sqlite3.OperationalError("database is locked")
        return original_connect(database, *args, **kwargs)

    monkeypatch.setattr(budgeted.sqlite3, "connect", locked_connect)
    locked = locked_owner.inspect_config6_candidate_namespace(account_id=ACCOUNT_ID)
    assert locked_calls
    assert locked.namespace_state == "UNAVAILABLE"
    assert hashlib.sha256(locked_path.read_bytes()).hexdigest() == locked_before
