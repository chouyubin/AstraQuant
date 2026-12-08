from __future__ import annotations

from contextlib import closing
from decimal import Decimal
import hashlib
import sqlite3

import aq_next.providers.budgeted as budgeted
from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetStore,
    ConsumptionPolicy,
    verify_usage_policy_cold_connection,
)
from aq_next.providers.openai_compatible import LLMProviderConfig
from test_config6_budget_namespace import _config6_owner_commit_pin, _config6_owner_fixture


def test_schema3_cold_proof1_remains_read_only_and_schema4_uses_proof2(
    tmp_path, isolated_profile_lease_factory,
):
    v3_path = tmp_path / "v3-profile" / "model-budget.sqlite3"
    v3_lease = isolated_profile_lease_factory(v3_path.parent)
    v3_store = BudgetStore(v3_path, profile_lease=v3_lease)
    grant = BudgetGrant(
        "proof1-model-grant", 1, "proof1-account", BudgetKind.MODEL,
        "USER_MODEL_CALL_UNITS", Decimal("1"), Decimal("1"), 1, 8, 512,
        ConsumptionPolicy.LIMITED,
    )
    v3_store.register_grant(grant)
    config = LLMProviderConfig(
        provider_type="openai-compatible",
        base_url="http://127.0.0.1:9999/v1",
        quick_model="controlled-model",
        deep_model="controlled-model",
        deployment="USER_CONFIGURED_LOCAL",
        max_input_bytes=512,
        max_output_tokens=8,
    )
    v3_store.ensure_model_usage_grant(
        grant.grant_id, grant.grant_version, grant.account_id,
        source_config=config, max_output_tokens=8, max_input_bytes=512,
    )
    v3_before = hashlib.sha256(v3_path.read_bytes()).hexdigest()
    with closing(sqlite3.connect(v3_path.as_uri() + "?mode=ro", uri=True)) as connection:
        connection.execute("PRAGMA query_only=ON")
        proof1 = verify_usage_policy_cold_connection(
            connection,
            expected_profile_binding_hash=BudgetStore.profile_binding_hash_for_path(v3_path),
        )
    assert proof1["validator_id"] == "BudgetStore.usage_policy_cold_connection/1"
    assert proof1["result"] == "PASS"
    assert proof1["facts"]["budget_schema_version"] == 3
    assert hashlib.sha256(v3_path.read_bytes()).hexdigest() == v3_before

    lease, v4_path, owner, _subject, namespace, observation, candidate = _config6_owner_fixture(
        tmp_path, isolated_profile_lease_factory,
    )
    with _config6_owner_commit_pin(lease, owner, observation):
        owner.ensure_config6_model_usage_grant(
            candidate=candidate, expected_namespace=namespace,
        )
    v4_before = hashlib.sha256(v4_path.read_bytes()).hexdigest()
    with closing(sqlite3.connect(v4_path.as_uri() + "?mode=ro", uri=True)) as connection:
        connection.execute("PRAGMA query_only=ON")
        proof2 = verify_usage_policy_cold_connection(
            connection,
            expected_profile_binding_hash=candidate.profile_binding_hash,
        )
    assert proof2["validator_id"] == "BudgetStore.usage_policy_cold_connection/2"
    assert proof2["result"] == "PASS"
    assert proof2["facts"]["budget_schema_version"] == 4
    assert hashlib.sha256(v4_path.read_bytes()).hexdigest() == v4_before

    with closing(sqlite3.connect(v4_path)) as connection:
        connection.execute(
            f"UPDATE {budgeted._CONFIG6_BINDINGS_TABLE} SET binding_hash=? WHERE account_id=?",
            ("0" * 64, candidate.account_id),
        )
        connection.commit()
    with closing(sqlite3.connect(v4_path.as_uri() + "?mode=ro", uri=True)) as connection:
        connection.execute("PRAGMA query_only=ON")
        tampered = verify_usage_policy_cold_connection(
            connection,
            expected_profile_binding_hash=candidate.profile_binding_hash,
        )
    assert tampered["validator_id"] == "BudgetStore.usage_policy_cold_connection/2"
    assert tampered["result"] == "UNVERIFIED"
    assert tampered["detail_code"] == "BUDGET_COLD_CONFIG6_BINDING_UNVERIFIED"


def test_v8_budget_rebind_roundtrip_preserves_immutable_candidate_binding(
    tmp_path, isolated_profile_lease_factory,
):
    source_lease, source_path, source_owner, _subject, namespace, observation, candidate = (
        _config6_owner_fixture(tmp_path, isolated_profile_lease_factory)
    )
    with _config6_owner_commit_pin(source_lease, source_owner, observation):
        source_owner.ensure_config6_model_usage_grant(
            candidate=candidate, expected_namespace=namespace,
        )

    source_binding = candidate.profile_binding_hash
    target_lease = isolated_profile_lease_factory(tmp_path / "restore-target")
    target_path = target_lease.profile_root / "model-budget.sqlite3"
    target_path.write_bytes(source_path.read_bytes())
    target_binding = BudgetStore.profile_binding_hash_for_path(target_path)
    assert target_binding != source_binding
    target_owner = BudgetStore.acquire_config6_owner(target_path, profile_lease=target_lease)
    rebind = BudgetStore._profile_backup_v8_make_rebinding(
        source_binding=source_binding,
        target_binding=target_binding,
        source_proof_sha256="e" * 64,
        target_lease_generation=target_lease.lifecycle_generation,
    )

    with BudgetStore._profile_backup_v8_owner_mutation_scope(
        lease=target_lease, target=target_path, owner=target_owner,
    ):
        with closing(sqlite3.connect(target_path, timeout=10, isolation_level=None)) as connection:
            connection.row_factory = sqlite3.Row
            connection.execute("BEGIN IMMEDIATE")
            try:
                BudgetStore._profile_backup_v8_rebind_connection(
                    connection,
                    expected_account_id=candidate.account_id,
                    source_binding=source_binding,
                    target_binding=target_binding,
                    owner_rebinding=rebind,
                )
                connection.commit()
            except BaseException:
                connection.rollback()
                raise

    immutable_fields = (
        "account_id", "grant_id", "grant_version", "candidate_id", "candidate_digest",
        "prospective_candidate_digest", "operation_id", "source_config_hash", "policy_hash",
        "origin_generation_digest",
    )
    with closing(sqlite3.connect(source_path.as_uri() + "?mode=ro", uri=True)) as source_db:
        source_db.row_factory = sqlite3.Row
        source_row = dict(source_db.execute(
            f"SELECT * FROM {budgeted._CONFIG6_BINDINGS_TABLE} WHERE account_id=?",
            (candidate.account_id,),
        ).fetchone())
    with closing(sqlite3.connect(target_path.as_uri() + "?mode=ro", uri=True)) as target_db:
        target_db.row_factory = sqlite3.Row
        target_row = dict(target_db.execute(
            f"SELECT * FROM {budgeted._CONFIG6_BINDINGS_TABLE} WHERE account_id=?",
            (candidate.account_id,),
        ).fetchone())
    assert all(source_row[name] == target_row[name] for name in immutable_fields)
    assert source_row["current_profile_binding_hash"] == source_binding
    assert target_row["current_profile_binding_hash"] == target_binding
    assert source_row["current_policy_event_id"] != target_row["current_policy_event_id"]
    assert BudgetStore._config6_binding_hash(target_row) == target_row["binding_hash"]

    with target_lease.operation():
        with target_lease.store_path_scope(target_path):
            BudgetStore._profile_backup_v8_validate_rebound_pair(
                source_path=source_path,
                target_path=target_path,
                profile_lease=target_lease,
                expected_account_id=candidate.account_id,
                source_binding=source_binding,
                target_binding=target_binding,
                expected_rebinding=rebind,
            )
