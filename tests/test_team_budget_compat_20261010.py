from __future__ import annotations

from contextlib import closing, contextmanager
from dataclasses import dataclass
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace

import pytest

from aq_next.providers import budgeted as budgeted_module
from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetRequestType,
    BudgetStore,
    BudgetedProviderError,
    ConsumptionPolicy,
    EvidenceOrigin,
    ModelLocation,
    ModelServiceEvidence,
    ReservationStatus,
    BudgetedModelClient,
    verify_profile_backup_connection,
)
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.research.team import _receipt_usage, _usage_total, _v2_request_usage, _v2_usage_aggregate
from aq_next.research.team_capacity import TeamCapacityOwner
from aq_next.research.team_router import TrustedTeamRoleRouter


@contextmanager
def _store_connection(store):
    lease = store._profile_lease
    target = store._profile_store_target
    with lease.operation():
        with lease.store_path_scope(target):
            with lease.sqlite_connection_scope(target=target):
                with closing(store._connect()) as connection:
                    yield connection


@pytest.fixture
def isolated_profile_lease_factory(request):
    from aq_next.persistence.profile_lease import ProfileLease

    leases = {}

    def acquire(root, *, parent=False):
        selected = Path(root).absolute()
        if parent:
            selected = selected.parent
        key = str(selected).casefold()
        if key not in leases:
            leases[key] = ProfileLease.acquire(selected)
            request.addfinalizer(leases[key].close)
        return leases[key]

    return acquire


def _legacy_database(
    root: Path,
    version: int,
    *,
    currency: str = "USER_MODEL_CALL_UNITS",
    kind: BudgetKind = BudgetKind.MODEL,
    active: int = 1,
    corrupt_row_hash: bool = False,
) -> Path:
    path = root / f"legacy-v{version}-{currency.lower()}.sqlite3"
    with closing(sqlite3.connect(path)) as db:
        ddl = (
            budgeted_module._BUDGET_SCHEMA_V1_DDL
            if version == 0
            else budgeted_module._BUDGET_SCHEMA_TYPED_DDL
        )
        db.executescript(ddl)
        db.execute(f"PRAGMA user_version = {version}")
        historical = BudgetGrant(
            "legacy-grant",
            4,
            "legacy-account",
            kind,
            currency,
            Decimal("9"),
            Decimal("3"),
            7,
            19,
            2048,
            ConsumptionPolicy.LIMITED,
        )
        config = historical.canonical()
        config.pop("consumption_policy")
        config_json = json.dumps(config, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
        config_hash = hashlib.sha256(config_json.encode("utf-8")).hexdigest()
        now = "2026-10-10T00:00:00+00:00"
        input_count = version == 1 and kind is BudgetKind.MODEL
        row = {
            "grant_id": historical.grant_id,
            "request_id": "historical-count" if input_count else "historical-completion",
            "payload_hash": "a" * 64,
            "reserved_cost": "1.25",
            "output_token_limit": 0 if input_count else 8,
            "status": ReservationStatus.SUCCEEDED.value,
            "output": None if input_count else "historical response",
            "output_tokens": None if input_count else 6,
            "error_code": None,
            "created_at": now,
            "updated_at": now,
        }
        if version == 1:
            row["request_type"] = (
                BudgetRequestType.RESPONSES_INPUT_TOKEN_COUNT.value
                if input_count else BudgetRequestType.MODEL_COMPLETION.value
            )
            row["input_tokens"] = 23 if input_count else None
            row["row_hash"] = BudgetStore._reservation_hash_v2(row)
            db.execute(
                "INSERT INTO budget_reservations "
                "(grant_id,request_id,payload_hash,reserved_cost,output_token_limit,status,output,"
                "output_tokens,error_code,created_at,updated_at,row_hash,request_type,input_tokens) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                tuple(row[key] for key in (
                    "grant_id", "request_id", "payload_hash", "reserved_cost", "output_token_limit",
                    "status", "output", "output_tokens", "error_code", "created_at", "updated_at",
                    "row_hash", "request_type", "input_tokens",
                )),
            )
        else:
            row["row_hash"] = BudgetStore._reservation_hash_v1(row)
            db.execute(
                "INSERT INTO budget_reservations "
                "(grant_id,request_id,payload_hash,reserved_cost,output_token_limit,status,output,"
                "output_tokens,error_code,created_at,updated_at,row_hash) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                tuple(row[key] for key in (
                    "grant_id", "request_id", "payload_hash", "reserved_cost", "output_token_limit",
                    "status", "output", "output_tokens", "error_code", "created_at", "updated_at",
                    "row_hash",
                )),
            )
        if corrupt_row_hash:
            db.execute(
                "UPDATE budget_reservations SET row_hash=? WHERE request_id=?",
                ("f" * 64, row["request_id"]),
            )
            row["row_hash"] = "f" * 64
        reservations_hash = BudgetStore._reservations_hash([row])
        reserved_total = Decimal("1.25")
        state_hash = BudgetStore._grant_state_hash(
            config_hash, bool(active), 1, reserved_total, reservations_hash,
        )
        db.execute(
            "INSERT INTO budget_grants "
            "(grant_id,grant_version,account_id,kind,config_json,config_hash,active,reservation_count,"
            "reserved_total,reservations_hash,state_hash) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (
                historical.grant_id,
                historical.grant_version,
                historical.account_id,
                historical.kind.value,
                config_json,
                config_hash,
                active,
                1,
                "1.25",
                reservations_hash,
                state_hash,
            ),
        )
        db.commit()
    return path


def _legacy_database_with_two_reservations(root: Path, version: int) -> Path:
    path = _legacy_database(root, version)
    with closing(sqlite3.connect(path)) as db:
        db.row_factory = sqlite3.Row
        original = dict(db.execute("SELECT * FROM budget_reservations").fetchone())
        second = {
            **original,
            "request_id": original["request_id"] + "-second",
            "payload_hash": "b" * 64,
            "reserved_cost": "2.75",
            "created_at": "2026-10-10T00:05:00+00:00",
            "updated_at": "2026-10-10T00:05:00+00:00",
        }
        if version == 1:
            second["row_hash"] = BudgetStore._reservation_hash_v2(second)
            columns = (
                "grant_id,request_id,payload_hash,reserved_cost,output_token_limit,status,output,"
                "output_tokens,error_code,created_at,updated_at,row_hash,request_type,input_tokens"
            )
            values = tuple(second[key] for key in (
                "grant_id", "request_id", "payload_hash", "reserved_cost", "output_token_limit",
                "status", "output", "output_tokens", "error_code", "created_at", "updated_at",
                "row_hash", "request_type", "input_tokens",
            ))
        else:
            second["row_hash"] = BudgetStore._reservation_hash_v1(second)
            columns = (
                "grant_id,request_id,payload_hash,reserved_cost,output_token_limit,status,output,"
                "output_tokens,error_code,created_at,updated_at,row_hash"
            )
            values = tuple(second[key] for key in (
                "grant_id", "request_id", "payload_hash", "reserved_cost", "output_token_limit",
                "status", "output", "output_tokens", "error_code", "created_at", "updated_at",
                "row_hash",
            ))
        placeholders = ",".join("?" for _ in values)
        db.execute(f"INSERT INTO budget_reservations ({columns}) VALUES ({placeholders})", values)
        rows = [dict(row) for row in db.execute(
            "SELECT * FROM budget_reservations WHERE grant_id=? ORDER BY request_id",
            (original["grant_id"],),
        )]
        grant = db.execute(
            "SELECT * FROM budget_grants WHERE grant_id=?", (original["grant_id"],),
        ).fetchone()
        reserved_total = sum((Decimal(row["reserved_cost"]) for row in rows), Decimal("0"))
        reservations_hash = BudgetStore._reservations_hash(rows)
        state_hash = BudgetStore._grant_state_hash(
            grant["config_hash"], bool(grant["active"]), len(rows), reserved_total, reservations_hash,
        )
        db.execute(
            "UPDATE budget_grants SET reservation_count=?,reserved_total=?,reservations_hash=?,state_hash=? "
            "WHERE grant_id=?",
            (
                len(rows), budgeted_module._canonical_decimal(reserved_total),
                reservations_hash, state_hash, original["grant_id"],
            ),
        )
        db.commit()
    return path


@pytest.mark.parametrize("version", [0, 1])
def test_backup_owner_does_not_pass_legacy_schema_without_profile_binding(
    tmp_path, version,
):
    path = _legacy_database(tmp_path, version)
    uri = Path(path).as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        version_before = db.execute("PRAGMA user_version").fetchone()[0]
        objects_before = db.execute(
            "SELECT type,name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
        ).fetchall()
        rows_before = db.execute("SELECT COUNT(*) FROM budget_reservations").fetchone()[0]
        result = verify_profile_backup_connection(db)
        assert result["result"] != "PASS"
        assert result["validator_id"] == "BudgetStore.backup_connection/1"
        assert result["facts"]["schema_result"] == "PASS"
        assert result["facts"]["grant_count"] == 1
        assert result["facts"]["reservation_count"] == 1
        assert result["facts"]["row_integrity_result"] == "PASS"
        assert result["facts"]["profile_binding_result"] != "PASS"

        legacy_expected = verify_profile_backup_connection(
            db, expected_profile_binding_hash="a" * 64,
        )
        assert legacy_expected["result"] != "PASS"
        assert legacy_expected["facts"]["profile_binding_result"] != "PASS"
        assert db.total_changes == 0
        assert db.execute("PRAGMA user_version").fetchone()[0] == version_before
        assert db.execute(
            "SELECT type,name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
        ).fetchall() == objects_before
        assert db.execute("SELECT COUNT(*) FROM budget_reservations").fetchone()[0] == rows_before


def test_current_backup_owner_requires_and_checks_expected_profile_binding(
    tmp_path, isolated_profile_lease_factory,
):
    path = tmp_path / "current-profile-binding.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    store.register_grant(BudgetGrant(
        "backup-binding-grant", 1, "backup-binding-account", BudgetKind.MODEL, "USD",
        Decimal("2"), Decimal("1"), 2, 8, 1024, ConsumptionPolicy.LIMITED,
    ))
    expected_binding = store._profile_binding_hash()
    uri = Path(path).as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        missing_binding = verify_profile_backup_connection(db)
        assert missing_binding["result"] != "PASS"
        assert missing_binding["facts"]["profile_binding_result"] != "PASS"

        valid_binding = verify_profile_backup_connection(
            db, expected_profile_binding_hash=expected_binding,
        )
        assert valid_binding["result"] == "PASS"
        assert valid_binding["facts"]["profile_binding_result"] == "PASS"

        with pytest.raises(ValueError, match="PROFILE_BACKUP_BUDGET_ROWS_INVALID"):
            verify_profile_backup_connection(
                db, expected_profile_binding_hash="0" * 64,
            )
        assert db.total_changes == 0


def test_legacy_backup_unknown_schema_is_rejected_read_only(tmp_path):
    path = _legacy_database(tmp_path, 1)
    with closing(sqlite3.connect(path)) as db:
        db.execute("ALTER TABLE budget_reservations ADD COLUMN unrecognized TEXT")
        db.commit()
    uri = Path(path).as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        with pytest.raises(ValueError, match="PROFILE_BACKUP_BUDGET_SCHEMA_INVALID"):
            verify_profile_backup_connection(db)
        assert db.total_changes == 0


@pytest.mark.parametrize(("original", "replacement", "column", "notnull", "primary_key"), [
    ("grant_id TEXT PRIMARY KEY,", "grant_id TEXT PRIMARYKEY,", "grant_id", 0, 0),
    ("account_id TEXT NOT NULL,", "account_id TEXTNOTNULL,", "account_id", 0, 0),
])
def test_schema_token_mutations_are_rejected_by_live_and_backup_checks(
    tmp_path, isolated_profile_lease_factory, original, replacement, column, notnull, primary_key,
):
    path = tmp_path / f"mutated-{column}.sqlite3"
    ddl = budgeted_module._BUDGET_SCHEMA_DDL
    assert original in ddl
    mutated = ddl.replace(original, replacement, 1)
    with closing(sqlite3.connect(path)) as db:
        db.executescript(mutated)
        db.execute(f"PRAGMA user_version = {budgeted_module._BUDGET_SCHEMA_VERSION}")
        info = {row[1]: row for row in db.execute("PRAGMA table_info(budget_grants)")}
        assert info[column][3] == notnull
        assert info[column][5] == primary_key
        db.commit()

    with pytest.raises(ValueError, match="BUDGET_SCHEMA_VERSION_OR_DDL_INVALID"):
        BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    with closing(sqlite3.connect(path)) as db:
        with pytest.raises(ValueError, match="PROFILE_BACKUP_BUDGET_SCHEMA_INVALID"):
            verify_profile_backup_connection(db)


def test_schema_normalizer_preserves_not_null_token_boundary():
    expected = "CREATE TABLE probe (account_id TEXT NOT NULL)"
    malformed = "CREATE TABLE probe (account_id TEXTNOTNULL)"
    assert budgeted_module._normalized_schema_sql(expected) != budgeted_module._normalized_schema_sql(malformed)


@pytest.mark.parametrize("kind", [BudgetKind.MODEL, BudgetKind.DATA])
@pytest.mark.parametrize("version", [0, 1])
def test_legacy_migration_preserves_dedicated_test_quota(
    tmp_path, isolated_profile_lease_factory, version, kind,
):
    path = _legacy_database(
        tmp_path, version, currency="REMOTE_TEST_BUDGET_UNITS", kind=kind, active=0,
    )
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    grant = store.grant("legacy-grant")
    assert grant.consumption_policy is ConsumptionPolicy.LIMITED
    assert grant.total_limit == Decimal("9")
    assert grant.max_request_cost == Decimal("3")
    assert grant.max_calls == 7
    assert grant.max_output_tokens == 19
    assert grant.max_input_bytes == 2048
    assert store.state("legacy-grant").active is False
    request_id = "historical-count" if version == 1 and kind is BudgetKind.MODEL else "historical-completion"
    reservation = store.reservation("legacy-grant", request_id)
    assert reservation.status is ReservationStatus.SUCCEEDED
    assert reservation.reserved_cost == Decimal("1.25")
    if request_id == "historical-count":
        assert reservation.request_type is BudgetRequestType.RESPONSES_INPUT_TOKEN_COUNT
        assert reservation.input_tokens == 23
        assert reservation.output is None and reservation.output_tokens is None
    else:
        assert reservation.request_type is BudgetRequestType.MODEL_COMPLETION
        assert reservation.output == "historical response"
        assert reservation.output_tokens == 6
    with _store_connection(store) as db:
        snapshot = json.loads(db.execute(
            "SELECT legacy_limit_snapshot_json FROM budget_grants WHERE grant_id=?",
            ("legacy-grant",),
        ).fetchone()[0])
    assert snapshot["schema_version"] == version
    assert snapshot["consumption_policy"] == "LIMITED"
    assert snapshot["total_limit"] == "9"
    assert "grant_id" not in snapshot and "account_id" not in snapshot
    reopened = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    reopened_grant = reopened.grant("legacy-grant")
    assert reopened_grant.consumption_policy is ConsumptionPolicy.LIMITED
    assert reopened_grant.total_limit == Decimal("9")
    assert reopened_grant.max_request_cost == Decimal("3")
    assert reopened_grant.max_calls == 7
    assert reopened.state("legacy-grant").active is False
    assert reopened.reservation("legacy-grant", request_id).reserved_cost == Decimal("1.25")


@pytest.mark.parametrize("version", [0, 1])
@pytest.mark.parametrize("currency", ["TEST_CALL", "TEST_UNITS", "TEST-UNITS", "TEST UNITS"])
def test_legacy_other_test_currencies_keep_limited_quotas(
    tmp_path, isolated_profile_lease_factory, version, currency,
):
    path = _legacy_database(tmp_path, version, currency=currency, kind=BudgetKind.MODEL)
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    grant = store.grant("legacy-grant")
    assert grant.currency == currency
    assert grant.consumption_policy is ConsumptionPolicy.LIMITED
    assert grant.total_limit == Decimal("9")
    assert grant.max_request_cost == Decimal("3")
    assert grant.max_calls == 7


@pytest.mark.parametrize("currency", ["CONTEST_UNITS", "TESTING_UNITS", "NOTTEST_UNITS", "TESTé_UNITS"])
def test_test_currency_tag_requires_a_whole_alphanumeric_token(currency):
    assert budgeted_module._has_test_budget_currency_tag(currency) is False


@pytest.mark.parametrize("currency", ["TEST_CALL", "TEST-UNITS", "TEST UNITS", "REMOTE_TEST_BUDGET_UNITS"])
def test_test_tagged_grants_cannot_be_unlimited(currency):
    with pytest.raises(BudgetedProviderError) as invalid_policy:
        BudgetGrant(
            "unlimited-test-grant", 1, "test-account", BudgetKind.MODEL, currency,
            None, None, None, 8, 1024, ConsumptionPolicy.UNLIMITED,
        )
    assert invalid_policy.value.code == "TEST_BUDGET_POLICY_INVALID"


@pytest.mark.parametrize(("kind", "currency"), [
    (BudgetKind.DATA, "USER_MODEL_CALL_UNITS"),
    (BudgetKind.MODEL, "DATA_SOURCE_CALL_UNITS"),
])
def test_product_usage_currency_requires_its_matching_grant_kind(kind, currency):
    with pytest.raises(BudgetedProviderError) as mismatch:
        BudgetGrant(
            "wrong-product-kind", 1, "wrong-product-account", kind, currency,
            None, None, None, 8, 512, ConsumptionPolicy.UNLIMITED,
        )
    assert mismatch.value.code == "BUDGET_KIND_MISMATCH"


def _configured_model_source(*, max_output_tokens, max_input_bytes, model="model-x"):
    return LLMProviderConfig(
        provider_type="openai-compatible", base_url="http://127.0.0.1:1234/v1",
        quick_model=model, deep_model=model, deployment="USER_CONFIGURED_LOCAL",
        max_input_bytes=max_input_bytes, max_output_tokens=max_output_tokens,
    )


@dataclass(frozen=True)
class _DataSourceConfig:
    source_id: str
    endpoint: str = "https://data.example.invalid/v1"


def test_register_grant_creates_hash_bound_baseline_policy_event(
    tmp_path, isolated_profile_lease_factory,
):
    store = BudgetStore(
        tmp_path / "baseline-policy.sqlite3",
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    original = BudgetGrant(
        "baseline-model", 3, "baseline-account", BudgetKind.MODEL, "USD",
        Decimal("9"), Decimal("3"), 7, 19, 2048, ConsumptionPolicy.LIMITED,
    )
    store.register_grant(original)

    policy = store.effective_policy("baseline-model")
    state = store.state("baseline-model")
    with _store_connection(store) as db:
        event = dict(db.execute(
            "SELECT * FROM budget_policy_events WHERE grant_id=? AND event_seq=1",
            ("baseline-model",),
        ).fetchone())

    assert policy.event_seq == 1
    assert policy.grant_id == original.grant_id
    assert policy.grant_version == original.grant_version
    assert policy.account_id == original.account_id
    assert policy.kind is original.kind
    assert policy.currency == original.currency
    config_json = json.dumps(
        original.canonical(), ensure_ascii=True, sort_keys=True, separators=(",", ":"),
    )
    config_hash = hashlib.sha256(config_json.encode("utf-8")).hexdigest()
    assert policy.source_config_hash == config_hash
    assert policy.historical_consumption_policy is ConsumptionPolicy.LIMITED
    assert policy.consumption_policy is ConsumptionPolicy.LIMITED
    assert policy.owner_id == budgeted_module._GRANT_POLICY_OWNER_ID
    assert policy.owner_version == budgeted_module._GRANT_POLICY_OWNER_VERSION
    assert policy.owner_hash == BudgetStore._policy_owner_hash(event)
    assert policy.event_hash == BudgetStore._policy_event_hash(event)
    assert event["grant_config_hash"] == config_hash
    assert event["previous_event_hash"] == budgeted_module._EMPTY_POLICY_EVENT_HASH
    assert event["profile_binding_hash"] == store._profile_binding_hash()
    assert event["max_input_bytes"] == original.max_input_bytes
    assert event["max_output_tokens"] == original.max_output_tokens
    assert state.consumption_policy is ConsumptionPolicy.LIMITED
    assert state.historical_consumption_policy is ConsumptionPolicy.LIMITED
    assert state.effective_policy_hash == policy.event_hash
    assert state.effective_policy_owner == policy.owner_id
    assert store.grant("baseline-model").canonical() == original.canonical()


@pytest.mark.parametrize("version", [0, 1])
@pytest.mark.parametrize(("kind", "currency"), [
    (BudgetKind.MODEL, "USER_MODEL_CALL_UNITS"),
    (BudgetKind.DATA, "DATA_SOURCE_CALL_UNITS"),
])
def test_legacy_project_grants_preserve_historical_policy_until_owner_issues_usage_policy(
    tmp_path, isolated_profile_lease_factory, version, kind, currency,
):
    path = _legacy_database(tmp_path, version, currency=currency, kind=kind)
    with closing(sqlite3.connect(path)) as db:
        before_config_json, before_config_hash = db.execute(
            "SELECT config_json,config_hash FROM budget_grants WHERE grant_id=?", ("legacy-grant",),
        ).fetchone()
        before_reservation = tuple(db.execute(
            "SELECT * FROM budget_reservations WHERE grant_id=?", ("legacy-grant",),
        ).fetchone())

    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    grant = store.grant("legacy-grant")
    assert grant.consumption_policy is ConsumptionPolicy.LIMITED
    assert grant.total_limit == Decimal("9")
    assert grant.max_request_cost == Decimal("3")
    assert grant.max_calls == 7
    assert grant.max_output_tokens == 19 and grant.max_input_bytes == 2048
    state = store.state("legacy-grant")
    assert state.active is True
    assert state.consumption_policy is ConsumptionPolicy.LIMITED
    assert state.historical_consumption_policy is ConsumptionPolicy.LIMITED
    baseline = store.effective_policy("legacy-grant")
    assert baseline.event_seq == 1
    assert baseline.owner_id == budgeted_module._GRANT_POLICY_OWNER_ID
    assert baseline.consumption_policy is ConsumptionPolicy.LIMITED
    assert baseline.source_config_hash == before_config_hash
    with _store_connection(store) as db:
        baseline_row = dict(db.execute(
            "SELECT * FROM budget_policy_events WHERE grant_id=? AND event_seq=1",
            ("legacy-grant",),
        ).fetchone())
    assert baseline.owner_hash == BudgetStore._policy_owner_hash(baseline_row)
    assert baseline.event_hash == BudgetStore._policy_event_hash(baseline_row)

    request_id = "historical-count" if version == 1 and kind is BudgetKind.MODEL else "historical-completion"
    reservation = store.reservation("legacy-grant", request_id)
    assert reservation.reserved_cost == Decimal("1.25")
    if request_id == "historical-count":
        assert reservation.request_type is BudgetRequestType.RESPONSES_INPUT_TOKEN_COUNT
        assert reservation.input_tokens == 23 and reservation.output is None
    else:
        assert reservation.output == "historical response" and reservation.output_tokens == 6
    with _store_connection(store) as db:
        grant_row = db.execute(
            "SELECT config_json,config_hash,legacy_limit_snapshot_json FROM budget_grants WHERE grant_id=?",
            ("legacy-grant",),
        ).fetchone()
        migrated_reservation = tuple(db.execute(
            "SELECT * FROM budget_reservations WHERE grant_id=?", ("legacy-grant",),
        ).fetchone())
        snapshot = json.loads(grant_row["legacy_limit_snapshot_json"])
    assert grant_row["config_json"] == before_config_json
    assert grant_row["config_hash"] == before_config_hash
    assert migrated_reservation[:len(before_reservation)] == before_reservation
    assert snapshot["schema_version"] == version
    assert snapshot["consumption_policy"] == "LIMITED"
    assert snapshot["total_limit"] == "9"
    assert snapshot["source_config_hash"] == before_config_hash
    assert "grant_id" not in snapshot and "account_id" not in snapshot


def test_ensure_model_usage_grant_preserves_history_and_issues_hash_bound_effective_policy(
    tmp_path, isolated_profile_lease_factory,
):
    path = tmp_path / "budget.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    original = BudgetGrant(
        "product-model-grant", 7, "account-7", BudgetKind.MODEL, "USER_MODEL_CALL_UNITS",
        Decimal("1.25"), Decimal("1.25"), 1, 8, 700, ConsumptionPolicy.LIMITED,
    )
    store.register_grant(original)
    baseline = store.effective_policy("product-model-grant")
    store.reserve("product-model-grant", "old-attempt", "payload-hash", Decimal("1.25"), 8)
    store.mark_dispatched("product-model-grant", "old-attempt")
    store.finish_success("product-model-grant", "old-attempt", "old response", 5)
    with _store_connection(store) as db:
        before_grant = tuple(db.execute(
            "SELECT config_json,config_hash,legacy_limit_snapshot_json,active,reservation_count,"
            "reserved_total,reservations_hash FROM budget_grants WHERE grant_id=?",
            ("product-model-grant",),
        ).fetchone())
        before_reservation = tuple(db.execute(
            "SELECT * FROM budget_reservations WHERE grant_id=? AND request_id=?",
            ("product-model-grant", "old-attempt"),
        ).fetchone())

    configured = _configured_model_source(max_output_tokens=32, max_input_bytes=1024)
    source_hash = BudgetStore.source_config_hash(configured)
    grant = store.ensure_model_usage_grant(
        "product-model-grant", 7, "account-7", source_config=configured,
        max_output_tokens=32, max_input_bytes=1024,
    )

    assert grant.canonical() == original.canonical()
    assert store.grant("product-model-grant").canonical() == original.canonical()
    policy = store.effective_policy("product-model-grant")
    assert policy.event_seq == 2
    assert policy.grant_id == original.grant_id
    assert policy.grant_version == original.grant_version
    assert policy.account_id == original.account_id
    assert policy.kind is BudgetKind.MODEL and policy.currency == "USER_MODEL_CALL_UNITS"
    assert policy.source_config_hash == source_hash
    assert policy.historical_consumption_policy is ConsumptionPolicy.LIMITED
    assert policy.consumption_policy is ConsumptionPolicy.UNLIMITED
    assert policy.owner_id == budgeted_module._MODEL_USAGE_POLICY_OWNER_ID
    assert policy.owner_version == budgeted_module._MODEL_USAGE_POLICY_OWNER_VERSION
    assert policy.max_output_tokens == 32 and policy.max_input_bytes == 1024
    with _store_connection(store) as db:
        after_grant = tuple(db.execute(
            "SELECT config_json,config_hash,legacy_limit_snapshot_json,active,reservation_count,"
            "reserved_total,reservations_hash FROM budget_grants WHERE grant_id=?",
            ("product-model-grant",),
        ).fetchone())
        after_reservation = tuple(db.execute(
            "SELECT * FROM budget_reservations WHERE grant_id=? AND request_id=?",
            ("product-model-grant", "old-attempt"),
        ).fetchone())
        events = [dict(row) for row in db.execute(
            "SELECT * FROM budget_policy_events WHERE grant_id=? ORDER BY event_seq",
            ("product-model-grant",),
        )]
    assert after_grant == before_grant
    assert after_reservation == before_reservation
    assert events[0]["event_hash"] == baseline.event_hash
    assert events[1]["previous_event_hash"] == baseline.event_hash
    assert events[1]["owner_hash"] == BudgetStore._policy_owner_hash(events[1])
    assert events[1]["event_hash"] == BudgetStore._policy_event_hash(events[1])

    state = store.state("product-model-grant")
    assert state.active is True
    assert state.used_calls == 1
    assert state.historical_consumption_policy is ConsumptionPolicy.LIMITED
    assert state.consumption_policy is ConsumptionPolicy.UNLIMITED
    assert state.total_limit is None and state.remaining_calls is None
    assert state.effective_policy_hash == policy.event_hash
    assert state.effective_policy_owner == policy.owner_id
    old = store.reservation("product-model-grant", "old-attempt")
    assert old.status is ReservationStatus.SUCCEEDED
    assert old.reserved_cost == Decimal("1.25")
    assert old.output == "old response" and old.output_tokens == 5
    assert old.policy_event_hash == baseline.event_hash

    client = BudgetedModelClient(
        store=store, grant_id="product-model-grant", provider_config=configured, api_key=None,
        evidence=ModelServiceEvidence(EvidenceOrigin.USER_CONFIGURED_LOCAL, ModelLocation.LOCAL, "provider-x"),
        request_worst_cost=Decimal("2"), max_output_tokens=32, enforce_budget=False,
    )
    assert client.max_input_bytes == 1024
    assert client._usage_output_capacity == 32
    assert client._effective_policy_hash == policy.event_hash
    prepared = client.prepare_request([{"role": "user", "content": "within current settings"}])
    assert prepared.max_input_bytes == 1024
    with pytest.raises(BudgetedProviderError) as input_limit:
        client.prepare_request([{"role": "user", "content": "x" * 1024}])
    assert input_limit.value.code == "INPUT_BYTES_LIMIT"

    accepted = []
    for enforce_budget, request_id in ((True, "owner-policy-enforced"), (False, "owner-policy-usage")):
        accepted.append(store.reserve(
            "product-model-grant", request_id, request_id, Decimal("2"), 32,
            enforce_budget=enforce_budget, expected_policy_hash=policy.event_hash, input_bytes=64,
        ))
    assert all(item.newly_created and item.reserved_cost is None for item in accepted)
    assert all(item.policy_event_hash == policy.event_hash and item.input_bytes == 64 for item in accepted)
    replay = store.reserve(
        "product-model-grant", "owner-policy-usage", "owner-policy-usage", Decimal("2"), 32,
        enforce_budget=False, expected_policy_hash=policy.event_hash, input_bytes=64,
    )
    assert not replay.newly_created
    assert replay.policy_event_hash == policy.event_hash and replay.input_bytes == 64
    with pytest.raises(BudgetedProviderError) as changed_idempotency_capacity:
        store.reserve(
            "product-model-grant", "owner-policy-usage", "owner-policy-usage", Decimal("2"), 31,
            enforce_budget=False, expected_policy_hash=policy.event_hash, input_bytes=64,
        )
    assert changed_idempotency_capacity.value.code == "IDEMPOTENCY_CONFLICT"

    with _store_connection(store) as db:
        row = dict(db.execute(
            "SELECT * FROM budget_reservations WHERE grant_id=? AND request_id=?",
            ("product-model-grant", "owner-policy-usage"),
        ).fetchone())
    assert row["historical_hash_version"] == 3
    assert row["input_bytes"] == 64
    assert row["policy_event_hash"] == policy.event_hash
    assert row["row_hash"] == BudgetStore._reservation_hash_for_version(row)

    for request_id, output_limit, input_size, expected_code in (
        ("input-over-cap", 32, 1025, "INPUT_BYTES_LIMIT"),
        ("output-over-cap", 33, 64, "OUTPUT_TOKEN_LIMIT"),
    ):
        with pytest.raises(BudgetedProviderError) as over_cap:
            store.reserve(
                "product-model-grant", request_id, request_id, Decimal("2"), output_limit,
                expected_policy_hash=policy.event_hash, input_bytes=input_size,
            )
        assert over_cap.value.code == expected_code
    assert store.state("product-model-grant").used_calls == 3

    changed_config = _configured_model_source(max_output_tokens=64, max_input_bytes=8192)
    changed_source_hash = BudgetStore.source_config_hash(changed_config)
    store.ensure_model_usage_grant(
        "product-model-grant", 7, "account-7", source_config=changed_config,
        max_output_tokens=64, max_input_bytes=8192,
    )
    changed_policy = store.effective_policy("product-model-grant")
    assert changed_policy.event_seq == 3
    assert changed_policy.source_config_hash == changed_source_hash
    assert changed_policy.max_output_tokens == 64 and changed_policy.max_input_bytes == 8192
    with _store_connection(store) as db:
        final_grant = tuple(db.execute(
            "SELECT config_json,config_hash,legacy_limit_snapshot_json FROM budget_grants WHERE grant_id=?",
            ("product-model-grant",),
        ).fetchone())
        event_rows = [dict(row) for row in db.execute(
            "SELECT * FROM budget_policy_events WHERE grant_id=? ORDER BY event_seq",
            ("product-model-grant",),
        )]
    assert final_grant == before_grant[:3]
    assert len(event_rows) == 3
    assert event_rows[2]["previous_event_hash"] == policy.event_hash
    assert event_rows[2]["owner_hash"] == BudgetStore._policy_owner_hash(event_rows[2])
    assert event_rows[2]["event_hash"] == BudgetStore._policy_event_hash(event_rows[2])
    with pytest.raises(BudgetedProviderError) as stale_client:
        client.assert_usage_grant_active()
    assert stale_client.value.code == "BUDGET_POLICY_STALE"
    changed_client = BudgetedModelClient(
        store=store, grant_id="product-model-grant", provider_config=changed_config, api_key=None,
        evidence=ModelServiceEvidence(EvidenceOrigin.USER_CONFIGURED_LOCAL, ModelLocation.LOCAL, "provider-x"),
        request_worst_cost=Decimal("2"), max_output_tokens=64, enforce_budget=True,
    )
    assert changed_client.max_input_bytes == 8192
    assert changed_client._effective_policy_hash == changed_policy.event_hash
    prepared_after_change = changed_client.prepare_request([{"role": "user", "content": "x" * 5000}])
    assert prepared_after_change.max_input_bytes == 8192

    store.revoke_grant("product-model-grant")
    revoked_state = store.state("product-model-grant")
    assert revoked_state.active is False
    assert revoked_state.consumption_policy is ConsumptionPolicy.UNLIMITED
    assert revoked_state.effective_policy_hash == changed_policy.event_hash
    event_count_before_reuse = len(event_rows)
    store.ensure_model_usage_grant(
        "product-model-grant", 7, "account-7",
        source_config=_configured_model_source(max_output_tokens=128, max_input_bytes=16_384),
        max_output_tokens=128, max_input_bytes=16_384,
    )
    assert store.effective_policy("product-model-grant").event_hash == changed_policy.event_hash
    with _store_connection(store) as db:
        assert db.execute(
            "SELECT COUNT(*) FROM budget_policy_events WHERE grant_id=?", ("product-model-grant",),
        ).fetchone()[0] == event_count_before_reuse
    with pytest.raises(BudgetedProviderError) as revoked:
        store.reserve(
            "product-model-grant", "new-after-revoke", "new-hash", None, 32,
            expected_policy_hash=changed_policy.event_hash, input_bytes=16,
        )
    assert revoked.value.code == "GRANT_REVOKED"


def test_data_usage_owner_appends_capacity_events_and_revoke_keeps_policy_history(
    tmp_path, isolated_profile_lease_factory,
):
    path = tmp_path / "data-policy.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    original = BudgetGrant(
        "product-data-grant", 2, "data-account", BudgetKind.DATA, "DATA_SOURCE_CALL_UNITS",
        Decimal("1"), Decimal("1"), 1, 1, 512, ConsumptionPolicy.LIMITED,
    )
    store.register_grant(original)
    baseline = store.effective_policy(original.grant_id)

    with pytest.raises(BudgetedProviderError) as raw_hash_rejected:
        store.ensure_data_usage_grant(
            original.grant_id, original.grant_version, original.account_id,
            source_config="a" * 64, max_input_bytes=4096,
        )
    assert raw_hash_rejected.value.code == "BUDGET_POLICY_SOURCE_INVALID"
    assert store.effective_policy(original.grant_id).event_hash == baseline.event_hash

    first_source = _DataSourceConfig("source-a")
    store.ensure_data_usage_grant(
        original.grant_id, original.grant_version, original.account_id,
        source_config=first_source, max_input_bytes=4096,
    )
    first = store.effective_policy(original.grant_id)
    assert first.event_seq == 2
    assert first.owner_id == budgeted_module._DATA_USAGE_POLICY_OWNER_ID
    assert first.historical_consumption_policy is ConsumptionPolicy.LIMITED
    assert first.consumption_policy is ConsumptionPolicy.UNLIMITED
    assert first.source_config_hash == BudgetStore.source_config_hash(first_source)
    assert first.max_input_bytes == 4096 and first.max_output_tokens == 1
    assert store.grant(original.grant_id).canonical() == original.canonical()
    accepted = store.reserve(
        original.grant_id, "data-call-1", "data-payload-1", None, 1,
        expected_policy_hash=first.event_hash, input_bytes=2048,
    )
    assert accepted.newly_created and accepted.reserved_cost is None
    assert accepted.policy_event_hash == first.event_hash and accepted.input_bytes == 2048

    changed_source = _DataSourceConfig("source-b")
    store.ensure_data_usage_grant(
        original.grant_id, original.grant_version, original.account_id,
        source_config=changed_source, max_input_bytes=8192,
    )
    changed = store.effective_policy(original.grant_id)
    assert changed.event_seq == 3
    assert changed.source_config_hash == BudgetStore.source_config_hash(changed_source)
    assert changed.max_input_bytes == 8192
    with pytest.raises(BudgetedProviderError) as stale:
        store.reserve(
            original.grant_id, "stale-data-policy", "stale-data", None, 1,
            expected_policy_hash=first.event_hash, input_bytes=16,
        )
    assert stale.value.code == "BUDGET_POLICY_STALE"
    with pytest.raises(BudgetedProviderError) as missing_reservation:
        store.reservation(original.grant_id, "stale-data-policy")
    assert missing_reservation.value.code == "RESERVATION_NOT_FOUND"

    store.revoke_grant(original.grant_id)
    revoked = store.state(original.grant_id)
    assert revoked.active is False
    assert revoked.consumption_policy is ConsumptionPolicy.UNLIMITED
    assert revoked.effective_policy_hash == changed.event_hash
    store.ensure_data_usage_grant(
        original.grant_id, original.grant_version, original.account_id,
        source_config=_DataSourceConfig("source-c"), max_input_bytes=16_384,
    )
    assert store.effective_policy(original.grant_id).event_hash == changed.event_hash
    with pytest.raises(BudgetedProviderError) as inactive:
        store.reserve(
            original.grant_id, "data-after-revoke", "data-after-revoke", None, 1,
            expected_policy_hash=changed.event_hash, input_bytes=16,
        )
    assert inactive.value.code == "GRANT_REVOKED"


@pytest.mark.parametrize("mismatch", ["version", "account", "kind", "currency"])
def test_model_usage_owner_rejects_identity_mismatch_without_adding_policy_event(
    tmp_path, isolated_profile_lease_factory, mismatch,
):
    path = tmp_path / f"identity-{mismatch}.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    kind = BudgetKind.DATA if mismatch == "kind" else BudgetKind.MODEL
    currency = "OTHER_MODEL_UNITS" if mismatch == "currency" else (
        "DATA_SOURCE_CALL_UNITS" if kind is BudgetKind.DATA else "USER_MODEL_CALL_UNITS"
    )
    original = BudgetGrant(
        "identity-grant", 9 if mismatch != "version" else 8, "identity-account" if mismatch != "account" else "other-account",
        kind, currency, Decimal("10"), Decimal("2"), 4, 8, 1024, ConsumptionPolicy.LIMITED,
    )
    store.register_grant(original)
    before = store.effective_policy(original.grant_id)
    config = _configured_model_source(max_output_tokens=16, max_input_bytes=2048)
    with pytest.raises(BudgetedProviderError) as conflict:
        store.ensure_model_usage_grant(
            "identity-grant", 9, "identity-account", source_config=config,
            max_output_tokens=16, max_input_bytes=2048,
        )
    assert conflict.value.code == "GRANT_CONFLICT"
    assert store.effective_policy(original.grant_id).event_hash == before.event_hash
    with _store_connection(store) as db:
        assert db.execute(
            "SELECT COUNT(*) FROM budget_policy_events WHERE grant_id=?", (original.grant_id,),
        ).fetchone()[0] == 1


def test_limited_usage_only_unknown_cost_fails_before_reservation(tmp_path, isolated_profile_lease_factory):
    path = tmp_path / "limited-unknown-cost.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    store.register_grant(BudgetGrant(
        "limited-model", 1, "limited-account", BudgetKind.MODEL, "USER_MODEL_CALL_UNITS",
        Decimal("10"), Decimal("2"), 3, 8, 1024, ConsumptionPolicy.LIMITED,
    ))

    with pytest.raises(BudgetedProviderError) as unknown_cost:
        store.reserve(
            "limited-model", "unknown-cost", "unknown-cost-hash", None, 8,
            enforce_budget=False,
        )

    assert unknown_cost.value.code == "COST_UNKNOWN"
    assert store.state("limited-model").used_calls == 0
    with closing(sqlite3.connect(path)) as db:
        assert db.execute(
            "SELECT COUNT(*) FROM budget_reservations WHERE grant_id=?", ("limited-model",),
        ).fetchone()[0] == 0


def test_effective_limited_policy_cannot_be_bypassed_by_usage_only_flag(
    tmp_path, isolated_profile_lease_factory,
):
    path = tmp_path / "limited-no-bypass.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    store.register_grant(BudgetGrant(
        "limited-no-bypass", 1, "limited-account", BudgetKind.MODEL, "USD",
        Decimal("1"), Decimal("1"), 1, 8, 1024, ConsumptionPolicy.LIMITED,
    ))
    baseline = store.effective_policy("limited-no-bypass")
    assert baseline.consumption_policy is ConsumptionPolicy.LIMITED

    with pytest.raises(BudgetedProviderError) as per_request:
        store.reserve(
            "limited-no-bypass", "over-request", "over-request", Decimal("2"), 8,
            enforce_budget=False,
        )
    assert per_request.value.code == "REQUEST_COST_LIMIT"
    assert store.state("limited-no-bypass").used_calls == 0

    first = store.reserve(
        "limited-no-bypass", "first-limited-call", "first", Decimal("1"), 8,
        enforce_budget=False,
    )
    assert first.newly_created and first.reserved_cost == Decimal("1")
    with pytest.raises(BudgetedProviderError) as call_limit:
        store.reserve(
            "limited-no-bypass", "second-limited-call", "second", Decimal("1"), 8,
            enforce_budget=False,
        )
    assert call_limit.value.code == "CALL_LIMIT_EXHAUSTED"
    assert store.state("limited-no-bypass").used_calls == 1
    with _store_connection(store) as db:
        assert db.execute(
            "SELECT COUNT(*) FROM budget_reservations WHERE grant_id=?",
            ("limited-no-bypass",),
        ).fetchone()[0] == 1


@pytest.mark.parametrize(("column", "replacement"), [
    ("input_bytes", 13),
    ("policy_event_hash", "f" * 64),
])
def test_current_reservation_hash_binds_input_bytes_and_policy_event(
    tmp_path, isolated_profile_lease_factory, column, replacement,
):
    path = tmp_path / f"reservation-binding-{column}.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    original = BudgetGrant(
        "reservation-binding", 1, "reservation-account", BudgetKind.MODEL, "USER_MODEL_CALL_UNITS",
        Decimal("1"), Decimal("1"), 1, 8, 512, ConsumptionPolicy.LIMITED,
    )
    store.register_grant(original)
    config = _configured_model_source(max_output_tokens=16, max_input_bytes=2048)
    store.ensure_model_usage_grant(
        original.grant_id, original.grant_version, original.account_id,
        source_config=config,
        max_output_tokens=16, max_input_bytes=2048,
    )
    policy = store.effective_policy(original.grant_id)
    reservation = store.reserve(
        original.grant_id, "bound-request", "bound-payload", Decimal("2"), 16,
        expected_policy_hash=policy.event_hash, input_bytes=12,
    )
    assert reservation.newly_created
    assert reservation.reserved_cost is None
    assert reservation.input_bytes == 12
    assert reservation.policy_event_hash == policy.event_hash

    with _store_connection(store) as db:
        row = dict(db.execute(
            "SELECT * FROM budget_reservations WHERE grant_id=? AND request_id=?",
            (original.grant_id, "bound-request"),
        ).fetchone())
        assert row["historical_hash_version"] == 3
        assert row["input_bytes"] == 12
        assert row["policy_event_hash"] == policy.event_hash
        assert row["row_hash"] == BudgetStore._reservation_hash_for_version(row)
        db.execute(
            f"UPDATE budget_reservations SET {column}=? WHERE grant_id=? AND request_id=?",
            (replacement, original.grant_id, "bound-request"),
        )
        db.commit()

    with pytest.raises(BudgetedProviderError, match="BUDGET_INTEGRITY_ERROR"):
        store.reservation(original.grant_id, "bound-request")


def test_ensure_new_model_usage_grant_is_explicitly_unlimited(tmp_path, isolated_profile_lease_factory):
    path = tmp_path / "new-model.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    config = _configured_model_source(max_output_tokens=128, max_input_bytes=8192)
    grant = store.ensure_model_usage_grant(
        "new-model-grant", 1, "account-new", source_config=config,
        max_output_tokens=128, max_input_bytes=8192,
    )
    assert grant.consumption_policy is ConsumptionPolicy.UNLIMITED
    assert grant.total_limit is None and grant.max_request_cost is None and grant.max_calls is None
    policy = store.effective_policy("new-model-grant")
    state = store.state("new-model-grant")
    assert policy.event_seq == 2
    assert policy.owner_id == budgeted_module._MODEL_USAGE_POLICY_OWNER_ID
    assert policy.consumption_policy is ConsumptionPolicy.UNLIMITED
    assert policy.source_config_hash == BudgetStore.source_config_hash(config)
    assert policy.max_output_tokens == 128 and policy.max_input_bytes == 8192
    with _store_connection(store) as db:
        events = [dict(row) for row in db.execute(
            "SELECT * FROM budget_policy_events WHERE grant_id=? ORDER BY event_seq",
            ("new-model-grant",),
        )]
    assert len(events) == 2
    assert events[0]["owner_id"] == budgeted_module._GRANT_POLICY_OWNER_ID
    assert events[0]["historical_policy"] == ConsumptionPolicy.UNLIMITED.value
    assert events[0]["effective_policy"] == ConsumptionPolicy.LIMITED.value
    assert events[0]["previous_event_hash"] == budgeted_module._EMPTY_POLICY_EVENT_HASH
    assert events[0]["owner_hash"] == BudgetStore._policy_owner_hash(events[0])
    assert events[0]["event_hash"] == BudgetStore._policy_event_hash(events[0])
    assert events[1]["previous_event_hash"] == events[0]["event_hash"]
    assert events[1]["owner_hash"] == BudgetStore._policy_owner_hash(events[1])
    assert events[1]["event_hash"] == policy.event_hash
    assert state.active is True
    assert state.historical_consumption_policy is ConsumptionPolicy.UNLIMITED
    assert state.consumption_policy is ConsumptionPolicy.UNLIMITED
    assert state.effective_policy_hash == policy.event_hash
    assert state.effective_policy_owner == budgeted_module._MODEL_USAGE_POLICY_OWNER_ID


def test_unlimited_model_capacity_settings_do_not_mutate_grant_or_history(
    tmp_path, isolated_profile_lease_factory,
):
    path = tmp_path / "settings-capacity.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    original = BudgetGrant(
        "settings-model", 4, "account-settings", BudgetKind.MODEL, "USER_MODEL_CALL_UNITS",
        None, None, None, 8, 512, ConsumptionPolicy.UNLIMITED,
    )
    store.register_grant(original)
    baseline = store.effective_policy("settings-model")
    assert baseline.historical_consumption_policy is ConsumptionPolicy.UNLIMITED
    assert baseline.consumption_policy is ConsumptionPolicy.LIMITED
    assert baseline.owner_id == budgeted_module._GRANT_POLICY_OWNER_ID

    config = _configured_model_source(max_output_tokens=32, max_input_bytes=4096)
    store.ensure_model_usage_grant(
        "settings-model", 4, "account-settings", source_config=config,
        max_output_tokens=32, max_input_bytes=4096,
    )
    initial_usage_policy = store.effective_policy("settings-model")
    assert initial_usage_policy.event_seq == 2
    assert initial_usage_policy.consumption_policy is ConsumptionPolicy.UNLIMITED
    store.reserve(
        "settings-model", "historical-call", "old-hash", None, 8,
        expected_policy_hash=initial_usage_policy.event_hash, input_bytes=64,
    )
    store.mark_dispatched("settings-model", "historical-call")
    store.finish_success("settings-model", "historical-call", "old response", 5)
    with _store_connection(store) as db:
        persisted_before = db.execute(
            "SELECT config_json,config_hash,legacy_limit_snapshot_json FROM budget_grants WHERE grant_id=?",
            ("settings-model",),
        ).fetchone()
        reservation_before = tuple(db.execute(
            "SELECT * FROM budget_reservations WHERE grant_id=? AND request_id=?",
            ("settings-model", "historical-call"),
        ).fetchone())

    reused = store.ensure_model_usage_grant(
        "settings-model", 4, "account-settings", source_config=config,
        max_output_tokens=32, max_input_bytes=4096,
    )

    assert reused.canonical() == original.canonical()
    current = store.effective_policy("settings-model")
    assert current.event_seq == 2
    assert current.owner_id == budgeted_module._MODEL_USAGE_POLICY_OWNER_ID
    assert current.historical_consumption_policy is ConsumptionPolicy.UNLIMITED
    assert current.consumption_policy is ConsumptionPolicy.UNLIMITED
    assert current.max_output_tokens == 32 and current.max_input_bytes == 4096
    with _store_connection(store) as db:
        owner_events = [dict(row) for row in db.execute(
            "SELECT * FROM budget_policy_events WHERE grant_id=? ORDER BY event_seq",
            ("settings-model",),
        )]
        persisted_after = db.execute(
            "SELECT config_json,config_hash,legacy_limit_snapshot_json FROM budget_grants WHERE grant_id=?",
            ("settings-model",),
        ).fetchone()
        reservation_after = tuple(db.execute(
            "SELECT * FROM budget_reservations WHERE grant_id=? AND request_id=?",
            ("settings-model", "historical-call"),
        ).fetchone())
    assert tuple(persisted_after) == tuple(persisted_before)
    assert reservation_after == reservation_before
    assert baseline.event_hash != current.event_hash
    assert owner_events[1]["previous_event_hash"] == baseline.event_hash
    assert owner_events[1]["owner_hash"] == BudgetStore._policy_owner_hash(owner_events[1])
    assert owner_events[1]["event_hash"] == BudgetStore._policy_event_hash(owner_events[1])
    assert store.state("settings-model").used_calls == 1
    old = store.reservation("settings-model", "historical-call")
    assert old.status is ReservationStatus.SUCCEEDED
    assert old.output == "old response" and old.output_tokens == 5

    for enforce_budget in (False, True):
        accepted = store.reserve(
            "settings-model", f"new-capacity-{enforce_budget}", "new-hash", None, 24,
            enforce_budget=enforce_budget, expected_policy_hash=current.event_hash, input_bytes=64,
        )
        assert accepted.newly_created
        assert accepted.output_token_limit == 24
        assert accepted.reserved_cost is None
        assert accepted.policy_event_hash == current.event_hash

    client = BudgetedModelClient(
        store=store, grant_id="settings-model", provider_config=config, api_key=None,
        evidence=ModelServiceEvidence(EvidenceOrigin.USER_CONFIGURED_LOCAL, ModelLocation.LOCAL, "provider-x"),
        request_worst_cost=Decimal("1"), max_output_tokens=32, enforce_budget=False,
    )
    changed_config = _configured_model_source(max_output_tokens=64, max_input_bytes=8192)
    with pytest.raises(BudgetedProviderError) as wrong_account:
        store.ensure_model_usage_grant(
            "settings-model", 4, "different-account",
            source_config=changed_config,
            max_output_tokens=32, max_input_bytes=4096,
        )
    assert wrong_account.value.code == "GRANT_CONFLICT"

    store.ensure_model_usage_grant(
        "settings-model", 4, "account-settings",
        source_config=changed_config,
        max_output_tokens=64, max_input_bytes=8192,
    )
    changed_policy = store.effective_policy("settings-model")
    assert changed_policy.event_seq == 3
    assert changed_policy.source_config_hash == BudgetStore.source_config_hash(changed_config)
    assert changed_policy.max_output_tokens == 64 and changed_policy.max_input_bytes == 8192
    with pytest.raises(BudgetedProviderError) as stale_client:
        client.assert_usage_grant_active()
    assert stale_client.value.code == "BUDGET_POLICY_STALE"
    before_stale_call_count = store.state("settings-model").used_calls
    with pytest.raises(BudgetedProviderError) as stale_reservation:
        store.reserve(
            "settings-model", "stale-policy-call", "stale-policy-call", None, 24,
            expected_policy_hash=current.event_hash, input_bytes=64,
        )
    assert stale_reservation.value.code == "BUDGET_POLICY_STALE"
    assert store.state("settings-model").used_calls == before_stale_call_count

    changed_client = BudgetedModelClient(
        store=store, grant_id="settings-model", provider_config=changed_config, api_key=None,
        evidence=ModelServiceEvidence(EvidenceOrigin.USER_CONFIGURED_LOCAL, ModelLocation.LOCAL, "provider-x"),
        request_worst_cost=Decimal("1"), max_output_tokens=64, enforce_budget=True,
    )
    assert changed_client.max_input_bytes == 8192
    assert changed_client._effective_policy_hash == changed_policy.event_hash
    assert changed_client.prepare_request([{"role": "user", "content": "x" * 5000}]).max_input_bytes == 8192

    store.revoke_grant("settings-model")
    revoked_reuse = store.ensure_model_usage_grant(
        "settings-model", 4, "account-settings", source_config=changed_config,
        max_output_tokens=64, max_input_bytes=8192,
    )
    assert revoked_reuse.canonical() == original.canonical()
    revoked_state = store.state("settings-model")
    assert revoked_state.active is False
    assert revoked_state.consumption_policy is ConsumptionPolicy.UNLIMITED
    assert revoked_state.effective_policy_hash == changed_policy.event_hash
    with pytest.raises(BudgetedProviderError) as revoked:
        store.reserve(
            "settings-model", "after-revoke", "after-revoke", None, 1,
            enforce_budget=False, expected_policy_hash=changed_policy.event_hash, input_bytes=1,
        )
    assert revoked.value.code == "GRANT_REVOKED"


def test_failed_legacy_migration_rolls_back_schema_and_rows(tmp_path, isolated_profile_lease_factory):
    path = _legacy_database(tmp_path, 1, corrupt_row_hash=True)
    with closing(sqlite3.connect(path)) as db:
        before_version = db.execute("PRAGMA user_version").fetchone()[0]
        before_tables = db.execute(
            "SELECT type,name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
        ).fetchall()
        before_rows = db.execute("SELECT * FROM budget_grants").fetchall()
    with pytest.raises(BudgetedProviderError, match="BUDGET_INTEGRITY_ERROR"):
        BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == before_version
        assert db.execute(
            "SELECT type,name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
        ).fetchall() == before_tables
        assert db.execute("SELECT * FROM budget_grants").fetchall() == before_rows


def test_mid_data_copy_failure_rolls_back_migration_ddl_and_partial_rows(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    path = _legacy_database_with_two_reservations(tmp_path, 1)
    with closing(sqlite3.connect(path)) as db:
        before_version = db.execute("PRAGMA user_version").fetchone()[0]
        before_objects = db.execute(
            "SELECT type,name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
        ).fetchall()
        before_grants = db.execute("SELECT * FROM budget_grants ORDER BY grant_id").fetchall()
        before_reservations = db.execute(
            "SELECT * FROM budget_reservations ORDER BY grant_id,request_id"
        ).fetchall()

    original_copy = BudgetStore._copy_legacy_reservation
    original_migration = BudgetStore._migrate_legacy_schema
    copied_rows = 0
    migration_active = False
    migration_connection = None
    copied_rows_at_failure = None

    def track_migration(cls, connection, *, schema_version):
        nonlocal migration_active, migration_connection
        migration_active = True
        migration_connection = connection
        try:
            return original_migration(connection, schema_version=schema_version)
        finally:
            migration_active = False

    def fail_second_copied_row(cls, connection, old_row, values):
        nonlocal copied_rows, copied_rows_at_failure
        if migration_active:
            copied_rows += 1
            if copied_rows == 2:
                assert migration_connection is not None
                copied_rows_at_failure = migration_connection.execute(
                    "SELECT COUNT(*) FROM budget_reservations__aqn_v2_upgrade"
                ).fetchone()[0]
                if copied_rows_at_failure != 1:
                    raise AssertionError(
                        f"expected one copied reservation before injected failure, got {copied_rows_at_failure}"
                    )
                raise RuntimeError("INJECTED_MID_DATA_COPY_FAILURE")
        return original_copy(connection, old_row, values)

    monkeypatch.setattr(BudgetStore, "_migrate_legacy_schema", classmethod(track_migration))
    monkeypatch.setattr(BudgetStore, "_copy_legacy_reservation", classmethod(fail_second_copied_row))
    with pytest.raises(RuntimeError, match="INJECTED_MID_DATA_COPY_FAILURE"):
        BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    assert copied_rows == 2
    assert copied_rows_at_failure == 1

    with closing(sqlite3.connect(path)) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == before_version
        assert db.execute(
            "SELECT type,name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
        ).fetchall() == before_objects
        assert db.execute("SELECT * FROM budget_grants ORDER BY grant_id").fetchall() == before_grants
        assert db.execute(
            "SELECT * FROM budget_reservations ORDER BY grant_id,request_id"
        ).fetchall() == before_reservations


def test_request_capacity_is_independent_of_cumulative_budget_switch(tmp_path, isolated_profile_lease_factory):
    path = tmp_path / "unlimited.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    store.register_grant(BudgetGrant(
        "unlimited-model", 1, "account-u", BudgetKind.MODEL, "USER_MODEL_CALL_UNITS",
        None, None, None, 8, 1024, ConsumptionPolicy.UNLIMITED,
    ))
    unowned = store.effective_policy("unlimited-model")
    assert unowned.historical_consumption_policy is ConsumptionPolicy.UNLIMITED
    assert unowned.consumption_policy is ConsumptionPolicy.LIMITED
    assert unowned.owner_id == budgeted_module._GRANT_POLICY_OWNER_ID
    with pytest.raises(BudgetedProviderError) as owner_required:
        store.reserve(
            "unlimited-model", "before-owner", "before-owner", None, 8,
            enforce_budget=False,
        )
    assert owner_required.value.code == "BUDGET_POLICY_OWNER_REQUIRED"
    assert store.state("unlimited-model").used_calls == 0

    config = _configured_model_source(max_output_tokens=8, max_input_bytes=1024)
    store.ensure_model_usage_grant(
        "unlimited-model", 1, "account-u", source_config=config,
        max_output_tokens=8, max_input_bytes=1024,
    )
    policy = store.effective_policy("unlimited-model")
    with pytest.raises(BudgetedProviderError) as over_capacity:
        store.reserve(
            "unlimited-model", "too-large", "digest", None, 9,
            enforce_budget=False, output_token_capacity=64,
            expected_policy_hash=policy.event_hash, input_bytes=1,
        )
    assert over_capacity.value.code == "OUTPUT_TOKEN_LIMIT"
    accepted = store.reserve(
        "unlimited-model", "within-capacity", "digest-2", None, 8,
        enforce_budget=True, output_token_capacity=8,
        expected_policy_hash=policy.event_hash, input_bytes=1,
    )
    assert accepted.newly_created
    assert accepted.output_token_limit == 8


def test_direct_unowned_data_unlimited_grant_cannot_reserve(tmp_path, isolated_profile_lease_factory):
    path = tmp_path / "unowned-data.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    store.register_grant(BudgetGrant(
        "unowned-data", 1, "account-data", BudgetKind.DATA, "DATA_SOURCE_CALL_UNITS",
        None, None, None, 1, 1024, ConsumptionPolicy.UNLIMITED,
    ))

    with pytest.raises(BudgetedProviderError) as owner_required:
        store.reserve(
            "unowned-data", "before-data-owner", "synthetic-hash", None, 1,
            enforce_budget=True,
        )

    assert owner_required.value.code == "BUDGET_POLICY_OWNER_REQUIRED"
    unowned_state = store.state("unowned-data")
    assert unowned_state.used_calls == 0
    assert unowned_state.consumption_policy is None
    assert unowned_state.effective_policy_established is False
    with _store_connection(store) as db:
        assert db.execute(
            "SELECT COUNT(*) FROM budget_reservations WHERE grant_id=?", ("unowned-data",),
        ).fetchone()[0] == 0


@pytest.mark.parametrize("enforce_budget", [False, True])
def test_configured_client_request_caps_do_not_depend_on_cumulative_budget_switch(
    tmp_path, isolated_profile_lease_factory, enforce_budget,
):
    path = tmp_path / f"configured-{enforce_budget}.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    store.register_grant(BudgetGrant(
        "configured-model", 1, "account-c", BudgetKind.MODEL, "USER_MODEL_CALL_UNITS",
        None, None, None, 8, 700, ConsumptionPolicy.UNLIMITED,
    ))
    config = LLMProviderConfig(
        provider_type="openai-compatible",
        base_url="http://127.0.0.1:1234/v1",
        quick_model="model-x",
        deep_model="model-x",
        deployment="USER_CONFIGURED_LOCAL",
        max_input_bytes=1024,
        max_output_tokens=32,
    )
    with pytest.raises(BudgetedProviderError) as unowned_client:
        BudgetedModelClient(
            store=store,
            grant_id="configured-model",
            provider_config=config,
            api_key=None,
            evidence=ModelServiceEvidence(
                EvidenceOrigin.USER_CONFIGURED_LOCAL, ModelLocation.LOCAL, "provider-x",
            ),
            request_worst_cost=None,
            max_output_tokens=8,
            enforce_budget=enforce_budget,
        )
    assert unowned_client.value.code == "MODEL_POLICY_OWNER_REQUIRED"
    store.ensure_model_usage_grant(
        "configured-model", 1, "account-c", source_config=config,
        max_output_tokens=32, max_input_bytes=1024,
    )
    client = BudgetedModelClient(
        store=store,
        grant_id="configured-model",
        provider_config=config,
        api_key=None,
        evidence=ModelServiceEvidence(
            EvidenceOrigin.USER_CONFIGURED_LOCAL, ModelLocation.LOCAL, "provider-x",
        ),
        request_worst_cost=None,
        max_output_tokens=8,
        enforce_budget=enforce_budget,
    )
    assert client.max_input_bytes == 1024
    assert client._usage_output_capacity == 32
    assert client._configured_product_usage is True
    prepared = client.prepare_request([{"role": "user", "content": "within configured capacity"}])
    assert prepared.max_input_bytes == 1024
    with pytest.raises(BudgetedProviderError) as input_limit:
        client.prepare_request([{"role": "user", "content": "x" * 2048}])
    assert input_limit.value.code == "INPUT_BYTES_LIMIT"


def test_typed_input_count_and_completion_idempotency_domains_are_separate(tmp_path, isolated_profile_lease_factory):
    path = tmp_path / "typed.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    store.register_grant(BudgetGrant(
        "typed-model", 1, "account-t", BudgetKind.MODEL, "USER_MODEL_CALL_UNITS",
        None, None, None, 64, 4096, ConsumptionPolicy.UNLIMITED,
    ))
    unowned = store.effective_policy("typed-model")
    assert unowned.consumption_policy is ConsumptionPolicy.LIMITED
    config = _configured_model_source(max_output_tokens=64, max_input_bytes=4096)
    store.ensure_model_usage_grant(
        "typed-model", 1, "account-t", source_config=config,
        max_output_tokens=64, max_input_bytes=4096,
    )
    policy = store.effective_policy("typed-model")
    completion = store.reserve(
        "typed-model", "shared-id", "same-payload", None, 8,
        enforce_budget=False, output_token_capacity=8,
        request_type=BudgetRequestType.MODEL_COMPLETION,
        expected_policy_hash=policy.event_hash, input_bytes=16,
    )
    replay = store.reserve(
        "typed-model", "shared-id", "same-payload", None, 8,
        enforce_budget=False, output_token_capacity=8,
        request_type=BudgetRequestType.MODEL_COMPLETION,
        expected_policy_hash=policy.event_hash, input_bytes=16,
    )
    assert completion.newly_created and not replay.newly_created
    with pytest.raises(BudgetedProviderError) as cross_type:
        store.reserve(
            "typed-model", "shared-id", "same-payload", None, 0,
            enforce_budget=False, request_type=BudgetRequestType.RESPONSES_INPUT_TOKEN_COUNT,
            expected_policy_hash=policy.event_hash, input_bytes=16,
        )
    assert cross_type.value.code == "IDEMPOTENCY_CONFLICT"
    count = store.reserve(
        "typed-model", "count-id", "count-payload", None, 0,
        enforce_budget=False, request_type=BudgetRequestType.RESPONSES_INPUT_TOKEN_COUNT,
        expected_policy_hash=policy.event_hash, input_bytes=16,
    )
    store.mark_dispatched("typed-model", "count-id")
    finished = store.finish_input_token_count_success("typed-model", "count-id", 41)
    assert finished.request_type is BudgetRequestType.RESPONSES_INPUT_TOKEN_COUNT
    assert finished.input_tokens == 41
    assert finished.output is None and finished.output_tokens is None
    with pytest.raises(BudgetedProviderError) as wrong_settlement:
        store.finish_success("typed-model", "count-id", "not a count", 1)
    assert wrong_settlement.value.code == "RESERVATION_TYPE_MISMATCH"
    assert store.reservation("typed-model", "count-id").input_tokens == 41


def test_team_runner_cost_unknown_is_not_zero():
    receipt = SimpleNamespace(
        reserved_cost=None,
        output_tokens=9,
        request_id="role-attempt",
        model="model-x",
        provider_id="provider-x",
        model_location=None,
    )
    usage = _receipt_usage(receipt)
    assert usage["reserved_cost"] is None
    total = _usage_total([usage])
    assert total["reserved_cost"] is None
    assert total["reserved_cost_status"] == "UNKNOWN"
    assert total["actual_cost_total"] is None
    assert total["actual_cost_currency"] is None
    assert total["actual_cost_status"] == "UNKNOWN"


def test_v2_runner_keeps_tokens_and_exposes_unknown_cost():
    request = {"request_id": "logical"}
    start = {
        "request_id": "logical",
        "attempt_id": "logical:route:0:0123456789abcdef",
        "route_index": 0,
        "route_digest": "1" * 64,
        "provider_id": "provider-x",
        "requested_model_id": "model-x",
        "record_schema": "AQN-TEAM-ROLE-ATTEMPT-START/2",
        "body_digest": "2" * 64,
        "budget_request_identity_hash": "3" * 64,
    }
    result = {
        "status": "SUCCEEDED",
        "fallback_reason": None,
        "response_reported_model": "model-x",
        "response_model_source": "PROVIDER_RESPONSE_FIELD",
        "response_model_verified": False,
        "input_tokens": 31,
        "output_tokens": 9,
        "reserved_cost": "UNKNOWN",
        "error_code": None,
    }
    usage = _v2_request_usage({
        "request": request,
        "attempts": [{"start": start, "result": result}],
        "result": {"status": "SUCCEEDED", "selected_attempt_id": start["attempt_id"]},
    })
    assert usage["input_tokens"] == 31
    assert usage["output_tokens"] == 9
    assert usage["reserved_cost"] is None
    assert usage["reserved_cost_status"] == "UNKNOWN"
    assert usage["usage_complete"] is False
    aggregate = _v2_usage_aggregate([usage])
    assert aggregate["input_tokens"] == 31 and aggregate["output_tokens"] == 9
    assert aggregate["reserved_cost"] is None
    assert aggregate["reserved_cost_status"] == "UNKNOWN"
    assert aggregate["actual_cost_total"] is None
    assert aggregate["actual_cost_currency"] is None
    assert aggregate["actual_cost_status"] == "UNKNOWN"

    missing_input = {**result, "input_tokens": None, "reserved_cost": "0"}
    input_unknown_usage = _v2_request_usage({
        "request": request,
        "attempts": [{"start": start, "result": missing_input}],
        "result": {"status": "SUCCEEDED", "selected_attempt_id": start["attempt_id"]},
    })
    assert input_unknown_usage["input_tokens"] is None
    assert input_unknown_usage["output_tokens"] == 9
    assert input_unknown_usage["usage_complete"] is False
    input_unknown_aggregate = _v2_usage_aggregate([input_unknown_usage])
    assert input_unknown_aggregate["usage_complete"] is False
    assert input_unknown_aggregate["reserved_cost"] == "0"
    assert input_unknown_aggregate["reserved_cost_status"] == "KNOWN"


def test_router_replay_keeps_unknown_cost_and_reported_tokens():
    router = object.__new__(TrustedTeamRoleRouter)
    router._clients = {
        "1" * 64: SimpleNamespace(
            evidence_origin=EvidenceOrigin.USER_CONFIGURED_LOCAL,
            model_location=ModelLocation.LOCAL,
        )
    }
    start = {
        "attempt_id": "logical:route:0:0123456789abcdef",
        "route_index": 0,
        "route_digest": "1" * 64,
        "provider_id": "provider-x",
        "requested_model_id": "model-x",
        "created_at": "2026-10-10T00:00:00+00:00",
    }
    result = {
        "status": "SUCCEEDED",
        "fallback_reason": None,
        "response_reported_model": "model-x",
        "response_model_source": "PROVIDER_RESPONSE_FIELD",
        "response_model_verified": False,
        "input_tokens": 31,
        "output_tokens": 9,
        "reserved_cost": "UNKNOWN",
        "response_content": "ok",
        "error_code": None,
        "completed_at": "2026-10-10T00:00:01+00:00",
    }
    completion = router._completion_from_journal({
        "request": {"request_id": "logical"},
        "result": {"status": "SUCCEEDED", "selected_attempt_id": start["attempt_id"]},
        "attempts": [{"start": start, "result": result}],
    }, replay=True)
    assert completion.receipt.reserved_cost is None
    assert completion.attempts[0].reserved_cost == "UNKNOWN"
    assert completion.attempts[0].input_tokens == 31


def test_team_capacity_qualification_does_not_depend_on_budget_switch():
    route = {
        "provider_id": "provider-x",
        "requested_model_id": "model-x",
        "protocol": "openai-chat-completions",
        "endpoint_identity": "http://127.0.0.1:1234/v1",
        "deployment": "USER_CONFIGURED_LOCAL",
        "credential_ref": "credential-ref",
        "request_options": {},
        "timeout_seconds": 15.0,
        "capacity": {
            "max_input_bytes": 4096,
            "output_tokens": 128,
            "max_response_bytes": 2048,
        },
    }
    grant_identity = ("grant-1", 1, "account-1", BudgetKind.MODEL)
    for enforce_budget in (False, True):
        client = SimpleNamespace(
            usage_grant_identity=grant_identity,
            model_id="model-x",
            provider_id="provider-x",
            endpoint_identity="http://127.0.0.1:1234/v1",
            protocol="openai-chat-completions",
            deployment="USER_CONFIGURED_LOCAL",
            credential_ref="credential-ref",
            request_options={},
            timeout_seconds=15.0,
            max_input_bytes=4096,
            max_output_tokens=128,
            max_response_bytes=2048,
            _enforce_budget=enforce_budget,
        )
        assert TeamCapacityOwner._client_matches(client, route, grant_identity)


def _register_bounded_remote_test_grant(
    store, grant_id, *, total="2", calls=2, currency="REMOTE_TEST_BUDGET_UNITS",
):
    store.register_grant(BudgetGrant(
        grant_id, 1, f"{grant_id}-account", BudgetKind.MODEL, currency,
        Decimal(total), Decimal("1"), calls, 8, 1024, ConsumptionPolicy.LIMITED,
    ))


@pytest.mark.parametrize(
    "currency", ["REMOTE_TEST_BUDGET_UNITS", "TEST_CALL", "TEST_UNITS", "TEST-UNITS", "TEST UNITS"],
)
def test_limited_test_grants_cannot_use_usage_only_reservations_or_clients(
    tmp_path, isolated_profile_lease_factory, currency,
):
    path = tmp_path / "remote-test-quota.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    _register_bounded_remote_test_grant(store, "remote-test-quota", currency=currency)

    for request_id, cost in (("unknown-cost", None), ("over-request", Decimal("2")), ("usage-only", Decimal("1"))):
        with pytest.raises(BudgetedProviderError) as failure:
            store.reserve(
                "remote-test-quota", request_id, request_id, cost, 8,
                enforce_budget=False,
            )
        assert failure.value.code == "TEST_BUDGET_ENFORCEMENT_REQUIRED"
    assert store.state("remote-test-quota").used_calls == 0

    with pytest.raises(BudgetedProviderError) as client_failure:
        BudgetedModelClient(
            store=store,
            grant_id="remote-test-quota",
            provider_config=LLMProviderConfig(
                "openai-compatible", "http://127.0.0.1:1/v1", "controlled-test", "controlled-test", 5, 0,
            ),
            api_key=None,
            evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "SYNTHETIC_TEST"),
            request_worst_cost=None,
            max_output_tokens=8,
            timeout_seconds=1,
            enforce_budget=False,
        )
    assert client_failure.value.code == "TEST_BUDGET_ENFORCEMENT_REQUIRED"

    for index in range(2):
        store.reserve(
            "remote-test-quota", f"call-{index}", f"payload-{index}", Decimal("1"), 8,
        )
    with pytest.raises(BudgetedProviderError) as call_limit:
        store.reserve("remote-test-quota", "call-over", "call-over", Decimal("1"), 8)
    assert call_limit.value.code == "CALL_LIMIT_EXHAUSTED"
    with pytest.raises(BudgetedProviderError) as bypass_after_exhaustion:
        store.reserve(
            "remote-test-quota", "usage-only-after-exhaustion", "third", Decimal("1"), 8,
            enforce_budget=False,
        )
    assert bypass_after_exhaustion.value.code == "TEST_BUDGET_ENFORCEMENT_REQUIRED"

    _register_bounded_remote_test_grant(
        store, "remote-test-total", total="2", calls=3, currency=currency,
    )
    for index in range(2):
        store.reserve(
            "remote-test-total", f"total-{index}", f"total-payload-{index}", Decimal("1"), 8,
        )
    with pytest.raises(BudgetedProviderError) as total_limit:
        store.reserve("remote-test-total", "total-over", "total-over", Decimal("1"), 8)
    assert total_limit.value.code == "BUDGET_EXHAUSTED"
    with pytest.raises(BudgetedProviderError) as limited_capacity:
        store.reserve(
            "remote-test-total", "capacity-over", "capacity-over", Decimal("1"), 16,
            output_token_capacity=32,
        )
    assert limited_capacity.value.code == "OUTPUT_TOKEN_LIMIT"
    with pytest.raises(BudgetedProviderError) as forbidden_capacity_override:
        store.reserve(
            "remote-test-total", "capacity-override", "capacity-override", Decimal("1"), 8,
            output_token_capacity=32, _configured_usage_capacity=True,
        )
    assert forbidden_capacity_override.value.code == "MODEL_CAPACITY_OVERRIDE_FORBIDDEN"


def test_dedicated_test_quota_idempotent_replay_consumes_once(
    tmp_path, isolated_profile_lease_factory,
):
    path = tmp_path / "test-idempotency.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    _register_bounded_remote_test_grant(store, "remote-test-idempotent", total="1", calls=1)

    first = store.reserve(
        "remote-test-idempotent", "same-request", "same-payload", Decimal("1"), 8,
    )
    replay = store.reserve(
        "remote-test-idempotent", "same-request", "same-payload", Decimal("1"), 8,
    )

    assert first.newly_created is True
    assert replay.newly_created is False
    assert replay.request_id == first.request_id
    assert store.state("remote-test-idempotent").used_calls == 1
    assert store.state("remote-test-idempotent").reserved_cost == Decimal("1")
    with pytest.raises(BudgetedProviderError) as exhausted:
        store.reserve(
            "remote-test-idempotent", "different-request", "different-payload", Decimal("1"), 8,
        )
    assert exhausted.value.code == "CALL_LIMIT_EXHAUSTED"
    assert store.state("remote-test-idempotent").used_calls == 1
    assert store.state("remote-test-idempotent").reserved_cost == Decimal("1")
