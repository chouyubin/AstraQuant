from contextlib import closing
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sqlite3

import pytest

import aq_next.providers.budgeted as budgeted_module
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
    BudgetedModelClient,
    verify_profile_backup_connection,
    verify_usage_policy_cold_connection,
)
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.providers.data import DataUsageCapability
from aq_next.providers.configured_model import (
    ConfiguredModelCapability,
    ConfiguredModelError,
    endpoint_identity,
    public_connection_digest,
)


@pytest.fixture
def isolated_profile_lease_factory(request):
    """Acquire only synthetic profile leases rooted below pytest's basetemp."""
    from aq_next.persistence.profile_lease import ProfileLease

    leases = {}

    def acquire(root):
        selected = Path(root).absolute()
        key = str(selected).casefold()
        if key not in leases:
            leases[key] = ProfileLease.acquire(selected)
            request.addfinalizer(leases[key].close)
        return leases[key]

    return acquire


@pytest.mark.parametrize(
    "kind,currency,enforce_budget,output_limit",
    [
        (BudgetKind.MODEL, "USER_MODEL_CALL_UNITS", True, 8),
        (BudgetKind.MODEL, "USER_MODEL_CALL_UNITS", False, 8),
        (BudgetKind.DATA, "DATA_SOURCE_CALL_UNITS", True, 1),
    ],
)
def test_product_usage_reserve_requires_an_explicit_owner_policy_event(
    tmp_path, isolated_profile_lease_factory, kind, currency, enforce_budget, output_limit,
):
    """A generic UNLIMITED grant must not act as the MODEL/DATA usage owner."""
    path = tmp_path / "budget.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    grant = BudgetGrant(
        "ownerless-product-grant", 4, "ownerless-account", kind, currency,
        None, None, None, max(output_limit, 1), 512, ConsumptionPolicy.UNLIMITED,
    )
    store.register_grant(grant)

    with pytest.raises(BudgetedProviderError):
        store.reserve(
            grant.grant_id,
            "ownerless-unlimited-request",
            "synthetic-payload-hash",
            None,
            output_limit,
            enforce_budget=enforce_budget,
        )

    with closing(sqlite3.connect(path)) as db:
        count = db.execute(
            "SELECT COUNT(*) FROM budget_reservations WHERE grant_id=?",
            (grant.grant_id,),
        ).fetchone()[0]
    assert count == 0
    assert store.state(grant.grant_id).used_calls == 0


@pytest.mark.parametrize(
    "kind,currency",
    [
        (BudgetKind.DATA, "USER_MODEL_CALL_UNITS"),
        (BudgetKind.MODEL, "DATA_SOURCE_CALL_UNITS"),
    ],
)
def test_product_usage_currency_cannot_be_rebound_to_the_other_grant_kind(kind, currency):
    with pytest.raises(BudgetedProviderError) as mismatch:
        BudgetGrant(
            "wrong-product-kind", 1, "wrong-product-account", kind, currency,
            None, None, None, 8, 512, ConsumptionPolicy.UNLIMITED,
        )
    assert mismatch.value.code == "BUDGET_KIND_MISMATCH"


def test_owner_issued_unknown_cost_usage_is_counted_and_cold_read_verifies_without_writes(
    tmp_path, isolated_profile_lease_factory,
):
    """Unknown actual cost is allowed for owned UNLIMITED use and remains visibly unknown."""
    path = tmp_path / "budget.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    grant = BudgetGrant(
        "owned-model-grant", 5, "owned-account", BudgetKind.MODEL, "USER_MODEL_CALL_UNITS",
        Decimal("1"), Decimal("1"), 1, 8, 512, ConsumptionPolicy.LIMITED,
    )
    store.register_grant(grant)
    config = LLMProviderConfig(
        provider_type="openai-compatible",
        base_url="http://127.0.0.1:1234/v1",
        quick_model="model-x",
        deep_model="model-x",
        deployment="USER_CONFIGURED_LOCAL",
        max_input_bytes=512,
        max_output_tokens=8,
    )
    store.ensure_model_usage_grant(
        grant.grant_id,
        grant.grant_version,
        grant.account_id,
        source_config=config,
        max_output_tokens=8,
        max_input_bytes=512,
    )
    policy = store.effective_policy(grant.grant_id)
    reservation = store.reserve(
        grant.grant_id,
        "owned-unknown-cost-request",
        "synthetic-owned-payload-hash",
        None,
        8,
        expected_policy_hash=policy.event_hash,
        input_bytes=37,
    )

    assert reservation.newly_created
    assert reservation.reserved_cost is None
    assert reservation.input_bytes == 37
    assert reservation.policy_event_hash == policy.event_hash
    state = store.state(grant.grant_id)
    assert state.active is True
    assert state.consumption_policy is ConsumptionPolicy.UNLIMITED
    assert state.used_calls == 1
    assert state.unknown_cost_calls == 1

    client = BudgetedModelClient(
        store=store,
        grant_id=grant.grant_id,
        provider_config=config,
        api_key=None,
        evidence=ModelServiceEvidence(
            EvidenceOrigin.USER_CONFIGURED_LOCAL, ModelLocation.LOCAL, "synthetic-provider",
        ),
        request_worst_cost=None,
        max_output_tokens=8,
        enforce_budget=False,
    )
    status = client.budget_status()
    assert status["status"] == "TRACKING"
    assert status["active"] is True
    assert status["consumption_policy"] == "UNLIMITED"
    assert status["used_calls"] == 1
    assert status["unknown_cost_calls"] == 1
    assert status["total_units"] is None
    assert status["remaining_units"] is None
    assert status["actual_cost_total"] is None
    assert status["fee_status"] == "UNKNOWN"

    before_database_sha256 = hashlib.sha256(path.read_bytes()).hexdigest()
    read_only_uri = f"file:{path.as_posix()}?mode=ro"
    with closing(sqlite3.connect(read_only_uri, uri=True)) as db:
        cold = verify_profile_backup_connection(
            db,
            expected_profile_binding_hash=BudgetStore.profile_binding_hash_for_path(path),
        )
        assert cold["result"] == "PASS"
    with closing(sqlite3.connect(read_only_uri, uri=True)) as db:
        cold = verify_usage_policy_cold_connection(
            db,
            expected_profile_binding_hash=BudgetStore.profile_binding_hash_for_path(path),
        )
        assert cold["validator_id"] == "BudgetStore.usage_policy_cold_connection/1"
        assert cold["result"] == "PASS"
        assert cold["facts"]["budget_schema_version"] == 3
        assert cold["facts"]["policy_schema_id"] == "AQN-BUDGET-POLICY-OWNER/1"
        assert cold["facts"]["model_policy"] == {
            "status": "PASS", "grant_count": 1, "used_calls": 1,
        }
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before_database_sha256


def test_ownerless_product_state_is_unestablished_and_never_fabricates_limited_balance(
    tmp_path, isolated_profile_lease_factory,
):
    path = tmp_path / "ownerless-model.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(tmp_path))
    store.register_grant(BudgetGrant(
        "ownerless-model-state", 1, "ownerless-model-account", BudgetKind.MODEL,
        "USER_MODEL_CALL_UNITS", None, None, None, 8, 512, ConsumptionPolicy.UNLIMITED,
    ))
    store.register_grant(BudgetGrant(
        "ownerless-data-state", 1, "ownerless-data-account", BudgetKind.DATA,
        "DATA_SOURCE_CALL_UNITS", None, None, None, 1, 512, ConsumptionPolicy.UNLIMITED,
    ))
    state = store.state("ownerless-model-state")
    assert state.effective_policy_established is False
    assert state.consumption_policy is None
    assert state.total_limit is None and state.remaining_cost is None
    assert state.remaining_calls is None
    with pytest.raises(BudgetedProviderError) as denied:
        store.reserve("ownerless-model-state", "no-owner-call", "payload", None, 8, enforce_budget=False)
    assert denied.value.code == "BUDGET_POLICY_OWNER_REQUIRED"
    assert store.state("ownerless-model-state").used_calls == 0
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    with closing(sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True)) as db:
        cold = verify_usage_policy_cold_connection(
            db, expected_profile_binding_hash=BudgetStore.profile_binding_hash_for_path(path),
        )
    assert cold["result"] == "UNVERIFIED"
    assert cold["facts"]["model_policy"]["status"] == "OWNER_REQUIRED"
    assert cold["facts"]["data_policy"]["status"] == "OWNER_REQUIRED"
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before


def test_data_usage_capability_reserves_before_provider_io_and_settles_unknown_cost(
    tmp_path, isolated_profile_lease_factory,
):
    path = tmp_path / "data-usage.sqlite3"
    lease = isolated_profile_lease_factory(tmp_path)
    store = BudgetStore(path, profile_lease=lease)
    source_config = {
        "provider_id": "audited-provider",
        "contract_id": "source-contract-v1",
        "source_generation": 3,
        "public_options": {"dataset_kind": "daily-bars"},
        "endpoint_identity": "https://data.example.invalid/v1",
    }
    capability = DataUsageCapability.after_entitlement_preflight(
        store=store,
        grant_id="data-project-usage",
        grant_version=2,
        account_id="data-account",
        source_config=source_config,
        max_input_bytes=1024,
    )
    source_config["source_generation"] = 99
    source_config["public_options"]["dataset_kind"] = "other"
    with pytest.raises(TypeError):
        capability.source_config["public_options"]["dataset_kind"] = "mutated"
    issued_policy_hash = store.effective_policy("data-project-usage").event_hash
    request_identity = {
        "provider_id": "audited-provider",
        "dataset": "bars",
        "symbol": "000001.SZ",
        "period": "2026-10-09",
    }
    canonical_request = '{"dataset":"bars","period":"2026-10-09","provider_id":"audited-provider","symbol":"000001.SZ"}'
    reserved = capability.reserve_provider_call("fetch-one", request_identity=request_identity)
    assert reserved.newly_created
    assert reserved.request_type is BudgetRequestType.DATA_PROVIDER_CALL
    assert reserved.status.value == "DISPATCHED"
    assert reserved.reserved_cost is None
    assert reserved.input_bytes == len(canonical_request.encode("utf-8"))
    assert reserved.policy_event_hash == issued_policy_hash
    assert reserved.policy_event_hash == store.effective_policy("data-project-usage").event_hash
    with pytest.raises(BudgetedProviderError) as replay:
        capability.reserve_provider_call("fetch-one", request_identity=request_identity)
    assert replay.value.code == "DATA_REQUEST_REPLAY"
    completed = capability.complete_provider_call("fetch-one")
    assert completed.status.value == "SUCCEEDED"
    assert completed.output is None and completed.output_tokens is None
    assert completed.reserved_cost is None and completed.actual_cost is None
    state = store.state("data-project-usage")
    assert state.consumption_policy is ConsumptionPolicy.UNLIMITED
    assert state.used_calls == 1 and state.unknown_cost_calls == 1
    status_before = capability.read_usage_status()
    assert status_before.status == "TRACKING"
    assert status_before.policy_owner == "aq_next.providers.data.DataUsageCapability"
    assert status_before.consumption_policy is ConsumptionPolicy.UNLIMITED
    assert status_before.used_calls == 1 and status_before.succeeded_calls == 1
    assert status_before.remaining_calls is None and status_before.remaining_cost is None
    assert status_before.unknown_cost_calls == 1 and status_before.actual_cost_total is None
    public_status = status_before.as_public_dict()
    json.dumps(public_status, sort_keys=True)
    assert public_status["actual_cost_total"] is None
    assert "source_config" not in public_status and "request_identity" not in public_status
    policy_hash_before = store.effective_policy("data-project-usage").event_hash
    reopened = BudgetStore(path, profile_lease=lease)
    persisted = DataUsageCapability.read_persisted_usage_status(
        store=reopened, grant_id="data-project-usage", grant_version=2, account_id="data-account",
    )
    assert persisted == status_before
    assert reopened.effective_policy("data-project-usage").event_hash == policy_hash_before

    failed = capability.reserve_provider_call(
        "fetch-two", request_identity={**request_identity, "period": "2026-10-10"},
    )
    assert failed.status.value == "DISPATCHED"
    failed = capability.fail_provider_call("fetch-two", "SOURCE_TIMEOUT", indeterminate=True)
    assert failed.status.value == "INDETERMINATE"
    assert failed.actual_cost is None and failed.reserved_cost is None
    assert store.state("data-project-usage").used_calls == 2
    status_after = capability.read_usage_status()
    assert status_after.used_calls == 2 and status_after.indeterminate_calls == 1
    assert status_after.succeeded_calls == 1 and status_after.unknown_cost_calls == 2
    before_read_only_status = hashlib.sha256(path.read_bytes()).hexdigest()
    read_only_store = BudgetStore.open_existing_read_only(path, profile_lease=lease)
    persisted_status = DataUsageCapability.read_persisted_usage_status(
        store=read_only_store, grant_id="data-project-usage", grant_version=2,
        account_id="data-account",
    )
    assert persisted_status.used_calls == 2 and persisted_status.indeterminate_calls == 1
    assert persisted_status.succeeded_calls == 1 and persisted_status.unknown_cost_calls == 2
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before_read_only_status

    with pytest.raises(BudgetedProviderError) as raw_data_reserve:
        store.reserve(
            "data-project-usage", "raw-data-reserve", "payload", None, 0,
            request_type=BudgetRequestType.DATA_PROVIDER_CALL,
            expected_policy_hash=store.effective_policy("data-project-usage").event_hash,
            input_bytes=3,
        )
    assert raw_data_reserve.value.code == "DATA_USAGE_OWNER_REQUIRED"

    before_hash = hashlib.sha256(path.read_bytes()).hexdigest()
    uri = f"file:{path.as_posix()}?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        cold = verify_profile_backup_connection(
            db, expected_profile_binding_hash=BudgetStore.profile_binding_hash_for_path(path),
        )
        assert cold["result"] == "PASS"
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before_hash

    with closing(sqlite3.connect(uri, uri=True)) as db:
        cold = verify_usage_policy_cold_connection(
            db,
            expected_profile_binding_hash=BudgetStore.profile_binding_hash_for_path(path),
        )
    assert cold["result"] == "PASS"
    assert cold["facts"]["data_policy"] == {
        "status": "PASS", "grant_count": 1, "used_calls": 2,
    }
    assert cold["facts"]["unknown_cost_reservation_count"] == 2
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before_hash


def test_data_usage_status_reader_does_not_create_an_empty_grant(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    path = tmp_path / "empty-data-status.sqlite3"
    with pytest.raises(BudgetedProviderError) as missing_store:
        BudgetStore.open_existing_read_only(path, profile_lease=lease)
    assert missing_store.value.code == "BUDGET_STORE_NOT_FOUND"
    assert not path.exists()

    store = BudgetStore(path, profile_lease=lease)
    before_status = hashlib.sha256(path.read_bytes()).hexdigest()
    with pytest.raises(BudgetedProviderError) as missing:
        DataUsageCapability.read_persisted_usage_status(
            store=BudgetStore.open_existing_read_only(path, profile_lease=lease),
            grant_id="missing-data-grant", grant_version=1, account_id="data-account",
        )
    assert missing.value.code == "DATA_USAGE_GRANT_NOT_FOUND"
    with lease.operation():
        with lease.store_path_scope(path):
            with lease.sqlite_connection_scope(target=path):
                with closing(store._connect()) as connection:
                    assert connection.execute("SELECT COUNT(*) FROM budget_grants").fetchone()[0] == 0
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before_status


def _seed_data_usage_status_profile(profile, lease):
    path = profile / "model-budget.sqlite3"
    store = BudgetStore(path, profile_lease=lease)
    DataUsageCapability.after_entitlement_preflight(
        store=store,
        grant_id="probe-data-grant",
        grant_version=1,
        account_id="probe-account",
        source_config={
            "provider_id": "probe-provider",
            "contract_id": "probe-contract-v1",
            "source_generation": 1,
            "public_options": {"dataset_kind": "daily-bars"},
            "endpoint_identity": "https://probe.invalid/v1",
        },
        max_input_bytes=1024,
    )
    return path


def test_config6_data_usage_status_reads_immutable_snapshot_without_sidecars(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    from aq_next.paper_runtime_resources import _read_config6_data_usage_status

    profile = tmp_path / "profile"
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    path = _seed_data_usage_status_profile(profile, lease)
    sidecars = [Path(str(path) + suffix) for suffix in ("-journal", "-wal", "-shm")]
    assert not any(sidecar.exists() for sidecar in sidecars)
    before_hash = hashlib.sha256(path.read_bytes()).hexdigest()

    connect_uris = []
    sqlite_connect = budgeted_module.sqlite3.connect

    def capture_connect(database, *args, **kwargs):
        connect_uris.append(database)
        return sqlite_connect(database, *args, **kwargs)

    monkeypatch.setattr(budgeted_module.sqlite3, "connect", capture_connect)
    for _ in range(2):
        status = _read_config6_data_usage_status(
            profile,
            profile_lease=lease,
            grant_id="probe-data-grant",
            grant_version=1,
            account_id="probe-account",
        )
        assert status["status"] == "TRACKING"
        assert hashlib.sha256(path.read_bytes()).hexdigest() == before_hash
        assert not any(sidecar.exists() for sidecar in sidecars)
    assert connect_uris
    assert all(uri.endswith("?mode=ro&immutable=1") for uri in connect_uris)


@pytest.mark.parametrize("suffix", ("-wal", "-journal"))
def test_config6_data_usage_status_rejects_existing_sidecars_without_sqlite_read(
    tmp_path, isolated_profile_lease_factory, monkeypatch, suffix,
):
    from aq_next.paper_runtime_resources import (
        PaperRuntimeResourceError,
        _read_config6_data_usage_status,
    )

    profile = tmp_path / "profile"
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    path = _seed_data_usage_status_profile(profile, lease)
    before_hash = hashlib.sha256(path.read_bytes()).hexdigest()
    sidecar = Path(str(path) + suffix)
    sidecar.write_bytes(b"nonzero sidecar evidence")

    connect_calls = []
    sqlite_connect = budgeted_module.sqlite3.connect

    def capture_connect(database, *args, **kwargs):
        connect_calls.append(database)
        return sqlite_connect(database, *args, **kwargs)

    monkeypatch.setattr(budgeted_module.sqlite3, "connect", capture_connect)
    with pytest.raises(PaperRuntimeResourceError) as unknown:
        _read_config6_data_usage_status(
            profile,
            profile_lease=lease,
            grant_id="probe-data-grant",
            grant_version=1,
            account_id="probe-account",
        )
    assert unknown.value.code == "PAPER_DATA_USAGE_STATUS_UNAVAILABLE"
    assert "PAPER_MODEL_BUDGET_STATE_UNKNOWN" in str(unknown.value)
    assert connect_calls == []
    assert sidecar.read_bytes() == b"nonzero sidecar evidence"
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before_hash


def test_open_existing_read_only_defaults_to_regular_mode_ro(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    path = tmp_path / "model-budget.sqlite3"
    lease = isolated_profile_lease_factory(tmp_path)
    BudgetStore(path, profile_lease=lease)
    reader = BudgetStore.open_existing_read_only(path, profile_lease=lease)
    connect_uris = []
    sqlite_connect = budgeted_module.sqlite3.connect

    def capture_connect(database, *args, **kwargs):
        connect_uris.append(database)
        return sqlite_connect(database, *args, **kwargs)

    monkeypatch.setattr(budgeted_module.sqlite3, "connect", capture_connect)
    with lease.operation():
        with lease.store_path_scope(path):
            with lease.sqlite_connection_scope(target=path):
                with closing(reader._connect()):
                    pass
    assert len(connect_uris) == 1
    actual_path, separator, actual_query = connect_uris[0].partition("?")
    assert separator == "?"
    assert actual_path.casefold() == path.resolve().as_uri().casefold()
    assert actual_query == "mode=ro"


def test_usage_policy_cold_check_does_not_trust_clone_or_caller_wrong_profile_identity(
    tmp_path, isolated_profile_lease_factory,
):
    original = tmp_path / "original-profile" / "model-budget.sqlite3"
    original.parent.mkdir()
    store = BudgetStore(original, profile_lease=isolated_profile_lease_factory(original.parent))
    grant = BudgetGrant(
        "cold-model", 1, "cold-account", BudgetKind.MODEL, "USER_MODEL_CALL_UNITS",
        Decimal("1"), Decimal("1"), 1, 8, 512, ConsumptionPolicy.LIMITED,
    )
    store.register_grant(grant)
    config = LLMProviderConfig(
        provider_type="openai-compatible",
        base_url="http://127.0.0.1:1234/v1",
        quick_model="model-x", deep_model="model-x",
        deployment="USER_CONFIGURED_LOCAL", max_input_bytes=512, max_output_tokens=8,
    )
    store.ensure_model_usage_grant(
        grant.grant_id, grant.grant_version, grant.account_id,
        source_config=config, max_output_tokens=8, max_input_bytes=512,
    )
    before = hashlib.sha256(original.read_bytes()).hexdigest()
    original_binding = BudgetStore.profile_binding_hash_for_path(original)

    with closing(sqlite3.connect(f"file:{original.as_posix()}?mode=ro", uri=True)) as db:
        with pytest.raises(ValueError, match="BUDGET_COLD_ROWS_OR_PROFILE_INVALID"):
            verify_usage_policy_cold_connection(
                db,
                expected_profile_binding_hash=hashlib.sha256(b"wrong-profile-root").hexdigest(),
            )

    clone = tmp_path / "cloned-profile" / "model-budget.sqlite3"
    clone.parent.mkdir()
    clone.write_bytes(original.read_bytes())
    clone_binding = BudgetStore.profile_binding_hash_for_path(clone)
    assert clone_binding != original_binding
    clone_lease = isolated_profile_lease_factory(clone.parent)
    with pytest.raises(BudgetedProviderError, match="BUDGET_POLICY_BINDING_MISMATCH"):
        BudgetStore(clone, profile_lease=clone_lease)
    clone_lease.close()
    with closing(sqlite3.connect(f"file:{clone.as_posix()}?mode=ro", uri=True)) as db:
        with pytest.raises(ValueError, match="BUDGET_COLD_ROWS_OR_PROFILE_INVALID"):
            verify_usage_policy_cold_connection(
                db, expected_profile_binding_hash=clone_binding,
            )
    assert hashlib.sha256(original.read_bytes()).hexdigest() == before
    assert hashlib.sha256(clone.read_bytes()).hexdigest() == before


def test_usage_policy_cold_check_preserves_absent_lazy_and_legacy_as_unknown(
    tmp_path, isolated_profile_lease_factory,
):
    absent = tmp_path / "absent" / "model-budget.sqlite3"
    absent.parent.mkdir()
    with pytest.raises(sqlite3.OperationalError):
        sqlite3.connect(f"file:{absent.as_posix()}?mode=ro", uri=True)
    assert not absent.exists()

    lazy = tmp_path / "lazy.sqlite3"
    lazy.touch()
    before_lazy = hashlib.sha256(lazy.read_bytes()).hexdigest()
    with closing(sqlite3.connect(f"file:{lazy.as_posix()}?mode=ro", uri=True)) as db:
        result = verify_usage_policy_cold_connection(
            db, expected_profile_binding_hash=BudgetStore.profile_binding_hash_for_path(lazy),
        )
        assert result["result"] == "UNVERIFIED"
        assert result["detail_code"] == "BUDGET_COLD_STORE_LAZY_OR_EMPTY"
    assert hashlib.sha256(lazy.read_bytes()).hexdigest() == before_lazy

    no_grants = tmp_path / "schema-only.sqlite3"
    BudgetStore(no_grants, profile_lease=isolated_profile_lease_factory(tmp_path))
    schema_only_hash = hashlib.sha256(no_grants.read_bytes()).hexdigest()
    with closing(sqlite3.connect(f"file:{no_grants.as_posix()}?mode=ro", uri=True)) as db:
        schema_only = verify_usage_policy_cold_connection(
            db, expected_profile_binding_hash=BudgetStore.profile_binding_hash_for_path(no_grants),
        )
    assert schema_only["result"] == "UNVERIFIED"
    assert hashlib.sha256(no_grants.read_bytes()).hexdigest() == schema_only_hash

    legacy = tmp_path / "legacy-v2.sqlite3"
    with closing(sqlite3.connect(legacy)) as db:
        for statement in budgeted_module._BUDGET_SCHEMA_VERSION_2_DDL.split(";"):
            if statement.strip():
                db.execute(statement)
        db.execute("PRAGMA user_version=2")
        db.commit()
    legacy_hash = hashlib.sha256(legacy.read_bytes()).hexdigest()
    with closing(sqlite3.connect(f"file:{legacy.as_posix()}?mode=ro", uri=True)) as db:
        legacy_result = verify_usage_policy_cold_connection(
            db, expected_profile_binding_hash=BudgetStore.profile_binding_hash_for_path(legacy),
        )
    assert legacy_result["result"] == "UNVERIFIED"
    assert legacy_result["detail_code"] == "BUDGET_COLD_OWNER_POLICY_SCHEMA_UNSUPPORTED"
    assert legacy_result["facts"]["budget_schema_version"] == 2
    assert hashlib.sha256(legacy.read_bytes()).hexdigest() == legacy_hash


def test_usage_policy_cold_check_fails_closed_on_corrupt_reservation_row(
    tmp_path, isolated_profile_lease_factory,
):
    path = tmp_path / "corrupt-row.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(tmp_path))
    store.register_grant(BudgetGrant(
        "cold-corrupt", 1, "cold-corrupt-account", BudgetKind.MODEL, "SYNTHETIC_UNITS",
        Decimal("2"), Decimal("1"), 2, 8, 512, ConsumptionPolicy.LIMITED,
    ))
    store.reserve("cold-corrupt", "one-call", "a" * 64, Decimal("1"), 8)
    with closing(sqlite3.connect(path)) as db:
        db.execute(
            "UPDATE budget_reservations SET payload_hash=? WHERE grant_id=? AND request_id=?",
            ("b" * 64, "cold-corrupt", "one-call"),
        )
        db.commit()
    tampered_hash = hashlib.sha256(path.read_bytes()).hexdigest()
    with closing(sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True)) as db:
        with pytest.raises(ValueError, match="BUDGET_COLD_ROWS_OR_PROFILE_INVALID"):
            verify_usage_policy_cold_connection(
                db, expected_profile_binding_hash=BudgetStore.profile_binding_hash_for_path(path),
            )
    assert hashlib.sha256(path.read_bytes()).hexdigest() == tampered_hash


def test_usage_policy_cold_check_reports_revoked_product_owner(tmp_path, isolated_profile_lease_factory):
    path = tmp_path / "revoked-owner.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path.parent))
    grant = BudgetGrant(
        "revoked-model", 1, "revoked-account", BudgetKind.MODEL, "USER_MODEL_CALL_UNITS",
        Decimal("1"), Decimal("1"), 1, 8, 512, ConsumptionPolicy.LIMITED,
    )
    store.register_grant(grant)
    config = LLMProviderConfig(
        provider_type="openai-compatible", base_url="http://127.0.0.1:1234/v1",
        quick_model="model-x", deep_model="model-x", deployment="USER_CONFIGURED_LOCAL",
        max_input_bytes=512, max_output_tokens=8,
    )
    store.ensure_model_usage_grant(
        grant.grant_id, grant.grant_version, grant.account_id,
        source_config=config, max_output_tokens=8, max_input_bytes=512,
    )
    store.revoke_grant(grant.grant_id)
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    with closing(sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True)) as db:
        cold = verify_usage_policy_cold_connection(
            db, expected_profile_binding_hash=BudgetStore.profile_binding_hash_for_path(path),
        )
    assert cold["result"] == "UNVERIFIED"
    assert cold["facts"]["model_policy"]["status"] == "REVOKED"
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before


def test_stale_data_capability_cannot_reissue_its_old_policy_or_fetch(
    tmp_path, isolated_profile_lease_factory,
):
    store = BudgetStore(
        tmp_path / "stale-data.sqlite3",
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    original = DataUsageCapability.after_entitlement_preflight(
        store=store,
        grant_id="stale-data-owner",
        grant_version=1,
        account_id="stale-data-account",
        source_config={"provider_id": "provider-a", "endpoint_identity": "source-a"},
        max_input_bytes=512,
    )
    refreshed = DataUsageCapability.after_entitlement_preflight(
        store=store,
        grant_id="stale-data-owner",
        grant_version=1,
        account_id="stale-data-account",
        source_config={"provider_id": "provider-b", "endpoint_identity": "source-b"},
        max_input_bytes=256,
    )
    assert refreshed._policy_event_hash != original._policy_event_hash
    with pytest.raises(BudgetedProviderError) as stale_reader:
        original.read_usage_status()
    assert stale_reader.value.code == "BUDGET_POLICY_STALE"

    with pytest.raises(BudgetedProviderError) as stale:
        original.reserve_provider_call("stale-dispatch", request_identity={"symbol": "000001.SZ"})
    assert stale.value.code == "BUDGET_POLICY_STALE"
    assert store.state("stale-data-owner").used_calls == 0
    current = refreshed.reserve_provider_call(
        "current-dispatch", request_identity={"symbol": "000001.SZ"},
    )
    assert current.newly_created and current.status.value == "DISPATCHED"
    assert current.policy_event_hash == refreshed._policy_event_hash


def test_data_capability_creation_rejects_policy_rotated_during_source_binding(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    store = BudgetStore(
        tmp_path / "data-binding-race.sqlite3",
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    source_a = {"provider_id": "provider-a", "endpoint_identity": "source-a"}
    source_b = {"provider_id": "provider-b", "endpoint_identity": "source-b"}
    original_effective_policy = store.effective_policy

    def rotate_before_policy_read(grant_id):
        store.ensure_data_usage_grant(
            grant_id,
            1,
            "data-race-account",
            source_config=source_b,
            max_input_bytes=256,
        )
        return original_effective_policy(grant_id)

    monkeypatch.setattr(store, "effective_policy", rotate_before_policy_read)
    with pytest.raises(BudgetedProviderError) as stale_binding:
        DataUsageCapability.after_entitlement_preflight(
            store=store,
            grant_id="data-binding-race",
            grant_version=1,
            account_id="data-race-account",
            source_config=source_a,
            max_input_bytes=512,
        )
    assert stale_binding.value.code == "BUDGET_POLICY_STALE"
    assert store.state("data-binding-race").used_calls == 0
    with closing(sqlite3.connect(store.path)) as db:
        rows = db.execute(
            "SELECT source_config_hash, max_input_bytes FROM budget_policy_events "
            "WHERE grant_id=? ORDER BY event_seq",
            ("data-binding-race",),
        ).fetchall()
        reservation_count = db.execute(
            "SELECT COUNT(*) FROM budget_reservations WHERE grant_id=?",
            ("data-binding-race",),
        ).fetchone()[0]
    assert len(rows) == 3
    assert rows[1][1] == 512
    assert rows[2][1] == 256
    assert reservation_count == 0


def test_product_model_route_client_binds_to_the_frozen_route_set_policy(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    from aq_next.providers import budgeted as budgeted_module
    from test_budgeted_provider import RecordingOpener, _messages

    path = tmp_path / "route-set-model-policy.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(tmp_path))
    config = LLMProviderConfig(
        provider_type="openai-compatible",
        base_url="http://127.0.0.1:9999/v1",
        quick_model="model.quick",
        deep_model="model.deep",
        deployment="USER_CONFIGURED_LOCAL",
        api_key_ref="controlled-model-ref",
        max_input_bytes=512,
        max_output_tokens=8,
    )
    capability = ConfiguredModelCapability(config=config, api_key="")
    endpoint = endpoint_identity(config)
    route = {
        "provider_id": capability.provider_id,
        "public_connection_digest": public_connection_digest(
            provider_id=capability.provider_id,
            endpoint=endpoint,
            protocol=config.protocol,
            deployment=config.deployment,
            credential_ref=config.api_key_ref,
        ),
        "endpoint_identity": endpoint,
        "protocol": config.protocol,
        "deployment": config.deployment,
        "credential_ref": config.api_key_ref,
        "requested_model_id": config.quick_model,
        "request_options": {},
        "capacity": {
            "context_tokens": 4096,
            "output_tokens": 8,
            "max_input_bytes": 512,
            "max_response_bytes": 2048,
            "capacity_basis": {"kind": "CONTROLLED_TEST"},
            "token_count_method": {"method_id": "controlled-test-counter@1"},
        },
        "timeout_seconds": 5.0,
        "concurrency_limit": 1,
    }
    routes = [
        {"role_id": role_id, "primary": route, "fallbacks": []}
        for role_id in (
            "market_analyst", "fundamental_analyst", "news_announcement_analyst",
            "counter_reviewer", "synthesizer",
        )
    ]
    owner_source_config = {"team_role_routes": routes}
    original_grant = BudgetGrant(
        "route-set-model", 1, "route-set-account", BudgetKind.MODEL,
        "USER_MODEL_CALL_UNITS", Decimal("5"), Decimal("1"), 5, 8, 512,
        ConsumptionPolicy.LIMITED,
    )
    store.register_grant(original_grant)
    # Preserve real historical use and exhaust the old numeric quota before
    # the product owner appends the effective cumulative usage policy.
    store.reserve("route-set-model", "legacy-call", "legacy-payload", Decimal("1"), 8)
    store.ensure_model_usage_grant(
        "route-set-model", 1, "route-set-account",
        source_config=owner_source_config,
        max_output_tokens=8,
        max_input_bytes=512,
    )

    with pytest.raises(BudgetedProviderError) as route_only_binding:
        capability.create_role_usage_client(
            route, store=store, grant_id="route-set-model", grant_version=1,
            account_id="route-set-account",
        )
    assert route_only_binding.value.code == "MODEL_POLICY_OWNER_REQUIRED"

    opener = RecordingOpener()
    monkeypatch.setattr(budgeted_module, "_default_opener", opener)
    client = capability.create_role_usage_client(
        route, store=store, grant_id="route-set-model", grant_version=1,
        account_id="route-set-account",
        usage_policy_source_config=owner_source_config,
    )
    assert client.model_id == "model.quick"
    client.complete("product-call-1", _messages("first controlled model call"))
    client.complete("product-call-2", _messages("second controlled model call"))
    assert opener.calls == 2
    assert store.state("route-set-model").used_calls == 3
    assert store.grant("route-set-model").canonical() == original_grant.canonical()
    assert store.reservation("route-set-model", "legacy-call").payload_hash == "legacy-payload"
    assert all(
        json.loads(request.data)["max_tokens"] == 8
        for request, _timeout in opener.requests
    )

    unlisted_route = {**route, "requested_model_id": config.deep_model}
    with pytest.raises(ConfiguredModelError) as unlisted:
        capability.create_role_usage_client(
            unlisted_route, store=store, grant_id="route-set-model", grant_version=1,
            account_id="route-set-account",
            usage_policy_source_config=owner_source_config,
        )
    assert getattr(unlisted.value, "code", None) == "ROLE_ROUTE_BINDING_MISMATCH"

    forged_route_set = {
        "team_role_routes": [
            *routes,
            {"role_id": "rogue_model", "primary": unlisted_route, "fallbacks": []},
        ],
    }
    with pytest.raises(BudgetedProviderError) as forged_policy_binding:
        capability.create_role_usage_client(
            unlisted_route, store=store, grant_id="route-set-model", grant_version=1,
            account_id="route-set-account",
            usage_policy_source_config=forged_route_set,
        )
    assert forged_policy_binding.value.code == "MODEL_POLICY_OWNER_REQUIRED"


@pytest.mark.parametrize(
    "source,replacement",
    [
        ("grant_id TEXT PRIMARY KEY", "grant_id TEXTPRIMARYKEY"),
        ("grant_version INTEGER NOT NULL", "grant_version INTEGER"),
    ],
)
def test_cold_schema_check_rejects_constraint_loss_and_token_merge(tmp_path, source, replacement):
    path = tmp_path / "constraint-token.sqlite3"
    ddl = budgeted_module._BUDGET_SCHEMA_DDL
    assert source in ddl
    altered = ddl.replace(source, replacement, 1)
    with closing(sqlite3.connect(path)) as db:
        for statement in altered.split(";"):
            if statement.strip():
                db.execute(statement)
        db.execute("PRAGMA user_version=3")
        db.commit()
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    with closing(sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True)) as db:
        with pytest.raises(ValueError, match="BUDGET_COLD_SCHEMA_INVALID"):
            verify_usage_policy_cold_connection(
                db, expected_profile_binding_hash=BudgetStore.profile_binding_hash_for_path(path),
            )
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before


def test_phase_runtime_empty_catalog_keeps_lazy_data_capability_factory_uninvoked():
    from aq_next.data.paper_phase_evidence import PhaseEvidenceProviderRegistry

    calls = []

    def data_factory(**kwargs):
        calls.append(kwargs)
        raise AssertionError("EMPTY catalog must not initialize the shared BudgetStore")

    registry = PhaseEvidenceProviderRegistry._from_runtime_resources(
        data_usage_capability_factory=data_factory,
    )

    assert registry.contracts == ()
    assert calls == []



