from __future__ import annotations

import json
import os
import hashlib
import sqlite3
import threading
import traceback
from pathlib import Path

import pytest

import aq_next.paper_account_config as config
import aq_next.paper_application as application_module
import aq_next.paper_runtime_resources as resources_module
from aq_next.paper_bootstrap import (
    BootstrapApplicationError,
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError

from test_paper_account_config_v6_static import (
    _canonical_json,
    _derive6,
)


def _stat_identity(stat_result) -> tuple[int, ...]:
    return tuple(
        int(getattr(stat_result, name))
        for name in ("st_dev", "st_ino", "st_mode", "st_size", "st_mtime_ns", "st_ctime_ns")
    )


def _profile_observation(root: Path, lease: ProfileLease) -> dict[str, object]:
    """Compare readable profile content and lock metadata without reading lock bytes."""
    lease.assert_owner()
    root = root.resolve(strict=True)
    lock_path = lease.lock_path
    names = []
    directories = []
    readable_bytes = {}
    lock_stat = None
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root).as_posix()
        if path.is_dir():
            directories.append(relative)
            continue
        if not path.is_file():
            continue
        names.append(relative)
        if path == lock_path:
            lock_stat = _stat_identity(path.stat())
        else:
            # Any inaccessible non-lock file is a test failure, not silently
            # omitted evidence. The locked sentinel is represented by stat and
            # the live lease handle identity only; its bytes are never read.
            readable_bytes[relative] = path.read_bytes()
    if lock_stat is None:
        raise AssertionError("the original profile lock sentinel is missing")
    return {
        "lease_object_id": id(lease),
        "lease_fd": int(lease._fd),
        "lease_root_identity": tuple(lease._root_identity),
        "lease_resolved_root": str(lease._resolved_root),
        "lock_path": str(lock_path),
        "lock_path_stat": lock_stat,
        "lock_fd_stat": _stat_identity(os.fstat(lease._fd)),
        "file_names": tuple(names),
        "directories": tuple(directories),
        "readable_file_bytes": readable_bytes,
    }


def _assert_profile_unchanged(root: Path, lease: ProfileLease, before: dict[str, object]) -> None:
    lease.assert_owner()
    after = _profile_observation(root, lease)
    if after != before:
        def describe(snapshot):
            return {
                "lease_object_id": snapshot["lease_object_id"],
                "lease_fd": snapshot["lease_fd"],
                "lease_root_identity": snapshot["lease_root_identity"],
                "lease_resolved_root": snapshot["lease_resolved_root"],
                "lock_path": snapshot["lock_path"],
                "lock_path_stat": snapshot["lock_path_stat"],
                "lock_fd_stat": snapshot["lock_fd_stat"],
                "file_names": snapshot["file_names"],
                "directories": snapshot["directories"],
                "readable_files": {
                    name: {"size": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
                    for name, raw in sorted(snapshot["readable_file_bytes"].items())
                },
            }
        report = {"before": describe(before), "after": describe(after)}
        target = root.parent / "profile-observation-diff.json"
        target.write_text(json.dumps(report, indent=2, sort_keys=True), encoding="utf-8")
    assert after == before


def _make_account(tmp_path: Path, monkeypatch, name: str, *, explicit_grant: bool = True):
    profile = tmp_path / name
    profile.mkdir()
    monkeypatch.setattr(config, "validate_config4_current_bindings", lambda *_a, **_k: None)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    workbench = bootstrap_workbench_for(bootstrap)
    initialized = workbench.execute(
        "initialize_account",
        {"command_key": f"{name}-initialize", "initial_cash": "100000.00"},
    )
    request = _derive6(
        account_id=initialized["account_id"],
        initial_cash=initialized["initial_cash"],
    )
    bootstrap.issue_derived_configuration(request)
    if explicit_grant:
        body = bootstrap.configure_account(
            command_key=f"{name}-configure", configuration=request
        )
    else:
        body = config.save_account_configuration(
            profile,
            profile_lease=lease,
            command_key=f"{name}-configure",
            configuration=request,
        )
    assembly = workbench.execute(
        "assemble_account", {"command_key": f"{name}-assemble"}
    )
    assert assembly["configuration_digest"] == body["digest"]
    return profile, lease, bootstrap, body


def _assert_code(call, code: str) -> None:
    with pytest.raises(Exception) as rejected:
        call()
    assert getattr(rejected.value, "code", None) == code


@pytest.mark.parametrize("entrypoint", ["create", "recover"])
def test_raw_public_create_and_recover_reject_v8_before_any_profile_mutation(
    tmp_path, monkeypatch, entrypoint,
):
    from test_paper_account_config_v6_static import _body6

    profile = tmp_path / f"raw-{entrypoint}"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    body = _body6(_derive6())
    spec = application_module.spec_from_account_configuration(
        body,
        model_grant_id=body["model_grant_id"],
        model_grant_version=body["model_grant_version"],
        model_account_id=body["model_account_id"],
        model_name=body["model_name"],
        model_provider_id=body["model_provider_id"],
    )
    before = _profile_observation(profile, lease)
    calls = []

    def forbidden(*_args, **_kwargs):
        calls.append("constructor")
        raise AssertionError("raw CONFIG/6 reached a financial constructor")

    monkeypatch.setattr(application_module, "PaperLedgerStore", forbidden)
    monkeypatch.setattr(application_module, "PaperCoordinator", forbidden)
    monkeypatch.setattr(application_module, "_claim_application", forbidden)
    target = getattr(application_module, f"{entrypoint}_paper_application")
    with pytest.raises(application_module.PaperApplicationError) as rejected:
        target(
            profile_dir=profile,
            profile_lease=lease,
            spec=spec,
            snapshot_store=object(),
            budget_client=object(),
            ledger_clock=None,
            research_clock=None,
            snapshot_resolver=None,
        )
    assert rejected.value.code == "PAPER_APPLICATION_CONFIG6_ASSEMBLED_OPEN_REQUIRED"
    assert calls == []
    _assert_profile_unchanged(profile, lease, before)
    lease.close()


def test_rehashed_bad_phase_binding_fails_before_resource_or_runtime_construction(
    tmp_path, monkeypatch,
):
    profile, lease, bootstrap, body = _make_account(
        tmp_path, monkeypatch, "phase-binding-tamper", explicit_grant=True
    )
    config_path = profile / config.FILE_NAME
    bad = json.loads(config_path.read_text(encoding="utf-8"))
    bad["phase_execution_binding"]["phase_manifest_digest"] = "f" * 64
    bad["digest"] = config._body_digest(bad)
    config_path.write_text(config._canonical(bad) + "\n", encoding="utf-8")
    before = _profile_observation(profile, lease)
    calls = []

    def forbidden_factory(*_args, **_kwargs):
        calls.append("resources")
        raise AssertionError("invalid CONFIG/6 reached runtime resources")

    bootstrap._resource_factory = forbidden_factory
    monkeypatch.setattr(resources_module, "SnapshotStore", lambda *_a, **_k: calls.append("snapshot"))
    monkeypatch.setattr(application_module, "PaperLedgerStore", lambda *_a, **_k: calls.append("ledger"))
    with pytest.raises(BootstrapApplicationError) as rejected:
        bootstrap.open_paper_application(command_key="tampered-config6-open")
    assert rejected.value.code == "ACCOUNT_CONFIG_PHASE_BINDING_INVALID"
    assert calls == []
    assert bootstrap.paper_application is None
    _assert_profile_unchanged(profile, lease, before)
    bootstrap.close()
    lease.close()


@pytest.mark.skipif(os.name != "nt", reason="requires the Windows clock class")
def test_config6_static_open_passes_current_owner_and_commit_reader_to_phase_registry(
    tmp_path, monkeypatch,
):
    from aq_next.data.paper_phase_evidence import PhaseEvidenceProviderRegistry

    _profile, lease, bootstrap, body = _make_account(
        tmp_path, monkeypatch, "phase-runtime-handoff", explicit_grant=True,
    )
    clock_type = resources_module.WindowsNtpClock
    monkeypatch.setattr(clock_type, "_probe_offset", lambda _self, *, attempts: 0.0)
    original = PhaseEvidenceProviderRegistry._from_runtime_resources
    received = []

    def capture(**bindings):
        received.append(bindings)
        return original(**bindings)

    monkeypatch.setattr(
        PhaseEvidenceProviderRegistry, "_from_runtime_resources", staticmethod(capture),
    )
    try:
        status = bootstrap.open_paper_application(command_key="phase-runtime-open")
        assert status["status"] == "NOT_READY"
        bindings, = received
        resources = bootstrap._paper_resources
        market = resources.snapshot_resolver.__self__
        assert bindings["profile_lease"] is lease
        assert bindings["runtime_configuration"] == body
        assert bindings["data_usage_capability_factory"] is resources.data_usage_capability_factory
        commit_reader = bindings["source_clock"]
        assert type(commit_reader.__self__) is clock_type
        assert commit_reader.__func__ is clock_type.commit_reading
        assert market._phase_source_clock is commit_reader
        assert market._phase_evidence_registry.contracts == ()
        assert resources.paper_fill_ready is False
    finally:
        bootstrap.close()
        lease.close()


def test_config6_static_open_full_v8_same_account_reopen_and_no_readiness_upgrade(
    tmp_path, monkeypatch,
):
    from aq_next.paper_runtime_resources import PaperRuntimeReadinessCapability
    from aq_next.paper_session import PaperSessionStore
    from aq_next.providers.budgeted import BudgetStore

    profile, lease, bootstrap, body = _make_account(
        tmp_path, monkeypatch, "static-open-reopen", explicit_grant=True
    )
    no_clock_calls = []
    market_owners = []
    no_model_calls = []

    def unavailable_clock(**_kwargs):
        no_clock_calls.append("clock")
        raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    exact_market_type = resources_module.ObservedPaperMarketData

    def tracked_market_owner(*args, **kwargs):
        owner = exact_market_type(*args, **kwargs)
        market_owners.append(owner)
        return owner

    def forbidden_model(*_args, **_kwargs):
        no_model_calls.append("model")
        raise AssertionError("CONFIG/6 static open must not send model requests")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)
    monkeypatch.setattr(resources_module, "ObservedPaperMarketData", tracked_market_owner)
    monkeypatch.setattr(resources_module, "_paper_provider_factories", lambda *_args: ())
    monkeypatch.setattr(resources_module, "_verify_model_inference", forbidden_model)
    budget_path = profile / "model-budget.sqlite3"
    budget_before = budget_path.read_bytes()
    status = bootstrap.open_paper_application(command_key="static-open-1")
    app = bootstrap.paper_application
    resources = bootstrap._paper_resources
    assert app is not None and resources is not None
    assert status["host_origin"] == "OPENED_NOW"
    assert status["status"] == "NOT_READY"
    assert app.spec.account_configuration_schema == config.SCHEMA_V6
    assert app.spec.account_configuration_digest == body["digest"]
    assert app.spec.execution_bundle_json == _canonical_json(body["execution_bundle"])
    assert app.spec.phase_execution_binding_json == _canonical_json(body["phase_execution_binding"])
    expected_manifest = body["execution_bundle"]["policy_manifest"]
    assert _canonical_json(app.spec.policy.manifest()) == _canonical_json(expected_manifest)
    assert app.spec.policy.manifest()["implementation"] == "paper-default-policy/8"
    assert app.spec.model_ready is False
    assert app.spec.paper_fill_ready is False
    assert resources.model_ready is False
    assert resources.data_ready is False
    assert resources.paper_fill_ready is False
    assert resources.event_resolver is None
    assert resources.model_readiness_probe is None
    assert resources.equity_disclosure_registry is not None
    assert resources.equity_disclosure_registry.provider_contract_ids == ()
    assert market_owners
    market_owner = resources.snapshot_resolver.__self__
    assert market_owner in market_owners
    assert type(market_owner) is exact_market_type
    assert resources.snapshot_resolver.__self__ is market_owner
    assert resources.snapshot_resolver.__func__ is exact_market_type.snapshot
    assert market_owner.provider is None
    assert market_owner._provider_factories == ()
    assert market_owner.last_snapshot_provider_call_count == 0
    assert market_owner._phase_evidence_registry.contracts == ()
    assert resources.research_team_record_store is not None
    assert not resources.research_team_record_store.path.exists()
    assert resources.research_team_readiness in {
        "PAPER_TEAM_MINUTE_SOURCE_NOT_READY",
        "PAPER_TEAM_CAPACITY_NOT_QUALIFIED",
        "PAPER_MODEL_CREDENTIAL_NOT_READY",
        "PAPER_MODEL_CONNECTION_NOT_READY",
    }
    assert app._runtime._decision_schema_version == 2

    bound = bootstrap.bind_execution_policy(command_key="static-open-bind-v8")
    assert bound["status"] == "BOUND"
    runtime_state = app.status()["runtime"]["ledger"]
    assert json.loads(runtime_state["policy_bindings"][body["policy_id"]]) == expected_manifest
    assert runtime_state["calendar_bindings"][body["calendar_id"]] == body["schedule"]["trading_days"]
    meta, _rows = PaperSessionStore.read_source_records(
        profile, profile_lease=lease, configuration_digest=body["digest"]
    )
    assert meta["configuration_digest"] == body["digest"]

    # Neither a caller-injected probe nor a readiness object can upgrade the
    # static CONFIG/6 model/fill contract.
    resources.model_readiness_probe = lambda: no_model_calls.append("injected-probe") or "READY"
    with pytest.raises(resources_module.PaperRuntimeResourceError) as not_ready:
        resources.ensure_model_ready()
    assert not_ready.value.code == "PAPER_APPLICATION_CONFIG6_CAPABILITY_NOT_READY"
    forged = PaperRuntimeReadinessCapability(
        model_ready=True,
        data_ready=resources.data_ready,
        trusted_clock_ready=resources.trusted_clock_ready,
        model_evidence="CONTROLLED_TEST_ONLY",
        data_evidence="CONTROLLED_TEST_ONLY",
        clock_evidence="CONTROLLED_TEST_ONLY",
        paper_fill_ready=False,
        fill_evidence="NOT_READY",
    )
    with pytest.raises(application_module.PaperApplicationError) as upgrade:
        app._publish_model_readiness(forged)
    assert upgrade.value.code == "PAPER_APPLICATION_CONFIG6_CAPABILITY_NOT_READY"
    assert app.spec.model_ready is False and app.spec.paper_fill_ready is False
    started = bootstrap.start_paper_application(command_key="static-open-start")
    assert started["status"] == "NOT_READY"
    assert started["broker_capability"] is False
    assert started["live_capability"] is False
    assert market_owners
    assert market_owner.provider is None
    assert market_owner.last_snapshot_provider_call_count == 0
    assert no_model_calls == []
    assert budget_path.read_bytes() == budget_before

    bootstrap.close()
    lease.close()
    reopened_lease = ProfileLease.acquire(profile)
    reopened = create_bootstrap_application(profile, reopened_lease)
    try:
        reopened_status = reopened.open_paper_application(command_key="static-open-2")
        reopened_app = reopened.paper_application
        assert reopened_status["host_origin"] == "OPENED_NOW"
        assert reopened_status["status"] == "NOT_READY"
        assert _canonical_json(reopened_app.spec.policy.manifest()) == _canonical_json(expected_manifest)
        assert reopened_app.spec.execution_bundle_json == _canonical_json(body["execution_bundle"])
        assert reopened_app._runtime._decision_schema_version == 2
        assert len(market_owners) >= 2
        reopened_market_owner = reopened._paper_resources.snapshot_resolver.__self__
        assert reopened_market_owner in market_owners
        assert type(reopened_market_owner) is exact_market_type
        assert reopened._paper_resources.snapshot_resolver.__self__ is reopened_market_owner
        assert reopened_market_owner.provider is None
        assert reopened_market_owner._provider_factories == ()
        assert reopened_market_owner.last_snapshot_provider_call_count == 0
        assert not reopened._paper_resources.research_team_record_store.path.exists()
        reopened_state = reopened_app.status()["runtime"]["ledger"]
        assert json.loads(reopened_state["policy_bindings"][body["policy_id"]]) == expected_manifest
        assert reopened_state["calendar_bindings"][body["calendar_id"]] == body["schedule"]["trading_days"]
        assert budget_path.read_bytes() == budget_before
        assert len(market_owners) >= 2
        assert no_model_calls == []
    finally:
        reopened.close()
        reopened_lease.close()


@pytest.mark.parametrize("grant_state", ["missing", "revoked", "wal-revoked", "corrupt"])
def test_config6_resource_open_distinguishes_grant_states_without_budget_initialization(
    tmp_path, monkeypatch, grant_state,
):
    from aq_next.providers.budgeted import BudgetStore

    profile, lease, bootstrap, body = _make_account(
        tmp_path,
        monkeypatch,
        f"grant-{grant_state}",
        explicit_grant=grant_state != "missing" and grant_state != "corrupt",
    )
    budget_path = profile / "model-budget.sqlite3"
    wal_keeper = None
    if grant_state == "revoked":
        BudgetStore(budget_path, profile_lease=lease).revoke_grant(body["model_grant_id"])
    elif grant_state == "wal-revoked":
        # Hold a real SQLite read transaction so the following original
        # revocation remains in a durable WAL rather than checkpointing away.
        wal_keeper = sqlite3.connect(budget_path, timeout=5, isolation_level=None)
        assert wal_keeper.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() == "wal"
        wal_keeper.execute("BEGIN")
        wal_keeper.execute(
            "SELECT grant_id FROM budget_grants WHERE grant_id=?",
            (body["model_grant_id"],),
        ).fetchall()
        store = BudgetStore(budget_path, profile_lease=lease)
        store.revoke_grant(body["model_grant_id"])
        # The original owner quarantines itself when a retained WAL prevents
        # its immutable snapshot refresh. Do not reuse that owner as active.
        with pytest.raises(ProfileLeaseError) as revoked:
            store.assert_active(body["model_grant_id"])
        assert revoked.value.code == "PROFILE_BUDGET_OWNER_LOST"
        # Verify the original revocation and integrity chain through a cold
        # read of this controlled fixture, without changing owner readiness.
        verification = sqlite3.connect(budget_path.resolve().as_uri() + "?mode=ro", uri=True)
        verification.row_factory = sqlite3.Row
        try:
            _grant, active, _rows = store._verify_integrity(verification, body["model_grant_id"])
            assert active is False
        finally:
            verification.close()
        assert Path(str(budget_path) + "-wal").is_file()
        assert Path(str(budget_path) + "-shm").is_file()
    elif grant_state == "corrupt":
        budget_path.write_bytes(b"not a sqlite database")

    before = budget_path.read_bytes() if budget_path.exists() else None
    profile_before = _profile_observation(profile, lease)
    init_calls = []

    def forbidden_init(*_args, **_kwargs):
        init_calls.append("BudgetStore.__init__")
        raise AssertionError("static open attempted to initialize the budget database")

    monkeypatch.setattr(BudgetStore, "__init__", forbidden_init)
    monkeypatch.setattr(
        resources_module,
        "WindowsNtpClock",
        lambda **_kwargs: (_ for _ in ()).throw(
            resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")
        ),
    )
    if grant_state == "corrupt":
        with pytest.raises(resources_module.PaperRuntimeResourceError) as rejected:
            resources_module.build_product_runtime_resources(profile, body, profile_lease=lease)
        assert rejected.value.code == "PAPER_MODEL_BUDGET_CORRUPT"
        resources = None
    else:
        resources = resources_module.build_product_runtime_resources(profile, body, profile_lease=lease)
        assert type(resources.budget_client) is resources_module.UnavailableModelClient
        expected_reason = (
            "PAPER_MODEL_GRANT_MISSING" if grant_state == "missing"
            else "PAPER_MODEL_GRANT_STATE_UNKNOWN" if grant_state == "wal-revoked"
            else "PAPER_MODEL_GRANT_REVOKED"
        )
        assert resources.budget_client.reason == expected_reason
        assert resources.model_ready is False
        assert resources.paper_fill_ready is False
        assert resources.model_readiness_probe is None
    assert init_calls == []
    if grant_state == "missing":
        assert not budget_path.exists()
    else:
        assert budget_path.read_bytes() == before
    if resources is not None:
        resources.close()
    _assert_profile_unchanged(profile, lease, profile_before)
    if wal_keeper is not None:
        wal_keeper.close()
    bootstrap.close()
    lease.close()


def test_config6_static_grant_read_serializes_revocation_before_revalidation(
    tmp_path, monkeypatch,
):
    from aq_next.providers.budgeted import BudgetStore, BudgetedProviderError

    profile, lease, bootstrap, body = _make_account(
        tmp_path, monkeypatch, "grant-revoked-during-read", explicit_grant=True
    )
    budget_path = profile / "model-budget.sqlite3"
    store = BudgetStore(budget_path, profile_lease=lease)
    before_reader = _profile_observation(profile, lease)
    original_connect = resources_module.sqlite3.connect
    original_cold_verify = resources_module.verify_usage_policy_cold_connection
    original_sqlite_lock = lease._sqlite_connection_lock
    reader_uri = budget_path.resolve(strict=True).as_uri() + "?mode=ro&immutable=1"
    writer_result = {}
    writer_errors = []
    writer_started = threading.Event()
    writer_done = threading.Event()
    writer_acquired = threading.Event()
    writer_lock_attempted = threading.Event()
    writer_lock_contended = threading.Event()
    writer_lock_acquired = threading.Event()
    verifier_entered = threading.Event()
    verifier_rendezvous_complete = threading.Event()
    read_triggered = []
    writer_holder = {}
    reader_connections = []
    cold_connections = []
    cold_results = []
    verifier_lock_states = []
    verifier_rendezvous_results = []
    writer_lock_probe_results = []
    resources = None
    writer_thread_name = "config6-static-grant-revoker"

    class ObservedRLock:
        """Test-only delegate that records contention on the original RLock."""

        def __init__(self, delegate):
            self._delegate = delegate

        def acquire(self, *args, **kwargs):
            if (
                threading.current_thread().name == writer_thread_name
                and not writer_lock_attempted.is_set()
            ):
                # Probe the same underlying RLock. A failed try-acquire proves
                # the readonly reader still owns it before the verifier runs.
                probe_acquired = self._delegate.acquire(False)
                writer_lock_probe_results.append(probe_acquired)
                writer_lock_attempted.set()
                if probe_acquired:
                    writer_lock_acquired.set()
                    return True
                writer_lock_contended.set()
                acquired = self._delegate.acquire(*args, **kwargs)
                if acquired:
                    writer_lock_acquired.set()
                return acquired
            return self._delegate.acquire(*args, **kwargs)

        def release(self):
            return self._delegate.release()

        def __getattr__(self, name):
            return getattr(self._delegate, name)

    # Keep ProfileLease's actual RLock and delegate every lock operation to it.
    # This wrapper observes the revoker's failed try-acquire for the test only.
    lease._sqlite_connection_lock = ObservedRLock(original_sqlite_lock)

    def revoke_in_real_writer_thread():
        try:
            # All physical SQLite access belongs to the same original Lease.
            # The writer waits for the readonly connection to close; it never
            # bypasses the profile's serial connection guard.
            with lease.commit_operation(), lease.sqlite_connection_scope():
                writer_acquired.set()
                keeper = original_connect(
                    budget_path, timeout=5, isolation_level=None, check_same_thread=False
                )
                writer_holder["keeper"] = keeper
                assert keeper.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() == "wal"
                keeper.execute("BEGIN")
                keeper.execute(
                    "SELECT grant_id FROM budget_grants WHERE grant_id=?",
                    (body["model_grant_id"],),
                ).fetchall()
                store.revoke_grant(body["model_grant_id"])
                try:
                    store.assert_active(body["model_grant_id"])
                except BudgetedProviderError as exc:
                    if exc.code != "GRANT_REVOKED":
                        raise
                else:
                    raise AssertionError("the concurrently committed revocation was not visible")
                writer_result["snapshot"] = _profile_observation(profile, lease)
                writer_started.set()
        except BaseException as exc:
            writer_errors.append((exc, exc.__traceback__, traceback.format_exc()))
            writer_started.set()
        finally:
            writer_done.set()

    class ReaderConnection(sqlite3.Connection):
        def execute(self, statement, *args, **kwargs):
            result = super().execute(statement, *args, **kwargs)
            if statement == "PRAGMA query_only=ON" and not read_triggered:
                read_triggered.append(True)
                worker = threading.Thread(
                    target=revoke_in_real_writer_thread,
                    name=writer_thread_name,
                )
                writer_holder["thread"] = worker
                worker.start()
            return result

    def watched_connect(database, *args, **kwargs):
        if str(database) == reader_uri:
            kwargs["factory"] = ReaderConnection
            connection = original_connect(database, *args, **kwargs)
            reader_connections.append(connection)
            return connection
        return original_connect(database, *args, **kwargs)

    def observed_cold_verify(connection, **kwargs):
        cold_connections.append(connection)
        is_reader = any(connection is reader for reader in reader_connections)
        first_reader_verifier = is_reader and not verifier_entered.is_set()
        if first_reader_verifier:
            verifier_entered.set()
            contended = writer_lock_contended.wait(timeout=10)
            verifier_rendezvous_results.append(contended)
            verifier_lock_states.append({
                "lock_attempted": writer_lock_attempted.is_set(),
                "lock_contended": writer_lock_contended.is_set(),
                "lock_acquired": writer_lock_acquired.is_set(),
            })
            if contended and not writer_lock_acquired.is_set():
                verifier_rendezvous_complete.set()

        result = original_cold_verify(connection, **kwargs)
        cold_results.append(result)
        if first_reader_verifier:
            verifier_lock_states.append({
                "after_original_verifier_lock_acquired": writer_lock_acquired.is_set(),
            })
        return result

    monkeypatch.setattr(resources_module.sqlite3, "connect", watched_connect)
    monkeypatch.setattr(
        resources_module, "verify_usage_policy_cold_connection", observed_cold_verify,
    )
    init_calls = []
    def forbidden_init(*_args, **_kwargs):
        init_calls.append("BudgetStore.__init__")
        raise AssertionError("CONFIG/6 static open initialized a budget database")
    monkeypatch.setattr(BudgetStore, "__init__", forbidden_init)
    monkeypatch.setattr(
        resources_module,
        "WindowsNtpClock",
        lambda **_kwargs: (_ for _ in ()).throw(
            resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")
        ),
    )

    primary_exception = None
    primary_traceback = None
    cleanup_errors = []

    def attempt_cleanup(label, action):
        try:
            action()
        except BaseException as exc:
            cleanup_errors.append((label, exc, traceback.format_exc()))

    def close_resources_if_open():
        if resources is not None:
            resources.close()

    def join_revoker():
        thread = writer_holder.get("thread")
        if thread is not None:
            if not writer_done.wait(timeout=15):
                raise AssertionError("cleanup timed out waiting for the controlled revoker")
            thread.join(timeout=5)
            if thread.is_alive():
                raise AssertionError("cleanup left the controlled revocation thread running")

    def close_writer_keeper():
        keeper = writer_holder.get("keeper")
        if keeper is not None:
            with lease.operation(), lease.sqlite_connection_scope():
                keeper.close()
            writer_holder.pop("keeper", None)

    try:
        resources = resources_module.build_product_runtime_resources(
            profile, body, profile_lease=lease,
        )
        thread = writer_holder.get("thread")
        assert thread is not None, "the real readonly grant reader did not start the revoker"
        assert writer_done.wait(15), "controlled revocation thread did not finish"
        thread.join(timeout=5)
        assert not thread.is_alive(), "controlled revocation thread did not finish"
        if writer_errors:
            error, _error_traceback, formatted_traceback = writer_errors[0]
            raise AssertionError(
                "controlled revoker raised an exception:\n" + formatted_traceback
            ) from error
        assert writer_done.is_set() and writer_acquired.is_set() and writer_started.is_set()
        assert read_triggered == [True]
        assert writer_lock_probe_results == [False], (
            "revoker did not observe contention on the original ProfileLease RLock"
        )
        assert writer_lock_attempted.is_set() and writer_lock_contended.is_set()
        assert writer_lock_acquired.is_set(), "revoker never acquired the original RLock after reader close"
        assert verifier_entered.is_set() and verifier_rendezvous_complete.is_set()
        assert verifier_rendezvous_results == [True]
        assert verifier_lock_states == [
            {"lock_attempted": True, "lock_contended": True, "lock_acquired": False},
            {"after_original_verifier_lock_acquired": False},
        ], "the revoker was not excluded throughout the original cold-verifier call"
        assert reader_connections and all(
            isinstance(connection, sqlite3.Connection) for connection in reader_connections
        )
        assert cold_connections and all(
            any(connection is reader for reader in reader_connections)
            for connection in cold_connections
        ), "the real cold verifier did not receive the readonly SQLite connection"
        assert cold_results, "the unchanged cold verifier did not complete"
        # Construction may finish before the now-unblocked writer, but no new
        # runtime qualification may rely on that earlier grant observation.
        assert resources_module._read_only_config4_model_grant(
            profile, body, profile_lease=lease, config6_static=True,
        ) == "PAPER_MODEL_GRANT_STATE_UNKNOWN"
        assert resources.model_ready is False
        assert resources.paper_fill_ready is False
        assert resources.model_readiness_probe is None
        assert init_calls == []
        assert writer_result["snapshot"] != before_reader  # only the controlled revoke wrote WAL.
        before_other_files = {
            name: raw for name, raw in before_reader["readable_file_bytes"].items()
            if not name.startswith("model-budget.sqlite3")
        }
        after_other_files = {
            name: raw for name, raw in writer_result["snapshot"]["readable_file_bytes"].items()
            if not name.startswith("model-budget.sqlite3")
        }
        assert after_other_files == before_other_files  # including the original account Ledger.
        resources.close()
        resources = None
        _assert_profile_unchanged(profile, lease, writer_result["snapshot"])
        close_writer_keeper()
        assert resources_module._read_only_config4_model_grant(
            profile, body, profile_lease=lease, config6_static=True,
        ) == "PAPER_MODEL_GRANT_REVOKED"
    except BaseException as exc:
        primary_exception = exc
        primary_traceback = exc.__traceback__
    finally:
        attempt_cleanup("resources.close", close_resources_if_open)
        attempt_cleanup("revoker.join", join_revoker)
        attempt_cleanup("writer_keeper.close", close_writer_keeper)
        attempt_cleanup("bootstrap.close", bootstrap.close)
        attempt_cleanup("lease.close", lease.close)

    if primary_exception is not None:
        if cleanup_errors:
            cleanup_detail = "\n\n".join(
                f"{label}: {formatted}" for label, _exc, formatted in cleanup_errors
            )
            primary_exception.add_note("Cleanup also reported failures:\n" + cleanup_detail)
        raise primary_exception.with_traceback(primary_traceback)
    if cleanup_errors:
        cleanup_detail = "\n\n".join(
            f"{label}: {formatted}" for label, _exc, formatted in cleanup_errors
        )
        raise AssertionError("Cleanup reported failures:\n" + cleanup_detail)
