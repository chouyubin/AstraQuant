from dataclasses import replace
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
from types import MappingProxyType
import pytest

from aq_next.execution.coordinator import PaperCoordinator
from aq_next.persistence.ledger import LedgerError
from aq_next.research.decision_pipeline import ResearchIntent
from test_finite_policy_integration import setup, event

import _lease_support


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    """Publish one real Lease for this test's own tmp_path root.

    The live Lease is held process-wide by ``_lease_support`` rather than in a
    module global: a helper defined in *another* test module must still resolve
    the running test's lease when it is called across module boundaries.
    """
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


def intent(action="BUY", task="research-1"):
    return ResearchIntent(task, "snapshot@1", "B@1", "SYN-A", action, "合成边界测试",
                          ("financial@1",), ("合成反证",), ("证据失效",), "2026-09-17T09:15:00+08:00",
                          "responsehash", "TEST_SERVER", "SYNTHETIC")


def submit(c, value, target="2026-09-15"):
    return c.submit_intent(value, target_date=target, policy_id="finite@1", calendar_id="calendar@1")


def _install_session_sentinel(tmp_path, lease, ledger, coordinator):
    from aq_next.paper_profile import parse_paper_profile
    from aq_next.paper_session import PaperSessionStore
    from test_profile_backup import _profile_body

    state = ledger.snapshot()
    body = _profile_body(tmp_path)
    body.update({
        "account_id": state["account_id"],
        "initial_cash": state["cash"],
        "strategy_version": "B-synthetic@1",
    })
    raw = json.dumps(body, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode()
    (tmp_path / "paper-profile.json").write_bytes(raw)
    profile = parse_paper_profile(raw)
    coordinator.initialize_storage()
    PaperSessionStore.create(
        tmp_path, profile_lease=lease, ledger_state=state,
        strategy_version=profile.strategy_version,
        configuration_digest=profile.digest,
        jobs_path=coordinator.jobs_path,
    )
    return profile


def _advance_jobs_checkpoint_across_days(coordinator, days):
    from aq_next.paper_session import PaperSessionStore, _canonical

    checkpoints = []
    with sqlite3.connect(coordinator.jobs_path) as db:
        count, previous, _digests = PaperSessionStore._verify_jobs_db(db)
        for day in days:
            for ordinal in range(3):
                sequence = count + 1
                key = f"controlled-session-day:{day}:{ordinal}"
                request = _canonical({"target_date": day, "ordinal": ordinal})
                plan = _canonical({"authority": False, "target_date": day, "ordinal": ordinal})
                digest = hashlib.sha256(_canonical([
                    sequence, key, request, plan, previous,
                ]).encode("utf-8")).hexdigest()
                db.execute("INSERT INTO jobs VALUES(?,?,?)", (key, request, plan))
                db.execute(
                    "INSERT INTO job_events VALUES(?,?,?,?,?,?)",
                    (sequence, key, request, plan, previous, digest),
                )
                count, previous = sequence, digest
            db.execute(
                "UPDATE paper_session_binding SET jobs_count=?,jobs_digest=? WHERE id=1",
                (count, previous),
            )
            checkpoints.append((day, count, previous))
        db.commit()
    return checkpoints


def _rechain_jobs_db(db):
    from aq_next.paper_session import _canonical

    previous = "GENESIS"
    rows = db.execute(
        "SELECT seq,key,input,plan FROM job_events ORDER BY seq",
    ).fetchall()
    for sequence, key, request, plan in rows:
        digest = hashlib.sha256(_canonical([
            sequence, key, request, plan, previous,
        ]).encode("utf-8")).hexdigest()
        db.execute(
            "UPDATE job_events SET previous=?,digest=? WHERE seq=?",
            (previous, digest, sequence),
        )
        previous = digest
    db.execute(
        "UPDATE paper_session_binding SET jobs_count=?,jobs_digest=? WHERE id=1",
        (len(rows), previous),
    )


def _change_session_metadata(session_path, **changes):
    from aq_next.paper_session import _canonical, _digest

    with sqlite3.connect(session_path) as db:
        (body,) = db.execute("SELECT body FROM metadata WHERE id=1").fetchone()
        meta = json.loads(body)
        meta.pop("binding_hash")
        meta.update(changes)
        meta["binding_hash"] = _digest(meta)
        db.execute("UPDATE metadata SET body=? WHERE id=1", (_canonical(meta),))


def _rebind_session_metadata(session_path, *, profile_binding, configuration_digest):
    from aq_next.paper_session import _canonical, _digest

    with sqlite3.connect(session_path) as db:
        (body,) = db.execute("SELECT body FROM metadata WHERE id=1").fetchone()
        meta = json.loads(body)
        meta.pop("binding_hash")
        meta["profile_binding"] = profile_binding
        meta["configuration_digest"] = configuration_digest
        meta["binding_hash"] = _digest(meta)
        db.execute("UPDATE metadata SET body=? WHERE id=1", (_canonical(meta),))


def _public_restore_successor_case(case_root, monkeypatch, *, with_session_control):
    """Build a real V8 capture, public staged restore, and optional Session history."""
    from aq_next import runtime_paths
    from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
    from aq_next.persistence.profile_backup import capture_profile_backup_v8, verify_profile_backup
    from aq_next.persistence.profile_cut_authority import ProfileCutAuthority
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.persistence.profile_restore_stage import restore_profile_backup_to_stage

    run = case_root / "public-restore-successor"
    run.mkdir(parents=True)
    user_data = run / "user-data"
    user_data.mkdir()
    monkeypatch.setattr(runtime_paths, "user_data_dir", lambda: user_data)
    authority = ProfileCutAuthority.open(run / "authority")
    authority.initialize()

    source = run / "source-profile"
    source.mkdir()
    bundles = run / "bundles"
    bundles.mkdir()
    with ProfileLease.acquire(source) as source_lease:
        app = create_bootstrap_application(source, source_lease)
        try:
            bench = bootstrap_workbench_for(app)
            initialized = bench.execute(
                "initialize_account",
                {"command_key": "coordinator-successor-init", "initial_cash": "100000.00"},
            )
            assert initialized["status"] == "INITIALIZED"
            derived = bench.execute(
                "derive_account_configuration",
                {"minimal": {
                    "symbols": ["600519.SH"],
                    "strategy_version": "paper-default@1",
                    "model_name": "controlled-no-inference",
                    "model_provider_id": "openai-compatible",
                    "trading_days": ["2026-09-28", "2026-09-29"],
                }},
            )
            assert derived["status"] == "DERIVED"
            configured = bench.execute(
                "configure_account",
                {"command_key": "coordinator-successor-config",
                 "configuration": derived["configuration"]},
            )
            assert configured["status"] == "CONFIGURED"
            assembled = bench.execute(
                "assemble_account", {"command_key": "coordinator-successor-assemble"},
            )
            assert assembled["status"] == "ASSEMBLED"
            if with_session_control:
                from aq_next.execution.paper_default_policy import paper_default_policy_from_config
                from aq_next.paper_application import _CONFIG_RISK_FIELDS
                from aq_next.paper_session import PaperSessionStore
                from aq_next.persistence.ledger import PaperLedgerStore

                configuration = derived["configuration"]
                schedule = configuration["schedule"]
                policy = paper_default_policy_from_config(
                    policy_id=str(configuration["policy_id"]),
                    known_at=f"{schedule['trading_days'][0]}T00:00:00+08:00",
                    instruments=tuple(configuration["symbols"]),
                    simulation_closeout_policy_id=configuration.get(
                        "simulation_closeout_policy_id"
                    ),
                    **{
                        field: configuration[field]
                        for field in _CONFIG_RISK_FIELDS
                        if field in configuration
                    },
                )
                calendar_id = str(schedule["calendar_id"])
                calendar_days = tuple(schedule["trading_days"])
                ledger = PaperLedgerStore(
                    source / "paper.sqlite3",
                    policies={policy.policy_id: policy},
                    calendars={calendar_id: calendar_days},
                    profile_lease=source_lease,
                )
                with sqlite3.connect(source / PaperSessionStore.FILE_NAME) as db:
                    (metadata_body,) = db.execute(
                        "SELECT body FROM metadata WHERE id=1",
                    ).fetchone()
                metadata = json.loads(metadata_body)
                session_store = PaperSessionStore(
                    source,
                    profile_lease=source_lease,
                    configuration_digest=metadata["configuration_digest"],
                )
                coordinator = PaperCoordinator(
                    ledger, source / "jobs.sqlite3", profile_lease=source_lease,
                )
                initial_state = ledger.snapshot()
                session_store.bind_runtime_state(initial_state, coordinator.jobs_path)
                control_key = "coordinator-successor-bind-policy"
                control_receipt = ledger.bind_execution_policy(
                    control_key,
                    initial_state["version"],
                    policy=policy,
                    calendar_id=calendar_id,
                    calendar_days=calendar_days,
                )
                ledger_state = ledger.snapshot()
                session_store.record_control(
                    action="BIND_EXECUTION_POLICY",
                    control_key=control_key,
                    receipt=control_receipt,
                    ledger_state=ledger_state,
                )
                _metadata, session_rows = session_store.load()
                assert session_rows
                with source_lease.snapshot_barrier() as source_cut:
                    coordinator.capture_profile_backup_v8_cut_owner_row(
                        snapshot_cut=source_cut,
                        expected_account_id=ledger_state["account_id"],
                    )
            receipt = capture_profile_backup_v8(
                profile_lease=source_lease,
                destination_parent=bundles,
                profile_cut_authority=authority,
                timeout_seconds=10,
            )
            assert receipt.cut_receipt is not None, receipt.issues
        finally:
            app.close()

    bundle = Path(receipt.bundle_path)
    cold = verify_profile_backup(
        bundle, expected_manifest_sha256=receipt.manifest_sha256,
    )
    assert cold.status == "PASS"
    target = run / "target"
    restored = restore_profile_backup_to_stage(
        target_profile_id=receipt.cut_receipt.profile_id,
        bundle_dir=bundle,
        destination_profile_root=target,
        expected_manifest_sha256=receipt.manifest_sha256,
        profile_cut_authority=authority,
        cut_receipt=receipt.cut_receipt,
    )
    assert restored == target
    return authority, bundle, target, receipt.cut_receipt, receipt.cut_receipt.profile_id


def _issue_coordinator_session_successor(
    *, authority, grant, receipt, bundle, target_lease, target_cut, revalidation,
):
    from aq_next.paper_session import PaperSessionStore

    source_rows = {row.owner_id: row for row in revalidation.source_evidence.owners}
    session_successor = PaperSessionStore.verify_profile_backup_v8_owner_successor(
        authority_verified_cut_evidence=revalidation,
        authority_verified_owner_row=source_rows["PaperSessionStore"],
        restore_target_grant=grant,
        bundle_dir=bundle,
        target_profile_lease=target_lease,
        target_snapshot_cut=target_cut,
    )
    coordinator_successor = PaperCoordinator.verify_profile_backup_v8_owner_successor(
        authority_verified_cut_evidence=revalidation,
        authority_verified_owner_row=source_rows["PaperCoordinator"],
        restore_target_grant=grant,
        bundle_dir=bundle,
        target_profile_lease=target_lease,
        target_snapshot_cut=target_cut,
        paper_session_owner_successor=session_successor,
    )
    return session_successor, coordinator_successor


def test_research_intent_quantity_is_deterministic_and_retry_stable(tmp_path):
    ledger, clock, _ = setup(tmp_path, profile_lease=_lease_support.current())
    coordinator = PaperCoordinator(ledger, tmp_path / "jobs.sqlite", profile_lease=ledger.profile_lease)
    order = submit(coordinator, intent())
    assert ledger.snapshot()["orders"][order["order_id"]]["terms"]["quantity"] == 100
    assert submit(coordinator, intent()) == order
    with pytest.raises(LedgerError, match="IDEMPOTENCY"):
        submit(coordinator, intent("HOLD"))


def test_coordinator_v8_owner_row_recomputes_semantic_chain_and_rejects_tamper(tmp_path):
    """CONTROLLED component evidence for source/cold owner rows, not V8 qualification."""
    lease = _lease_support.current()
    ledger, _, _ = setup(tmp_path, profile_lease=lease)
    coordinator = PaperCoordinator(
        ledger, tmp_path / "jobs.sqlite3", profile_lease=lease,
    )
    submit(coordinator, intent())
    expected_account_id = ledger.snapshot()["account_id"]
    cold_root = tmp_path / "cold-copy"
    cold_root.mkdir()
    cold_path = cold_root / "jobs.sqlite3"
    with lease.snapshot_barrier() as cut:
        source_row = coordinator.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id=expected_account_id,
        )
        shutil.copy2(coordinator.jobs_path, cold_path)
        root_identity = coordinator._profile_backup_v8_root_identity(lease)

    cold_row = PaperCoordinator.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=cold_path,
        expected_account_id=expected_account_id,
        source_root_identity=MappingProxyType(root_identity),
        profile_lease_generation=cut.generation,
    )
    assert cold_row == source_row
    assert not Path(str(cold_path) + "-wal").exists()
    sidecar = Path(str(cold_path) + "-wal")
    sidecar.write_bytes(b"untracked wal sidecar")
    with pytest.raises(LedgerError, match="PAPER_COORDINATOR_CUT_SIDECAR_UNVERIFIED"):
        PaperCoordinator.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_path,
            expected_account_id=expected_account_id,
            source_root_identity=root_identity,
            profile_lease_generation=cut.generation,
        )
    sidecar.unlink()
    assert source_row["owner_id"] == "PaperCoordinator"
    assert source_row["owned_paths"] == ["jobs.sqlite3"]

    tampered_root = cold_root / "tampered"
    tampered_root.mkdir()
    tampered = tampered_root / "jobs.sqlite3"
    shutil.copy2(cold_path, tampered)
    with sqlite3.connect(tampered) as db:
        db.execute("UPDATE jobs SET plan='{}'")
    with pytest.raises(LedgerError, match="JOB_INTEGRITY_FAILURE"):
        PaperCoordinator.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=tampered,
            expected_account_id=expected_account_id,
            source_root_identity=root_identity,
            profile_lease_generation=cut.generation,
        )


def test_coordinator_v8_owner_row_proves_file_absence_and_rejects_sidecars(tmp_path):
    lease = _lease_support.current()
    ledger, _, _ = setup(tmp_path, profile_lease=lease)
    coordinator = PaperCoordinator(
        ledger, tmp_path / "jobs.sqlite3", profile_lease=lease,
    )
    assert not coordinator.jobs_path.exists()
    expected_account_id = ledger.snapshot()["account_id"]
    cold_root = tmp_path / "cold-absent-coordinator"
    cold_root.mkdir()
    cold_path = cold_root / "jobs.sqlite3"
    with lease.snapshot_barrier() as cut:
        source_row = coordinator.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id=expected_account_id,
        )
        root_identity = coordinator._profile_backup_v8_root_identity(lease)

    cold_row = PaperCoordinator.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=cold_path,
        expected_account_id=expected_account_id,
        source_root_identity=root_identity,
        profile_lease_generation=cut.generation,
    )
    record = {
        "schema_id": "PaperCoordinator._verify/1",
        "owner_id": "PaperCoordinator",
        "disposition": "NOT_INITIALIZED",
        "absence_kind": "FILE_ABSENT",
        "owned_path": "jobs.sqlite3",
        "account_id": expected_account_id,
        "source_root_identity": root_identity,
        "profile_lease_generation": cut.generation,
    }
    expected_row = {
        "owner_id": "PaperCoordinator",
        "schema_id": "PaperCoordinator._verify/1",
        "schema_version": 1,
        "owned_paths": [],
        "disposition": "NOT_INITIALIZED",
        "head_sha256": hashlib.sha256(json.dumps(
            record, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")).hexdigest(),
        "validation_result": "PASS",
    }
    assert source_row == cold_row == expected_row
    assert not coordinator.jobs_path.exists() and not cold_path.exists()
    for suffix in ("-journal", "-wal", "-shm"):
        source_sidecar = Path(str(coordinator.jobs_path) + suffix)
        source_sidecar.write_bytes(b"sidecar-only")
        try:
            with lease.snapshot_barrier() as sidecar_cut:
                with pytest.raises(LedgerError):
                    coordinator.capture_profile_backup_v8_cut_owner_row(
                        snapshot_cut=sidecar_cut, expected_account_id=expected_account_id,
                    )
        finally:
            source_sidecar.unlink(missing_ok=True)
        cold_sidecar = Path(str(cold_path) + suffix)
        cold_sidecar.write_bytes(b"sidecar-only")
        try:
            with pytest.raises(LedgerError):
                PaperCoordinator.recompute_profile_backup_v8_cut_owner_row(
                    cold_owned_path=cold_path,
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=cut.generation,
                )
        finally:
            cold_sidecar.unlink(missing_ok=True)


def test_coordinator_semantic_projection_matches_immutable_copy(tmp_path):
    lease = _lease_support.current()
    ledger, _, _ = setup(tmp_path, profile_lease=lease)
    coordinator = PaperCoordinator(
        ledger, tmp_path / "jobs.sqlite3", profile_lease=lease,
    )
    submit(coordinator, intent(task="semantic-projection"))
    expected_account_id = ledger.snapshot()["account_id"]
    cold_root = tmp_path.parent / f"{tmp_path.name}-coordinator-projection"
    cold_root.mkdir()
    cold_path = cold_root / "jobs.sqlite3"

    with lease.snapshot_barrier() as cut:
        source = coordinator.capture_profile_backup_v8_owner_semantic_projection(
            expected_account_id=expected_account_id,
            target_snapshot_cut=cut,
        )
        shutil.copy2(coordinator.jobs_path, cold_path)
        root_identity = coordinator._profile_backup_v8_root_identity(lease)

    cold = PaperCoordinator.recompute_profile_backup_v8_owner_semantic_projection(
        cold_owned_path=cold_path,
        expected_account_id=expected_account_id,
        source_root_identity=MappingProxyType(root_identity),
        profile_lease_generation=cut.generation,
    )
    assert source == cold
    payload = source["semantic_payload"]
    assert len(payload["jobs"]) == 1
    assert len(payload["job_events"]) >= 1
    assert set(payload["job_events"][0]) == {
        "seq", "key", "input", "plan", "previous", "digest",
    }


def test_coordinator_session_sentinel_is_bound_in_live_and_cold_projections(tmp_path):
    lease = _lease_support.current()
    ledger, _, _ = setup(tmp_path, profile_lease=lease)
    coordinator = PaperCoordinator(
        ledger, tmp_path / "jobs.sqlite3", profile_lease=lease,
    )
    profile = _install_session_sentinel(tmp_path, lease, ledger, coordinator)
    checkpoints = _advance_jobs_checkpoint_across_days(
        coordinator, ("2026-09-28", "2026-09-29", "2026-09-30"),
    )
    assert [count for _day, count, _digest in checkpoints] == [4, 7, 10]
    expected_account_id = ledger.snapshot()["account_id"]
    cold_root = tmp_path.parent / f"{tmp_path.name}-session-sentinel-copy"
    cold_root.mkdir()
    cold_jobs = cold_root / "jobs.sqlite3"

    with lease.snapshot_barrier() as cut:
        source_projection = coordinator.capture_profile_backup_v8_owner_semantic_projection(
            expected_account_id=expected_account_id,
            target_snapshot_cut=cut,
        )
        source_row = coordinator.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id=expected_account_id,
        )
        root_identity = coordinator._profile_backup_v8_root_identity(lease)
        for name in ("jobs.sqlite3", "paper-session.sqlite3", "paper-profile.json"):
            shutil.copy2(tmp_path / name, cold_root / name)

    cold_projection = PaperCoordinator.recompute_profile_backup_v8_owner_semantic_projection(
        cold_owned_path=cold_jobs,
        expected_account_id=expected_account_id,
        source_root_identity=MappingProxyType(root_identity),
        profile_lease_generation=cut.generation,
    )
    cold_row = PaperCoordinator.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=cold_jobs,
        expected_account_id=expected_account_id,
        source_root_identity=MappingProxyType(root_identity),
        profile_lease_generation=cut.generation,
    )
    assert source_projection == cold_projection
    assert source_row == cold_row
    binding = source_projection["semantic_payload"]["session_binding"]
    assert binding["schema"] == "AQN-PAPER-SESSION/4"
    assert binding["account_id"] == expected_account_id
    assert len(binding["configuration_semantics_sha256"]) == 64
    assert binding["configuration_digest_source"] == "PAPER_PROFILE_MANIFEST"
    assert binding["configuration_digest_sha256"] == binding["configuration_semantics_sha256"]
    assert binding["strategy_version"] == profile.strategy_version
    assert binding["binding"]["token"] == binding["jobs_binding_token"]
    assert binding["binding"]["session_seq"] == binding["session_head"][0]
    assert binding["binding"]["jobs_count"] == 10
    with sqlite3.connect(coordinator.jobs_path) as db:
        sentinel_sequence = db.execute(
            "SELECT seq FROM job_events WHERE key=?",
            ("paper-session:" + binding["jobs_binding_token"],),
        ).fetchone()[0]
    assert sentinel_sequence == 1


@pytest.mark.parametrize(
    ("mutation", "expected_code"),
    (
        ("wrong_sentinel", "PAPER_COORDINATOR_SESSION_BINDING_INVALID"),
        ("wrong_checkpoint", "PAPER_COORDINATOR_SESSION_BINDING_INVALID"),
        ("missing_event", "JOB_INTEGRITY_FAILURE"),
        ("tampered_sentinel", "PAPER_COORDINATOR_SESSION_BINDING_INVALID"),
    ),
)
def test_coordinator_session_sentinel_rejects_advanced_checkpoint_counterexamples(
    tmp_path, mutation, expected_code,
):
    lease = _lease_support.current()
    ledger, _, _ = setup(tmp_path, profile_lease=lease)
    coordinator = PaperCoordinator(
        ledger, tmp_path / "jobs.sqlite3", profile_lease=lease,
    )
    _install_session_sentinel(tmp_path, lease, ledger, coordinator)
    _advance_jobs_checkpoint_across_days(
        coordinator, ("2026-09-28", "2026-09-29", "2026-09-30"),
    )
    from aq_next.paper_session import _canonical

    with sqlite3.connect(coordinator.jobs_path) as db:
        token = db.execute(
            "SELECT token FROM paper_session_binding WHERE id=1",
        ).fetchone()[0]
        sentinel_key = "paper-session:" + token
        if mutation == "wrong_sentinel":
            wrong_key = "forged-session-sentinel:" + token
            db.execute("UPDATE jobs SET key=? WHERE key=?", (wrong_key, sentinel_key))
            db.execute("UPDATE job_events SET key=? WHERE key=?", (wrong_key, sentinel_key))
            _rechain_jobs_db(db)
        elif mutation == "wrong_checkpoint":
            db.execute(
                "UPDATE paper_session_binding SET jobs_count=jobs_count+1 WHERE id=1",
            )
        elif mutation == "missing_event":
            db.execute("DELETE FROM job_events WHERE key=?", (sentinel_key,))
        else:
            wrong_input = _canonical({"session_binding": token, "tampered": True})
            db.execute(
                "UPDATE jobs SET input=? WHERE key=?", (wrong_input, sentinel_key),
            )
            db.execute(
                "UPDATE job_events SET input=? WHERE key=?", (wrong_input, sentinel_key),
            )
            _rechain_jobs_db(db)
        db.commit()

    expected_account_id = ledger.snapshot()["account_id"]
    cold_root = tmp_path.parent / f"{tmp_path.name}-{mutation}-cold-copy"
    cold_root.mkdir()
    cold_jobs = cold_root / "jobs.sqlite3"
    with lease.snapshot_barrier() as cut:
        with pytest.raises(LedgerError, match=expected_code):
            coordinator.capture_profile_backup_v8_owner_semantic_projection(
                expected_account_id=expected_account_id,
                target_snapshot_cut=cut,
            )
        with pytest.raises(LedgerError, match=expected_code):
            coordinator.capture_profile_backup_v8_cut_owner_row(
                snapshot_cut=cut, expected_account_id=expected_account_id,
            )
        root_identity = coordinator._profile_backup_v8_root_identity(lease)
        for name in ("jobs.sqlite3", "paper-session.sqlite3", "paper-profile.json"):
            shutil.copy2(tmp_path / name, cold_root / name)

    for recompute in (
        PaperCoordinator.recompute_profile_backup_v8_owner_semantic_projection,
        PaperCoordinator.recompute_profile_backup_v8_cut_owner_row,
    ):
        with pytest.raises(LedgerError, match=expected_code):
            recompute(
                cold_owned_path=cold_jobs,
                expected_account_id=expected_account_id,
                source_root_identity=MappingProxyType(root_identity),
                profile_lease_generation=cut.generation,
            )


@pytest.mark.parametrize(("configuration_schema", "accepted"), [
    ("AQN-PAPER-ACCOUNT-CONFIG/3", True),
    ("AQN-PAPER-ACCOUNT-CONFIG/4", True),
    ("AQN-PAPER-ACCOUNT-CONFIG/5", True),
    ("AQN-PAPER-ACCOUNT-CONFIG/6", True),
    ("AQN-PAPER-ACCOUNT-CONFIG/2", False),
    ("AQN-PAPER-ACCOUNT-CONFIG/7", False),
])
def test_coordinator_session_binding_accepts_verified_config3_through_config6(
    tmp_path, monkeypatch, configuration_schema, accepted,
):
    from aq_next.paper_account_config import FILE_NAME as ACCOUNT_CONFIG_FILE_NAME

    lease = _lease_support.current()
    ledger, _, _ = setup(tmp_path, profile_lease=lease)
    coordinator = PaperCoordinator(
        ledger, tmp_path / "jobs.sqlite3", profile_lease=lease,
    )
    profile = _install_session_sentinel(tmp_path, lease, ledger, coordinator)
    expected_account_id = ledger.snapshot()["account_id"]
    (tmp_path / ACCOUNT_CONFIG_FILE_NAME).write_bytes(b"verified by inspector stub")
    monkeypatch.setattr(
        "aq_next.paper_account_config.inspect_account_configuration",
        lambda _root: {
            "status": "CONFIGURED",
            "configuration": {
                "schema": configuration_schema,
                "status": "CONFIGURED",
                "account_id": expected_account_id,
                "initial_cash": ledger.snapshot()["cash"],
                "strategy_version": profile.strategy_version,
                "digest": profile.digest,
            },
        },
    )
    db = coordinator._db()
    try:
        args = {
            "profile_root": tmp_path,
            "jobs_db": db,
            "expected_account_id": expected_account_id,
            "source_root_identity": coordinator._profile_backup_v8_root_identity(lease),
            "profile_lease": lease,
        }
        if accepted:
            binding = coordinator._profile_backup_v8_session_binding_from_profile(**args)
        else:
            with pytest.raises(LedgerError, match="PAPER_COORDINATOR_SESSION_BINDING_INVALID"):
                coordinator._profile_backup_v8_session_binding_from_profile(**args)
            return
    finally:
        db.close()

    assert binding["schema"] == "AQN-PAPER-SESSION/4"
    assert binding["configuration_digest_source"] == "PAPER_ACCOUNT_CONFIG"
    assert binding["configuration_digest_sha256"] == profile.digest


def test_coordinator_session_projection_survives_legal_profile_rebind(tmp_path):
    from aq_next.paper_profile import (
        parse_paper_profile, profile_binding, rebind_paper_profile_bytes_for_restore,
    )
    from aq_next.persistence.profile_lease import ProfileLease

    source_lease = _lease_support.current()
    source_ledger, _, _ = setup(tmp_path, profile_lease=source_lease)
    source_coordinator = PaperCoordinator(
        source_ledger, tmp_path / "jobs.sqlite3", profile_lease=source_lease,
    )
    _install_session_sentinel(tmp_path, source_lease, source_ledger, source_coordinator)
    expected_account_id = source_ledger.snapshot()["account_id"]
    with source_lease.snapshot_barrier() as source_cut:
        source = source_coordinator.capture_profile_backup_v8_owner_semantic_projection(
            expected_account_id=expected_account_id,
            target_snapshot_cut=source_cut,
        )

    target_root = tmp_path.parent / f"{tmp_path.name}-session-rebind-target"
    target_root.mkdir()
    with ProfileLease.acquire(target_root) as target_lease:
        target_ledger, _, _ = setup(target_root, profile_lease=target_lease)
        target_coordinator = PaperCoordinator(
            target_ledger, target_root / "jobs.sqlite3", profile_lease=target_lease,
        )
        for name in ("jobs.sqlite3", "paper-session.sqlite3"):
            shutil.copy2(tmp_path / name, target_root / name)
        target_profile_binding = profile_binding(target_root)
        rebound_profile_raw = rebind_paper_profile_bytes_for_restore(
            (tmp_path / "paper-profile.json").read_bytes(),
            target_profile_binding=target_profile_binding,
        )
        (target_root / "paper-profile.json").write_bytes(rebound_profile_raw)
        target_profile = parse_paper_profile(rebound_profile_raw)
        _rebind_session_metadata(
            target_root / "paper-session.sqlite3",
            profile_binding=target_profile_binding,
            configuration_digest=target_profile.digest,
        )
        with target_lease.snapshot_barrier() as target_cut:
            target = target_coordinator.capture_profile_backup_v8_owner_semantic_projection(
                expected_account_id=expected_account_id,
                target_snapshot_cut=target_cut,
            )

    assert source["semantic_payload"] == target["semantic_payload"]


def test_coordinator_c16_session_uses_verified_account_configuration_digest(tmp_path):
    from aq_next.paper_profile import publish_c16_paper_profile_manifest
    from aq_next.persistence.ledger import PaperLedgerStore
    from test_paper_profile import _prepare_c16

    profile = tmp_path / "c16-session-profile"
    bootstrap, lease, configured, _assembly = _prepare_c16(profile)
    try:
        publication = publish_c16_paper_profile_manifest(lease)
        account_id = configured["account_id"]
        ledger = PaperLedgerStore(
            profile / "paper.sqlite3", policies={}, calendars={}, profile_lease=lease,
        )
        coordinator = PaperCoordinator(
            ledger, profile / "jobs.sqlite3", profile_lease=lease,
        )
        cold_root = tmp_path / "c16-session-cold-copy"
        cold_root.mkdir()
        cold_jobs = cold_root / "jobs.sqlite3"

        with lease.snapshot_barrier() as cut:
            source = coordinator.capture_profile_backup_v8_owner_semantic_projection(
                expected_account_id=account_id,
                target_snapshot_cut=cut,
            )
            root_identity = coordinator._profile_backup_v8_root_identity(lease)
            for name in (
                "paper.sqlite3", "paper-account-config.json", "paper-profile.json",
                "paper-session.sqlite3", "jobs.sqlite3",
            ):
                shutil.copy2(profile / name, cold_root / name)

        cold = PaperCoordinator.recompute_profile_backup_v8_owner_semantic_projection(
            cold_owned_path=cold_jobs,
            expected_account_id=account_id,
            source_root_identity=MappingProxyType(root_identity),
            profile_lease_generation=cut.generation,
        )
        assert source == cold
        binding = source["semantic_payload"]["session_binding"]
        assert binding["account_id"] == account_id
        assert binding["strategy_version"] == publication.manifest.strategy_version
        assert binding["configuration_digest_source"] == "PAPER_ACCOUNT_CONFIG"
        assert binding["configuration_digest_sha256"] != publication.manifest.digest
        assert root_identity["profile_binding_sha256"] == publication.manifest.profile_binding

        (cold_root / "paper-account-config.json").unlink()
        with pytest.raises(LedgerError, match="PAPER_COORDINATOR_SESSION_BINDING_INVALID"):
            PaperCoordinator.recompute_profile_backup_v8_owner_semantic_projection(
                cold_owned_path=cold_jobs,
                expected_account_id=account_id,
                source_root_identity=MappingProxyType(root_identity),
                profile_lease_generation=cut.generation,
            )

        shutil.copy2(profile / "paper-account-config.json", cold_root / "paper-account-config.json")
        _change_session_metadata(
            cold_root / "paper-session.sqlite3", configuration_digest="f" * 64,
        )
        with pytest.raises(LedgerError, match="PAPER_COORDINATOR_SESSION_BINDING_INVALID"):
            PaperCoordinator.recompute_profile_backup_v8_owner_semantic_projection(
                cold_owned_path=cold_jobs,
                expected_account_id=account_id,
                source_root_identity=MappingProxyType(root_identity),
                profile_lease_generation=cut.generation,
            )
    finally:
        bootstrap.close()
        lease.close()


def test_public_restore_adoption_accepts_empty_session_metadata_rebind(tmp_path, monkeypatch):
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.persistence.profile_cut_authority import ProfileCutAuthority
    from aq_next.persistence.profile_lease import ProfileLease

    case_root = tmp_path.parent / f"{tmp_path.name}-empty-session-restore"
    case_root.mkdir()
    authority, bundle, target, receipt, profile_id = _public_restore_successor_case(
        case_root, monkeypatch, with_session_control=False,
    )
    assert type(authority) is ProfileCutAuthority
    with ProfileLease.acquire(target) as target_lease:
        app = create_bootstrap_application(target, target_lease)
        try:
            grant = app.load_restore_target_grant(
                profile_cut_authority=authority, bundle_dir=bundle,
            )
            migration = app.record_profile_restore_adoption(
                profile_cut_authority=authority, bundle_dir=bundle,
            )
            checked = authority.revalidate_migration(
                migration,
                bundle_dir=bundle,
                target_profile_lease=target_lease,
            )
            assert grant.grant_id == migration.grant_id
            assert migration.profile_id == profile_id
            assert migration.account_id == receipt.account_id
            assert checked.record.migration_id == migration.migration_id
            assert app.restore_marker_status() == "PENDING"
        finally:
            app.close()


def test_coordinator_session_successor_requires_exact_nonempty_owner_proof(
    tmp_path, monkeypatch,
):
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.paper_session import PaperSessionError
    from aq_next.persistence.profile_backup import _thaw_owner_successor_json
    from aq_next.persistence.profile_cut_authority import ProfileCutAuthority
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.execution.coordinator import _coordinator_session_head_from_semantic_payload

    case_root = tmp_path.parent / f"{tmp_path.name}-nonempty-session-restore"
    case_root.mkdir()
    authority, bundle, target, receipt, _profile_id = _public_restore_successor_case(
        case_root, monkeypatch, with_session_control=True,
    )
    assert type(authority) is ProfileCutAuthority
    with ProfileLease.acquire(target) as target_lease:
        app = create_bootstrap_application(target, target_lease)
        try:
            grant = app.load_restore_target_grant(
                profile_cut_authority=authority, bundle_dir=bundle,
            )
            migration = app.record_profile_restore_adoption(
                profile_cut_authority=authority, bundle_dir=bundle,
            )
            assert migration.grant_id == grant.grant_id
            revalidation = authority.revalidate_profile_cut(
                receipt, bundle_dir=bundle,
            )
            coordinator_source_row = next(
                row for row in revalidation.source_evidence.owners
                if row.owner_id == "PaperCoordinator"
            )

            with target_lease.snapshot_barrier() as target_cut:
                session_successor, coordinator_successor = (
                    _issue_coordinator_session_successor(
                        authority=authority,
                        grant=grant,
                        receipt=receipt,
                        bundle=bundle,
                        target_lease=target_lease,
                        target_cut=target_cut,
                        revalidation=revalidation,
                    )
                )
                session_checkpoint = session_successor.checkpoint_row
                source_head = _coordinator_session_head_from_semantic_payload(
                    _thaw_owner_successor_json(session_checkpoint.source_semantic_payload),
                )
                target_head = _coordinator_session_head_from_semantic_payload(
                    _thaw_owner_successor_json(session_checkpoint.target_semantic_payload),
                )
                assert source_head != target_head
                assert coordinator_successor.checkpoint_row.comparison_kind == (
                    "SESSION_OWNER_ATOMIC_POINTER_REBIND_EXACT"
                )
                assert len(coordinator_successor.checkpoint_row.path_rebindings) == 1
                PaperCoordinator.assert_profile_backup_v8_owner_successor_row_current(
                    coordinator_successor,
                    authority_verified_cut_evidence=revalidation,
                    restore_target_grant=grant,
                    target_profile_lease=target_lease,
                    target_snapshot_cut=target_cut,
                    paper_session_owner_successor=session_successor,
                )

                forged = replace(
                    session_successor,
                    grant_sha256="f" * 64,
                )
                with pytest.raises(PaperSessionError, match="PAPER_SESSION_OWNER_SUCCESSOR_STALE"):
                    PaperCoordinator.verify_profile_backup_v8_owner_successor(
                        authority_verified_cut_evidence=revalidation,
                        authority_verified_owner_row=coordinator_source_row,
                        restore_target_grant=grant,
                        bundle_dir=bundle,
                        target_profile_lease=target_lease,
                        target_snapshot_cut=target_cut,
                        paper_session_owner_successor=forged,
                    )

                original_capture = PaperCoordinator.capture_profile_backup_v8_owner_semantic_projection
                for changed_area in ("session_binding", "jobs", "job_events"):
                    def changed_projection(
                        self, *, expected_account_id, target_snapshot_cut,
                        _changed_area=changed_area,
                    ):
                        projection = original_capture(
                            self,
                            expected_account_id=expected_account_id,
                            target_snapshot_cut=target_snapshot_cut,
                        )
                        payload = json.loads(json.dumps(projection["semantic_payload"]))
                        if _changed_area == "session_binding":
                            payload["session_binding"]["strategy_version"] += ":changed"
                        elif _changed_area == "jobs":
                            payload["jobs"][0]["plan"] += ":changed"
                        else:
                            payload["job_events"][0]["plan"] += ":changed"
                        return {**projection, "semantic_payload": payload}

                    with monkeypatch.context() as patcher:
                        patcher.setattr(
                            PaperCoordinator,
                            "capture_profile_backup_v8_owner_semantic_projection",
                            changed_projection,
                        )
                        with pytest.raises(
                            LedgerError,
                            match="PAPER_COORDINATOR_SESSION_POINTER_REBIND_SEMANTIC_MISMATCH",
                        ):
                            PaperCoordinator.verify_profile_backup_v8_owner_successor(
                                authority_verified_cut_evidence=revalidation,
                                authority_verified_owner_row=coordinator_source_row,
                                restore_target_grant=grant,
                                bundle_dir=bundle,
                                target_profile_lease=target_lease,
                                target_snapshot_cut=target_cut,
                                paper_session_owner_successor=session_successor,
                            )
            # A Session proof issued at the previous cut must not authorize a new cut,
            # even when the same target Lease and source evidence are reused.
            with target_lease.snapshot_barrier() as wrong_cut:
                with pytest.raises(PaperSessionError, match="PAPER_SESSION_OWNER_SUCCESSOR_STALE"):
                    PaperCoordinator.verify_profile_backup_v8_owner_successor(
                        authority_verified_cut_evidence=revalidation,
                        authority_verified_owner_row=coordinator_source_row,
                        restore_target_grant=grant,
                        bundle_dir=bundle,
                        target_profile_lease=target_lease,
                        target_snapshot_cut=wrong_cut,
                        paper_session_owner_successor=session_successor,
                    )
        finally:
            app.close()


@pytest.mark.parametrize(
    ("mutation", "expected_code"),
    [
        ("configuration", "PAPER_COORDINATOR_SESSION_BINDING_INVALID"),
        ("account", "PAPER_COORDINATOR_SESSION_BINDING_INVALID"),
        ("schema", "PAPER_COORDINATOR_CUT_SCHEMA_INVALID"),
        ("extra_table", "PAPER_COORDINATOR_CUT_SCHEMA_INVALID"),
        ("extra_view", "PAPER_COORDINATOR_CUT_SCHEMA_INVALID"),
    ],
)
def test_coordinator_session_sentinel_rejects_wrong_binding_schema_and_objects(
    tmp_path, mutation, expected_code,
):
    lease = _lease_support.current()
    ledger, _, _ = setup(tmp_path, profile_lease=lease)
    coordinator = PaperCoordinator(
        ledger, tmp_path / "jobs.sqlite3", profile_lease=lease,
    )
    _install_session_sentinel(tmp_path, lease, ledger, coordinator)
    if mutation == "configuration":
        _change_session_metadata(tmp_path / "paper-session.sqlite3", configuration_digest="f" * 64)
    elif mutation == "account":
        _change_session_metadata(tmp_path / "paper-session.sqlite3", account_id="foreign-account@1")
    else:
        with sqlite3.connect(coordinator.jobs_path) as db:
            if mutation == "schema":
                db.execute(
                    "ALTER TABLE paper_session_binding ADD COLUMN unexpected TEXT NOT NULL DEFAULT ''"
                )
            elif mutation == "extra_table":
                db.execute("CREATE TABLE unexpected_object(id INTEGER PRIMARY KEY)")
            elif mutation == "extra_view":
                db.execute("CREATE VIEW unexpected_object AS SELECT 1 AS value")

    expected_account_id = ledger.snapshot()["account_id"]
    cold_root = tmp_path.parent / f"{tmp_path.name}-invalid-session-copy"
    cold_root.mkdir()
    cold_jobs = cold_root / "jobs.sqlite3"
    with lease.snapshot_barrier() as cut:
        with pytest.raises(LedgerError, match=expected_code):
            coordinator.capture_profile_backup_v8_owner_semantic_projection(
                expected_account_id=expected_account_id,
                target_snapshot_cut=cut,
            )
        with pytest.raises(LedgerError, match=expected_code):
            coordinator.capture_profile_backup_v8_cut_owner_row(
                snapshot_cut=cut, expected_account_id=expected_account_id,
            )
        root_identity = coordinator._profile_backup_v8_root_identity(lease)
        for name in ("jobs.sqlite3", "paper-session.sqlite3", "paper-profile.json"):
            shutil.copy2(tmp_path / name, cold_root / name)

    with pytest.raises(LedgerError, match=expected_code):
        PaperCoordinator.recompute_profile_backup_v8_owner_semantic_projection(
            cold_owned_path=cold_jobs,
            expected_account_id=expected_account_id,
            source_root_identity=MappingProxyType(root_identity),
            profile_lease_generation=cut.generation,
        )
    with pytest.raises(LedgerError, match=expected_code):
        PaperCoordinator.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_jobs,
            expected_account_id=expected_account_id,
            source_root_identity=MappingProxyType(root_identity),
            profile_lease_generation=cut.generation,
        )


def test_hold_and_stop_never_create_new_orders(tmp_path):
    ledger, clock, _ = setup(tmp_path, profile_lease=_lease_support.current())
    coordinator = PaperCoordinator(ledger, tmp_path / "jobs.sqlite", profile_lease=ledger.profile_lease)
    assert submit(coordinator, intent("HOLD"))["orders_created"] == 0
    order = submit(coordinator, intent(task="buy"))
    stopped = coordinator.stop("user-stop")
    assert not stopped["new_enabled"]
    assert stopped["cancellations"][0]["state"] == "CANCELLED"
    assert ledger.snapshot()["available_cash"] == "2000.00"
    with pytest.raises(LedgerError, match="STOPPED"):
        submit(coordinator, intent(task="late"), "2026-09-16")


def test_stop_after_freeze_retains_commitments_and_tail_can_complete(tmp_path):
    ledger, clock, _ = setup(tmp_path, profile_lease=_lease_support.current())
    coordinator = PaperCoordinator(ledger, tmp_path / "jobs.sqlite", profile_lease=ledger.profile_lease)
    order = submit(coordinator, intent())
    clock.value = "2026-09-15T09:15:00+08:00"
    stopped = coordinator.stop("freeze-stop")
    assert stopped["cancellations"][0]["state"] == "RETAINED"
    assert ledger.snapshot()["available_cash"] == "972.00"
    assert not ledger.snapshot()["new_enabled"]


def test_expired_result_does_not_open_new_target(tmp_path):
    ledger, clock, _ = setup(tmp_path, profile_lease=_lease_support.current())
    coordinator = PaperCoordinator(ledger, tmp_path / "jobs.sqlite", profile_lease=ledger.profile_lease)
    with pytest.raises(LedgerError, match="STALE"):
        submit(coordinator, replace(intent(), expires_at=clock.value))
    assert not ledger.snapshot()["orders"]


def test_persisted_retry_cannot_accept_expired_intent(tmp_path, monkeypatch):
    ledger, clock, _ = setup(tmp_path, profile_lease=_lease_support.current())
    c = PaperCoordinator(ledger, tmp_path / "jobs.sqlite", profile_lease=ledger.profile_lease)
    value = replace(intent(), expires_at="2026-09-15T09:14:30+08:00")
    accept = ledger.accept
    monkeypatch.setattr(ledger, "accept", lambda *_: (_ for _ in ()).throw(RuntimeError("crash")))
    with pytest.raises(RuntimeError, match="crash"):
        submit(c, value)
    monkeypatch.setattr(ledger, "accept", accept)
    clock.value = "2026-09-15T09:14:40+08:00"
    with pytest.raises(LedgerError, match="STALE"):
        submit(c, value)
    assert not ledger.snapshot()["orders"]


def test_expiry_is_checked_at_durable_commit(tmp_path):
    ledger, clock, _ = setup(tmp_path, profile_lease=_lease_support.current())
    c = PaperCoordinator(ledger, tmp_path / "jobs.sqlite", profile_lease=ledger.profile_lease)
    value = replace(intent(), expires_at="2026-09-15T09:14:30+08:00")
    ledger.fault = lambda stage: setattr(clock, "value", value.expires_at) if stage == "before_commit" else None
    with pytest.raises(LedgerError, match="FREEZE_REACHED"):
        submit(c, value)
    ledger.fault = lambda _: None
    assert not ledger.snapshot()["orders"]


def test_replace_expiry_compares_instants_with_different_offsets(tmp_path):
    from aq_next.persistence.ledger import OrderTerms
    ledger, clock, _ = setup(tmp_path, profile_lease=_lease_support.current())
    clock.value = "2026-09-15T08:58:00+08:00"
    c = PaperCoordinator(ledger, tmp_path / "jobs.sqlite", profile_lease=ledger.profile_lease)
    first = submit(c, intent())
    state = ledger.snapshot()
    terms = OrderTerms(**state["orders"][first["order_id"]]["terms"])
    terms = replace(terms, expires_at="2026-09-15T10:00:00+09:00")
    clock.value = "2026-09-15T08:59:00+08:00"
    ledger.fault = lambda stage: setattr(clock, "value", "2026-09-15T09:01:00+08:00") if stage == "before_commit" else None
    with pytest.raises(LedgerError, match="FREEZE_REACHED"):
        ledger.replace("offset-replace", state["version"], first["order_id"], terms)
    ledger.fault = lambda _: None
    assert ledger.snapshot()["orders"][first["order_id"]]["state"] == "ACCEPTED"


def test_stop_replay_is_stable_and_resume_is_not_a_stop_action(tmp_path):
    ledger, clock, _ = setup(tmp_path, profile_lease=_lease_support.current())
    c = PaperCoordinator(ledger, tmp_path / "jobs.sqlite", profile_lease=ledger.profile_lease)
    submit(c, intent())
    first = c.stop("stop-repeat")
    assert c.stop("stop-repeat") == first
    assert PaperCoordinator(ledger, c.jobs_path, profile_lease=ledger.profile_lease).stop("stop-repeat") == first
    with pytest.raises(LedgerError, match="INVALID_STOP_ACTION"):
        c.stop("bad", action="resume")
    assert not ledger.snapshot()["new_enabled"]


def test_confirm_replans_after_control_version_race_and_replays_winning_receipt(tmp_path, monkeypatch):
    ledger, clock, terms = setup(tmp_path, profile_lease=_lease_support.current())
    c = PaperCoordinator(ledger, tmp_path / "jobs.sqlite", profile_lease=ledger.profile_lease)
    order = submit(c, intent())
    clock.value = "2026-09-15T16:01:00+08:00"
    original_confirm = ledger.confirm
    raced = False

    def pause_before_first_commit(*args, **kwargs):
        nonlocal raced
        if not raced:
            raced = True
            state = ledger.snapshot()
            ledger.control("confirm-race-pause", state["version"], "pause")
        return original_confirm(*args, **kwargs)

    monkeypatch.setattr(ledger, "confirm", pause_before_first_commit)
    evidence = event(terms, "10.00", fee_parameters={"fee": "6.00"})
    receipt = c.confirm("bounded-confirm", order["order_id"], evidence)
    assert receipt["state"] == "FILLED"
    assert ledger.snapshot()["new_enabled"] is False
    assert c.confirm("bounded-confirm", order["order_id"], evidence) == receipt


def test_confirm_replan_is_bounded_under_repeated_control_conflicts(tmp_path, monkeypatch):
    ledger, clock, terms = setup(tmp_path, profile_lease=_lease_support.current())
    c = PaperCoordinator(ledger, tmp_path / "jobs.sqlite", profile_lease=ledger.profile_lease)
    order = submit(c, intent())
    clock.value = "2026-09-15T16:01:00+08:00"
    original_confirm = ledger.confirm
    calls = 0

    def change_version_before_every_attempt(*args, **kwargs):
        nonlocal calls
        calls += 1
        state = ledger.snapshot()
        action = "pause" if calls % 2 else "resume"
        ledger.control(f"confirm-conflict-{calls}", state["version"], action)
        return original_confirm(*args, **kwargs)

    monkeypatch.setattr(ledger, "confirm", change_version_before_every_attempt)
    with pytest.raises(LedgerError, match="CONFIRM_RETRY_EXHAUSTED"):
        c.confirm(
            "bounded-exhaustion",
            order["order_id"],
            event(terms, "10.00", fee_parameters={"fee": "6.00"}),
        )
    assert calls == 3
    assert ledger.snapshot()["orders"][order["order_id"]]["state"] == "ACCEPTED"


def test_confirm_recovers_exact_receipt_after_post_commit_exception(tmp_path, monkeypatch):
    ledger, clock, terms = setup(tmp_path, profile_lease=_lease_support.current())
    c = PaperCoordinator(ledger, tmp_path / "jobs.sqlite", profile_lease=ledger.profile_lease)
    order = submit(c, intent())
    clock.value = "2026-09-15T16:01:00+08:00"
    original_confirm = ledger.confirm
    lost = False

    def commit_then_lose(*args, **kwargs):
        nonlocal lost
        receipt = original_confirm(*args, **kwargs)
        if not lost:
            lost = True
            raise LedgerError("INJECTED_POST_COMMIT_FAILURE")
        return receipt

    monkeypatch.setattr(ledger, "confirm", commit_then_lose)
    evidence = event(terms, "10.00", fee_parameters={"fee": "6.00"})
    receipt = c.confirm("lost-confirm-receipt", order["order_id"], evidence)
    assert receipt["state"] == "FILLED"
    assert c.confirm("lost-confirm-receipt", order["order_id"], evidence) == receipt
    assert ledger.snapshot()["version"] == 3


def test_intent_reconciliation_cannot_create_a_missing_ledger_command(tmp_path, monkeypatch):
    ledger, _, _ = setup(tmp_path, profile_lease=_lease_support.current())
    c = PaperCoordinator(ledger, tmp_path / "jobs.sqlite", profile_lease=ledger.profile_lease)
    value = intent()
    original_accept = ledger.accept
    monkeypatch.setattr(ledger, "accept", lambda *_: (_ for _ in ()).throw(RuntimeError("before commit")))
    with pytest.raises(RuntimeError, match="before commit"):
        submit(c, value)
    monkeypatch.setattr(ledger, "accept", original_accept)

    with pytest.raises(LedgerError, match="INTENT_RECEIPT_NOT_FOUND"):
        c.reconcile_intent(
            value,
            target_date="2026-09-15",
            policy_id="finite@1",
            calendar_id="calendar@1",
        )
    assert ledger.snapshot()["orders"] == {}


@pytest.mark.parametrize("mutation", ["plan", "delete"])
def test_recovery_job_tampering_fails_closed(tmp_path, monkeypatch, mutation):
    from contextlib import closing
    import json
    import sqlite3
    ledger, clock, _ = setup(tmp_path, profile_lease=_lease_support.current())
    c = PaperCoordinator(ledger, tmp_path / "jobs.sqlite", profile_lease=ledger.profile_lease)
    accept = ledger.accept
    monkeypatch.setattr(ledger, "accept", lambda *_: (_ for _ in ()).throw(RuntimeError("crash")))
    with pytest.raises(RuntimeError): submit(c, intent())
    monkeypatch.setattr(ledger, "accept", accept)
    with closing(sqlite3.connect(c.jobs_path)) as db:
        if mutation == "plan":
            plan = json.loads(db.execute("SELECT plan FROM jobs").fetchone()[0])
            plan["terms"]["limit_price"] = "10.00"
            db.execute("UPDATE jobs SET plan=?", (json.dumps(plan),))
        else:
            db.execute("DELETE FROM jobs")
        db.commit()
    with pytest.raises(LedgerError, match="INTEGRITY"):
        submit(c, intent())
    assert not ledger.snapshot()["orders"]
