import json
import logging
import sys
from threading import Event, Thread

import pytest

import aq_next.paper_bootstrap as paper_bootstrap
from aq_next.paper_bootstrap import (
    BootstrapApplicationError,
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.persistence.profile_lease import ProfileLease


def _pending_marker():
    return {
        "schema_id": "AQN-PROFILE-RESTORE-PENDING/1",
        "state": "RESTORE_PENDING",
        "runtime_state": "STOPPED",
        "activation_authorized": False,
        "source_manifest_sha256": "a" * 64,
    }


@pytest.mark.parametrize(
    ("marker", "expected_marker_state", "expected_error"),
    [
        (_pending_marker(), "PENDING", "PROFILE_RESTORE_PENDING"),
        ({}, "INVALID", "PROFILE_RESTORE_MARKER_INVALID"),
    ],
)
def test_bootstrap_pending_restore_is_read_only_and_blocks_start(
    tmp_path, marker, expected_marker_state, expected_error, monkeypatch
):
    profile_root = tmp_path / "restored-profile"
    profile_root.mkdir()
    (profile_root / "restore_pending.json").write_text(
        json.dumps(marker), encoding="utf-8"
    )

    with ProfileLease.acquire(profile_root) as lease:
        application = create_bootstrap_application(profile_root, lease)
        status = bootstrap_workbench_for(application).status()

        assert status["stage"] == expected_error
        assert status["user_paper_uat"] == "NOT_READY"
        assert status["profile_restore"] == {
            "marker_status": expected_marker_state,
            "execution_blocked": True,
            "activation_authorized": False,
        }
        assert status["runtime"] is None
        assert status["application"] is None
        assert status["scheduler"] is None
        assert status["broker_enabled"] is False
        assert status["live_enabled"] is False

        with pytest.raises(BootstrapApplicationError) as raised:
            application.start_paper_application(command_key="restore-stage-test")
        assert raised.value.code == expected_error
        # The pending marker is checked before Start enters its durable Lease
        # operation, so a new Start cannot become part of a cut already draining.
        assert lease._active_operations == {}

        marker_before = (profile_root / "restore_pending.json").read_bytes()
        with pytest.raises(BootstrapApplicationError) as raised:
            application.initialize_account(
                command_key="restore-stage-must-not-initialize",
                initial_cash="125000.00",
            )
        assert raised.value.code == expected_error

        def forbidden_mutation(*_args, **_kwargs):
            raise AssertionError("pending restore reached an account mutation helper")

        monkeypatch.setattr(paper_bootstrap, "_validate_account_core", forbidden_mutation)
        monkeypatch.setattr(paper_bootstrap, "assemble_account_siblings", forbidden_mutation)
        monkeypatch.setattr(paper_bootstrap, "repair_configuration_from_ledger", forbidden_mutation)
        monkeypatch.setattr(paper_bootstrap, "reassemble_account_siblings", forbidden_mutation)
        for action in (
            lambda: application.initialize_account(
                command_key="restore-stage-must-not-initialize-again",
                initial_cash="125000.00",
            ),
            lambda: application.assemble_account(command_key="restore-stage-must-not-assemble"),
            lambda: application.repair_account_configuration(
                command_key="restore-stage-must-not-repair"
            ),
            lambda: application.reassemble_account(
                command_key="restore-stage-must-not-reassemble"
            ),
        ):
            with pytest.raises(BootstrapApplicationError) as raised:
                action()
            assert raised.value.code == expected_error

        assert (profile_root / "restore_pending.json").read_bytes() == marker_before
        assert not (profile_root / "paper.sqlite3").exists()
        assert not (profile_root / "paper-profile.json").exists()
        assert not (profile_root / "paper-session.json").exists()
        assert not (profile_root / "paper-jobs.json").exists()


def test_v3_bootstrap_grant_lookup_fails_closed_when_authority_module_is_absent(
    tmp_path, monkeypatch,
):
    monkeypatch.setitem(sys.modules, "aq_next.persistence.profile_cut_authority", None)
    profile_root = tmp_path / "restored-profile"
    profile_root.mkdir()
    marker = {
        "schema_id": "AQN-PROFILE-RESTORE-PENDING/3",
        "state": "RESTORE_PENDING",
        "runtime_state": "STOPPED",
        "activation_authorized": False,
        "restore_grant_id": "00000000-0000-4000-8000-000000000001",
        "source_manifest_sha256": "a" * 64,
        "source_profile_manifest_sha256": "b" * 64,
        "restored_profile_manifest_sha256": "c" * 64,
        "source_profile_binding": "d" * 64,
        "target_profile_binding": "e" * 64,
        "profile_id": "controlled-profile",
        "account_id": "controlled-account",
    }
    (profile_root / "restore_pending.json").write_bytes(
        json.dumps(
            marker,
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8") + b"\n"
    )
    monkeypatch.setattr(
        paper_bootstrap, "_profile_restore_marker_status", lambda _root: "PENDING",
    )

    with ProfileLease.acquire(profile_root) as lease:
        application = create_bootstrap_application(profile_root, lease)
        try:
            with pytest.raises(BootstrapApplicationError) as raised:
                application.load_restore_target_grant(
                    profile_cut_authority=object(),
                    bundle_dir=tmp_path / "source-bundle",
                )
            assert raised.value.code == "PROFILE_CUT_AUTHORITY_UNAVAILABLE"
            assert not (profile_root / "paper.sqlite3").exists()
            assert json.loads(
                (profile_root / "restore_pending.json").read_text(encoding="utf-8")
            ) == marker
        finally:
            application.close()


def test_v3_bootstrap_restore_entrypoints_require_and_forward_bundle_dir():
    import ast
    import inspect

    from aq_next.paper_bootstrap import BootstrapApplication

    method_names = (
        "_load_restore_target_grant_from_pending",
        "load_restore_target_grant",
        "revalidate_profile_restore_target",
        "record_profile_restore_adoption",
    )
    methods = {name: getattr(BootstrapApplication, name) for name in method_names}
    for method in methods.values():
        parameter = inspect.signature(method).parameters["bundle_dir"]
        assert parameter.kind is inspect.Parameter.KEYWORD_ONLY
        assert parameter.default is inspect.Parameter.empty

    tree = ast.parse(inspect.getsource(BootstrapApplication))
    nodes = {
        node.name: node
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name in method_names
    }
    assert set(nodes) == set(method_names)

    def calls_with_bundle(method_name, call_names):
        found = []
        for node in ast.walk(nodes[method_name]):
            if not isinstance(node, ast.Call):
                continue
            call_name = (
                node.func.id if isinstance(node.func, ast.Name)
                else node.func.attr if isinstance(node.func, ast.Attribute)
                else None
            )
            if call_name in call_names:
                found.append(
                    any(
                        keyword.arg == "bundle_dir"
                        and isinstance(keyword.value, ast.Name)
                        and keyword.value.id == "bundle_dir"
                        for keyword in node.keywords
                    )
                )
        return found

    assert calls_with_bundle(
        "_load_restore_target_grant_from_pending", {"loader"},
    ) == [True]
    assert calls_with_bundle(
        "load_restore_target_grant", {"_load_restore_target_grant_from_pending"},
    ) == [True]
    assert calls_with_bundle(
        "revalidate_profile_restore_target",
        {"_load_restore_target_grant_from_pending", "revalidate_restore_target"},
    ) == [True, True]
    assert calls_with_bundle(
        "record_profile_restore_adoption",
        {
            "_load_restore_target_grant_from_pending",
            "revalidate_restore_target",
            "record_restore_adoption",
        },
    ) == [True, True, True]


    def call_name(node):
        if not isinstance(node, ast.Call):
            return None
        if isinstance(node.func, ast.Name):
            return node.func.id
        if isinstance(node.func, ast.Attribute):
            return node.func.attr
        return None

    def context_names_lock(node, lock_name):
        if not isinstance(node, (ast.With, ast.AsyncWith)):
            return False
        for item in node.items:
            expr = item.context_expr
            if (
                isinstance(expr, ast.Attribute)
                and isinstance(expr.value, ast.Name)
                and expr.value.id == "self"
                and expr.attr == lock_name
            ):
                return True
        return False

    for method_name in method_names[1:]:
        method = nodes[method_name]
        calls = [node for node in ast.walk(method) if isinstance(node, ast.Call)]
        # Authority owns the target snapshot barrier. Bootstrap may validate
        # its owner briefly, but must not hold a Lease scope or its state lock
        # across any Authority call.
        assert not any(
            isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Attribute)
            and isinstance(node.func.value.value, ast.Name)
            and node.func.value.value.id == "self"
            and node.func.value.attr == "_profile_lease"
            and node.func.attr in {"operation", "commit_operation", "sqlite_connection_scope"}
            for node in calls
        )
        assert sum(call_name(node) == "_assert_profile" for node in calls) >= 2
        assert sum(call_name(node) == "_require_open" for node in calls) >= 2
        authority_calls = [
            node for node in calls
            if call_name(node) in {
                "_load_restore_target_grant_from_pending",
                "loader",
                "load_profile_cut",
                "revalidate_restore_target",
                "record_restore_adoption",
            }
        ]
        assert authority_calls
        for authority_call in authority_calls:
            assert not any(
                context_names_lock(container, "_lock")
                and authority_call in ast.walk(container)
                for container in ast.walk(method)
            )

    start_method = next(
        node for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name == "start_paper_application"
    )
    start_body = list(start_method.body)
    if (
        start_body
        and isinstance(start_body[0], ast.Expr)
        and isinstance(start_body[0].value, ast.Constant)
        and isinstance(start_body[0].value.value, str)
    ):
        start_body.pop(0)
    assert start_body
    assert call_name(start_body[0].value) == "_require_restore_clear"


@pytest.mark.parametrize(
    ("method_name", "assembly_helper"),
    [
        ("assemble_account", "assemble_account_siblings"),
        ("reassemble_account", "reassemble_account_siblings"),
    ],
)
def test_normal_bootstrap_assembly_calls_c16_publisher_without_changing_result(
    tmp_path, monkeypatch, method_name, assembly_helper,
):
    from aq_next import paper_profile

    profile_root = tmp_path / "profile"
    profile_root.mkdir()
    assembly_result = {"status": "ASSEMBLED", "assembly_id": "assembly-1"}
    published = []

    monkeypatch.setattr(
        paper_bootstrap, assembly_helper,
        lambda _profile, _lease, *, command_key: assembly_result,
    )
    monkeypatch.setattr(
        paper_bootstrap, "inspect_account_configuration",
        lambda _profile: {
            "status": "CONFIGURED",
            "configuration": {
                "schema": "AQN-PAPER-ACCOUNT-CONFIG/6",
                "status": "CONFIGURED",
            },
        },
    )
    monkeypatch.setattr(
        paper_profile, "publish_c16_paper_profile_manifest",
        lambda lease: published.append(lease) or type(
            "Publication", (), {"outcome": "PUBLISHED"},
        )(),
    )

    with ProfileLease.acquire(profile_root) as lease:
        application = create_bootstrap_application(profile_root, lease)
        try:
            result = getattr(application, method_name)(command_key="assemble-c16")
            assert result is assembly_result
            assert published == [lease]
        finally:
            application.close()


def test_optional_c16_publication_failure_does_not_fail_successful_assembly(
    tmp_path, monkeypatch, caplog,
):
    from aq_next import paper_profile

    profile_root = tmp_path / "profile"
    profile_root.mkdir()
    assembly_result = {"status": "ASSEMBLED", "assembly_id": "assembly-2"}

    monkeypatch.setattr(
        paper_bootstrap, "assemble_account_siblings",
        lambda _profile, _lease, *, command_key: assembly_result,
    )
    monkeypatch.setattr(
        paper_bootstrap, "inspect_account_configuration",
        lambda _profile: {
            "status": "CONFIGURED",
            "configuration": {
                "schema": "AQN-PAPER-ACCOUNT-CONFIG/3",
                "status": "CONFIGURED",
            },
        },
    )

    def fail_publication(_lease):
        raise paper_profile.PaperProfileError("PAPER_PROFILE_PUBLICATION_TEST_FAILURE")

    monkeypatch.setattr(
        paper_profile, "publish_c16_paper_profile_manifest", fail_publication,
    )
    with ProfileLease.acquire(profile_root) as lease:
        application = create_bootstrap_application(profile_root, lease)
        try:
            with caplog.at_level(logging.WARNING, logger=paper_bootstrap.__name__):
                result = application.assemble_account(command_key="assemble-c16-failure")
            assert result is assembly_result
            assert "PAPER_PROFILE_PUBLICATION_TEST_FAILURE" in caplog.text
            assert "successful assembly" in caplog.text
        finally:
            application.close()


def test_normal_reassembly_leaves_existing_profile_manifest_alone(
    tmp_path, monkeypatch,
):
    from aq_next import paper_profile

    profile_root = tmp_path / "profile"
    profile_root.mkdir()
    manifest_path = profile_root / paper_profile.FILE_NAME
    stale_manifest = b'{"schema":"AQN-PAPER-PROFILE/1","profile_binding":"stale"}\n'
    manifest_path.write_bytes(stale_manifest)
    assembly_result = {"status": "ASSEMBLED", "assembly_id": "assembly-existing"}

    monkeypatch.setattr(
        paper_bootstrap, "reassemble_account_siblings",
        lambda _profile, _lease, *, command_key: assembly_result,
    )
    monkeypatch.setattr(
        paper_bootstrap, "inspect_account_configuration",
        lambda _profile: {
            "status": "CONFIGURED",
            "configuration": {
                "schema": "AQN-PAPER-ACCOUNT-CONFIG/6",
                "status": "CONFIGURED",
            },
        },
    )

    def forbidden_publication(_lease):
        raise AssertionError("ordinary reassembly must not revalidate an existing manifest")

    monkeypatch.setattr(
        paper_profile, "publish_c16_paper_profile_manifest", forbidden_publication,
    )
    with ProfileLease.acquire(profile_root) as lease:
        application = create_bootstrap_application(profile_root, lease)
        try:
            result = application.reassemble_account(command_key="reassemble-existing")
            assert result is assembly_result
            assert manifest_path.read_bytes() == stale_manifest
        finally:
            application.close()


def test_v8_capture_pipeline_rejects_stale_profile_binding_manifest(tmp_path):
    import aq_next.persistence.profile_backup as profile_backup

    profile_root = tmp_path / "profile"
    profile_root.mkdir()
    backup_parent = tmp_path / "backups"
    backup_parent.mkdir()
    stale_body = {
        "schema": "AQN-PAPER-PROFILE/1",
        "profile_id": "paper-default@1",
        "profile_binding": "3" * 64,
        "account_id": "paper-account@1",
        "initial_cash": "100000.00",
        "strategy_version": "paper-strategy@1",
        "policy_id": "paper-policy@1",
        "policy_digest": "1" * 64,
        "calendar_digest": "2" * 64,
        "schedule": {
            "schema": "AQN-PAPER-SCHEDULE/1",
            "schedule_id": "paper-schedule@1",
            "version": 1,
            "calendar_id": "paper-calendar@1",
            "trading_days": ["2026-09-15", "2026-09-16"],
            "run_times": ["18:02:00"],
            "window_start": "18:00:00",
            "window_end": "19:00:00",
            "freeze_time": "19:00:00",
            "max_lateness_seconds": 60,
            "max_clock_uncertainty_seconds": 1,
            "timezone": "Asia/Shanghai",
        },
        "symbols": ["600519.SH", "000001.SZ"],
        "model_grant_id": "paper-model@1",
        "model_grant_version": 1,
        "model_account_id": "paper-model-account",
        "model_name": "pinned-model",
        "model_provider_id": "verified-local-provider",
        "data_binding_id": "market-data-binding@1",
        "clock_binding_id": "clock-binding@1",
    }
    stale_path = profile_root / "paper-profile.json"
    stale_path.write_text(
        json.dumps(stale_body, ensure_ascii=True, separators=(",", ":")),
        encoding="utf-8",
    )
    stale_bytes = stale_path.read_bytes()

    with ProfileLease.acquire(profile_root) as lease:
        with pytest.raises(profile_backup.ProfileBackupError) as raised:
            profile_backup._capture_profile_backup_pipeline(
                profile_lease=lease,
                destination_parent=backup_parent,
                timeout_seconds=1,
                manifest_schema=profile_backup.MANIFEST_SCHEMA_V8,
                profile_cut_authority=object(),
            )
        assert raised.value.code == "PROFILE_BACKUP_RESTORE_ATTEMPT_PROFILE_UNVERIFIED"
        assert stale_path.read_bytes() == stale_bytes
        assert list(backup_parent.iterdir()) == []


def test_c16_publisher_is_skipped_without_verified_configured_schema(
    tmp_path, monkeypatch,
):
    from aq_next import paper_profile

    profile_root = tmp_path / "profile"
    profile_root.mkdir()
    assembly_result = {"status": "ASSEMBLED", "assembly_id": "assembly-3"}
    published = []
    monkeypatch.setattr(
        paper_bootstrap, "assemble_account_siblings",
        lambda _profile, _lease, *, command_key: assembly_result,
    )
    monkeypatch.setattr(
        paper_bootstrap, "inspect_account_configuration",
        lambda _profile: {
            "status": "UNCONFIGURED",
            "configuration": None,
        },
    )
    monkeypatch.setattr(
        paper_profile, "publish_c16_paper_profile_manifest",
        lambda lease: published.append(lease),
    )

    with ProfileLease.acquire(profile_root) as lease:
        application = create_bootstrap_application(profile_root, lease)
        try:
            result = application.assemble_account(command_key="assemble-c16-unconfigured")
            assert result is assembly_result
            assert published == []
        finally:
            application.close()

def test_snapshot_barrier_drains_admitted_start_and_rejects_new_pending_start(
    tmp_path, monkeypatch,
):
    profile_root = tmp_path / "restored-profile"
    profile_root.mkdir()
    marker_path = profile_root / "restore_pending.json"
    marker_path.write_text(json.dumps(_pending_marker()), encoding="utf-8")
    barrier_waiting = Event()
    barrier_entered = Event()
    start_entered = Event()
    release_start = Event()
    start_finished = Event()
    barrier_finished = Event()
    worker_errors = []
    start_results = []

    with ProfileLease.acquire(profile_root) as lease:
        application = create_bootstrap_application(profile_root, lease)
        marker_path.unlink()
        original_wait = lease._operation_changed.wait

        def observe_barrier_wait(timeout=None):
            barrier_waiting.set()
            return original_wait(timeout)

        monkeypatch.setattr(lease._operation_changed, "wait", observe_barrier_wait)

        def hold_admitted_start(_application, command_key):
            assert command_key == "admitted-start"
            start_entered.set()
            if not release_start.wait(5):
                raise AssertionError("test did not release the admitted Start")
            return {"status": "CONTROLLED_START_RELEASED"}

        monkeypatch.setattr(
            paper_bootstrap.BootstrapApplication,
            "_start_active_paper_application",
            hold_admitted_start,
        )

        def admitted_start():
            try:
                start_results.append(
                    application.start_paper_application(
                        command_key="admitted-start", active_only=True,
                    )
                )
            except BaseException as exc:
                worker_errors.append(exc)
            finally:
                start_finished.set()

        def take_authority_cut():
            try:
                with lease.snapshot_barrier(timeout_seconds=5) as cut:
                    lease.assert_snapshot_cut(cut)
                    barrier_entered.set()
            except BaseException as exc:
                worker_errors.append(exc)
            finally:
                barrier_finished.set()

        operation_thread = Thread(target=admitted_start)
        barrier_thread = Thread(target=take_authority_cut)
        try:
            operation_thread.start()
            assert start_entered.wait(5), "admitted Start did not enter the real Lease"

            # This Start passed the pending-marker gate before the marker
            # appeared, so its existing Lease operation must drain.
            marker_path.write_text(json.dumps(_pending_marker()), encoding="utf-8")
            barrier_thread.start()

            # Raised from Condition.wait inside the real snapshot_barrier,
            # after it entered DRAINING with the Start operation active.
            assert barrier_waiting.wait(5), "snapshot barrier did not wait for the admitted Start"
            assert not barrier_entered.is_set()

            # A new Start during the cut must fail on the pending marker
            # before attempting another Lease operation.
            with pytest.raises(BootstrapApplicationError) as raised:
                application.start_paper_application(
                    command_key="concurrent-pending-start", active_only=True,
                )
            assert raised.value.code == "PROFILE_RESTORE_PENDING"
            with lease._operation_changed:
                assert lease._snapshot_state == lease._SNAPSHOT_DRAINING
                assert sum(lease._active_operations.values()) == 1

            release_start.set()
            assert start_finished.wait(5), "admitted Start did not finish"
            assert barrier_entered.wait(5), "snapshot barrier did not enter after Start drained"
            assert barrier_finished.wait(5), "snapshot barrier worker did not finish"
        finally:
            release_start.set()
            if operation_thread.ident is not None:
                operation_thread.join(timeout=5)
            if barrier_thread.ident is not None:
                barrier_thread.join(timeout=5)
            application.close()

        assert not operation_thread.is_alive()
        assert not barrier_thread.is_alive()
        assert worker_errors == []
        assert start_results == [{"status": "CONTROLLED_START_RELEASED"}]
