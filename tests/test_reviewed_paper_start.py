"""Reviewed Start ingress and stale proof checks on owned, synthetic profiles."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
from threading import Event

import pytest

from aq_next.paper_account_assembly import RECEIPT_NAME
from aq_next.paper_account_config import FILE_NAME as CONFIG_FILE, _body_digest
from aq_next.paper_bootstrap import (
    BootstrapApplication, BootstrapApplicationError, bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.paper_scheduler import PaperScheduler
from aq_next.paper_session import PaperSessionStore
from aq_next.persistence.profile_lease import ProfileLease
from test_paper_open_assembled import _config_payload
from test_paper_start_application import _assembled_profile, _deferred_resources, _ready_resource_factory
from test_personal_team_run import original_personal_case


def _key(identity, nonce="01" * 16):
    digest = sha256(json.dumps(identity, sort_keys=True, separators=(",", ":")).encode("ascii")).hexdigest()
    return f"terminal:start:reviewed:{digest}:{nonce}"


def _payload(identity, *, key=None):
    return {"reviewed_identity": identity, "command_key": key or _key(identity)}


def _core_bytes(profile):
    names = ("paper.sqlite3", "jobs.sqlite3", CONFIG_FILE, RECEIPT_NAME,
             PaperSessionStore.FILE_NAME, PaperScheduler.FILE_NAME, PaperScheduler.ANCHOR_FILE_NAME)
    return {name: (profile / name).read_bytes() for name in names}


@pytest.fixture
def assembled(tmp_path):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    resource_calls = []

    def fail_resources(*args, **kwargs):
        resource_calls.append(True)
        pytest.fail("preflight must not open or build any Paper owner")

    boot = create_bootstrap_application(profile, lease, resource_factory=fail_resources)
    try:
        yield profile, boot, bootstrap_workbench_for(boot), resource_calls
    finally:
        boot.close()
        lease.close()


def test_workbench_review_is_the_original_identity_only_after_verified_assembly(tmp_path):
    profile = tmp_path / "unopened"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    app = create_bootstrap_application(profile, lease)
    workbench = bootstrap_workbench_for(app)
    try:
        assert "paper_start_review" not in workbench.status()
        app.initialize_account(command_key="review-init", initial_cash="90000.00")
        assert "paper_start_review" not in workbench.status()
        app.configure_account(command_key="review-config", configuration=_config_payload())
        assert "paper_start_review" not in workbench.status()
        app.assemble_account(command_key="review-assemble")
        state = workbench.status()
        proof = state["paper_start_review"]
        assert proof == app.read_current_account_identity()
        assert set(proof) == {"schema", "account_id", "profile_binding_sha256", "configuration_digest", "assembly_digest"}
        assert proof["account_id"] == state["account_setup"]["account"]["account_id"]
        assert proof["configuration_digest"] == state["account_configuration"]["configuration"]["digest"]
        assert proof["assembly_digest"] == state["account_assembly"]["assembly"]["digest"]
        assert str(profile) not in json.dumps(proof)
        assert state["application"]["status"] == "NOT_READY"
        assert state["runtime"] is state["scheduler"] is None
        assert app.paper_application is None
    finally:
        app.close()
        lease.close()


def test_workbench_omits_review_when_owned_file_changes_while_reading(assembled, monkeypatch):
    profile, app, workbench, calls = assembled
    original = BootstrapApplication.account_configuration
    changed = False

    def read_with_file_change(self):
        nonlocal changed
        value = original(self)
        if self is app and not changed:
            changed = True
            # The original parser still verifies these exact JSON facts, but
            # a before/after file generation no longer proves one snapshot.
            with (profile / CONFIG_FILE).open("ab") as target:
                target.write(b"\n")
        return value

    monkeypatch.setattr(BootstrapApplication, "account_configuration", read_with_file_change)
    state = workbench.status()
    assert changed
    assert state["account_configuration"]["status"] == "CONFIGURED"
    assert state["account_assembly"]["status"] == "ASSEMBLED"
    assert "paper_start_review" not in state
    assert workbench.status()["paper_start_review"] == app.read_current_account_identity()
    assert not calls


def test_valid_old_same_profile_review_rejected_before_open_after_real_reassembly(assembled):
    profile, app, workbench, calls = assembled
    old = workbench.status()["paper_start_review"]
    stale_request = _payload(old)
    # A controlled substitute for saving a new compatible version: only
    # change a non-policy field on this disposable legacy fixture. Require
    # the *real* original parser and reassembly owner to validate the result.
    body = app.account_configuration()["configuration"]
    body.update(model_name="new-controlled-model", command_key="review-successor-config")
    body["digest"] = _body_digest(body)
    (profile / CONFIG_FILE).write_text(json.dumps(body, ensure_ascii=True), encoding="utf-8")
    assert app.account_configuration()["configuration"] == body
    new_assembly = app.reassemble_account(command_key="review-successor-assemble")
    new = workbench.status()["paper_start_review"]
    assert new == app.read_current_account_identity()
    assert new["account_id"] == old["account_id"]
    assert new["profile_binding_sha256"] == old["profile_binding_sha256"]
    assert new["configuration_digest"] == body["digest"] != old["configuration_digest"]
    assert new["assembly_digest"] == new_assembly["digest"] != old["assembly_digest"]
    before = _core_bytes(profile)
    result = workbench.execute("start_paper_application", stale_request)
    assert (result["status"], result["reasons"]) == ("NOT_READY", ["PAPER_START_REVIEW_STALE"])
    assert set(result["steps"]) == {"review"}
    assert "open_host" not in result
    assert app.paper_application is None and not calls
    assert _core_bytes(profile) == before


def test_identity_key_binding_and_missing_app_guard_fail_closed(assembled, monkeypatch):
    profile, app, workbench, calls = assembled
    identity = workbench.status()["paper_start_review"]
    payload = _payload(identity)
    before = _core_bytes(profile)
    for malformed, code in (
        ({**payload, "active_only": False}, "PAPER_APPLICATION_REQUEST_INVALID"),
        ({**payload, "reviewed_identity": None}, "PAPER_START_REVIEW_REQUEST_INVALID"),
        ({**payload, "reviewed_identity": {**identity, "execution_authority": True}}, "PAPER_START_REVIEW_REQUEST_INVALID"),
        ({**payload, "reviewed_identity": {**identity, "assembly_digest": "b" * 64}}, "PAPER_START_REVIEW_KEY_MISMATCH"),
        ({"command_key": payload["command_key"]}, "PAPER_START_REVIEW_REQUEST_INVALID"),
    ):
        with pytest.raises(BootstrapApplicationError) as error:
            workbench.execute("start_paper_application", malformed)
        assert error.value.code == code

    monkeypatch.setattr(BootstrapApplication, "_reviewed_start_control_supported", staticmethod(lambda: False))
    first = workbench.execute("start_paper_application", payload)
    second = workbench.execute("start_paper_application", payload)
    assert first == second
    assert (first["status"], first["reasons"]) == ("NOT_READY", ["PAPER_START_REVIEW_CONTROL_UNAVAILABLE"])
    assert set(first["steps"]) == {"review"}
    assert "open_host" not in first
    assert app.paper_application is None and not calls
    assert _core_bytes(profile) == before


def test_loopback_status_and_review_ingress_return_same_bound_tuple(assembled, monkeypatch):
    from test_paper_user_uat import _DRIVER

    _, app, _, calls = assembled
    monkeypatch.setattr(BootstrapApplication, "_reviewed_start_control_supported", staticmethod(lambda: False))
    http = _DRIVER.ProductHttp(app)
    try:
        http.initialize()
        status = http.get("/api/workbench")
        identity = status["paper_start_review"]
        assert identity == app.read_current_account_identity()
        result = http.post("start_paper_application", _payload(identity))
        assert result["reasons"] == ["PAPER_START_REVIEW_CONTROL_UNAVAILABLE"]
        assert not calls and app.paper_application is None
    finally:
        http.close()


@pytest.mark.parametrize("interruption", ["owned_config_file", "PAUSE", "STOP"])
def test_reviewed_bootstrap_refuses_resume_after_late_change_or_intervention(tmp_path, monkeypatch, interruption):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    entered, release = Event(), Event()
    probe_calls = []

    def factory(profile_dir, configuration, *, profile_lease):
        def probe():
            probe_calls.append(True)
            return "USER_CONFIGURED_MODEL"
        return _deferred_resources(profile_dir, configuration, probe, profile_lease=profile_lease,
                                   entered=entered, release=release)

    # Exercise the Bootstrap checkpoints independently of the App patch. Do
    # not fake success or allow any reviewed Resume to reach an unfenced App.
    monkeypatch.setattr(BootstrapApplication, "_reviewed_start_control_supported", staticmethod(lambda: True))
    original_control = BootstrapApplication.control_paper_application

    def observe_control(self, *, command_key, action, **options):
        if action == "RESUME":
            pytest.fail("this stale attempt must be stopped before handing off to App control")
        return original_control(self, command_key=command_key, action=action, **options)

    monkeypatch.setattr(BootstrapApplication, "control_paper_application", observe_control)
    app = create_bootstrap_application(profile, lease, resource_factory=factory)
    try:
        workbench = bootstrap_workbench_for(app)
        identity = workbench.status()["paper_start_review"]
        payload = _payload(identity)
        with ThreadPoolExecutor(max_workers=2) as pool:
            start = pool.submit(workbench.execute, "start_paper_application", payload)
            try:
                assert entered.wait(5), "controlled model Probe was not reached"
                assert app.paper_application is not None
                if interruption == "owned_config_file":
                    with (profile / CONFIG_FILE).open("ab") as target:
                        target.write(b"\n")
                    expected = "PAPER_START_REVIEW_STALE"
                else:
                    action = pool.submit(app.control_paper_application, command_key="during-probe-operator",
                                         action=interruption)
                    assert action.result(timeout=4)["scheduler"]["plan_state"] == (
                        "PAUSED" if interruption == "PAUSE" else "STOPPED"
                    )
                    expected = "PAPER_OPERATOR_INTERVENTION_PENDING"
                assert not start.done(), "operator action must complete without waiting for the probe"
            finally:
                release.set()
            result = start.result(timeout=5)
        assert probe_calls == [True]
        assert result["status"] == "NOT_READY" and result["reasons"] == [expected]
        assert "resume" not in result["steps"]
        assert app.paper_application._spec.model_ready is False, "old probe not published to the App"
        ledger = app.paper_application._runtime._ledger
        scheduler = app.paper_application._scheduler
        resume_key = payload["command_key"] + ":resume"
        assert ledger.command_receipt(resume_key).get("status") != "COMMITTED"
        assert scheduler.control_receipt(resume_key, "ACTIVATE") is None
        assert ledger.snapshot()["new_enabled"] is False
    finally:
        release.set()
        app.close()
        lease.close()


def test_reviewed_legacy_start_commits_once_and_replay_cannot_undo_pause(tmp_path):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease, resource_factory=_ready_resource_factory())
    try:
        workbench = bootstrap_workbench_for(bootstrap)
        proof = workbench.status()["paper_start_review"]
        assert bootstrap.paper_application is None
        payload = _payload(proof)
        key = payload["command_key"] + ":resume"
        result = workbench.execute("start_paper_application", payload)
        assert result["status"] == "STARTED", result
        assert result["steps"]["review"] == {"status": "VERIFIED"}
        app = bootstrap.paper_application
        ledger, scheduler = app._runtime._ledger, app._scheduler
        receipt = ledger.command_receipt(key)
        activation = scheduler.control_receipt(key, "ACTIVATE")
        assert receipt["status"] == "COMMITTED"
        assert activation["plan_state"] == "ACTIVE"
        assert scheduler.status()["plan_state"] == "ACTIVE"
        assert ledger.snapshot()["new_enabled"] is True
        assert workbench.status()["paper_start_review"] == proof

        current = ledger.snapshot()
        repeat = workbench.execute("start_paper_application", payload)
        assert repeat["steps"]["resume"] == {"status": "ALREADY_ACTIVE"}
        assert ledger.snapshot() == current and ledger.command_receipt(key) == receipt
        assert scheduler.control_receipt(key, "ACTIVATE") == activation

        bootstrap.control_paper_application(command_key="operator-pauses-reviewed-start", action="PAUSE")
        paused = ledger.snapshot()
        workbench.execute("start_paper_application", payload)
        assert ledger.snapshot() == paused and paused["new_enabled"] is False
        assert scheduler.status()["plan_state"] == "PAUSED"
        replayed_receipt = ledger.command_receipt(key)
        # command_receipt adds the *current* observed ledger_version to the
        # historical receipt; the stored request and result remain identical.
        assert replayed_receipt["ledger_version"] == paused["version"]
        assert {k: v for k, v in replayed_receipt.items() if k != "ledger_version"} == {
            k: v for k, v in receipt.items() if k != "ledger_version"
        }
        assert scheduler.control_receipt(key, "ACTIVATE") == activation
    finally:
        bootstrap.close()
        lease.close()


@pytest.fixture
def reviewed_personal_case(tmp_path, monkeypatch):
    """Keep real CONFIG/7 gates; supply only local fixture crypto/clock input."""
    import socket
    from types import SimpleNamespace

    from aq_next import paper_runtime_resources
    from aq_next.providers import secret_store

    attempts = []
    envelopes = {}

    def opaque_test_envelope(raw, *, decrypt):
        if decrypt:
            assert raw in envelopes, "reject data not issued inside this fixture"
            return envelopes[raw]
        token = b"REVIEWED-PAPER-TEST:" + sha256(raw).digest()
        envelopes[token] = raw
        return token

    def no_transport(*args, **kwargs):
        attempts.append(True)
        raise AssertionError("controlled reviewed Start cannot perform transport")

    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(tmp_path / "isolated-user-data"))
    monkeypatch.setattr(secret_store, "_crypt", opaque_test_envelope)
    # The imported fixture supplies deterministic samples to the original
    # WindowsNtpClock. Only the resource module's platform query is substituted.
    monkeypatch.setattr(paper_runtime_resources, "os", SimpleNamespace(name="nt"))
    monkeypatch.setattr(socket, "create_connection", no_transport)
    monkeypatch.setattr(socket, "getaddrinfo", no_transport)
    for method in ("connect", "connect_ex", "sendto"):
        monkeypatch.setattr(socket.socket, method, no_transport)
    yield from original_personal_case.__wrapped__(tmp_path, monkeypatch)
    assert not attempts


def test_reviewed_personal_start_keeps_original_per_task_gate_and_exact_replay(reviewed_personal_case):
    case = reviewed_personal_case
    bootstrap, app = case.bootstrap, case.app
    app.control("operator-pause-before-personal-reviewed", "PAUSE")
    workbench = bootstrap_workbench_for(bootstrap)
    proof = workbench.status()["paper_start_review"]
    payload = _payload(proof)
    key = payload["command_key"] + ":resume"
    before = app._runtime._ledger.snapshot()
    assert before["new_enabled"] is False
    result = workbench.execute("start_paper_application", payload)
    assert result["status"] == "STARTED", result
    assert result["execution_mode"] == "PER_TASK_VALIDATION" and result["runtime_readiness"] == "NOT_READY"
    assert app._runtime_qualified_capability is None
    assert app.status()["status"] == "NOT_READY"
    resumed = app._runtime._ledger.snapshot()
    assert resumed["new_enabled"] is True
    assert resumed["orders"] == before["orders"] and resumed["lots"] == before["lots"]
    assert app._runtime._ledger.command_receipt(key)["status"] == "COMMITTED"
    assert app._scheduler.control_receipt(key, "ACTIVATE")["plan_state"] == "ACTIVE"
    assert workbench.status()["paper_start_review"] == proof
    app.control("operator-pause-after-personal-reviewed", "PAUSE")
    paused = app._runtime._ledger.snapshot()
    workbench.execute("start_paper_application", payload)
    assert app._runtime._ledger.snapshot() == paused and paused["new_enabled"] is False
    assert app._scheduler.status()["plan_state"] == "PAUSED"


@pytest.mark.parametrize("boundary", ["ledger", "scheduler"])
@pytest.mark.parametrize("mode", ["legacy", "personal"])
def test_review_is_rechecked_inside_each_original_commit_boundary(tmp_path, monkeypatch, request, mode, boundary):
    own_legacy = mode == "legacy"
    if own_legacy:
        profile = _assembled_profile(tmp_path)
        lease = ProfileLease.acquire(profile)
        bootstrap = create_bootstrap_application(profile, lease, resource_factory=_ready_resource_factory())
        request.addfinalizer(lease.close)
        request.addfinalizer(bootstrap.close)
        bootstrap.open_paper_application(command_key="reviewed-fence-setup-open")
        bootstrap.bind_execution_policy(command_key="reviewed-fence-setup-bind")
    else:
        case = request.getfixturevalue("reviewed_personal_case")
        bootstrap = case.bootstrap
        profile = case.lease.profile_root
    app = bootstrap.paper_application
    app.control("reviewed-fence-setup-pause", "PAUSE")
    workbench = bootstrap_workbench_for(bootstrap)
    payload = _payload(workbench.status()["paper_start_review"])
    key = payload["command_key"] + ":resume"
    ledger, scheduler = app._runtime._ledger, app._scheduler
    paused = ledger.snapshot()
    assert paused["new_enabled"] is False
    injections = []

    def drift():
        # Deliberately outside product writer locks, in a synthetic profile:
        # owner parser would still accept the JSON, but the file generation
        # checked before this transaction is no longer the one presented.
        if not injections:
            with (profile / CONFIG_FILE).open("ab") as target:
                target.write(b"\n")
            injections.append(True)

    if boundary == "ledger":
        original_fault = ledger.fault

        def before_ledger_commit(stage):
            original_fault(stage)
            if stage == "before_commit":
                drift()

        monkeypatch.setattr(ledger, "fault", before_ledger_commit)
    else:
        original_append = PaperScheduler._append_event

        def append_with_drift(self, kind, state, **options):
            command = options.get("command")
            if self is scheduler and kind == "CONTROLLED" and command.get("key") == key:
                assert command["request"] == {"action": "ACTIVATE"}
                original_guard = options.get("commit_guard")
                assert callable(original_guard)

                def before_schedule_commit():
                    drift()
                    original_guard()

                options["commit_guard"] = before_schedule_commit
            return original_append(self, kind, state, **options)

        monkeypatch.setattr(PaperScheduler, "_append_event", append_with_drift)

    result = workbench.execute("start_paper_application", payload)
    assert injections == [True]
    assert result["status"] == "NOT_READY" and result["reasons"] == ["PAPER_START_REVIEW_STALE"]
    assert result["steps"]["resume"] == {"status": "FAILED", "error": "PAPER_START_REVIEW_STALE"}
    assert scheduler.control_receipt(key, "ACTIVATE") is None
    assert scheduler.status()["plan_state"] == "PAUSED"
    if boundary == "ledger":
        assert ledger.command_receipt(key).get("status") != "COMMITTED"
        assert ledger.snapshot() == paused
    else:
        # Two existing stores, not an imaginary atomic cross-store rollback:
        # a deliberately late out-of-band change cannot erase the earlier
        # committed ledger receipt; the scheduler must still stay inactive.
        assert ledger.command_receipt(key)["status"] == "COMMITTED"
        assert ledger.snapshot()["orders"] == paused["orders"]
        assert ledger.snapshot()["lots"] == paused["lots"]
