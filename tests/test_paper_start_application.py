"""One-click start: open -> bind -> resume on the same lease-bound account.

These tests reuse the existing C16 assembly fixture (``_assemble``) and the
bootstrap helpers from ``test_paper_bootstrap`` rather than building a parallel
harness.  A READY host is exercised with a resource factory that attests every
readiness gate; that is the only path the product accepts as READY, so no live
provider is needed.
"""
from __future__ import annotations

from datetime import datetime
from dataclasses import replace
from decimal import Decimal
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import threading
import time

import pytest

from aq_next.data.snapshots import SnapshotStore
from aq_next.paper_bootstrap import (
    BootstrapApplicationError,
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.paper_runtime_resources import (
    PaperRuntimeReadinessCapability,
    PaperRuntimeResourceError,
    PaperRuntimeResources,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetStore,
    BudgetedModelClient,
    EvidenceOrigin,
    ModelLocation,
    ModelServiceEvidence,
)
from aq_next.providers.openai_compatible import LLMProviderConfig


def _assembled_profile(tmp_path: Path) -> Path:
    from test_paper_open_assembled import _assemble

    profile = tmp_path / "profile"
    _assemble(profile)
    return profile


def _ready_resource_factory():
    """Return a factory attesting every readiness gate as ready.

    The booleans and the matching capability object are the only path the
    product accepts for a READY host, so a STARTED result can be exercised
    without a live provider.  The model opener is never reached during open.
    """
    from test_paper_application import _Clock

    def factory(profile_dir: Path, configuration, *, profile_lease):
        budget = BudgetStore(profile_dir / "model-budget.sqlite3", profile_lease=profile_lease)
        grant_id = str(configuration["model_grant_id"])
        budget.register_grant(
            BudgetGrant(
                grant_id,
                int(configuration["model_grant_version"]),
                str(configuration["model_account_id"]),
                BudgetKind.MODEL,
                "USD",
                Decimal("20"),
                Decimal("1"),
                20,
                128,
            )
        )
        client = BudgetedModelClient(
            store=budget,
            grant_id=grant_id,
            provider_config=LLMProviderConfig(
                "openai-compatible",
                "http://127.0.0.1:1/v1",
                str(configuration["model_name"]),
                "fixture-model",
                30,
                0,
            ),
            api_key="test-secret",
            evidence=ModelServiceEvidence(
                EvidenceOrigin.TEST_SERVER,
                ModelLocation.LOCAL,
                str(configuration["model_provider_id"]),
            ),
            request_worst_cost="1",
            max_output_tokens=128,
            timeout_seconds=2,
            opener=lambda *_a, **_k: (_ for _ in ()).throw(AssertionError("unused")),
        )
        clock = _Clock()
        capability = PaperRuntimeReadinessCapability(
            model_ready=True,
            data_ready=True,
            trusted_clock_ready=True,
            model_evidence="USER_CONFIGURED_MODEL",
            data_evidence="USER_CONFIGURED_DATA",
            clock_evidence="USER_CONFIGURED_CLOCK",
            paper_fill_ready=True,
            fill_evidence="USER_CONFIGURED_FILL",
        )
        return PaperRuntimeResources(
            snapshot_store=SnapshotStore(profile_dir / "imports", profile_lease=profile_lease),
            budget_client=client,
            ledger_clock=clock,
            research_clock=lambda: datetime.fromisoformat(clock.value),
            snapshot_resolver=lambda _task: None,
            model_ready=True,
            data_ready=True,
            paper_fill_ready=True,
            trusted_clock_ready=True,
            readiness_capability=capability,
        )

    return factory


def _reviewed_start_payload(identity, *, nonce="ab" * 16):
    digest = sha256(json.dumps(
        identity, sort_keys=True, separators=(",", ":"),
    ).encode("ascii")).hexdigest()
    return {
        "command_key": f"terminal:start:reviewed:{digest}:{nonce}",
        "reviewed_identity": identity,
    }


def test_one_click_reports_not_ready_and_never_resumes(tmp_path):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)

    def deferred_without_probe(profile_dir, configuration, *, profile_lease):
        resources = _ready_resource_factory()(profile_dir, configuration, profile_lease=profile_lease)
        resources.model_ready = False
        resources.readiness_capability = replace(
            resources.readiness_capability,
            model_ready=False,
            model_evidence="DEFERRED_LOCAL_PROCESS",
        )
        return resources

    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=deferred_without_probe
    )
    try:
        result = bootstrap.start_paper_application(command_key="one-click-not-ready")
        assert result["status"] == "NOT_READY"
        assert result["reasons"]
        assert result["broker_capability"] is False
        assert result["live_capability"] is False
        # The open and bind steps ran; the fail-closed gate stopped RESUME.
        assert set(result["steps"]) == {"open", "bind", "model_readiness"}
        assert result["steps"]["bind"] == {"status": "BOUND"}
        assert result["steps"]["model_readiness"] == {
            "status": "FAILED", "error": "PAPER_MODEL_READINESS_PROBE_UNAVAILABLE"
        }
        assert "resume" not in result["steps"]
        # The not-ready host is retained, and the result says so explicitly
        # instead of leaving the caller to infer it from a silent side effect.
        assert result["open_host"] == {
            "origin": "OPENED_NOW",
            "retained": True,
            "reason": "HOST_RETAINED_FOR_STATUS_INSPECTION",
        }
        # Retention is what makes this check possible: the operator confirms
        # from the live host that new commitments were never resumed.
        assert (
            bootstrap.paper_application.status()["runtime"]["ledger"]["new_enabled"]
            is False
        )
    finally:
        bootstrap.close()
        lease.close()


def test_maintenance_open_passes_disabled_scheduler_to_original_app_owner(
    monkeypatch, tmp_path,
):
    import aq_next.paper_application as paper_application_module

    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory(),
    )
    observed = {}

    class MaintenanceApp:
        def __init__(self, kwargs):
            self._auto_tick = kwargs["auto_tick"]
            self._scheduler_thread = None
            self._research_thread = None
            self._source_thread = None
            self._cursor = kwargs["resource_close_cursor"]

        def _bind_runtime_qualification_owner(self, _resources):
            pass

        def status(self):
            return {"scheduler_worker": {
                "enabled": self._auto_tick, "running": False,
            }}

        def close(self):
            self._cursor.close_all_compat()

    def fake_open(**kwargs):
        observed["auto_tick"] = kwargs["auto_tick"]
        observed["app"] = MaintenanceApp(kwargs)
        return observed["app"]

    monkeypatch.setattr(
        paper_application_module, "open_assembled_paper_application", fake_open,
    )
    try:
        opened = bootstrap.open_paper_application(
            command_key="technical-review-test", _maintenance_review=True,
        )
        assert opened["host_origin"] == "OPENED_NOW"
        assert opened["scheduler_worker"] == {"enabled": False, "running": False}
        assert observed["auto_tick"] is False
        assert observed["app"]._scheduler_thread is None
        with pytest.raises(BootstrapApplicationError, match="HOST_ALREADY_OPEN"):
            bootstrap.open_paper_application(
                command_key="technical-review-reused", _maintenance_review=True,
            )
    finally:
        bootstrap.close()
        lease.close()


def test_prepare_binds_paused_host_and_reviewed_start_is_the_only_activation(tmp_path):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory(),
    )
    workbench = bootstrap_workbench_for(bootstrap)
    try:
        opened = workbench.execute(
            "open_paper_application", {"command_key": "open-normal-route"},
        )
        assert opened["scheduler_worker"]["enabled"] is False
        assert opened["scheduler_worker"]["running"] is False
        assert opened["runtime"]["ledger"]["new_enabled"] is False
        prepared = workbench.execute(
            "prepare_paper_application", {"command_key": "prepare-normal-route"},
        )
        assert prepared["status"] == "PREPARED"
        assert prepared["steps"]["bind"]["status"] == "BOUND"
        assert prepared["steps"]["scheduler"] == {
            "status": "PAUSED", "workers_started": False,
        }
        state = bootstrap.paper_application.status()
        before_ledger = state["runtime"]["ledger"]
        assert before_ledger["new_enabled"] is False
        assert before_ledger["orders"] == {}
        assert state["scheduler"]["plan_state"] == "PAUSED"
        assert state["scheduler_worker"]["enabled"] is False
        assert state["scheduler_worker"]["running"] is False

        with pytest.raises(BootstrapApplicationError, match="PAPER_START_REQUIRED"):
            bootstrap.control_paper_application(
                command_key="generic-resume-is-not-start", action="RESUME",
            )
        still_paused = bootstrap.paper_application.status()
        assert still_paused["runtime"]["ledger"]["new_enabled"] is False
        assert still_paused["scheduler"]["plan_state"] == "PAUSED"
        assert still_paused["scheduler_worker"]["running"] is False

        identity = workbench.status()["paper_start_review"]
        start_payload = _reviewed_start_payload(identity)
        started = workbench.execute("start_paper_application", start_payload)
        assert started["status"] == "STARTED"
        assert started["steps"]["resume"] == {"status": "ACTIVE"}
        active = bootstrap.paper_application.status()
        assert active["runtime"]["ledger"]["new_enabled"] is True
        assert active["scheduler"]["plan_state"] == "ACTIVE"
        assert active["scheduler_worker"]["enabled"] is True
        assert active["scheduler_worker"]["running"] is True

        bootstrap.control_paper_application(
            command_key="pause-before-cached-start-replay", action="PAUSE",
        )
        paused = bootstrap.paper_application.status()
        paused_ledger_version = paused["runtime"]["ledger"]["version"]
        paused_scheduler_commands = dict(
            bootstrap.paper_application._scheduler._read_verified()["commands"]
        )
        prior_reviewed_receipt = bootstrap.paper_application._runtime._ledger.command_receipt(
            f"{start_payload['command_key']}:resume",
        )
        assert prior_reviewed_receipt.get("status") == "COMMITTED", prior_reviewed_receipt
        assert prior_reviewed_receipt.get("request", {}).get("payload") == {"action": "resume"}, prior_reviewed_receipt
        assert bootstrap.paper_application._runtime.read_ledger().get("new_enabled") is False
        assert bootstrap.paper_application._scheduler._read_verified()["state"].get("plan_state") == "PAUSED"
        _, paused_session_rows = bootstrap.paper_application._runtime._session_store.load()

        stale_replay = workbench.execute("start_paper_application", start_payload)
        assert stale_replay["status"] == "NOT_READY"
        assert stale_replay["steps"]["resume"]["status"] == "FAILED"
        after_start_scheduler_commands = bootstrap.paper_application._scheduler._read_verified()["commands"]
        assert after_start_scheduler_commands == paused_scheduler_commands, (
            f"stale reviewed Start wrote scheduler receipts: "
            f"{sorted(set(after_start_scheduler_commands) - set(paused_scheduler_commands))}"
        )
        _, after_start_session_rows = bootstrap.paper_application._runtime._session_store.load()
        assert after_start_session_rows == paused_session_rows
        after = bootstrap.paper_application.status()
        assert after["runtime"]["ledger"]["new_enabled"] is False
        assert after["runtime"]["ledger"]["version"] == paused_ledger_version
        assert after["runtime"]["ledger"]["orders"] == before_ledger["orders"]
        assert after["scheduler"]["plan_state"] == "PAUSED"
    finally:
        bootstrap.close()
        lease.close()


def test_first_worker_start_failure_compensates_the_new_resume_to_paused(tmp_path, monkeypatch):
    import aq_next.paper_application as paper_application_module

    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory(),
    )
    workbench = bootstrap_workbench_for(bootstrap)
    try:
        prepared = workbench.execute(
            "prepare_paper_application", {"command_key": "prepare-worker-failure"},
        )
        assert prepared["status"] == "PREPARED"
        reviewed_identity = workbench.status()["paper_start_review"]
        failed_start_payload = _reviewed_start_payload(
            reviewed_identity, nonce="ab" * 16,
        )
        before = bootstrap.paper_application.status()["runtime"]["ledger"]
        original_start = paper_application_module.Thread.start
        failed = {"done": False}

        def fail_first_research_worker(thread):
            if thread.name == "aq-next-paper-research" and not failed["done"]:
                failed["done"] = True
                raise RuntimeError("controlled first worker failure")
            return original_start(thread)

        monkeypatch.setattr(paper_application_module.Thread, "start", fail_first_research_worker)
        result = workbench.execute(
            "start_paper_application", failed_start_payload,
        )
        assert failed["done"] is True
        assert result["status"] == "NOT_READY"
        assert result["steps"]["resume"] == {
            "status": "FAILED", "error": "PAPER_APPLICATION_WORKER_START_FAILED",
        }
        after = bootstrap.paper_application.status()
        ledger = after["runtime"]["ledger"]
        assert ledger["new_enabled"] is False
        assert ledger["cash"] == before["cash"]
        assert ledger["orders"] == before["orders"]
        assert ledger["lots"] == before["lots"]
        assert after["scheduler"]["plan_state"] == "PAUSED"
        assert after["scheduler_worker"]["enabled"] is False
        assert after["scheduler_worker"]["running"] is False

        failed_attempt_scheduler = dict(
            bootstrap.paper_application._scheduler._read_verified()["commands"]
        )
        _, failed_attempt_session = bootstrap.paper_application._runtime._session_store.load()
        same_key_replay = workbench.execute(
            "start_paper_application", failed_start_payload,
        )
        assert same_key_replay["status"] == "NOT_READY"
        assert same_key_replay["steps"]["resume"]["status"] == "FAILED"
        assert bootstrap.paper_application._scheduler._read_verified()["commands"] == failed_attempt_scheduler
        _, replay_session = bootstrap.paper_application._runtime._session_store.load()
        assert replay_session == failed_attempt_session
        replayed_ledger = bootstrap.paper_application._runtime.read_ledger()
        assert replayed_ledger["account_id"] == before["account_id"]
        assert replayed_ledger["new_enabled"] is False
        assert replayed_ledger["cash"] == before["cash"]
        assert replayed_ledger["available_cash"] == before["available_cash"]
        assert replayed_ledger["lots"] == before["lots"]
        assert replayed_ledger["orders"] == before["orders"]
        reserved_before = sum(
            (Decimal(order.get("reserved_cash", "0.00")) for order in before["orders"].values()),
            Decimal("0.00"),
        )
        reserved_after_replay = sum(
            (Decimal(order.get("reserved_cash", "0.00")) for order in replayed_ledger["orders"].values()),
            Decimal("0.00"),
        )
        assert reserved_after_replay == reserved_before

        # A new user-approved command key is required to retry after the
        # failed activation; the old key above cannot replay its RESUME.
        retry_identity = workbench.status()["paper_start_review"]
        retry_payload = _reviewed_start_payload(retry_identity, nonce="cd" * 16)
        retry = workbench.execute("start_paper_application", retry_payload)
        assert retry["status"] == "STARTED"
        assert retry["steps"]["resume"] == {"status": "ACTIVE"}
        active = bootstrap.paper_application.status()
        active_ledger = active["runtime"]["ledger"]
        assert active["scheduler"]["plan_state"] == "ACTIVE"
        assert active["scheduler"]["process_state"] == "RUNNING"
        assert active["scheduler"]["activation_recorded"] is True
        assert active["scheduler_worker"]["enabled"] is True
        assert active["scheduler_worker"]["running"] is True
        assert active_ledger["account_id"] == before["account_id"]
        for field in ("cash", "available_cash", "lots", "orders"):
            assert active_ledger[field] == before[field]
        reserved_after_retry = sum(
            (Decimal(order.get("reserved_cash", "0.00")) for order in active_ledger["orders"].values()),
            Decimal("0.00"),
        )
        assert reserved_after_retry == reserved_before
        from aq_next.persistence.ledger import canonical
        application = bootstrap.paper_application
        assert active_ledger["policy_bindings"][application.spec.policy.policy_id] == canonical(
            application.spec.policy.manifest(),
        )
        assert active_ledger["calendar_bindings"][application.spec.calendar_id] == list(
            application.spec.calendar_days,
        )
    finally:
        bootstrap.close()
        lease.close()


def test_one_click_preserves_model_probe_failure_and_never_starts(tmp_path):
    profile = _assembled_profile(tmp_path)

    def failing_factory(profile_dir, configuration, *, profile_lease):
        resources = _ready_resource_factory()(profile_dir, configuration, profile_lease=profile_lease)
        resources.model_ready = False
        resources.readiness_capability = replace(
            resources.readiness_capability, model_ready=False,
            model_evidence="DEFERRED_LOCAL_PROCESS",
        )

        def fail_probe():
            raise PaperRuntimeResourceError(
                "PAPER_MODEL_INFERENCE_NOT_READY", "AUTH_FAILED"
            )

        resources.model_readiness_probe = fail_probe
        return resources

    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=failing_factory
    )
    try:
        result = bootstrap.start_paper_application(command_key="one-click-auth-failed")
        assert result["status"] == "NOT_READY"
        assert result["steps"]["open"]["status"] == "NOT_READY"
        assert result["steps"]["model_readiness"] == {
            "status": "FAILED", "error": "PAPER_MODEL_INFERENCE_NOT_READY"
        }
        assert "resume" not in result["steps"]
        assert result["broker_capability"] is False
        assert result["live_capability"] is False
        assert bootstrap.paper_application is not None
        assert bootstrap.paper_application.status()["runtime"]["ledger"]["new_enabled"] is False
    finally:
        bootstrap.close()
        lease.close()


def test_one_click_starts_ready_host_without_broker_or_live(tmp_path):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory()
    )
    try:
        result = bootstrap.start_paper_application(command_key="one-click-ready")
        assert result["status"] == "STARTED"
        assert result["reasons"] == []
        assert set(result["steps"]) == {"open", "bind", "resume"}
        assert result["steps"]["resume"] == {"status": "ACTIVE"}
        # Hard invariant: a one-click start never grants real capability.
        assert result["broker_capability"] is False
        assert result["live_capability"] is False
        ledger = bootstrap.paper_application.status()["runtime"]["ledger"]
        assert ledger["new_enabled"] is True
        assert "PAPER_DEFAULT_POLICY" in ledger["policy_bindings"]
        # Steps are plain JSON-serialisable data.
        json.dumps(result)
    finally:
        bootstrap.close()
        lease.close()


def test_explicit_start_probes_once_after_open_and_active_start_is_idempotent(tmp_path):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    calls = []
    ready_factory = _ready_resource_factory()

    def deferred_factory(profile_dir, configuration, *, profile_lease):
        resources = ready_factory(profile_dir, configuration, profile_lease=profile_lease)
        resources.model_ready = False
        resources.readiness_capability = replace(
            resources.readiness_capability,
            model_ready=False,
            model_evidence="DEFERRED_LOCAL_PROCESS",
        )

        def probe():
            calls.append("probe")
            return "USER_CONFIGURED_MODEL"

        resources.model_readiness_probe = probe
        return resources

    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=deferred_factory
    )
    try:
        opened = bootstrap.open_paper_application(command_key="deferred-open")
        assert opened["status"] == "NOT_READY"
        assert calls == []
        from aq_next.paper_bootstrap import bootstrap_workbench_for

        bootstrap_workbench_for(bootstrap).status()
        assert calls == []

        started = bootstrap.start_paper_application(command_key="deferred-start")
        assert started["status"] == "STARTED"
        assert started["steps"]["model_readiness"] == {"status": "READY"}
        assert calls == ["probe"]
        application = bootstrap.paper_application
        assert application.spec.model_ready is True
        assert application._scheduler._runner._spec.model_ready is True

        # The deferred probe upgrades readiness before the scheduler pump has
        # necessarily observed its clock.  Match the established active-host
        # fixture: wait for that observation before checking idempotent Start.
        tick_deadline = time.monotonic() + 10.0
        expected_watermark = "2026-09-15T18:01:00+08:00"
        while True:
            observed_scheduler = application.status()["scheduler"]
            if (
                observed_scheduler.get("clock_lower_watermark") == expected_watermark
                and observed_scheduler.get("clock_upper_watermark") == expected_watermark
            ):
                break
            if time.monotonic() >= tick_deadline:
                pytest.fail("original scheduler did not observe the fixture's 18:01 clock within 3s")
            time.sleep(0.01)

        repeated = bootstrap.start_paper_application(command_key="deferred-start-again")
        assert repeated["status"] == "STARTED"
        assert repeated["steps"]["resume"] == {"status": "ALREADY_ACTIVE"}
        assert calls == ["probe"]
    finally:
        bootstrap.close()
        lease.close()


def _deferred_resources(profile_dir, configuration, probe, *, profile_lease, entered=None, release=None):
    resources = _ready_resource_factory()(profile_dir, configuration, profile_lease=profile_lease)
    resources.model_ready = False
    resources.readiness_capability = replace(
        resources.readiness_capability,
        model_ready=False,
        model_evidence="DEFERRED_LOCAL_PROCESS",
    )

    def run_probe():
        if entered is not None:
            entered.set()
        if release is not None and not release.wait(10):
            raise AssertionError("test probe release timed out")
        return probe()

    resources.model_readiness_probe = run_probe
    return resources


def test_active_only_http_start_probes_existing_active_host_without_controls(tmp_path):
    from test_paper_user_uat import _DRIVER

    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    first = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory()
    )
    try:
        assert first.start_paper_application(command_key="active-only-seed")["status"] == "STARTED"
        before_config = first.account_configuration()
        before = first.paper_application.status()
        _, before_session_rows = first.paper_application._runtime._session_store.load()
        before_scheduler_commands = len(first.paper_application._scheduler._read_verified()["commands"])
    finally:
        first.close()

    probes = []
    reopened = create_bootstrap_application(
        profile,
        lease,
        resource_factory=lambda profile_dir, configuration, *, profile_lease: _deferred_resources(
            profile_dir, configuration, lambda: probes.append("probe") or "USER_CONFIGURED_MODEL",
            profile_lease=profile_lease,
        ),
    )
    http = _DRIVER.ProductHttp(reopened)
    try:
        http.initialize()
        opened = http.post("open_paper_application", {"command_key": "active-only-open"})
        open_state = http.get("/api/workbench")
        assert opened["status"] == "NOT_READY"
        assert open_state["application"]["status"] == "NOT_READY"
        assert open_state["application"]["reasons"] == ["MODEL_CAPABILITY_NOT_READY"]
        assert open_state["scheduler"]["plan_state"] == "ACTIVE"
        assert probes == []

        before_probe_ledger = open_state["runtime"]["ledger"]
        before_probe_scheduler = open_state["scheduler"]
        before_probe_rows = reopened.paper_application._runtime._session_store.load()[1]
        before_probe_commands = len(reopened.paper_application._scheduler._read_verified()["commands"])
        started = http.post("start_paper_application", {
            "command_key": "active-only-http-probe",
            "active_only": True,
        })
        assert started["status"] == "STARTED"
        assert started["active_only"] is True
        assert started["steps"]["model_readiness"]["status"] == "READY"
        assert probes == ["probe"]
        after_state = http.get("/api/workbench")
        assert after_state["runtime"]["ledger"] == before_probe_ledger
        assert after_state["scheduler"] == before_probe_scheduler
        assert reopened.account_configuration() == before_config
        assert reopened._policy_binding_present() is True
        assert reopened.paper_application._runtime._session_store.load()[1] == before_probe_rows
        assert len(reopened.paper_application._scheduler._read_verified()["commands"]) == before_probe_commands

        repeated = http.post("start_paper_application", {
            "command_key": "active-only-http-repeat",
            "active_only": True,
        })
        assert repeated["status"] == "STARTED"
        assert repeated["steps"]["model_readiness"]["status"] == "ALREADY_READY"
        assert probes == ["probe"]
        assert after_state["runtime"]["ledger"] == before["runtime"]["ledger"]
        assert after_state["runtime"]["ledger"]["account_id"] == before["runtime"]["ledger"]["account_id"]
        assert len(reopened.paper_application._scheduler._read_verified()["commands"]) == before_scheduler_commands
        assert reopened.paper_application._runtime._session_store.load()[1] == before_session_rows
    finally:
        http.close()
        reopened.close()
        lease.close()


@pytest.mark.parametrize("action", ["pause", "stop"])
def test_queued_http_intervention_supersedes_active_only_probe(action, tmp_path):
    from test_paper_user_uat import _DRIVER

    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    first = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory()
    )
    try:
        first.start_paper_application(command_key=f"queued-{action}-seed")
    finally:
        first.close()

    entered = threading.Event()
    release = threading.Event()
    reopened = create_bootstrap_application(
        profile,
        lease,
        resource_factory=lambda profile_dir, configuration, *, profile_lease: _deferred_resources(
            profile_dir, configuration, lambda: "USER_CONFIGURED_MODEL",
            entered=entered, release=release, profile_lease=profile_lease,
        ),
    )
    http = _DRIVER.ProductHttp(reopened)
    try:
        http.initialize()
        http.post("open_paper_application", {"command_key": f"queued-{action}-open"})
        application = reopened.paper_application
        before_handles = application._runtime._session_store.load()[1]
        before_keys = [row[0] for row in before_handles]
        with ThreadPoolExecutor(max_workers=2) as executor:
            start_future = executor.submit(http.post, "start_paper_application", {
                "command_key": f"queued-{action}-probe", "active_only": True,
            })
            assert entered.wait(5), "active-only probe did not start"
            intervention_future = executor.submit(http.post, action, {
                "command_key": f"queued-{action}-control",
            })
            deadline = time.monotonic() + 5
            while application._intervention_gate.observation_epoch() is not None:
                if time.monotonic() >= deadline:
                    raise AssertionError("HTTP intervention did not enter the admission gate")
                time.sleep(0.005)
            release.set()
            started = start_future.result(timeout=10)
            controlled = intervention_future.result(timeout=10)

        assert started["status"] == "NOT_READY"
        assert started["reasons"] == ["PAPER_START_SUPERSEDED_BY_OPERATOR"]
        assert application.spec.model_ready is False
        state = http.get("/api/workbench")
        expected_plan = "PAUSED" if action == "pause" else "STOPPED"
        assert controlled["scheduler"]["plan_state"] == expected_plan
        assert state["scheduler"]["plan_state"] == expected_plan
        assert state["runtime"]["ledger"]["new_enabled"] is False
        _, handles = application._runtime._session_store.load()
        keys = [row[0] for row in handles]
        additions = keys[len(before_keys):]
        assert len(additions) == 1
        assert action in additions[0].lower()
        assert not any("BIND_EXECUTION_POLICY" in key or "control:resume:" in key for key in additions)
    finally:
        release.set()
        http.close()
        reopened.close()
        lease.close()


@pytest.mark.parametrize("unsafe", ["paused", "stopped", "binding", "data", "clock"])
def test_active_only_rejects_nonactive_or_wrong_binding_before_probe(unsafe, tmp_path, monkeypatch):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    first = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory()
    )
    try:
        first.start_paper_application(command_key=f"active-only-{unsafe}-seed")
        if unsafe in {"paused", "stopped"}:
            first.control_paper_application(
                command_key=f"active-only-{unsafe}-control",
                action="PAUSE" if unsafe == "paused" else "STOP",
            )
        expected_ledger = first.paper_application.status()["runtime"]["ledger"]
    finally:
        first.close()

    probes = []
    reopened = create_bootstrap_application(
        profile,
        lease,
        resource_factory=lambda profile_dir, configuration, *, profile_lease: _deferred_resources(
            profile_dir, configuration, lambda: probes.append("probe") or "USER_CONFIGURED_MODEL",
            profile_lease=profile_lease,
        ),
    )
    try:
        opened = reopened.open_paper_application(command_key=f"active-only-{unsafe}-open")
        assert opened["host_origin"] == "OPENED_NOW"
        if unsafe == "binding":
            monkeypatch.setattr(reopened, "_policy_binding_present", lambda: False)
        elif unsafe in {"data", "clock"}:
            original_status = reopened.paper_application.status

            def blocked_status():
                state = original_status()
                state["status"] = "NOT_READY"
                state["reasons"] = [
                    "MODEL_CAPABILITY_NOT_READY",
                    "PAPER_DATA_NOT_READY" if unsafe == "data" else "TRUSTED_CLOCK_NOT_READY",
                ]
                return state

            monkeypatch.setattr(reopened.paper_application, "status", blocked_status)
        result = reopened.start_paper_application(
            command_key=f"active-only-{unsafe}-probe", active_only=True,
        )
        assert result["status"] == "NOT_READY"
        assert probes == []
        assert reopened.paper_application.status()["runtime"]["ledger"] == expected_ledger
    finally:
        reopened.close()
        lease.close()


def test_active_only_probe_failure_does_not_publish_readiness_or_authority(tmp_path):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    first = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory()
    )
    try:
        first.start_paper_application(command_key="active-only-failure-seed")
    finally:
        first.close()

    probes = []

    def failed_probe():
        probes.append("probe")
        raise PaperRuntimeResourceError("PAPER_MODEL_INFERENCE_NOT_READY")

    reopened = create_bootstrap_application(
        profile,
        lease,
        resource_factory=lambda profile_dir, configuration, *, profile_lease: _deferred_resources(
            profile_dir, configuration, failed_probe, profile_lease=profile_lease,
        ),
    )
    try:
        reopened.open_paper_application(command_key="active-only-failure-open")
        before = reopened.paper_application.status()
        result = reopened.start_paper_application(
            command_key="active-only-failure-probe", active_only=True,
        )
        after = reopened.paper_application.status()
        assert result["status"] == "NOT_READY"
        assert result["reasons"] == ["PAPER_MODEL_INFERENCE_NOT_READY"]
        assert probes == ["probe"]
        assert after["status"] == "NOT_READY"
        assert after["runtime"]["ledger"] == before["runtime"]["ledger"]
        assert after["scheduler"] == before["scheduler"]
        assert reopened.paper_application.spec.model_ready is False
    finally:
        reopened.close()
        lease.close()


def test_active_only_budget_refusal_precedes_transport_and_keeps_state(tmp_path):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    first = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory()
    )
    try:
        first.start_paper_application(command_key="active-only-budget-seed")
    finally:
        first.close()

    holder = {}
    transport_calls = []

    class Response:
        def __init__(self, url):
            self.url = url

        def __enter__(self):
            return self

        def __exit__(self, _type, _value, _traceback):
            return False

        def geturl(self):
            return self.url

        def read(self, _limit=-1):
            return json.dumps({
                "choices": [{"message": {"content": "bounded answer"}}],
                "usage": {"completion_tokens": 4},
            }).encode()

    def local_transport(request, *, timeout):
        del timeout
        transport_calls.append(request.full_url)
        return Response(request.full_url)

    def deferred_factory(profile_dir, configuration, *, profile_lease):
        resources = _deferred_resources(
            profile_dir, configuration, lambda: "USER_CONFIGURED_MODEL",
            profile_lease=profile_lease,
        )
        client = resources.budget_client
        client._opener = local_transport
        for index in range(20):
            client.complete(
                f"controlled-budget-seed-{index}",
                [{"role": "user", "content": "local budget fixture"}],
            )
        resources.model_readiness_probe = lambda: client.complete(
            "active-only-budget-refusal",
            [{"role": "user", "content": "local readiness fixture"}],
        ).content
        holder["resources"] = resources
        return resources

    reopened = create_bootstrap_application(
        profile, lease, resource_factory=deferred_factory,
    )
    try:
        opened = reopened.open_paper_application(command_key="active-only-budget-open")
        assert opened["status"] == "NOT_READY"
        before_state = reopened.paper_application.status()
        before_ledger = before_state["runtime"]["ledger"]
        before_budget = holder["resources"].budget_client.budget_status()
        result = reopened.start_paper_application(
            command_key="active-only-budget-probe", active_only=True,
        )
        after_state = reopened.paper_application.status()
        after_budget = holder["resources"].budget_client.budget_status()
        assert result["status"] == "NOT_READY"
        assert result["reasons"] == ["CALL_LIMIT_EXHAUSTED"]
        assert before_budget["status"] == "EXHAUSTED"
        assert after_budget == before_budget
        assert len(transport_calls) == 20
        assert after_state["status"] == "NOT_READY"
        assert after_state["runtime"]["ledger"] == before_ledger
        assert after_state["scheduler"]["plan_state"] == "ACTIVE"
        assert reopened.paper_application.spec.model_ready is False
    finally:
        reopened.close()
        lease.close()


def test_replayed_command_key_is_idempotent(tmp_path):
    # This replay contract is about open/bind idempotency, not the probe.
    # Fake w32tm transport and explicitly disable unrelated market providers;
    # keep real clock construction, resource factory and open/bind consumers.
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease,
        resource_factory=_probe_transport_only_factory(_completed(1, b"offline transport boundary")),
    )
    try:
        first = bootstrap.start_paper_application(command_key="replay-not-ready")
        second = bootstrap.start_paper_application(command_key="replay-not-ready")
        assert first["status"] == "NOT_READY"
        assert first["steps"]["bind"] == {"status": "BOUND"}
        # Replay is idempotent: the verdict and the reasons do not drift, and
        # the bind is not repeated.
        assert second["status"] == first["status"]
        assert second["reasons"] == first["reasons"]
        assert second["steps"]["bind"] == first["steps"]["bind"]
        # The two calls differ in exactly one honest respect: the first opened
        # the host, the second reused the one already held.  Reporting that
        # difference is the point of ``host_origin``/``open_host``; making the
        # results byte-identical would require misreporting the second call.
        assert first["steps"]["open"]["host_origin"] == "OPENED_NOW"
        assert second["steps"]["open"]["host_origin"] == "REUSED_EXISTING"
        assert first["open_host"]["origin"] == "OPENED_NOW"
        assert second["open_host"]["origin"] == "REUSED_EXISTING"
        # The not-ready host is retained deliberately, and says so.
        assert first["open_host"]["retained"] is True
        assert second["open_host"]["retained"] is True
        assert (
            bootstrap.paper_application.status()["runtime"]["ledger"]["cash"]
            == "90000.00"
        )
    finally:
        bootstrap.close()
        lease.close()


def test_replayed_command_key_keeps_ready_host_started(tmp_path):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory()
    )
    try:
        first = bootstrap.start_paper_application(command_key="replay-ready")
        assert first["status"] == "STARTED"
        version = bootstrap.paper_application.status()["runtime"]["ledger"]["version"]
        second = bootstrap.start_paper_application(command_key="replay-ready")
        assert second["status"] == "STARTED"
        assert set(second["steps"]) == {"open", "bind", "resume"}
        # Replaying the same key does not advance the ledger a second time.
        assert (
            bootstrap.paper_application.status()["runtime"]["ledger"]["version"]
            == version
        )
    finally:
        bootstrap.close()
        lease.close()


def test_fresh_start_key_on_active_host_is_control_free_and_stays_started(
    tmp_path, monkeypatch
):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    delegate = _ready_resource_factory()
    factory_calls = []

    def counted_factory(profile_dir, configuration, *, profile_lease):
        factory_calls.append("OPEN")
        return delegate(profile_dir, configuration, profile_lease=profile_lease)

    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=counted_factory
    )
    try:
        first = bootstrap.start_paper_application(command_key="fresh-active-one")
        assert first["status"] == "STARTED"
        tick_deadline = time.monotonic() + 3.0
        expected_watermark = "2026-09-15T18:01:00+08:00"
        while True:
            observed_scheduler = bootstrap.paper_application.status()["scheduler"]
            if (
                observed_scheduler.get("clock_lower_watermark") == expected_watermark
                and observed_scheduler.get("clock_upper_watermark") == expected_watermark
            ):
                break
            if time.monotonic() >= tick_deadline:
                pytest.fail("original scheduler did not observe the fixture's 18:01 clock within 3s")
            time.sleep(0.01)
        before = bootstrap.paper_application.status()
        _, before_session_rows = bootstrap.paper_application._runtime._session_store.load()
        control_calls = []
        original_control = bootstrap.control_paper_application

        def counted_control(**kwargs):
            control_calls.append(dict(kwargs))
            return original_control(**kwargs)

        monkeypatch.setattr(bootstrap, "control_paper_application", counted_control)
        second = bootstrap.start_paper_application(command_key="fresh-active-two")
        after = bootstrap.paper_application.status()
        _, after_session_rows = bootstrap.paper_application._runtime._session_store.load()

        assert second["status"] == "STARTED"
        assert second["steps"]["open"]["host_origin"] == "REUSED_EXISTING"
        assert second["steps"]["resume"] == {"status": "ALREADY_ACTIVE"}
        assert after["runtime"]["ledger"] == before["runtime"]["ledger"]
        assert after["scheduler"] == before["scheduler"]
        assert after_session_rows == before_session_rows
        assert control_calls == []
        assert factory_calls == ["OPEN"]
    finally:
        bootstrap.close()
        lease.close()


def test_reopened_active_host_reprobes_resources_but_skips_controls(tmp_path):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    delegate = _ready_resource_factory()
    factory_calls = []

    def counted_factory(profile_dir, configuration, *, profile_lease):
        factory_calls.append("OPEN")
        return delegate(profile_dir, configuration, profile_lease=profile_lease)

    first_bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=counted_factory
    )
    try:
        first_bootstrap.start_paper_application(command_key="reopen-active-one")
        before_version = first_bootstrap.paper_application.status()["runtime"][
            "ledger"
        ]["version"]
        before_scheduler_commands = len(
            first_bootstrap.paper_application._scheduler._read_verified()["commands"]
        )
        _, before_session_rows = (
            first_bootstrap.paper_application._runtime._session_store.load()
        )
    finally:
        first_bootstrap.close()

    reopened = create_bootstrap_application(
        profile, lease, resource_factory=counted_factory
    )
    try:
        result = reopened.start_paper_application(command_key="reopen-active-two")
        state = reopened.paper_application.status()
        after_scheduler_commands = len(
            reopened.paper_application._scheduler._read_verified()["commands"]
        )
        _, after_session_rows = reopened.paper_application._runtime._session_store.load()
        assert result["status"] == "STARTED"
        assert result["steps"]["open"]["host_origin"] == "OPENED_NOW"
        assert result["steps"]["resume"] == {"status": "ALREADY_ACTIVE"}
        assert state["runtime"]["ledger"]["version"] == before_version
        assert after_scheduler_commands == before_scheduler_commands
        assert after_session_rows == before_session_rows
        # The fresh host still rebuilt/probed its resources exactly once.
        assert factory_calls == ["OPEN", "OPEN"]
    finally:
        reopened.close()
        lease.close()


def test_fresh_start_after_explicit_pause_still_resumes(tmp_path):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory()
    )
    try:
        bootstrap.start_paper_application(command_key="pause-start-one")
        bootstrap.control_paper_application(
            command_key="pause-explicit", action="PAUSE"
        )
        paused = bootstrap.paper_application.status()
        _, paused_session_rows = bootstrap.paper_application._runtime._session_store.load()
        assert paused["runtime"]["ledger"]["new_enabled"] is False
        assert paused["scheduler"]["plan_state"] == "PAUSED"

        result = bootstrap.start_paper_application(command_key="pause-start-two")
        active = bootstrap.paper_application.status()
        _, active_session_rows = bootstrap.paper_application._runtime._session_store.load()
        assert result["status"] == "STARTED"
        assert result["steps"]["resume"] == {"status": "ACTIVE"}
        assert active["runtime"]["ledger"]["new_enabled"] is True
        assert active["scheduler"]["plan_state"] == "ACTIVE"
        assert active["runtime"]["ledger"]["version"] == (
            paused["runtime"]["ledger"]["version"] + 1
        )
        assert len(active_session_rows) == len(paused_session_rows) + 1
        assert active_session_rows[-1][0] == (
            "control:resume:pause-start-two:resume"
        )
        assert all(
            row[0] != "control:BIND_EXECUTION_POLICY:pause-start-two:bind"
            for row in active_session_rows
        )
    finally:
        bootstrap.close()
        lease.close()


@pytest.mark.parametrize("unsafe_state", ["hard_lock", "unknown_timing", "partial"])
def test_start_noop_never_bypasses_unsafe_or_incomplete_state(
    tmp_path, monkeypatch, unsafe_state
):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory()
    )
    try:
        bootstrap.start_paper_application(command_key="guard-start-one")
        application = bootstrap.paper_application
        original_status = application.status
        control_calls = []
        original_control = bootstrap.control_paper_application

        if unsafe_state == "partial":
            application._scheduler.control("guard-partial-pause", "PAUSE")
        else:
            def guarded_status():
                state = original_status()
                state["runtime"]["ledger"] = dict(state["runtime"]["ledger"])
                if unsafe_state == "hard_lock":
                    state["runtime"]["ledger"]["hard_lock"] = True
                else:
                    state["runtime"]["ledger"].pop("timing_pending", None)
                return state

            monkeypatch.setattr(application, "status", guarded_status)

        def counted_control(**kwargs):
            control_calls.append(dict(kwargs))
            if unsafe_state == "hard_lock":
                raise BootstrapApplicationError("CONTROL_LOCKED")
            return original_control(**kwargs)

        monkeypatch.setattr(bootstrap, "control_paper_application", counted_control)
        result = bootstrap.start_paper_application(
            command_key=f"guard-start-{unsafe_state}"
        )
        if unsafe_state == "hard_lock":
            assert result["status"] == "NOT_READY"
            assert result["steps"]["resume"] == {
                "status": "FAILED",
                "error": "CONTROL_LOCKED",
            }
        else:
            assert result["status"] == "STARTED"
            assert result["steps"]["resume"] == {"status": "ACTIVE"}
        assert control_calls == [
            {
                "command_key": f"guard-start-{unsafe_state}:resume",
                "action": "RESUME",
            }
        ]
    finally:
        bootstrap.close()
        lease.close()


def test_fresh_start_resumes_ordinary_scheduler_stop_after_readiness(tmp_path):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory()
    )
    try:
        bootstrap.start_paper_application(command_key="stop-start-one")
        bootstrap.control_paper_application(command_key="stop-explicit", action="STOP")
        stopped = bootstrap.paper_application.status()
        assert stopped["scheduler"]["plan_state"] == "STOPPED"
        assert stopped["runtime"]["ledger"]["new_enabled"] is False
        stopped_ledger = stopped["runtime"]["ledger"]
        bootstrap.close()

        bootstrap = create_bootstrap_application(
            profile, lease, resource_factory=_ready_resource_factory()
        )
        result = bootstrap.start_paper_application(command_key="stop-start-two")
        after = bootstrap.paper_application.status()
        assert result["status"] == "STARTED"
        assert result["steps"]["resume"]["status"] == "ACTIVE"
        assert after["scheduler"]["plan_state"] == "ACTIVE"
        assert after["runtime"]["ledger"]["new_enabled"] is True
        assert stopped_ledger["new_enabled"] is False
    finally:
        bootstrap.close()
        lease.close()


@pytest.mark.parametrize("bad_key", ["", 123, None, b"bytes"])
def test_invalid_command_key_is_rejected(tmp_path, bad_key):
    from test_paper_bootstrap import _bootstrap

    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    try:
        with pytest.raises(BootstrapApplicationError) as failure:
            bootstrap.start_paper_application(command_key=bad_key)
        assert failure.value.code == "PAPER_APPLICATION_COMMAND_KEY_INVALID"
    finally:
        bootstrap.close()
        lease.close()


def test_start_action_dispatches_through_workbench(tmp_path):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory()
    )
    workbench = bootstrap_workbench_for(bootstrap)
    try:
        result = workbench.execute(
            "start_paper_application", {"command_key": "route-start"}
        )
        assert result["status"] == "STARTED"
        assert set(result["steps"]) == {"open", "bind", "resume"}
        assert result["broker_capability"] is False
        assert result["live_capability"] is False
    finally:
        bootstrap.close()
        lease.close()


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"command_key": "k", "extra": 1},
        {"command_key": "k", "action": "RESUME"},
    ],
)
def test_start_action_rejects_malformed_payload(tmp_path, payload):
    from test_paper_bootstrap import _bootstrap

    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    workbench = bootstrap_workbench_for(bootstrap)
    try:
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute("start_paper_application", payload)
        assert failure.value.code == "PAPER_APPLICATION_REQUEST_INVALID"
    finally:
        bootstrap.close()
        lease.close()


def test_bind_replay_after_version_advance_is_idempotent(tmp_path):
    """F3: replaying a bind after a version-advancing control must not conflict.

    The control handle embeds the ledger version.  A later PAUSE/RESUME advances
    that version, so a naive replay recomputes a different binding and the
    session store raises ``PAPER_SESSION_HANDLE_CONFLICT``.  ``record_control``
    must short-circuit on the already-persisted handle instead, without
    weakening ``_record``'s byte-level comparison.
    """
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory()
    )
    try:
        bootstrap.open_paper_application(command_key="f3-open")
        first = bootstrap.bind_execution_policy(command_key="f3-bind")
        assert first["status"] == "BOUND"

        # Advance the ledger version with real controls before replaying bind.
        bootstrap.control_paper_application(command_key="f3-pause", action="PAUSE")
        bootstrap.control_paper_application(command_key="f3-resume", action="RESUME")
        version_after = bootstrap.paper_application.status()["runtime"]["ledger"]["version"]

        # The same bind key replayed is an idempotent no-op, not a conflict.
        second = bootstrap.bind_execution_policy(command_key="f3-bind")
        assert second["status"] == "BOUND"
        # The replay never advanced the ledger a second time.
        assert (
            bootstrap.paper_application.status()["runtime"]["ledger"]["version"]
            == version_after
        )
        # Exactly one durable CONTROL handle exists for the replayed key.
        store = bootstrap.paper_application._runtime._session_store
        _meta, rows = store.load()
        handle_keys = [row[0] for row in rows]
        assert handle_keys.count("control:BIND_EXECUTION_POLICY:f3-bind") == 1
        # No duplicate keys anywhere in the handle chain.
        assert len(handle_keys) == len(set(handle_keys))
    finally:
        bootstrap.close()
        lease.close()


def test_replayed_one_click_start_writes_single_bind_handle(tmp_path):
    """F3 end-to-end: a replayed one-click start keeps exactly one bind handle."""
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory()
    )
    try:
        first = bootstrap.start_paper_application(command_key="f3-start")
        assert first["status"] == "STARTED"
        # A version-advancing control between the two starts.
        bootstrap.control_paper_application(command_key="f3-mid-pause", action="PAUSE")
        bootstrap.control_paper_application(command_key="f3-mid-resume", action="RESUME")
        second = bootstrap.start_paper_application(command_key="f3-start")
        assert second["status"] == "STARTED"
        assert second["steps"]["bind"] == {"status": "BOUND"}
        store = bootstrap.paper_application._runtime._session_store
        _meta, rows = store.load()
        handle_keys = [row[0] for row in rows]
        assert handle_keys.count("control:BIND_EXECUTION_POLICY:f3-start:bind") == 1
        assert len(handle_keys) == len(set(handle_keys))
    finally:
        bootstrap.close()
        lease.close()


def test_policy_binding_present_matches_inner_guard(tmp_path, monkeypatch):
    """F2: ``_policy_binding_present`` must be as strict as the inner guard.

    A merely-present policy key with a non-canonical manifest or a missing
    calendar is not a completed binding and must never be reported as BOUND.
    """
    from types import SimpleNamespace

    from aq_next.persistence.ledger import canonical
    from test_paper_bootstrap import _bootstrap

    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    try:
        manifest = {
            "policy_id": "PAPER_DEFAULT_POLICY",
            "timing_policy_id": "INTRADAY_MARKET_EVENT_TIMING",
        }
        policy = SimpleNamespace(policy_id="PAPER_DEFAULT_POLICY", manifest=lambda: manifest)
        spec = SimpleNamespace(
            policy=policy, calendar_id="C15", calendar_days=("2026-09-15", "2026-09-16")
        )
        canonical_manifest = canonical(manifest)
        days = ["2026-09-15", "2026-09-16"]

        def fake_app(policy_bindings, calendar_bindings):
            return SimpleNamespace(
                spec=spec,
                status=lambda: {
                    "status": "READY",
                    "runtime": {
                        "ledger": {
                            "policy_bindings": policy_bindings,
                            "calendar_bindings": calendar_bindings,
                        }
                    },
                },
            )

        # The host was never opened -> safely not present.
        monkeypatch.setattr(bootstrap, "_paper_application", None)
        assert bootstrap._policy_binding_present() is False

        # spec is None -> safely not present.
        monkeypatch.setattr(
            bootstrap, "_paper_application", SimpleNamespace(spec=None, status=lambda: {})
        )
        assert bootstrap._policy_binding_present() is False

        # Policy key present but the calendar is missing -> not a completed binding.
        monkeypatch.setattr(
            bootstrap, "_paper_application",
            fake_app({"PAPER_DEFAULT_POLICY": canonical_manifest}, {}),
        )
        assert bootstrap._policy_binding_present() is False

        # Policy present but the manifest is not canonical -> not a completed binding.
        monkeypatch.setattr(
            bootstrap, "_paper_application",
            fake_app({"PAPER_DEFAULT_POLICY": "not-canonical"}, {"C15": days}),
        )
        assert bootstrap._policy_binding_present() is False

        # Calendar present but with the wrong days -> not a completed binding.
        monkeypatch.setattr(
            bootstrap, "_paper_application",
            fake_app({"PAPER_DEFAULT_POLICY": canonical_manifest}, {"C15": ["2026-09-16"]}),
        )
        assert bootstrap._policy_binding_present() is False

        # Fully matching policy + calendar -> a completed binding.
        monkeypatch.setattr(
            bootstrap, "_paper_application",
            fake_app({"PAPER_DEFAULT_POLICY": canonical_manifest}, {"C15": days}),
        )
        assert bootstrap._policy_binding_present() is True
    finally:
        bootstrap._paper_application = None
        bootstrap.close()
        lease.close()

# ---------------------------------------------------------------------------
# WP-0929-CLOCK-DIAGNOSTIC: real producer -> real consumer seam.
# The trusted-clock construction is exercised through the real product
# factory (only the external w32tm transport is faked); the resulting
# untrusted local clock reaches status through the real PaperApplication
# and the real Workbench projection.  No diagnostic-specific test double
# replaces either end of the contract.
# ---------------------------------------------------------------------------


def _completed(returncode: int, output: bytes = b"") -> subprocess.CompletedProcess:
    return subprocess.CompletedProcess(
        args=("w32tm",), returncode=returncode, stdout=output, stderr=b""
    )


def _probe_transport_only_factory(run_outcome):
    """Resource factory with fake clock transport and no market provider I/O.

    ``build_product_runtime_resources`` stays real end to end, so the
    classification on the fallback clock is produced by the product itself.
    """
    from aq_next import paper_runtime_resources as runtime_resources

    def factory(profile_dir, configuration, *, profile_lease):
        original_run = runtime_resources.subprocess.run
        calls = []

        def fake_probe(command, **kwargs):
            calls.append((command, kwargs))
            if isinstance(run_outcome, BaseException):
                raise run_outcome
            return run_outcome

        runtime_resources.subprocess.run = fake_probe
        try:
            built = runtime_resources.build_product_runtime_resources(
                profile_dir, configuration, profile_lease=profile_lease, provider_factories_override=(),
            )
        finally:
            runtime_resources.subprocess.run = original_run
        built.probe_calls = calls
        return built

    return factory


@pytest.mark.parametrize(
    "run_outcome,expected_label",
    [
        (subprocess.TimeoutExpired("w32tm", 5), "PROBE_TIMEOUT"),
        (_completed(0, b"rejected without any offset\n"), "OFFSET_MISSING"),
    ],
)
def test_clock_failure_classification_reaches_the_real_workbench_status(
    tmp_path, run_outcome, expected_label,
) -> None:
    """Real constructor -> real factory -> real status -> real Workbench."""
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile,
        lease,
        resource_factory=_probe_transport_only_factory(run_outcome),
    )
    try:
        result = bootstrap.start_paper_application(
            command_key="clock-diagnostic-open",
        )
        assert result["status"] == "NOT_READY"
        # The trusted probe really ran and really failed at resource
        # construction; the Start steps stay fail-closed with no RESUME.
        assert "resume" not in result["steps"]
        assert result["broker_capability"] is False
        assert result["live_capability"] is False
        application = bootstrap.paper_application
        assert application is not None

        from aq_next.paper_runtime_resources import (
            LocalBoundedClock,
            WindowsNtpClock,
        )

        # The ledger clock is the real product local clock, not a test
        # double, and it carries the classification from the real probe.
        ledger_clock = application._runtime._ledger.clock
        assert type(ledger_clock) is LocalBoundedClock
        assert not isinstance(ledger_clock, WindowsNtpClock)
        assert ledger_clock.clock_initialization_failure == expected_label

        status = application.status()
        assert status["status"] == "NOT_READY"
        assert status["clock"]["trusted"] is False
        assert status["clock"]["code"] == "TRUSTED_CLOCK_NOT_READY"
        assert status["clock"]["provider"] is None
        assert status["clock"]["initialization_failure"] == expected_label
        assert "TRUSTED_CLOCK_NOT_READY" in status["reasons"]

        state = bootstrap_workbench_for(bootstrap).status()
        projected = state["application"]["clock"]
        assert projected["trusted"] is False
        assert projected["code"] == "TRUSTED_CLOCK_NOT_READY"
        assert projected["initialization_failure"] == expected_label
        assert state["readiness"]["clock"] is False
        assert state["user_paper_uat"] == "NOT_READY"

        # A repeated status and a commit-clock reading stay side-effect
        # free: no new probe transport call can appear after construction.
        application.status()
        ledger_clock()
        assert ledger_clock.clock_initialization_failure == expected_label
    finally:
        bootstrap.close()
        lease.close()


def test_normal_ready_host_has_no_stale_initialization_failure(tmp_path) -> None:
    """A normally ready host exposes no stale label."""
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory(),
    )
    try:
        result = bootstrap.start_paper_application(command_key="ready-host")
        assert result["status"] == "STARTED"
        status = bootstrap.paper_application.status()
        assert "initialization_failure" not in status["clock"]
        state = bootstrap_workbench_for(bootstrap).status()
        assert "initialization_failure" not in state["application"]["clock"]
    finally:
        bootstrap.close()
        lease.close()


def test_missing_or_malformed_metadata_omits_field_or_degrades_to_unknown(tmp_path):
    """Legacy metadata stays absent; hostile metadata never leaks text."""
    from types import SimpleNamespace

    from aq_next.paper_application import PaperApplication
    from aq_next.paper_runtime_resources import LocalBoundedClock

    def make_app(clock):
        app = object.__new__(PaperApplication)
        app._lock = threading.RLock()
        app._closed = False
        app._closing = False
        app._close_research_quiesced = False
        app._profile_lease = None
        app._runtime_qualification_resources = None
        app._runtime = SimpleNamespace(
            _ledger=SimpleNamespace(clock=clock),
            status=lambda: {
                "mode": "PAPER", "broker_capability": False,
                "live_capability": False,
                "ledger": {"policy_bindings": {"test-policy": {}}},
            },
        )
        app._scheduler = SimpleNamespace(status=lambda: {
            "mode": "PAPER", "broker_capability": False, "live_capability": False,
        })
        app._spec = SimpleNamespace(
            account_id="legacy-account", account_configuration_digest=None,
            model_ready=False, real_data_ready=False, trusted_clock_ready=False,
            paper_fill_ready=False,
            policy=SimpleNamespace(policy_id="test-policy"),
        )
        app._team_runner = None
        app._auto_tick = False
        app._scheduler_thread = None
        app._scheduler_error = None
        app._evidence_backoff = SimpleNamespace(snapshot=lambda: [])
        app._risk_snapshot_day = None
        app._risk_snapshot_error = None
        app._risk_hub_error = None
        return app

    # Missing legacy metadata keeps the field omitted entirely.
    legacy = LocalBoundedClock()
    assert "initialization_failure" not in make_app(legacy).status()["clock"]

    hostile = LocalBoundedClock()
    object.__setattr__(
        hostile,
        "_clock_initialization_failure",
        {"evil": "w32tm output SECRET-SENTINEL-1"},
    )
    assert (
        make_app(hostile).status()["clock"]["initialization_failure"]
        == "UNKNOWN"
    )

    object.__setattr__(
        hostile,
        "_clock_initialization_failure",
        "raw w32tm output SECRET-SENTINEL-2",
    )
    assert (
        make_app(hostile).status()["clock"]["initialization_failure"]
        == "UNKNOWN"
    )

    class ExplodingClock(LocalBoundedClock):
        @property
        def clock_initialization_failure(self):
            raise RuntimeError("SECRET-SENTINEL-3")

    assert (
        "initialization_failure"
        not in make_app(ExplodingClock()).status()["clock"]
    )
