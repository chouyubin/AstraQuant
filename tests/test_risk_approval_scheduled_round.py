from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from decimal import Decimal
import hashlib
import sqlite3

from test_automatic_paper_runner import _Clock, _policy, _snapshot_bytes, model_server  # noqa: F401

from aq_next.data.snapshots import SnapshotStore
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.risk_policy_store import RiskPolicyStore
from aq_next.paper_application import (
    _APPLICATION_TOKEN,
    PaperApplication,
    PaperApplicationSpec,
    _ScheduledResearchRunner,
)
from aq_next.paper_scheduler import BoundedClock, PaperScheduler, ScheduleManifest
from aq_next.paper_session import PaperSessionStore
from aq_next.persistence.ledger import PaperLedgerStore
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
from aq_next.runtime import ApplicationRuntime


def _bounded(lower: str) -> BoundedClock:
    point = datetime.fromisoformat(lower)
    return BoundedClock(point, point, "CONTROLLED_TEST_CLOCK")


def test_confirmed_policy_applies_only_to_the_next_real_scheduler_round(
    model_server, tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    server, url = model_server
    profile = tmp_path / "scheduled-risk-approval"
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    clock = _Clock()
    budget_store = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
    budget_store.register_grant(BudgetGrant(
        "automatic-model@1", 1, "automatic-model-account", BudgetKind.MODEL, "USD",
        Decimal("5"), Decimal("1"), 5, 128,
    ))
    budget_client = BudgetedModelClient(
        store=budget_store,
        grant_id="automatic-model@1",
        provider_config=LLMProviderConfig(
            "openai-compatible", url, "controlled-model", "controlled-model", 30, 2,
        ),
        api_key="controlled-test-secret",
        evidence=ModelServiceEvidence(
            EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "CONTROLLED_TEST_SERVER",
        ),
        request_worst_cost="1",
        max_output_tokens=128,
        timeout_seconds=2,
    )
    snapshot_store = SnapshotStore(profile / "imports", profile_lease=lease)
    policy = _policy()
    calendar_days = ("2026-09-15", "2026-09-16")
    ledger = PaperLedgerStore(
        profile / "paper.sqlite3",
        policies={policy.policy_id: policy},
        calendars={"automatic-calendar@1": calendar_days},
        clock=clock,
        profile_lease=lease,
    )
    ledger.initialize("automatic-paper", "10000.00", origin="SYNTHETIC")
    ledger.control("controlled-start", 0, "resume")
    coordinator = PaperCoordinator(
        ledger, profile / "jobs.sqlite3", profile_lease=lease,
    )
    coordinator.initialize_storage()
    configuration_digest = hashlib.sha256(b"controlled-risk-round-test").hexdigest()
    session_store = PaperSessionStore.create(
        profile,
        profile_lease=lease,
        ledger_state=ledger.snapshot(),
        strategy_version="AUTOMATIC-STRATEGY@1",
        configuration_digest=configuration_digest,
        jobs_path=coordinator.jobs_path,
    )
    runtime = ApplicationRuntime(
        profile_dir=profile,
        snapshot_store=snapshot_store,
        budget_client=budget_client,
        ledger=ledger,
        coordinator=coordinator,
        strategy_version="AUTOMATIC-STRATEGY@1",
        research_clock=lambda: datetime.fromisoformat(clock.value),
        session_store=session_store,
    )
    snapshot = runtime.import_snapshot(
        _snapshot_bytes(),
        cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
        synthetic=True,
    )
    schedule = ScheduleManifest(
        "automatic-schedule@1",
        1,
        "automatic-calendar@1",
        calendar_days,
        ("10:00:00", "10:01:00"),
        "09:30:00",
        "11:30:00",
        "11:30:00",
        max_lateness_seconds=120,
    )
    spec = PaperApplicationSpec(
        mode="PAPER",
        account_id="automatic-paper",
        initial_cash="10000.00",
        strategy_version="AUTOMATIC-STRATEGY@1",
        policy=policy,
        calendar_id="automatic-calendar@1",
        calendar_days=calendar_days,
        schedule=schedule,
        symbols=("600519.SH",),
        model_grant_id="automatic-model@1",
        model_grant_version=1,
        model_account_id="automatic-model-account",
        model_name="controlled-model",
        model_provider_id="CONTROLLED_TEST_SERVER",
        data_binding_id="controlled-data@1",
        clock_binding_id="controlled-clock@1",
        real_data_ready=True,
        trusted_clock_ready=True,
    )
    runner = _ScheduledResearchRunner(
        runtime,
        spec,
        lambda: datetime.fromisoformat(clock.value),
        lambda _task: snapshot,
    )
    scheduler = PaperScheduler.create(
        profile,
        profile_lease=lease,
        manifest=schedule,
        command_key="create-risk-approval-schedule",
        runner=runner,
    )
    # Product binds the scheduler that owns the emergency latch before any
    # guarded round runs; without it the tick fails before model dispatch.
    runtime.bind_emergency_control_owner(scheduler)
    application = PaperApplication(
        profile_dir=profile,
        spec=spec,
        runtime=runtime,
        scheduler=scheduler,
        resource_closers=(),
        graph_runner=None,
        event_resolver=None,
        release_registry=lambda: None,
        auto_tick=False,
        _token=_APPLICATION_TOKEN,
        profile_lease=lease,
    )
    first_task_key = scheduler.status()["next_task_key"]
    server.blocked_tasks.add(first_task_key)
    first_clock = "2026-09-15T10:00:30+08:00"
    clock.value = first_clock
    first_result = []
    first_error = []

    def run_first_round():
        try:
            with application._intervention_gate.automatic_run() as permit:
                assert permit is not None
                first_result.append(scheduler.tick(_bounded(first_clock)))
        except BaseException as exc:  # surface background runner failures in the test thread
            first_error.append(exc)

    worker = ThreadPoolExecutor(max_workers=1)
    future = worker.submit(run_first_round)
    try:
        assert server.started.wait(timeout=5), "first real scheduler round did not reach model dispatch"
        hub = application._ensure_risk_hub()
        store = hub["policy_store"]
        assert store.read(spec.account_id)["risk_policy_version"] == 1

        monkeypatch.setattr(
            "aq_next.execution.risk_policy_store._utc_now_iso",
        lambda: "2026-09-15T02:00:45+00:00",
        )
        preview = store.preview_next_round(spec.account_id, 1, {"mode": "RESEARCH_ONLY"})
        approval = store.confirm_next_round(
            spec.account_id,
            1,
            {"mode": "RESEARCH_ONLY"},
            approval_id="confirmed-during-first-round",
            candidate_digest=preview["candidate_digest"],
            confirmation="USER_INTENT",
        )
        assert approval["status"] == "PENDING"
        assert store.read(spec.account_id)["risk_policy_version"] == 1
        assert scheduler.status()["last_task"]["task_key"] == first_task_key
        assert scheduler.status()["last_task"]["status"] == "RUNNING"
    finally:
        server.release.set()
        future.result(timeout=10)
        worker.shutdown(wait=True)

    assert first_error == []
    first = first_result[0]
    assert first["status"] == "SUCCEEDED"
    assert store.read(spec.account_id)["risk_policy_version"] == 1
    state_after_first = ledger.snapshot()
    assert len(state_after_first["orders"]) == 1
    first_order = next(iter(state_after_first["orders"].values()))
    assert first_order["risk_admission"]["risk_policy_version"] == 1
    assert first_order["state"] == "ACCEPTED"

    second_clock = "2026-09-15T10:01:30+08:00"
    clock.value = second_clock
    with application._intervention_gate.automatic_run() as permit:
        assert permit is not None
        second = scheduler.tick(_bounded(second_clock))
    second_task_key = second["task_key"]
    assert second_task_key != first_task_key
    # The original coordinator gate refuses the model's BUY under version 2;
    # current Scheduler receipts classify that refused automatic acceptance as FAILED.
    assert second["status"] == "FAILED"
    assert second["outcome"]["automatic_acceptances"][0]["error"]["code"] == "STRICT_RESEARCH_ONLY_ACTIVE"
    current = store.read(spec.account_id)
    assert current["risk_policy_version"] == 2
    assert current["policy"]["mode"] == "RESEARCH_ONLY"
    assert store.activation_status(spec.account_id)["pending"] is None
    assert len(ledger.snapshot()["orders"]) == 1

    # The original first-round check remains a no-op when retried after its
    # mid-round approval; a cold Store wrapper replays the second-round receipt.
    first_replay = store.apply_pending_for_round(
        spec.account_id, first_task_key, confirmation_cutoff_at=first_clock,
    )
    assert first_replay == {
        "status": "NO_PENDING", "round_key": first_task_key, "replayed": True,
    }
    last_task = scheduler.status()["last_task"]
    assert last_task["task_key"] == second_task_key
    cold_store = RiskPolicyStore(profile / "paper-risk.sqlite3", profile_lease=lease)
    second_replay = cold_store.apply_pending_for_round(
        spec.account_id,
        second_task_key,
        confirmation_cutoff_at=last_task["clock_lower"],
    )
    assert second_replay["status"] == "APPLIED"
    assert second_replay["application_receipt"]["replayed"] is True
    with sqlite3.connect(profile / "paper-risk.sqlite3") as db:
        assert db.execute(
            "SELECT COUNT(*) FROM risk_policy_audit WHERE account_id=?", (spec.account_id,),
        ).fetchone()[0] == 1

    scheduler.close()
