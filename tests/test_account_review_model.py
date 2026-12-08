"""Controlled model calls for the bound, budgeted account-review advisory."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime
from decimal import Decimal
import hashlib
import json
from pathlib import Path
from threading import Event, Thread

from aq_next.data.snapshots import SnapshotStore
from aq_next.paper_application import create_paper_application
from aq_next.paper_runtime_resources import PaperRuntimeReadinessCapability
from aq_next.paper_scheduler import BoundedClock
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
from aq_next.research.account_review import service_for_bound_host
from aq_next.persistence.ledger import ClockReading

from test_paper_application import _spec, _write_profile_manifest


class _Clock:
    value = "2026-09-15T18:01:00+08:00"

    def __call__(self):
        point = datetime.fromisoformat(self.value)
        return ClockReading(point, point, "ACCOUNT_REVIEW_CONTROLLED_CLOCK")


class _Response:
    def __init__(self, payload):
        self._body = json.dumps(payload).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        return False

    def read(self, limit=-1):
        return self._body if limit < 0 else self._body[:limit]

    def geturl(self):
        return "http://127.0.0.1:9999/v1/chat/completions"


class _RecordingOpener:
    def __init__(self, *, failure=None, entered=None, release=None):
        self.failure = failure
        self.entered = entered
        self.release = release
        self.calls = []

    def __call__(self, request, *, timeout):
        self.calls.append((request, timeout))
        if self.entered is not None:
            self.entered.set()
            if self.release is not None and not self.release.wait(30):
                raise TimeoutError("controlled transport wait expired")
        if self.failure is not None:
            raise self.failure
        return _Response({
            "choices": [{"message": {"content": "账面事实已汇总；缺失数据仍需补齐。"}}],
            "usage": {"completion_tokens": 14},
        })


def _application(tmp_path: Path, lease_factory, opener):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = lease_factory(profile)
    spec = replace(_spec(), model_ready=True)
    _write_profile_manifest(profile, spec)
    budget = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
    budget.register_grant(BudgetGrant(
        "app-model@1", 1, "app-model-account", BudgetKind.MODEL, "USD",
        Decimal("20"), Decimal("1"), 20, 128,
    ))
    client = BudgetedModelClient(
        store=budget,
        grant_id="app-model@1",
        provider_config=LLMProviderConfig(
            "openai-compatible", "http://127.0.0.1:9999/v1",
            "fixture-model", "fixture-model", 30, 2,
        ),
        api_key="controlled-test-only",
        evidence=ModelServiceEvidence(
            EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, spec.model_provider_id,
        ),
        request_worst_cost="1",
        max_output_tokens=128,
        timeout_seconds=2,
        opener=opener,
    )
    clock = _Clock()
    application = create_paper_application(
        profile_dir=profile,
        profile_lease=lease,
        spec=spec,
        snapshot_store=SnapshotStore(profile / "imports", profile_lease=lease),
        budget_client=client,
        ledger_clock=clock,
        research_clock=lambda: datetime.fromisoformat(clock.value),
        snapshot_resolver=lambda _task: None,
        readiness_capability=PaperRuntimeReadinessCapability(
            model_ready=True,
            data_ready=False,
            trusted_clock_ready=False,
            model_evidence="CONTROLLED_TEST_SERVER",
            data_evidence="",
            clock_evidence="",
            paper_fill_ready=False,
            fill_evidence="",
        ),
    )
    return application, profile, lease, budget, spec


def _hash_if_file(path: Path):
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None


def _service(application, profile, lease):
    return service_for_bound_host(
        profile, lease, application.spec.account_id,
        paper_application=application,
    )


def _today():
    from zoneinfo import ZoneInfo

    return datetime.now(ZoneInfo("Asia/Shanghai")).date().isoformat()


def test_bound_application_uses_budgeted_client_and_keeps_financial_owners_unchanged(
    tmp_path, isolated_profile_lease_factory,
):
    opener = _RecordingOpener()
    application, profile, _lease, budget, spec = _application(
        tmp_path, isolated_profile_lease_factory, opener,
    )
    try:
        risk_owner_before = application._risk_components
        names = (
            "paper.sqlite3", "paper-risk.sqlite3", "strategy-workspace.sqlite3",
            "research-team-records.sqlite3",
        )
        before = {name: _hash_if_file(profile / name) for name in names}
        configuration_hash = _hash_if_file(profile / "paper-profile.json")
        calls_before = budget.state(spec.model_grant_id).used_calls
        service = _service(application, profile, _lease)

        response = service.execute("generate", {"date": _today()})
        report = response["report"]
        judgment = report["sections"]["judgment_and_deviations"]

        assert judgment["status"] == "GENERATED"
        assert judgment["text"] == "账面事实已汇总；缺失数据仍需补齐。"
        usage = judgment["usage"]
        assert usage["request_id"].startswith("account-review-")
        assert usage["budget_owner"] == "PaperApplication.strategy_model_client"
        assert usage["grant_id"] == spec.model_grant_id
        assert usage["grant_version"] == spec.model_grant_version
        assert usage["model_account_id"] == spec.model_account_id
        assert usage["provider_id"] == spec.model_provider_id
        assert usage["purpose"] == "ACCOUNT_REVIEW_ADVISORY"
        assert usage["output_tokens"] == 14
        assert usage["reserved_cost"] == "1"
        assert budget.state(spec.model_grant_id).used_calls == calls_before + 1
        assert len(opener.calls) == 1

        request = opener.calls[0][0]
        body = json.loads(request.data.decode("utf-8"))
        prompt_facts = json.loads(body["messages"][1]["content"])
        assert set(prompt_facts) == {"date", "sections", "missing", "limitations"}
        assert b"controlled-test-only" not in request.data
        assert report["sections"]["orders_and_fills"]["order_count"] == 0
        assert report["sections"]["orders_and_fills"]["fill_count"] == 0
        assert application.spec.strategy_version == spec.strategy_version
        assert application._risk_components is risk_owner_before
        assert _hash_if_file(profile / "paper-profile.json") == configuration_hash
        assert {name: _hash_if_file(profile / name) for name in names} == before
    finally:
        application.close()


def test_provider_failure_persists_facts_without_false_explanation(
    tmp_path, isolated_profile_lease_factory,
):
    opener = _RecordingOpener(failure=OSError("controlled transport failure"))
    application, profile, lease, _budget, _specification = _application(
        tmp_path, isolated_profile_lease_factory, opener,
    )
    try:
        service = _service(application, profile, lease)
        report = service.execute("generate", {"date": _today()})["report"]
        judgment = report["sections"]["judgment_and_deviations"]
        assert judgment["status"] == "FAILED"
        assert judgment["reason"] == "MODEL_EXPLANATION_UNAVAILABLE"
        assert judgment["text"] is None
        assert report["sections"]["orders_and_fills"]["order_count"] == 0
        assert service.execute("get", {"review_id": report["review_id"]})["report"] == report
        assert service.execute("list", {"limit": 10})["reports"][0]["review_id"] == report["review_id"]
        assert len(opener.calls) == 1
        assert "controlled transport failure" not in json.dumps(report, ensure_ascii=False)
    finally:
        application.close()


def test_busy_advisory_does_not_invalidate_active_permit_and_can_retry(
    tmp_path, isolated_profile_lease_factory,
):
    opener = _RecordingOpener()
    application, profile, lease, budget, spec = _application(
        tmp_path, isolated_profile_lease_factory, opener,
    )
    try:
        service = _service(application, profile, lease)
        calls_before = budget.state(spec.model_grant_id).used_calls
        with application._intervention_gate.automatic_run() as permit:
            assert permit is not None
            blocked = service.execute("generate", {"date": _today()})["report"]
            judgment = blocked["sections"]["judgment_and_deviations"]
            assert judgment["status"] == "BLOCKED"
            assert judgment["reason"] == "MODEL_BUSY_RETRY"
            assert judgment["text"] is None
            assert opener.calls == []
            assert budget.state(spec.model_grant_id).used_calls == calls_before
            application._intervention_gate.assert_permit(permit)

        retried = service.execute("generate", {"date": _today()})["report"]
        retry_judgment = retried["sections"]["judgment_and_deviations"]
        assert retry_judgment["status"] == "GENERATED"
        assert retried["revision"] == blocked["revision"] + 1
        assert retry_judgment["usage"]["request_id"] != (
            "account-review-" + blocked["source_digest"][:32]
        )
        assert len(opener.calls) == 1
        assert budget.state(spec.model_grant_id).used_calls == calls_before + 1
    finally:
        application.close()


def test_financial_scheduler_continues_while_account_review_model_call_waits(
    tmp_path, isolated_profile_lease_factory,
):
    entered = Event()
    release = Event()
    opener = _RecordingOpener(entered=entered, release=release)
    application, profile, lease, _budget, _specification = _application(
        tmp_path, isolated_profile_lease_factory, opener,
    )
    try:
        service = _service(application, profile, lease)
        risk_owner_before = application._risk_components
        # Materialize the original pump's presentation cursors before the
        # byte baseline. The pump below still owns this projection; the
        # advisory operation must not change any financial store bytes.
        application._catch_up_event_projection(risk_owner_before)
        names = (
            "paper.sqlite3", "paper-risk.sqlite3", "strategy-workspace.sqlite3",
            "research-team-records.sqlite3",
        )
        before = {name: _hash_if_file(profile / name) for name in names}
        configuration_hash = _hash_if_file(profile / "paper-profile.json")
        financial_steps = []
        application._host_recovery_pending = lambda: False
        application._ensure_host_recovery_current = lambda: (
            financial_steps.append("host_recovery") or {"validated": True}
        )
        application._prepare_host_recovery = lambda: (
            financial_steps.append("host_recovery") or {"validated": True}
        )
        application._process_pending_fills = lambda *args, **kwargs: financial_steps.append("pending_fills")
        application._risk_settlement_tick = lambda **kwargs: financial_steps.append("approved_risk")
        application._risk_next_day_recheck = lambda: financial_steps.append("risk_recovery")
        application._safe15_observe_due = lambda reading: financial_steps.append("safe_risk_observation")
        outcomes = []
        errors = []

        def generate():
            try:
                outcomes.append(service.execute("generate", {"date": _today()}))
            except BaseException as exc:
                errors.append(exc)

        worker = Thread(target=generate, name="account-review-controlled-model")
        worker.start()
        assert entered.wait(5)
        assert application._account_review_model_active is True
        gate = application._intervention_gate
        observation_epoch = gate.observation_epoch()
        assert observation_epoch is not None
        with gate.automatic_run() as permit:
            assert permit is None
        with gate.team_recovery_run(
            subject_id="a" * 64, attempt_id="controlled-attempt",
            task_id="controlled-recovery", ledger_version=1,
        ) as permit:
            assert permit is None
        assert gate.has_advisory_model_call() is True
        assert gate.observation_epoch() == observation_epoch
        assert application._scheduler_iteration_body() is None
        assert "pending_fills" in financial_steps
        assert "host_recovery" in financial_steps
        assert "approved_risk" in financial_steps
        assert "risk_recovery" in financial_steps
        assert "safe_risk_observation" in financial_steps
        assert application._scheduler_iteration_active == 0
        assert application._account_review_model_active is True
        try:
            # A direct tick also performs its deterministic preflight/status
            # work, then waits only the new model-backed research dispatch.
            clock_point = datetime.now().astimezone()
            tick = application.tick(
                BoundedClock(clock_point, clock_point, "CONTROLLED_TEST_CLOCK", trusted=False),
            )
            assert tick["skip_reason"] == (
                "ACCOUNT_REVIEW_MODEL_ACTIVE"
            )
        finally:
            release.set()
        worker.join(10)

        assert not worker.is_alive()
        assert not errors
        assert outcomes[0]["report"]["sections"]["judgment_and_deviations"]["status"] == "GENERATED"
        assert application._account_review_model_active is False
        assert len(opener.calls) == 1
        assert application.spec.strategy_version == _spec().strategy_version
        assert application._risk_components is risk_owner_before
        assert _hash_if_file(profile / "paper-profile.json") == configuration_hash
        assert {name: _hash_if_file(profile / name) for name in names} == before
    finally:
        release.set()
        application.close()
