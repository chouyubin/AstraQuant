from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal
import hashlib
import json
from pathlib import Path

import pytest

import test_research_team_v2_five_roles as team_fixtures
import test_paper_scheduler as scheduler_fixtures
from test_runtime_chain import CALENDAR, _policy, _profile, _snapshot_bytes

from aq_next.contracts import digest
from aq_next.data.snapshots import SnapshotStore
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.persistence.ledger import ClockReading, PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.paper_scheduler import PaperScheduler, PaperSchedulerError
from aq_next.paper_session import create_paper_runtime, recover_paper_runtime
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
from aq_next.research.decision_pipeline import ResearchIntent, ResearchTask, research_task_payload
from aq_next.research.team import MODEL_ROLE_IDS, ROLE_SPEC_VERSION, RUN_COMPLETED, ResearchTeamRunner
from aq_next.research.team_binding import (
    BINDING_SCHEMA_ID,
    MARKET_PAPER_ROLES,
    MARKET_PAPER_STRATEGY,
    ROLE_DEPENDENCIES,
    build_team_binding,
    expected_role_wire_body,
    model_roles_for_strategy,
    role_dependencies_for_strategy,
)
from aq_next.research.team_records import TeamRecordStore
from aq_next.research.team_runtime import (
    PaperTeamRunContext,
    PaperTeamRuntimeError,
    expected_team_run_id,
    verify_completed_team_run,
)
from aq_next.runtime import (
    ApplicationRuntime,
    ApplicationRuntimeError,
    ResearchProvenance,
    RuntimeResearchResult,
    _fingerprint,
    _research_result_fingerprint,
    _research_result_unsigned,
    research_result_payload,
)

import os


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


_TASK_START = "2026-09-15T14:59:00+08:00"
_BINDING_START = "2026-09-15T14:59:01+08:00"
_RUNNER_NOW = "2026-09-15T14:59:02+08:00"
_ATTEMPT_DONE = "2026-09-15T14:59:10+08:00"
_TASK_EXPIRY = "2026-09-16T09:15:00+08:00"
_CONFIG_DIGEST = "c" * 64
_UNUSED_MODEL_URL = "http://127.0.0.1:1/v1"


class _LedgerClock:
    value = _TASK_START

    def __call__(self):
        current = datetime.fromisoformat(self.value)
        return ClockReading(current, current, "SOURCE_FIXTURE")

    def commit_reading(self):
        return self()


class _TeamFactory:
    def __init__(self, store: TeamRecordStore, *, tamper: str | None = None,
                 binding_reading: ClockReading | None = None,
                 completion_readings: tuple[ClockReading, ...] | None = None):
        self.store = store
        self.tamper = tamper
        self.binding_reading = binding_reading or ClockReading(
            datetime.fromisoformat(_BINDING_START), datetime.fromisoformat(_RUNNER_NOW), "SOURCE_FIXTURE"
        )
        self.completion_readings = completion_readings or tuple(
            ClockReading(
                datetime.fromisoformat(f"2026-09-15T14:59:{second:02d}+08:00"),
                datetime.fromisoformat(f"2026-09-15T14:59:{second + 1:02d}+08:00"),
                "SOURCE_FIXTURE",
            )
            for second in (11, 13, 15, 17, 19)
        )
        self.prepare_calls = 0
        self.router = None
        self.runner = None
        self.binding = None
        self.context_store = None

    def prepare(self, task, evidence, evidence_refs, *, trusted_runtime_identity, model_grant_identity):
        self.prepare_calls += 1
        route = team_fixtures._route()
        role_digests = team_fixtures.research_team_v2_role_digests(task, compact=True)
        roles = [{
            "role_id": role_id,
            "order": index,
            "depends_on": list(role_dependencies_for_strategy(task.strategy_version, role_id)),
            **role_digests[role_id],
            "primary": route,
            "fallbacks": [],
        } for index, role_id in enumerate(model_roles_for_strategy(task.strategy_version), 1)]
        run_id = ResearchTeamRunner._run_id(task, ROLE_SPEC_VERSION)
        payload = {
            "schema_id": BINDING_SCHEMA_ID,
            "run_id": run_id,
            "task_id": task.task_id,
            "task_payload_digest": digest(research_task_payload(task)),
            "snapshot_id": task.snapshot_id,
            "snapshot_hash": evidence["snapshot_hash"],
            "evidence_digest": digest(evidence),
            **dict(trusted_runtime_identity),
            "strategy_version": task.strategy_version,
            "preset_id": "source-fixed-config@1",
            "preset_version": "fixture@1",
            # This controlled V2 factory models the active account configuration
            # digest consumed by Runtime's V3 activation adapter.
            "preset_digest": _CONFIG_DIGEST,
            "preset_qualification": "FIXED_CONFIGURATION_REFERENCE",
            "created_at": self.binding_reading.lower.isoformat(),
            "expires_at": task.expires_at,
            "role_spec_version": ROLE_SPEC_VERSION,
            "roles": roles,
            "usage_grant": {
                "grant_id": model_grant_identity[0],
                "version": model_grant_identity[1],
                "account_id": model_grant_identity[2],
            },
        }
        if self.tamper == "account":
            payload["account_id"] = "other-paper-account"
        elif self.tamper == "profile":
            payload["profile_id"] = "other-profile"
        elif self.tamper == "account_profile_binding":
            payload["account_profile_binding_id"] = "other-account-profile-binding"
        elif self.tamper == "grant":
            payload["usage_grant"]["grant_id"] = "other-model-grant"
        elif self.tamper == "time":
            payload["created_at"] = _TASK_START
        elif self.tamper == "evidence":
            payload["evidence_digest"] = "0" * 64
        self.binding = build_team_binding(payload)
        if self.tamper == "store":
            target_store = TeamRecordStore(self.store.path.parent / "other-profile", profile_lease=_lease_support.at(self.store.path.parent / 'other-profile'))
        else:
            target_store = self.store
        self.context_store = target_store

        # This runtime test uses the shared SOURCE-only router fixture. Adapt
        # its legacy START/2 append seam to the current START/3 storage
        # contract, deriving the complete canonical body from the persisted
        # request and frozen route just as TeamRoleRouter does before sending.
        def persist_v3(start):
            binding_record = target_store.get_binding(start["run_id"])
            role = next(row for row in binding_record["roles"] if row["role_id"] == start["role_id"])
            route = [role["primary"], *role["fallbacks"]][start["route_index"]]
            request = next(
                row["request"] for row in target_store.list_requests(start["run_id"])
                if row["request"]["request_id"] == start["request_id"]
            )
            wire_body = expected_role_wire_body(
                route, request["messages"], request["response_format"],
            )
            wire_bytes = json.dumps(
                wire_body, ensure_ascii=False, sort_keys=True,
                separators=(",", ":"), allow_nan=False,
            ).encode("utf-8")
            return target_store.put_attempt_started_v3_once({
                **start,
                "record_schema": "AQN-TEAM-ROLE-ATTEMPT-START/3",
                "wire_body": wire_body,
                "body_digest": hashlib.sha256(wire_bytes).hexdigest(),
            })

        target_store.put_attempt_started_v2_once = persist_v3
        self.router = team_fixtures.SourceRoleRouter(target_store, run_id=run_id)
        self.runner = ResearchTeamRunner(
            role_spec_version=ROLE_SPEC_VERSION, record_store=target_store, role_router=self.router,
        )
        index = 0

        def read_completion():
            nonlocal index
            value = self.completion_readings[min(index, len(self.completion_readings) - 1)]
            index += 1
            return value

        return PaperTeamRunContext(
            self.binding, self.runner, target_store, self.binding_reading, read_completion,
        )


def _build_runtime(tmp_path: Path, url: str, *, tamper: str | None = None,
                   strategy_version: str = "B-SYNTHETIC@1",
                   binding_reading: ClockReading | None = None,
                   completion_readings: tuple[ClockReading, ...] | None = None,
                   profile=None, replay_clock=None):
    if profile is None:
        profile = tmp_path / "paper-profile"
        profile.mkdir()
    clock = replay_clock if replay_clock is not None else _LedgerClock()
    policy = _policy()
    budget_store = BudgetStore(profile / "model-budget.sqlite3", profile_lease=_lease_support.for_path(profile / 'model-budget.sqlite3'))
    budget_store.register_grant(BudgetGrant(
        "runtime-model@1", 1, "runtime-paper", BudgetKind.MODEL, "USD",
        Decimal("20"), Decimal("1"), 20, 128,
    ))
    client = BudgetedModelClient(
        store=budget_store, grant_id="runtime-model@1",
        provider_config=LLMProviderConfig("openai-compatible", url, "fixture-model", "fixture-model", 30, 2),
        api_key="source-fixture-secret",
        evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "SOURCE_FIXTURE"),
        request_worst_cost="1", max_output_tokens=128, timeout_seconds=2,
    )
    snapshots = SnapshotStore(profile / "imports", profile_lease=_lease_support.for_import_dir(profile / 'imports'))
    ledger = PaperLedgerStore(
        profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={policy.policy_id: policy},
        calendars={"runtime-calendar@1": CALENDAR}, clock=clock,
    )
    ledger.initialize("runtime-paper", "10000.00", origin="SYNTHETIC")
    ledger.control("source-resume", 0, "resume")
    coordinator = PaperCoordinator(ledger, profile / "jobs.sqlite3", profile_lease=ledger.profile_lease)
    store = TeamRecordStore(profile, profile_lease=_lease_support.at(profile))
    def valuation_resolver(instrument_ids, target_date):
        state = ledger.snapshot()
        marks = [{
            "instrument_id": instrument_id, "price": "10.00", "provider_id": "SOURCE_MARKS",
            "price_basis": "RAW", "event_time": target_date + "T14:59:00+08:00",
            "raw_row_digest": hashlib.sha256(instrument_id.encode()).hexdigest(),
        } for instrument_id in instrument_ids]
        unsigned = {
            "schema": "AQN-PAPER-VALUATION-MARKS/1", "account_id": state["account_id"],
            "ledger_version": state["version"], "target_date": target_date,
            "instrument_ids": list(instrument_ids), "marks": marks, "provider_id": "SOURCE_MARKS",
            "clock_origin": "SOURCE_FIXTURE",
        }
        return {**unsigned, "digest": hashlib.sha256(json.dumps(
            unsigned, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")).hexdigest()}
    factory = _TeamFactory(
        store, tamper=tamper, binding_reading=binding_reading,
        completion_readings=completion_readings,
    )
    lease = _lease_support.at(profile)
    runtime = create_paper_runtime(
        profile_dir=profile, profile_lease=lease, snapshot_store=snapshots,
        budget_client=client, ledger=ledger, coordinator=coordinator,
        strategy_version=strategy_version, configuration_digest=_CONFIG_DIGEST,
        research_clock=replay_clock.replay_now if replay_clock is not None else lambda: clock.value,
        decision_schema_version=2,
        team_runner_factory=factory, team_record_store=store, valuation_resolver=valuation_resolver,
    )
    return {
        "profile": profile, "clock": clock, "policy": policy, "budget_store": budget_store,
        "client": client, "snapshots": snapshots, "ledger": ledger,
        "coordinator": coordinator, "store": store, "factory": factory,
        "lease": lease, "runtime": runtime, "valuation_resolver": valuation_resolver,
    }


def _prepare_fixture(monkeypatch, context, *, expires_at: str = _TASK_EXPIRY):
    monkeypatch.setattr(team_fixtures, "NOW", _RUNNER_NOW)
    monkeypatch.setattr(team_fixtures, "DONE", _ATTEMPT_DONE)
    monkeypatch.setattr(team_fixtures, "TASK_EXPIRES", expires_at)
    snapshot = context["runtime"].import_snapshot(
        _snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True,
    )
    original_evidence = context["runtime"]._evidence

    def add_qualified_news(snapshot, instruments):
        evidence, refs = original_evidence(snapshot, instruments)
        for instrument_id in instruments:
            ref = "source-news:" + instrument_id
            evidence["entries"].append({
                "evidence_ref": ref,
                "kind": "NEWS_ANNOUNCEMENT",
                "instrument_id": instrument_id,
                "value": {
                    "status": "NO_EVENT", "available_at": "2026-09-14T17:59:00+08:00",
                    "coverage_start": "2026-09-14", "coverage_end": "2026-09-14", "events": [],
                },
            })
            refs += (ref,)
        return evidence, refs

    context["runtime"]._evidence = add_qualified_news
    return snapshot


def _run(context, snapshot, *, task_id="runtime-team-task", expires_at=_TASK_EXPIRY):
    return context["runtime"].research_snapshot(
        snapshot, task_id=task_id, expires_at=datetime.fromisoformat(expires_at),
        symbols=("600519.SH",), mode="PAPER",
    )


def test_paper_v2_five_roles_session_pair_and_revoked_grant_recovery(tmp_path, monkeypatch):
    context = _build_runtime(tmp_path, _UNUSED_MODEL_URL)
    context["clock"].value = "2026-09-15T14:56:00+08:00"
    snapshot = _prepare_fixture(monkeypatch, context)
    scheduler = PaperScheduler.create(
        context["profile"], profile_lease=context["lease"], manifest=scheduler_fixtures._manifest(),
        command_key="completed-team-owner", runner=lambda _task: pytest.fail("direct research only"),
    )
    try:
        context["runtime"].bind_emergency_control_owner(scheduler)
        result = _run(context, snapshot)
    finally:
        scheduler.close()

    assert result.task.decision_schema_version == 2
    assert result.team_run_id == expected_team_run_id(result.task)
    assert result.team_binding_hash == context["factory"].binding["binding_hash"]
    assert context["factory"].router.external_calls == list(MODEL_ROLE_IDS)
    requests = context["store"].list_requests(result.team_run_id)
    assert len(requests) == len(MODEL_ROLE_IDS)
    assert all(item["result"]["status"] == "SUCCEEDED" for item in requests)
    assert all(item["attempts"][0]["start"]["record_schema"] == "AQN-TEAM-ROLE-ATTEMPT-START/3"
               for item in requests)

    _meta, session_rows = context["runtime"]._session_store.load()
    handle = next(row for row in session_rows if row[0] == "research:" + result.result_id)
    assert handle[2]["result"]["team_run_id"] == result.team_run_id
    assert handle[2]["result"]["team_binding_hash"] == result.team_binding_hash
    assert handle[2]["binding"]["team_run_id"] == result.team_run_id
    assert handle[2]["binding"]["team_binding_hash"] == result.team_binding_hash
    assert context["runtime"].team_reference_for_result(result.result_id) == (
        result.team_run_id, result.team_binding_hash,
    )

    original_calls = tuple(context["factory"].router.external_calls)
    context["budget_store"].revoke_grant("runtime-model@1")
    context["client"].assert_usage_grant_active = lambda: (_ for _ in ()).throw(AssertionError("recovery checked grant"))
    context["lease"].close()
    reopened_lease = _lease_support.at(context["profile"])
    reopened_snapshots = SnapshotStore(
        context["profile"] / "imports", profile_lease=reopened_lease,
    )
    reopened_budget_store = BudgetStore(
        context["profile"] / "model-budget.sqlite3", profile_lease=reopened_lease,
    )
    reopened_client = context["client"]
    reopened_client._store = reopened_budget_store
    reopened_client.assert_usage_grant_active = lambda: (_ for _ in ()).throw(
        AssertionError("recovery checked grant")
    )
    reopened_ledger = PaperLedgerStore(
        context["profile"] / "paper.sqlite3", profile_lease=reopened_lease,
        policies={context["policy"].policy_id: context["policy"]},
        calendars={"runtime-calendar@1": CALENDAR}, clock=context["clock"],
    )
    reopened_coordinator = PaperCoordinator(
        reopened_ledger, context["profile"] / "jobs.sqlite3", profile_lease=reopened_lease,
    )
    reopened_team_store = TeamRecordStore(context["profile"], profile_lease=reopened_lease)
    context["store"] = reopened_team_store
    recovered = recover_paper_runtime(
        profile_dir=context["profile"], profile_lease=reopened_lease,
        snapshot_store=reopened_snapshots, budget_client=reopened_client,
        ledger=reopened_ledger, coordinator=reopened_coordinator,
        strategy_version="B-SYNTHETIC@1", configuration_digest=_CONFIG_DIGEST,
        research_clock=lambda: context["clock"].value, decision_schema_version=2,
        team_runner_factory=context["factory"],
        team_record_store=reopened_team_store,
        valuation_resolver=context["valuation_resolver"],
    )
    restored = next(item for item in recovered.recovered_results() if item.result_id == result.result_id)
    assert (restored.team_run_id, restored.team_binding_hash) == (result.team_run_id, result.team_binding_hash)
    assert recovered.team_reference_for_result(result.result_id) == (result.team_run_id, result.team_binding_hash)
    assert context["factory"].prepare_calls == 1
    assert tuple(context["factory"].router.external_calls) == original_calls

    # A legacy callback-style receipt cannot stand in for the durable five-role @2 journal.
    original_list = context["store"].list_requests
    rows = original_list(result.team_run_id)
    tampered = tuple({
        **item,
        "attempts": tuple({
            **attempt,
            "start": {**attempt["start"], "record_schema": "AQN-TEAM-ROLE-ATTEMPT-START/1"},
        } for attempt in item["attempts"]),
    } for item in rows)
    context["store"].list_requests = lambda _run_id: tampered
    try:
        with pytest.raises(PaperTeamRuntimeError, match="TEAM_RUNTIME_JOURNAL_MISMATCH"):
            verify_completed_team_run(
                context["store"], task=result.task, result_id=result.result_id,
                team_run_id=result.team_run_id, binding_hash=result.team_binding_hash,
                snapshot_hash=result.provenance.snapshot_content_hash,
                runtime_identity={
                    "account_id": context["runtime"]._session_metadata["account_id"],
                    "profile_id": "paper-profile:" + context["runtime"]._session_metadata["profile_binding"],
                    "account_profile_binding_id": context["factory"].binding["account_profile_binding_id"],
                }, intents=result.intents,
            )
    finally:
        context["store"].list_requests = original_list
        reopened_lease.close()


def test_paper_v2_completed_team_hold_does_not_accept_orders(tmp_path, monkeypatch):
    """The generic Team has qualified synthetic NEWS, not a PERSONAL source permit."""
    rationale = "The reviewed evidence supports staying flat."
    original_response = team_fixtures.SourceRoleRouter.response

    def hold_response(role, messages, task):
        response = original_response(role, messages, task)
        if role != "synthesizer":
            return response
        payload = json.loads(response)
        for item in payload["intents"]:
            item.update(action="HOLD", rationale=rationale, target_weight_bps=0)
        return json.dumps(payload)

    monkeypatch.setattr(team_fixtures.SourceRoleRouter, "response", staticmethod(hold_response))
    context = _build_runtime(tmp_path, _UNUSED_MODEL_URL)
    runtime, ledger, clock = context["runtime"], context["ledger"], context["clock"]
    clock.value = "2026-09-15T14:56:00+08:00"
    snapshot = _prepare_fixture(monkeypatch, context)
    scheduler = PaperScheduler.create(
        context["profile"], profile_lease=context["lease"], manifest=scheduler_fixtures._manifest(),
        command_key="completed-hold-owner", runner=lambda _task: pytest.fail("direct research only"),
    )
    try:
        runtime.bind_emergency_control_owner(scheduler)
        book, audit = ledger.snapshot(), ledger.event_facts()
        assert book["orders"] == {} and book["lots"] == []
        assert book["cash"] == book["available_cash"] == "10000.00"
        assert not audit["has_more"]
        # The existing snapshot, valuation fixture and sealed router already
        # support both names. Only the synthesizer's returned content changes.
        instruments = ("CN.SH.600519", "CN.SZ.000001")
        result = runtime.research_snapshot(
            snapshot, task_id="runtime-team-hold", expires_at=datetime.fromisoformat(_TASK_EXPIRY),
            symbols=("600519.SH", "000001.SZ"), mode="PAPER",
        )
        assert result.task.decision_schema_version == 2
        assert result.acceptable_for_paper is True and not result.scope_limitations
        assert result.ledger_version == book["version"]
        assert result.team_run_id == expected_team_run_id(result.task)
        assert result.team_binding_hash == context["factory"].binding["binding_hash"]
        assert tuple(intent.instrument_id for intent in result.intents) == instruments
        for intent in result.intents:
            assert (intent.action, intent.rationale, intent.target_weight_bps) == ("HOLD", rationale, 0)
            assert intent.evidence_refs == (f"instrument:{snapshot.content_hash}:{intent.instrument_id}",)
            assert intent.counter_evidence

        run = context["store"].get_run(result.team_run_id)
        assert (run["status"], run["result_id"], run["team_binding_hash"]) == (
            RUN_COMPLETED, result.result_id, result.team_binding_hash,
        )
        assert run["error"] is None and run["limitations"] == []
        assert run["role_order"] == ["evidence_service", *MODEL_ROLE_IDS]
        calls = [role for role in MODEL_ROLE_IDS for _ in range(1 if role == "synthesizer" else len(instruments))]
        assert context["factory"].router.external_calls == calls
        requests = context["store"].list_requests(result.team_run_id)
        assert len(requests) == len(calls) == 9
        assert all(
            row["result"]["status"] == "SUCCEEDED" and len(row["attempts"]) == 1
            and row["attempts"][0]["start"]["record_schema"] == "AQN-TEAM-ROLE-ATTEMPT-START/3"
            and row["attempts"][0]["result"]["status"] == "SUCCEEDED"
            for row in requests
        )

        clock.value = "2026-09-15T14:59:21+08:00"
        assert datetime.fromisoformat(result.research_completed_at) < clock().lower
        acceptance = dict(target_date="2026-09-16", policy_id=context["policy"].policy_id,
                          calendar_id="runtime-calendar@1")
        hold = {"state": "HOLD", "reason": rationale, "orders_created": 0}
        for instrument in instruments:
            assert runtime.accept_intent(result, instrument_id=instrument, **acceptance) == hold

        session_before_replay = runtime._session_store.load()
        handles = {row[0]: row for row in session_before_replay[1]}
        research = handles["research:" + result.result_id]
        assert runtime.team_reference_for_result(result.result_id) == (result.team_run_id, result.team_binding_hash)
        for instrument in instruments:
            suffix = result.result_id + ":" + instrument
            prepared = handles["acceptance-prepared:" + suffix]
            _key, kind, body, _binding_hash, _seq = handles["acceptance:" + suffix]
            assert kind == "ACCEPTANCE" and prepared[1] == "ACCEPTANCE_PREPARED"
            assert set(body) == {"receipt", "binding"} and body["receipt"] == hold
            binding = body["binding"]
            assert binding["research_binding_hash"] == research[3] and binding["prepared_binding_hash"] == prepared[3]
            assert binding["command_version"] is None and binding["ledger_state_hash"] is None
            command = "intent-" + hashlib.sha256(f"{result.task.task_id}:{instrument}".encode("utf-8")).hexdigest()
            assert ledger.command_receipt(command)["status"] == "ABSENT"

        # Open a new original Session/Runtime on this same live temporary Lease.
        # Replay resolves the persisted coordinator plans, not new research.
        reopened = recover_paper_runtime(
            profile_dir=context["profile"], profile_lease=context["lease"],
            snapshot_store=context["snapshots"], budget_client=context["client"],
            ledger=ledger, coordinator=context["coordinator"], strategy_version=result.task.strategy_version,
            configuration_digest=_CONFIG_DIGEST, research_clock=lambda: clock.value, decision_schema_version=2,
            team_runner_factory=context["factory"], team_record_store=context["store"],
            valuation_resolver=context["valuation_resolver"],
        )
        (restored,) = reopened.recovered_results()
        assert restored == result
        for instrument in instruments:
            assert reopened.accept_intent(restored, instrument_id=instrument, **acceptance) == hold
        assert reopened._session_store.load() == session_before_replay
        assert context["factory"].prepare_calls == 1 and context["factory"].router.external_calls == calls
        assert ledger.snapshot() == book and ledger.event_facts() == audit
    finally:
        scheduler.close()


@pytest.mark.parametrize(
    "tamper", ["account", "profile", "account_profile_binding", "grant", "store", "time"]
)
def test_invalid_team_binding_is_rejected_before_binding_or_dispatch(
    tmp_path, monkeypatch, tamper,
):
    context = _build_runtime(tmp_path, _UNUSED_MODEL_URL, tamper=tamper)
    # Use the shared continuous-session clock so the real owner can be bound
    # without requiring an unrelated close-auction valuation capability.
    context["clock"].value = "2026-09-15T14:56:00+08:00"
    snapshot = _prepare_fixture(monkeypatch, context)
    scheduler = None
    try:
        scheduler = PaperScheduler.create(
            context["profile"], profile_lease=context["lease"],
            manifest=scheduler_fixtures._manifest(),
            command_key="invalid-team-binding-owner", runner=lambda _task: pytest.fail(
                "invalid binding fixture must not dispatch through the scheduler"
            ),
        )
        context["runtime"].bind_emergency_control_owner(scheduler)
        with pytest.raises(ApplicationRuntimeError):
            _run(context, snapshot)
        run_id = expected_team_run_id(ResearchTask(
            "runtime-team-task", context["runtime"]._snapshot_ref(snapshot), "B-SYNTHETIC@1",
            ("CN.SH.600519",), (), _TASK_START, _TASK_EXPIRY, "SYNTHETIC", decision_schema_version=2,
        ))
        assert context["store"].get_binding(run_id) is None
        assert context["factory"].router is None or context["factory"].router.external_calls == []
        assert context["factory"].prepare_calls == 1
    finally:
        if scheduler is not None:
            scheduler.close()
        context["lease"].close()


@pytest.mark.parametrize("failure_kind,expected", [
    ("original", "DISCLOSURE_SOURCE_UNAVAILABLE"),
    ("unknown", "TEAM_RUNTIME_FACTORY_FAILED"),
    ("subclass", "TEAM_RUNTIME_FACTORY_FAILED"),
])
def test_original_factory_disclosure_failure_reaches_runtime_without_dispatch(
    tmp_path, monkeypatch, failure_kind, expected,
):
    from aq_next.research.team_factory import PaperTeamFactoryError

    class UntrustedFactoryError(PaperTeamFactoryError):
        pass

    context = _build_runtime(tmp_path, _UNUSED_MODEL_URL)
    # Use the shared continuous-session clock so this owner-wiring fixture does
    # not require an unrelated close-auction valuation capability.
    context["clock"].value = "2026-09-15T14:56:00+08:00"
    snapshot = _prepare_fixture(monkeypatch, context)
    before = context["ledger"].snapshot()
    scheduler = None
    try:
        # Missing-owner remains a pre-dispatch safety refusal before the real
        # original scheduler is bound as the emergency-control owner.
        with pytest.raises(ApplicationRuntimeError) as missing:
            _run(context, snapshot)
        assert missing.value.code == "PAPER_EMERGENCY_STOP_OWNER_UNAVAILABLE"
        assert context["factory"].prepare_calls == 0
        assert context["factory"].router is None
        assert context["store"].list_runs() == ()
        assert context["ledger"].snapshot() == before

        scheduler = PaperScheduler.create(
            context["profile"], profile_lease=context["lease"],
            manifest=scheduler_fixtures._manifest(),
            command_key="original-factory-failure-owner", runner=lambda _task: pytest.fail(
                "factory failure fixture must not dispatch through the scheduler"
            ),
        )
        context["runtime"].bind_emergency_control_owner(scheduler)

        def fail(*_args, **_kwargs):
            if failure_kind == "original":
                raise PaperTeamFactoryError("DISCLOSURE_SOURCE_UNAVAILABLE")
            if failure_kind == "subclass":
                raise UntrustedFactoryError("DISCLOSURE_SOURCE_UNAVAILABLE")
            raise RuntimeError("untrusted provider detail")
        monkeypatch.setattr(context["factory"], "prepare", fail)
        with pytest.raises(ApplicationRuntimeError) as caught:
            _run(context, snapshot)
        assert caught.value.code == expected
        assert "untrusted provider detail" not in str(caught.value)
        assert context["factory"].router is None
        assert context["store"].list_runs() == ()
        assert context["ledger"].snapshot() == before
    finally:
        if scheduler is not None:
            scheduler.close()
        context["lease"].close()


@pytest.mark.parametrize("clock_failure", ["rollback", "expiry"])
def test_team_completion_clock_failure_never_retries_existing_request(
    tmp_path, monkeypatch, clock_failure,
):
    if clock_failure == "rollback":
        readings = (ClockReading(
            datetime.fromisoformat("2026-09-15T14:58:59+08:00"),
            datetime.fromisoformat("2026-09-15T14:59:00+08:00"), "SOURCE_FIXTURE",
        ),)
        task_expiry = _TASK_EXPIRY
    else:
        task_expiry = "2026-09-15T14:59:30+08:00"
        readings = (ClockReading(
            datetime.fromisoformat("2026-09-15T14:59:29+08:00"),
            datetime.fromisoformat(task_expiry), "SOURCE_FIXTURE",
        ),)
    context = _build_runtime(tmp_path, _UNUSED_MODEL_URL, completion_readings=readings)
    context["clock"].value = "2026-09-15T14:56:00+08:00"
    snapshot = _prepare_fixture(monkeypatch, context, expires_at=task_expiry)
    scheduler = PaperScheduler.create(
        context["profile"], profile_lease=context["lease"], manifest=scheduler_fixtures._manifest(),
        command_key="completion-clock-owner", runner=lambda _task: pytest.fail("direct research only"),
    )
    try:
        context["runtime"].bind_emergency_control_owner(scheduler)
        with pytest.raises(ApplicationRuntimeError, match="TEAM_RUNTIME_RESEARCH_FAILED"):
            _run(context, snapshot, expires_at=task_expiry)

        calls_after_failure = tuple(context["factory"].router.external_calls)
        assert len(calls_after_failure) == 1
        run_id = context["factory"].binding["run_id"]
        request_rows = context["store"].list_requests(run_id)
        assert len(request_rows) == 1
        assert request_rows[0]["attempts"][0]["start"]["record_schema"] == "AQN-TEAM-ROLE-ATTEMPT-START/3"
        with pytest.raises(ApplicationRuntimeError, match="TEAM_RUNTIME_TASK_ALREADY_JOURNALED"):
            _run(context, snapshot, expires_at=task_expiry)
        assert tuple(context["factory"].router.external_calls) == calls_after_failure
        assert context["factory"].prepare_calls == 1
    finally:
        scheduler.close()
        context["lease"].close()


def test_team_result_pair_is_conditional_and_legacy_canonical_bytes_stay_stable():
    task = ResearchTask(
        "legacy-task", "snapshot@1", "strategy@1", ("CN.SH.600000",), (),
        _TASK_START, _TASK_EXPIRY, "SYNTHETIC",
    )
    intent = ResearchIntent(
        task.task_id, task.snapshot_id, task.strategy_version, "CN.SH.600000", "HOLD",
        "bounded source result", (), (), (), task.expires_at, "a" * 64, "BUDGETED_MODEL", "SYNTHETIC",
    )
    provenance = ResearchProvenance(
        "snapshot@1", "b" * 64, "SYNTHETIC", "TEST_SERVER", "LOCAL", "fixture", "fixture-model",
        False, "c" * 64, (),
    )
    result = RuntimeResearchResult("result@1", "PAPER", task, (intent,), provenance, False, 0)
    payload = research_result_payload(result)
    assert "team_run_id" not in payload and "team_binding_hash" not in payload
    assert "team_run_id" not in _research_result_unsigned(result)
    old_payload = {
        "result_id": "result@1", "mode": "PAPER", "task": {
            "task_id": task.task_id, "snapshot_id": task.snapshot_id,
            "strategy_version": task.strategy_version, "instrument_ids": ["CN.SH.600000"],
            "evidence_refs": [], "created_at": task.created_at, "expires_at": task.expires_at,
            "data_origin": task.data_origin,
        },
        "intents": [{
            "task_id": task.task_id, "snapshot_id": task.snapshot_id,
            "strategy_version": task.strategy_version, "instrument_id": "CN.SH.600000",
            "action": "HOLD", "rationale": "bounded source result", "evidence_refs": [],
            "counter_evidence": [], "invalidation_conditions": [], "expires_at": task.expires_at,
            "response_hash": "a" * 64, "model_origin": "BUDGETED_MODEL", "data_origin": "SYNTHETIC",
        }],
        "provenance": {
            "snapshot_ref": "snapshot@1", "snapshot_content_hash": "b" * 64,
            "data_origin": "SYNTHETIC", "model_origin": "TEST_SERVER", "model_location": "LOCAL",
            "provider_id": "fixture", "model": "fixture-model", "model_real_ai_verified": False,
            "evidence_hash": "c" * 64, "evidence_refs": [],
        },
        "acceptable_for_paper": False, "ledger_version": 0, "research_completed_at": None,
    }
    assert payload == old_payload
    old_fingerprint_input = dict(old_payload)
    old_fingerprint_input.pop("research_completed_at")
    assert _research_result_fingerprint(result) == _fingerprint(old_fingerprint_input)


def test_scheduler_team_reference_is_paired_and_resolved_against_session():
    scheduler = object.__new__(PaperScheduler)
    expected = ("TEAMRUN2-" + "a" * 24, "b" * 64)
    scheduler._team_reference_resolver = lambda result_id: expected if result_id == "c" * 64 else None
    outcome = {"result_id": "c" * 64, "status": "SUCCEEDED"}
    saved = scheduler._verify_team_reference(outcome, attach_missing=True)
    assert (saved["team_run_id"], saved["team_binding_hash"]) == expected
    assert scheduler._verify_team_reference(outcome, attach_missing=False) == outcome
    with pytest.raises(PaperSchedulerError, match="TEAM_REFERENCE_INVALID"):
        scheduler._verify_team_reference({**outcome, "team_run_id": expected[0]}, attach_missing=True)
    with pytest.raises(PaperSchedulerError, match="TEAM_REFERENCE_MISMATCH"):
        scheduler._verify_team_reference({
            **outcome, "team_run_id": expected[0], "team_binding_hash": "d" * 64,
        }, attach_missing=False)


def test_team_v2_reference_projection_preserves_all_evidence_values():
    evidence = {
        "snapshot_hash": "a" * 64,
        "risk_context": {"available_cash": "123.45", "position": [{"shares": 201}]},
        "entries": [
            {"evidence_ref": "news:600000.SH", "kind": "NEWS_ANNOUNCEMENT",
             "value": {"status": "COVERED", "published_at": "2026-09-14T10:00:00+08:00",
                       "available_at": "2026-09-14T10:01:00+08:00", "events": []}},
            {"evidence_ref": "financial:600000.SH", "kind": "FINANCIAL",
             "value": {"reports": [{"period_end": "2026-06-30", "available_at": "2026-08-30",
                                       "fields": {"revenue": "100.00"}}]}},
        ],
    }
    original = json.loads(json.dumps(evidence))
    projected, aliases = ApplicationRuntime._team_v2_reference_projection(
        evidence, ("news:600000.SH", "financial:600000.SH"),
    )
    assert evidence == original
    assert aliases == {"E1": "news:600000.SH", "E2": "financial:600000.SH"}
    assert projected["risk_context"] == original["risk_context"]
    assert [row["value"] for row in projected["entries"]] == [
        row["value"] for row in original["entries"]
    ]
    assert [row["evidence_ref"] for row in projected["entries"]] == ["E1", "E2"]


def test_scheduler_persists_and_reverifies_team_reference_pair(tmp_path):
    expected = ("TEAMRUN2-" + "a" * 24, "b" * 64)
    result_id = "c" * 64
    resolver = lambda value: expected if value == result_id else None
    profile = tmp_path / "scheduler-profile"
    profile.mkdir()
    lease = _lease_support.at(profile)
    runner = lambda task: {"result_id": result_id, "status": "SUCCEEDED"}
    scheduler = PaperScheduler.create(
        profile, profile_lease=lease, manifest=scheduler_fixtures._manifest(),
        command_key="create-team-reference-test", runner=runner,
        team_reference_resolver=resolver,
    )
    try:
        outcome = scheduler.tick(scheduler_fixtures._clock("2026-09-15T09:00:01"))
        assert outcome["outcome"]["team_run_id"] == expected[0]
        assert outcome["outcome"]["team_binding_hash"] == expected[1]
        scheduler.close()
        database = profile / PaperScheduler.FILE_NAME
        anchor = profile / PaperScheduler.ANCHOR_FILE_NAME
        before = (database.read_bytes(), anchor.read_bytes())
        unverified = PaperScheduler.open(
            profile, profile_lease=lease,
            runner=runner,
        )
        try:
            status = unverified.status()
            assert status["process_state"] == "READ_ONLY_UNVERIFIED"
            assert status["team_reference_validation"] == {
                "status": "UNVERIFIED", "reference_count": 1,
                "unverified_count": 1, "code": "TEAM_REFERENCE_UNVERIFIED",
            }
            assert status["last_task"]["outcome"]["team_run_id"] == expected[0]
            assert status["last_task"]["outcome"]["team_binding_hash"] == expected[1]
            assert unverified.current_round_key(
                scheduler_fixtures._clock("2026-09-15T09:00:02")
            ) is None
            with pytest.raises(PaperSchedulerError, match="TEAM_REFERENCE_UNVERIFIED"):
                unverified.tick(scheduler_fixtures._clock("2026-09-15T09:00:02"))
            with pytest.raises(PaperSchedulerError, match="TEAM_REFERENCE_UNVERIFIED"):
                unverified.control("unverified-pause", "PAUSE")
            assert (database.read_bytes(), anchor.read_bytes()) == before
        finally:
            unverified.close()
        reopened = PaperScheduler.open(
            profile, profile_lease=lease,
            runner=runner,
            team_reference_resolver=resolver,
        )
        persisted = reopened.status()["last_task"]["outcome"]
        assert persisted["team_run_id"] == expected[0]
        assert persisted["team_binding_hash"] == expected[1]
        reopened.close()
    finally:
        lease.close()


@pytest.fixture
def market_paper_case(tmp_path):
    schedulers = []

    def build(*, tamper=None):
        context = _build_runtime(tmp_path, _UNUSED_MODEL_URL, strategy_version=MARKET_PAPER_STRATEGY, tamper=tamper)
        context["clock"].value = "2026-09-15T14:56:00+08:00"
        scheduler = PaperScheduler.create(
            context["profile"], profile_lease=context["lease"], manifest=scheduler_fixtures._manifest(),
            command_key="market-paper-test-owner", runner=lambda _task: pytest.fail("direct research only"),
        )
        schedulers.append(scheduler)
        context["runtime"].bind_emergency_control_owner(scheduler)
        return context

    yield build
    for scheduler in schedulers:
        scheduler.close()


def test_market_paper_v2_issues_only_the_bound_market_roles(market_paper_case, monkeypatch):
    context = market_paper_case()
    snapshot = _prepare_fixture(monkeypatch, context)
    before = context["ledger"].snapshot()
    result = _run(context, snapshot)
    assert result.acceptable_for_paper and result.task.strategy_version == MARKET_PAPER_STRATEGY
    assert result.task.decision_schema_version == 2
    assert result.intents and result.intents[0].target_weight_bps > 0
    requests = context["store"].list_requests(result.team_run_id)
    assert {row["request"]["role_id"] for row in requests} == set(MARKET_PAPER_ROLES)
    assert len(requests) == 3
    assert all("NEWS_ANNOUNCEMENT" not in json.dumps(row["request"]["messages"]) for row in requests)
    assert context["ledger"].snapshot() == before


def test_market_paper_v2_rejects_wrong_evidence_and_an_observation_result(market_paper_case, monkeypatch):
    context = market_paper_case(tamper="evidence")
    snapshot = _prepare_fixture(monkeypatch, context)
    before = context["ledger"].snapshot()
    with pytest.raises(ApplicationRuntimeError, match="TEAM_RUNTIME_BINDING_MISMATCH"):
        _run(context, snapshot)
    assert not context["store"].list_bindings()
    with pytest.raises(ApplicationRuntimeError, match="RESEARCH_RESULT_INVALID"):
        context["runtime"].accept_intent({"strategy_version": "market-only@1", "mode": "ANALYSIS_ONLY"},
                                         instrument_id="CN.SH.600519", target_date="2026-09-15",
                                         policy_id=context["policy"].policy_id, calendar_id="runtime-calendar@1")
    assert context["ledger"].snapshot() == before
