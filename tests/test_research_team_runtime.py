"""T02 acceptance: team orchestration, counter-evidence consumption and runtime wiring.

Covers the falsifiable risks R1/R2/R3/R4/R6/R9/R11/R12/R14 from the design.
"""

from __future__ import annotations

import json
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

import test_research_team_v2_five_roles as v2_fixtures

from aq_next.core import Charge, FeeLine, FeeProfile, FeeScope, FeeUniverse, Fixed, Rounding
from aq_next.contracts import digest
from aq_next.data.snapshots import SCHEMA_VERSION, SnapshotStore
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.finite_policy import SimulationRule, SyntheticFinitePolicy
from aq_next.persistence.ledger import ClockReading, PaperLedgerStore
from aq_next.persistence.knowledge import KnowledgeStore
from aq_next.paper_session import create_paper_runtime
from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetStore,
    BudgetedModelClient,
    EvidenceOrigin,
    ModelCompletion,
    ModelLocation,
    ModelServiceEvidence,
)
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.research.decision_pipeline import ResearchTask
from aq_next.research.team import (
    COUNTER_EVIDENCE_NOT_CONSUMED,
    MODEL,
    PROGRAM_SERVICE,
    TEAM_REQUIRED_EVIDENCE_UNAVAILABLE,
    TEAM_ROLE_REQUEST_FAILED,
    ResearchTeamError,
    ResearchTeamRunner,
)
from aq_next.research.team_records import TeamRecordStore
from aq_next.runtime import ApplicationRuntime, ApplicationRuntimeError


INSTRUMENT = "CN.SH.600000"
NOW = "2026-09-14T18:01:00+08:00"
DONE = "2026-09-14T18:02:00+08:00"


# --- shared fixtures ---------------------------------------------------------


def _evidence(
    *, with_financial: bool = True, position: str = "FLAT", sellable: bool = False,
    instrument_id: str = INSTRUMENT,
) -> dict:
    entries = [
        {"evidence_ref": f"instrument:h:{instrument_id}", "kind": "INSTRUMENT", "instrument_id": instrument_id,
         "value": {"symbol": "600000.SH", "name": "浦发银行", "exchange": "SSE"}},
        {"evidence_ref": f"raw_price:h:{instrument_id}", "kind": "RAW_PRICE", "instrument_id": instrument_id,
         "value": {"rows": [{"trade_date": "2026-09-14", "close": "9.07", "volume": 100}]}},
        {"evidence_ref": f"research_price:h:{instrument_id}", "kind": "RESEARCH_PRICE", "instrument_id": instrument_id,
         "value": {"rows": [{"trade_date": "2026-09-14", "close": "9.07", "volume": 100}]}},
        {"evidence_ref": f"calendar:h:{instrument_id}", "kind": "CALENDAR", "instrument_id": instrument_id,
         "value": {"rows": [{"trade_date": "2026-09-14"}]}},
        {"evidence_ref": f"equity_event:h:{instrument_id}", "kind": "EQUITY_EVENT", "instrument_id": instrument_id,
         "value": {"status": "NO_EVENT"}},
        {"evidence_ref": f"position:h:{instrument_id}", "kind": "POSITION_STATE", "instrument_id": instrument_id,
         "value": {"position": position, "sellable": sellable}},
        {"evidence_ref": f"news:h:{instrument_id}", "kind": "NEWS_ANNOUNCEMENT", "instrument_id": instrument_id,
         "value": {"status": "NO_EVENT", "available_at": "2026-09-14T17:59:00+08:00",
                   "coverage_start": "2026-09-14", "coverage_end": "2026-09-14", "events": []}},
    ]
    if with_financial:
        entries.append({
            "evidence_ref": f"financial:h:{instrument_id}", "kind": "FINANCIAL", "instrument_id": instrument_id,
            "value": {"reports": [{"period_end": "2026-06-30", "available_at": "2026-08-30T18:01:00+08:00",
                                   "fields": {"revenue": "100.00"}}]},
        })
    return {
        "schema": "AQN-RUNTIME-EVIDENCE/0.1",
        "snapshot_ref": "snap:r1:ctx",
        "snapshot_hash": "a" * 64,
        "knowledge_cutoff": "2026-09-14T18:00:00+08:00",
        "data_origin": "SYNTHETIC",
        "provider_id": "FIXTURE",
        "entries": entries,
    }


def _task(evidence: dict) -> ResearchTask:
    refs = tuple(entry["evidence_ref"] for entry in evidence["entries"])
    return ResearchTask(
        "t1", evidence["snapshot_ref"], "B@1", (INSTRUMENT,), refs,
        NOW, "2026-09-15T09:15:00+08:00", "SYNTHETIC",
        decision_schema_version=2,
    )


def _receipt(request_id: str, content: str) -> ModelCompletion:
    return ModelCompletion(
        request_id, content, 10, Decimal("0.01"), EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL,
        "STUB", "source-model@1", False,
    )


def _binding(messages: list[dict]) -> dict:
    return json.loads(messages[1]["content"].split("\n", 1)[0])


def _team_response(request_id: str, messages: list[dict], response_format: dict) -> str:
    binding = _binding(messages)
    role = binding["role_id"]
    first_ref = binding["evidence_refs"][0] if binding["evidence_refs"] else "missing"
    compact = "compact" in response_format["json_schema"]["name"]
    if role in ("market_analyst", "fundamental_analyst", "news_announcement_analyst"):
        return json.dumps({
            "role_id": role,
            "instrument_id": binding["instrument_id"],
            "direction": "BUY",
            "rationale": f"{role} directional view",
            "evidence_refs": [first_ref],
            "invalidation_conditions": ["price moves against the thesis"],
        })
    if role == "counter_reviewer":
        if compact:
            return json.dumps({
                "role_id": "counter_reviewer",
                "instrument_id": binding["instrument_id"],
                "counter_items": ["claim one", "claim two"],
                "invalidation_conditions": ["counter invalidation"],
            })
        return json.dumps({
            "role_id": "counter_reviewer",
            "instrument_id": binding["instrument_id"],
            "items": [
                {"item_id": "c1", "claim": "claim one", "category": "MISSING_EVIDENCE", "evidence_refs": [first_ref]},
                {"item_id": "c2", "claim": "claim two", "category": "STALENESS", "evidence_refs": [first_ref]},
            ],
            "invalidation_conditions": ["counter invalidation"],
        })
    if role == "synthesizer":
        evidence_payload = json.loads(messages[1]["content"].split("\nEvidence:\n", 1)[1])
        evidence_entries = evidence_payload.get("entries", [])
        counters_by_instrument: dict[str, int] = {}
        for item in binding["prior"]["counter_items"]:
            counters_by_instrument.setdefault(item["instrument_id"], item["index"])
        return json.dumps({
            "task_id": binding["task_id"],
            "snapshot_id": binding["snapshot_id"],
            "strategy_version": binding["strategy_version"],
            "next_research": {"next_research_delay_seconds": 3600, "reason": "review new evidence"},
            "intents": [
                {
                    "instrument_id": instrument_id,
                    "action": "BUY",
                    "rationale": "synthesis of analyst and counter evidence",
                    "evidence_refs": [next(
                        entry["evidence_ref"] for entry in evidence_entries
                        if entry["instrument_id"] == instrument_id
                    )],
                    "counter_evidence_refs": [counters_by_instrument[instrument_id]],
                    "invalidation_conditions": ["synthesis invalidation"],
                    "target_weight_bps": 2500,
                }
                for instrument_id in binding["instruments"]
            ],
        })
    raise AssertionError(f"unexpected role {role}")


class FakeModel:
    def __init__(self, responder=_team_response, *, fail_role: str | None = None) -> None:
        self._responder = responder
        self._fail_role = fail_role
        self.calls: list[tuple[str, str]] = []

    def __call__(self, request_id: str, messages: list[dict], response_format: dict) -> ModelCompletion:
        role = _binding(messages)["role_id"]
        self.calls.append((request_id, response_format["json_schema"]["name"]))
        if role == self._fail_role:
            raise RuntimeError("injected model failure")
        return _receipt(request_id, self._responder(request_id, messages, response_format))


class StepClock:
    def __init__(self, *values: str) -> None:
        self._values = list(values)
        self.calls = 0

    def __call__(self) -> str:
        value = self._values[min(self.calls, len(self._values) - 1)]
        self.calls += 1
        return value

    def commit_reading(self) -> ClockReading:
        current = datetime.fromisoformat(self())
        return ClockReading(current, current, "SYNTHETIC")


class FakeRoleRouter(v2_fixtures.SourceRoleRouter):
    """Reuse V2 journals and preflight; substitute only deterministic model content."""

    def __init__(self, store, fake, *, run_id=None):
        super().__init__(store, run_id=run_id)
        self.fake = fake

    def complete_role(self, role_id, request_id, messages, response_format):
        self.fail_role = getattr(self.fake, "_fail_role", None)
        self.response = lambda _role, _messages, _task: self.fake(request_id, messages, response_format).content
        return super().complete_role(role_id, request_id, messages, response_format)


def _bound_runner(store, fake):
    return ResearchTeamRunner(record_store=store, role_router=FakeRoleRouter(store, fake))


@pytest.fixture
def team_runner_factory(tmp_path, isolated_profile_lease_factory):
    index = 0

    def build(fake=None):
        nonlocal index
        profile = tmp_path / f"team-runner-{index}"
        index += 1
        profile.mkdir()
        store = TeamRecordStore(profile, profile_lease=isolated_profile_lease_factory(profile))
        return _bound_runner(store, fake or FakeModel())

    return build


def _run(runner: ResearchTeamRunner, fake: FakeModel, evidence: dict, *, projection=None, clock=None,
         task=None, knowledge_context=()):
    runner._role_router.fake = fake
    task = task or _task(evidence)
    binding = v2_fixtures._binding(task, evidence, compact=projection is not None)
    runner._role_router.run_id = binding["run_id"]
    refs = task.evidence_refs
    clock = clock or StepClock(DONE)
    return runner.run(
        task=task, evidence=evidence, evidence_refs=refs, complete=fake, now=NOW,
        completion_clock=clock, local_projection=projection,
        team_binding=binding,
        knowledge_context=knowledge_context,
    )


# --- runner-level tests ------------------------------------------------------


def test_team_run_produces_six_records_and_five_independent_model_calls(team_runner_factory) -> None:
    runner = team_runner_factory()
    fake = FakeModel()
    clock = StepClock(DONE)
    result = _run(runner, fake, _evidence(), clock=clock)

    assert len(result.role_records) == 6
    assert len([r for r in result.role_records if r.role_kind == MODEL]) == 5
    assert len([r for r in result.role_records if r.role_kind == PROGRAM_SERVICE]) == 1
    # R1: exactly one call per model role, every request id unique.
    assert len(fake.calls) == 5
    assert len({request_id for request_id, _ in fake.calls}) == 5
    # R1 (revised): the call count tracks the roles that actually executed —
    # each executed model role made exactly one call, the program service none.
    executed = [r for r in result.role_records if r.usage["calls"] > 0]
    assert len(executed) == 5
    assert all(r.role_kind == MODEL and r.usage["calls"] == 1 for r in executed)
    # with financial evidence present the fundamental analyst is executed.
    assert next(r for r in result.role_records if r.role_id == "fundamental_analyst").usage["calls"] == 1
    # R11: the program service neither calls the model nor claims a model version.
    service = next(r for r in result.role_records if r.role_id == "evidence_service")
    assert service.role_kind == PROGRAM_SERVICE
    assert service.model_version is None
    assert service.usage["calls"] == 0
    # R12: V2 records one completion reading per model role.
    assert clock.calls == 5
    assert result.total_usage["calls"] == 5
    assert result.run_record.status == "COMPLETED"
    assert result.run_record.result_id is None
    # synthesised intents are fully validated and carry resolved counter text.
    assert [intent.action for intent in result.intents] == ["BUY"]
    assert result.intents[0].counter_evidence == ("claim one",)


def test_model_version_reflects_real_receipt_and_is_never_a_placeholder(team_runner_factory) -> None:
    """U20: every model role must expose the actual model it used, not a label."""
    result = _run(team_runner_factory(), FakeModel(), _evidence())

    model_roles = [r for r in result.role_records if r.role_kind == MODEL]
    assert len(model_roles) == 5
    for record in model_roles:
        # the value equals the real receipt model and is never the old placeholder.
        assert record.model_version == "source-model@1"
        assert record.model_version != "budgeted-model"
        # the usage mapping preserves the receipt identity for the research page.
        assert record.usage["model"] == "source-model@1"
        assert record.usage["provider_id"] == "provider.fixture"
        assert record.usage["model_location"] is None
    # the program service makes no call and therefore claims no model identity.
    service = next(r for r in result.role_records if r.role_id == "evidence_service")
    assert service.model_version is None
    assert "model" not in service.usage


def test_counter_evidence_must_be_consumed(team_runner_factory) -> None:
    def responder(request_id, messages, response_format):
        if _binding(messages)["role_id"] == "synthesizer":
            return json.dumps({
                "task_id": "t1", "snapshot_id": "snap:r1:ctx", "strategy_version": "B@1",
                "next_research": {"next_research_delay_seconds": 3600, "reason": "review new evidence"},
                "intents": [{
                    "instrument_id": INSTRUMENT, "action": "BUY", "rationale": "ignored counter",
                    "evidence_refs": [_binding(messages)["evidence_refs"][0]],
                    "counter_evidence_refs": [], "invalidation_conditions": ["x"],
                    "target_weight_bps": 2500,
                }],
            })
        return _team_response(request_id, messages, response_format)

    with pytest.raises(ResearchTeamError) as error:
        _run(team_runner_factory(), FakeModel(responder), _evidence())
    assert error.value.code == COUNTER_EVIDENCE_NOT_CONSUMED


def test_required_model_role_failure_fails_the_team_without_intents(team_runner_factory) -> None:
    with pytest.raises(ResearchTeamError) as error:
        _run(team_runner_factory(), FakeModel(fail_role="market_analyst"), _evidence())
    assert error.value.code == TEAM_ROLE_REQUEST_FAILED


def test_missing_financial_evidence_blocks_before_any_model_call(team_runner_factory) -> None:
    evidence = _evidence(with_financial=False)
    fake = FakeModel()
    runner = team_runner_factory()
    with pytest.raises(ResearchTeamError) as failure:
        _run(runner, fake, evidence)
    assert failure.value.code == TEAM_REQUIRED_EVIDENCE_UNAVAILABLE
    assert fake.calls == []
    assert runner.record_store.list_runs() == ()
    assert runner.record_store.list_roles() == ()


def test_team_local_projection_aliases_every_ref_so_hashes_never_leak(
    tmp_path: Path, request, *, isolated_profile_lease_factory
) -> None:
    """R5/R6: the local team path must never hand a 64-hex ref to the model.

    The pinned Qwen3-4B was observed echoing a full
    ``research_price:<hash>:<instrument>`` ref (~100 characters, ~40 output
    tokens) into its answer, which alone consumed a fifth of the 192-token
    local output budget.  Every evidence ref therefore becomes ``E1..En`` before
    the model sees it, and the runner resolves them back before persistence.
    """
    runtime, client, _store, _clock, _snapshots = _build_team_runtime(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory,
        request=request,
    )
    # make the client look like the verified local process so the projection engages
    client._evidence = ModelServiceEvidence(
        EvidenceOrigin.VERIFIED_LOCAL_PROCESS, ModelLocation.LOCAL, "LLAMA_CPP_VERIFIED_LOCAL"
    )
    evidence = _evidence()
    refs = tuple(entry["evidence_ref"] for entry in evidence["entries"])
    projected, aliases = runtime._team_local_projection(evidence, refs)

    assert aliases is not None
    # every canonical ref — including the long research_price / calendar hashes
    # that used to stay canonical — is replaced by a short alias.
    assert set(aliases.values()) == set(refs)
    projected_refs = [entry["evidence_ref"] for entry in projected["entries"]]
    assert len(projected_refs) == len(refs)
    for ref in projected_refs:
        assert ref.startswith("E")
        assert ref in aliases
        assert len(ref) <= 4


def test_multi_symbol_synthesizer_uses_compact_refs_and_persists_canonical_refs(
    tmp_path: Path, request, team_runner_factory, *, isolated_profile_lease_factory
) -> None:
    instruments = (
        "CN.SZ.000001", "CN.SH.600000", "CN.SH.600036", "CN.SH.601318",
        "CN.SH.600519", "CN.SZ.000858", "CN.SZ.002594", "CN.SZ.300750",
    )
    evidence = _evidence()
    evidence["entries"] = []
    for instrument_id in instruments:
        for source in _evidence(instrument_id=instrument_id)["entries"]:
            entry = dict(source)
            entry["evidence_ref"] = f"{entry['kind'].lower()}:{'a' * 64}:{instrument_id}"
            evidence["entries"].append(entry)
    refs = tuple(entry["evidence_ref"] for entry in evidence["entries"])
    task = ResearchTask(
        "t-multi", evidence["snapshot_ref"], "B@1", instruments, refs,
        NOW, "2026-09-15T09:15:00+08:00", "SYNTHETIC", decision_schema_version=2,
    )

    runtime, client, _store, _clock, _snapshots = _build_team_runtime(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory,
        request=request,
    )
    client._evidence = ModelServiceEvidence(
        EvidenceOrigin.VERIFIED_LOCAL_PROCESS, ModelLocation.LOCAL, "LLAMA_CPP_VERIFIED_LOCAL"
    )
    captured: dict[str, object] = {}

    def capture_synthesis(request_id: str, messages: list[dict], response_format: dict) -> str:
        if _binding(messages)["role_id"] == "synthesizer":
            captured["prior"] = _binding(messages)["prior"]
            captured["user"] = messages[1]["content"]
            captured["response_format"] = response_format
        return _team_response(request_id, messages, response_format)

    result = _run(
        team_runner_factory(), FakeModel(capture_synthesis), evidence, task=task,
        projection=runtime._team_v2_reference_projection,
    )

    prior = captured["prior"]
    assert isinstance(prior, dict)
    for role in ("market_analyst", "fundamental_analyst", "news_announcement_analyst"):
        assert len(prior[role]) == len(instruments)
        assert all(
            ref in refs
            for analysis in prior[role]
            for ref in analysis["evidence_refs"]
        )
    assert [item["instrument_id"] for item in prior["counter_items"]] == list(instruments)
    assert [item["index"] for item in prior["counter_items"]] == list(range(1, len(instruments) + 1))
    direct_evidence = json.loads(captured["user"].split("\nEvidence:\n", 1)[1])
    assert all(entry["evidence_ref"].startswith("E") for entry in direct_evidence["entries"])
    compact_schema = captured["response_format"]["json_schema"]["schema"]
    intent_schema = compact_schema["properties"]["intents"]["items"]
    assert intent_schema["properties"]["evidence_refs"]["maxItems"] == 1
    assert intent_schema["properties"]["counter_evidence_refs"]["maxItems"] == 1
    assert intent_schema["properties"]["invalidation_conditions"]["maxItems"] == 1
    assert len(result.intents) == len(instruments)
    assert result.intents[0].evidence_refs == (refs[0],)
    market_record = next(record for record in result.role_records if record.role_id == "market_analyst")
    assert market_record.conclusion["analyses"][0]["evidence_refs"] == [refs[0]]


def test_local_news_projection_keeps_opening_and_leaves_archive_text() -> None:
    full = "公告全文" * 800
    observation = {
        "document_observations": {
            "observations": [{
                "documents": [{
                    "document_id": "1225675080",
                    "body_text": full,
                }],
            }],
        },
    }
    evidence = {
        "entries": [{
            "evidence_ref": "news_announcement:sha256:original",
            "kind": "NEWS_ANNOUNCEMENT",
            "instrument_id": INSTRUMENT,
            "value": {
                "resolution": {
                    "personal_observation_json": json.dumps(observation, ensure_ascii=False),
                },
            },
        }],
    }
    original = json.loads(json.dumps(evidence))

    projected = ApplicationRuntime._local_model_evidence(evidence, ())

    raw = projected["entries"][0]["value"]["resolution"]["personal_observation_json"]
    row = json.loads(raw)["document_observations"]["observations"][0]["documents"][0]
    assert row["body_text"] == full[:1200]
    assert row["body_text_projection"] == "OPENING_ONLY_FULL_TEXT_REMAINS_IN_SNAPSHOT"
    assert evidence == original


def test_local_financial_projection_keeps_point_in_time_and_field_lineage() -> None:
    evidence = {
        "knowledge_cutoff": "2026-09-14T18:00:00+08:00",
        "data_origin": "OBSERVED",
        "provider_id": "OBSERVED-SOURCE",
        "entries": [{
            "evidence_ref": "financial:sha256:original",
            "kind": "FINANCIAL",
            "instrument_id": INSTRUMENT,
            "value": {
                "reports": [{
                    "period_end": "2026-06-30",
                    "published_at": "2026-08-30T23:59:59+08:00",
                    "available_at": "2026-08-31T09:00:00+08:00",
                    "fields": {"net_profit": "100.00"},
                    "provenance": {
                        "schema": "AQN-FINANCIAL-PROVENANCE/2",
                        "provider_id": "OBSERVED-SOURCE",
                        "source": "OBSERVED",
                        "endpoint": "https://source.example/financials",
                        "raw_sha256": "a" * 64,
                        "row_sha256": "b" * 64,
                        "published_precision": "SECOND",
                        "first_observed_at": "2026-08-31T09:00:00+08:00",
                        "observed_at": "2026-08-31T09:00:00+08:00",
                        "upstream_update_at": "2026-08-30T00:00:00+08:00",
                        "point_in_time_policy": "FIRST_OBSERVED_ROW_REVISION",
                        "research_input_only": True,
                        "paper_confirmation": False,
                        "broker_capability": False,
                        "live_capability": False,
                        "field_sources": {
                            "net_profit": {
                                "upstream_field": "PARENTNETPROFIT",
                                "unit": "CNY",
                                "conversion": "IDENTITY",
                            },
                        },
                    },
                }],
                "fetch_status": {
                    "schema": "AQN-FINANCIAL-FETCH-STATUS/1",
                    "cache_status": "REFRESHED",
                    "last_success_at": "2026-08-31T09:00:00+08:00",
                    "last_attempt_at": "2026-08-31T08:59:59+08:00",
                    "failure_code": None,
                    "pit_history_scope": "PROCESS_MEMORY_ONLY",
                    "stale_fallback_policy": "FAIL_CLOSED",
                    "max_response_bytes": 1048576,
                },
                "source_issues": [],
            },
        }],
    }
    original = json.loads(json.dumps(evidence))

    projected = ApplicationRuntime._local_model_evidence(
        evidence, ("financial:sha256:original",)
    )

    report = projected["entries"][0]["value"]["reports"][0]
    provenance = report["provenance"]
    assert report["fields"] == {"net_profit": "100.00"}
    assert provenance["point_in_time_policy"] == "FIRST_OBSERVED_ROW_REVISION"
    assert provenance["field_sources"]["net_profit"] == {
        "upstream_field": "PARENTNETPROFIT", "unit": "CNY", "conversion": "IDENTITY",
    }
    assert provenance["paper_confirmation"] is False
    assert "endpoint" not in provenance
    assert "raw_sha256" not in provenance
    assert "row_sha256" not in provenance
    assert projected["entries"][0]["value"]["fetch_status"] == {
        "schema": "AQN-FINANCIAL-FETCH-STATUS/1",
        "cache_status": "REFRESHED",
        "last_success_at": "2026-08-31T09:00:00+08:00",
        "last_attempt_at": "2026-08-31T08:59:59+08:00",
        "failure_code": None,
        "pit_history_scope": "PROCESS_MEMORY_ONLY",
        "stale_fallback_policy": "FAIL_CLOSED",
    }
    assert evidence == original


def test_alias_projection_is_resolved_back_to_canonical_refs(team_runner_factory) -> None:
    evidence = _evidence()
    projected, aliases = ApplicationRuntime._team_v2_reference_projection(evidence, _task(evidence).evidence_refs)
    fake = FakeModel()
    result = _run(team_runner_factory(), fake, evidence, projection=lambda _ev, _refs: (projected, aliases))

    # R6: no alias ever reaches a record or the final intents.
    for record in result.role_records:
        assert all(not ref.startswith("E") for ref in record.evidence_refs)
        assert set(record.evidence_refs).issubset(set(_task(evidence).evidence_refs))
    for intent in result.intents:
        assert all(not ref.startswith("E") for ref in intent.evidence_refs)
        assert set(intent.evidence_refs).issubset(set(_task(evidence).evidence_refs))
    # the local path uses the compact counter schema.
    counter_schema = next(name for request_id, name in fake.calls if ":counter_reviewer:" in request_id)
    assert "compact" in counter_schema


def test_runner_persists_records_and_links_run_to_result_id(tmp_path: Path, *, isolated_profile_lease_factory) -> None:
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    runner = _bound_runner(store, FakeModel())
    result = _run(runner, FakeModel(), _evidence())

    # role records are appended during the run; the run record waits for the result id.
    assert len(store.list_roles()) == 6
    assert store.list_runs() == ()
    final = runner.finalize_run(result.run_record, "result-abc")
    assert final.result_id == "result-abc"
    assert store.list_runs()[0]["result_id"] == "result-abc"


# --- runtime wiring ----------------------------------------------------------


class StubBudgetClient:
    def __init__(self, responder=_team_response, *, fail_role: str | None = None) -> None:
        self._evidence = ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "STUB_PROVIDER")
        self._responder = responder
        self._fail_role = fail_role
        self.calls: list[str] = []

    def complete(self, request_id, messages, *, response_format=None):
        self.calls.append(request_id)
        if self._fail_role is not None and _binding(messages)["role_id"] == self._fail_role:
            raise RuntimeError("injected model failure")
        content = self._responder(request_id, messages, response_format)
        return _receipt(request_id, content)


def _profile(side):
    scope = FeeScope(("SYNTHETIC",), ("SYNTHETIC_EQUITY",), side, "CNY", "SYNTHETIC_ONLY")
    universe = FeeUniverse(scope, "2026-09-14", "2026-09-21", ("TOTAL",), ("total",))
    return FeeProfile(
        "team-fee-" + side + "@1", scope, "2026-09-14", "2026-09-21", "2026-09-14T17:00:00+08:00",
        ("TOTAL",), universe,
        (FeeLine("total", "TOTAL", Charge(("TOTAL",), Fixed("0.00"), Rounding("0.01", "EXACT"))),),
        (), Rounding("0.01", "EXACT"),
    )


CALENDAR = ("2026-09-15", "2026-09-16", "2026-09-17", "2026-09-18", "2026-09-19")


def _snapshot_payload():
    instrument_id = "CN.SH.600519"
    row = {
        "instrument_id": instrument_id, "trade_date": "2026-09-14",
        "available_at": "2026-09-14T17:00:00+08:00",
        "open": "10.00", "high": "10.00", "low": "10.00", "close": "10.00", "volume": 10000,
    }
    return {
        "schema": SCHEMA_VERSION, "snapshot_id": "team-snapshot", "revision_id": "team-r1",
        "supersedes": None, "snapshot_at": "2026-09-14T18:00:00+08:00", "timezone": "Asia/Shanghai",
        "source": {"provider_id": "TEAM_FIXTURE", "origin": "OBSERVED", "locator": "do-not-open://fixture"},
        "instruments": [
            {"instrument_id": instrument_id, "symbol": "600519.SH", "name": "合成沪市标的", "exchange": "SSE"},
        ],
        "calendar": [
            {"exchange": "SSE", "trade_date": "2026-09-14", "is_trading_day": True,
             "available_at": "2026-09-13T18:00:00+08:00"},
        ],
        "prices": {"raw": [row], "research_adjusted": [{**row, "adjustment_version": "SYN-QFQ@1"}]},
        "financials": [
            {"instrument_id": instrument_id, "period_end": "2026-06-30",
             "published_at": "2026-08-30T18:00:00+08:00", "available_at": "2026-08-30T18:01:00+08:00",
             "fields": {"revenue": "100.00", "net_profit": "10.00"}},
        ],
        "event_responses": [
            {"instrument_id": instrument_id, "status": "NO_EVENT", "available_at": "2026-09-14T18:00:00+08:00",
             "coverage_start": "2026-09-14", "coverage_end": "2026-09-14", "events": []},
        ],
    }


def _snapshot_bytes():
    return json.dumps(_snapshot_payload(), ensure_ascii=False, separators=(",", ":")).encode("utf-8")


class VirtualClock:
    def __init__(self, value="2026-09-14T10:00:00+08:00") -> None:
        self.value = value

    def __call__(self):
        current = datetime.fromisoformat(self.value)
        return ClockReading(current, current, "SYNTHETIC")

    commit_reading = __call__


def _build_team_runtime(tmp_path: Path, *, isolated_profile_lease_factory, request):
    profile = tmp_path / "paper-profile"
    profile.mkdir()
    profile_lease = isolated_profile_lease_factory(profile)
    snapshots = SnapshotStore(profile / "imports", profile_lease=profile_lease)
    policy = SyntheticFinitePolicy(
        "team-policy@1", _profile("BUY"), _profile("SELL"),
        (SimulationRule("CN.SH.600519", "10.00", "10.20", 100, 100, 200),),
        "2026-09-14T17:00:00+08:00", "1.00",
    )
    ledger = PaperLedgerStore(
        profile / "paper.sqlite3", policies={policy.policy_id: policy},
        calendars={"team-calendar@1": CALENDAR}, profile_lease=profile_lease,
        clock=VirtualClock(),
    )
    ledger.initialize("team-paper", "10000.00", origin="SYNTHETIC")
    ledger.control("team-start", 0, "resume")
    coordinator = PaperCoordinator(
        ledger, profile / "jobs.sqlite3", profile_lease=profile_lease
    )
    client = StubBudgetClient()
    store = TeamRecordStore(profile, profile_lease=profile_lease)
    from test_paper_team_runtime_v2 import _TeamFactory, _CONFIG_DIGEST

    budget_store = BudgetStore(profile / "model-budget.sqlite3", profile_lease=profile_lease)
    budget_store.register_grant(BudgetGrant(
        "team-model@1", 1, "team-paper", BudgetKind.MODEL, "USD",
        Decimal("20"), Decimal("1"), 20, 128,
    ))
    budget_client = BudgetedModelClient(
        store=budget_store, grant_id="team-model@1",
        provider_config=LLMProviderConfig("openai-compatible", "http://127.0.0.1:1/v1", "fixture-model", "fixture-model", 30, 2),
        api_key=None, evidence=client._evidence,
        request_worst_cost="1", max_output_tokens=128, timeout_seconds=2,
    )
    reading = ClockReading(datetime.fromisoformat(NOW), datetime.fromisoformat(NOW), "SOURCE_FIXTURE")
    completion = ClockReading(datetime.fromisoformat(DONE), datetime.fromisoformat(DONE), "SOURCE_FIXTURE")
    factory = _TeamFactory(store, binding_reading=reading, completion_readings=(completion,) * 5)
    prepare = factory.prepare

    def prepare_with_transport(*args, **kwargs):
        context = prepare(*args, **kwargs)
        context.runner._role_router = FakeRoleRouter(
            store, lambda request_id, messages, response_format: client.complete(
                request_id, messages, response_format=response_format,
            ),
            run_id=context.binding["run_id"],
        )
        # Preserve the fake's journaled failure path when the transport is disabled.
        context.runner._role_router.fake._fail_role = client._fail_role
        return context

    factory.prepare = prepare_with_transport

    def valuation_resolver(instruments, target_date):
        state = ledger.snapshot()
        unsigned = {
            "schema": "AQN-PAPER-VALUATION-MARKS/1", "account_id": state["account_id"],
            "ledger_version": state["version"], "target_date": target_date,
            "instrument_ids": list(instruments), "provider_id": "SOURCE_MARKS", "clock_origin": "SOURCE_FIXTURE",
            "marks": [{
                "instrument_id": instrument, "price": "10.00", "provider_id": "SOURCE_MARKS",
                "price_basis": "RAW", "event_time": target_date + "T18:01:00+08:00",
                "raw_row_digest": digest(instrument),
            } for instrument in instruments],
        }
        return {**unsigned, "digest": digest(unsigned)}

    clock = StepClock(NOW)
    runtime = create_paper_runtime(
        profile_dir=profile, profile_lease=profile_lease, snapshot_store=snapshots, budget_client=budget_client,
        ledger=ledger, coordinator=coordinator, strategy_version="B-SYNTHETIC@1",
        configuration_digest=_CONFIG_DIGEST, research_clock=clock, decision_schema_version=2,
        team_runner_factory=factory, team_record_store=store, valuation_resolver=valuation_resolver,
    )
    original_evidence = runtime._evidence

    def evidence_with_news(snapshot, instruments):
        evidence, refs = original_evidence(snapshot, instruments)
        for instrument_id in instruments:
            news = next(row for row in _evidence(instrument_id=instrument_id)["entries"]
                        if row["kind"] == "NEWS_ANNOUNCEMENT")
            evidence["entries"].append(news)
            refs += (news["evidence_ref"],)
        return evidence, refs

    runtime._evidence = evidence_with_news
    from aq_next.paper_scheduler import PaperScheduler, ScheduleManifest

    scheduler = PaperScheduler.create(
        profile,
        profile_lease=profile_lease,
        manifest=ScheduleManifest(
            schedule_id="research-team-runtime-owner",
            version=1,
            calendar_id="team-calendar@1",
            trading_days=("2026-09-15",),
            run_times=("10:00:00",),
            window_start="09:15:00",
            window_end="15:25:00",
            freeze_time="15:30:00",
        ),
        command_key="research-team-runtime-owner",
        runner=lambda _task: {},
    )
    runtime.bind_emergency_control_owner(scheduler)
    request.addfinalizer(scheduler.close)
    return runtime, client, store, clock, snapshots


def test_runtime_team_branch_wires_provenance_records_and_clock(
    tmp_path: Path, request, *, isolated_profile_lease_factory
) -> None:
    runtime, client, store, clock, snapshots = _build_team_runtime(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory,
        request=request,
    )
    snapshot = runtime.import_snapshot(
        _snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True,
    )

    result = runtime.research_snapshot(
        snapshot, task_id="team-task", expires_at=datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
        symbols=("600519.SH",), mode="PAPER",
    )

    # R1/R4: five independent model calls through the V2 journaled router.
    assert len(client.calls) == 5
    assert len(set(client.calls)) == 5
    # R12: one task clock read; five model-role completion readings are bound by V2.
    assert clock.calls == 1
    assert all(row["completed_at"] == DONE for row in store.list_roles() if row["role_kind"] == MODEL)
    # provenance is taken from the synthesis receipt.
    assert result.provenance.model_origin == "TEST_SERVER"
    assert result.provenance.model_real_ai_verified is False
    assert result.intents[0].action == "BUY"
    assert runtime.status()["research_team"] is True

    runs = store.list_runs()
    assert len(runs) == 1
    # R14: the run record links to the final research result id.
    assert runs[0]["result_id"] == result.result_id
    records = store.list_roles(runs[0]["run_id"])
    assert len(records) == 6
    assert {record["role_id"] for record in records} == {
        "evidence_service", "market_analyst", "fundamental_analyst", "news_announcement_analyst", "counter_reviewer", "synthesizer",
    }


def test_runtime_multi_symbol_role_usage_counts_every_receipt(
    tmp_path: Path, request, *, isolated_profile_lease_factory
) -> None:
    runtime, client, store, _clock, _snapshots = _build_team_runtime(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory,
        request=request,
    )
    payload = _snapshot_payload()
    second = json.loads(json.dumps(payload).replace("600519", "600000"))
    for key in ("instruments", "event_responses"):
        payload[key] += second[key]
    for key in ("raw", "research_adjusted"):
        payload["prices"][key] += second["prices"][key]
    payload["financials"] += second["financials"]

    snapshot = runtime.import_snapshot(
        json.dumps(payload).encode(),
        cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
        synthetic=True,
    )
    result = runtime.research_snapshot(
        snapshot,
        task_id="team-two-symbols",
        expires_at=datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
        symbols=("600519.SH", "600000.SH"),
        mode="PAPER",
    )

    assert len(client.calls) == 9
    assert result.intents
    records = {record["role_id"]: record for record in store.list_roles()}
    expected_role_calls = {
        "market_analyst": 2,
        "fundamental_analyst": 2,
        "news_announcement_analyst": 2,
        "counter_reviewer": 2,
        "synthesizer": 1,
    }
    for role_id, calls in expected_role_calls.items():
        usage = records[role_id]["usage"]
        assert usage["calls"] == calls
        assert usage["receipts"] == calls
        requests = [row for row in store.list_requests(result.team_run_id) if row["request"]["role_id"] == role_id]
        assert usage["output_tokens"] == sum(row["attempts"][0]["result"]["output_tokens"] for row in requests)
        assert usage["reserved_cost"] == str(Decimal("0.01") * calls)
        if calls:
            assert len(usage["request_ids"]) == calls
            assert len(set(usage["request_ids"])) == calls
            assert usage["model"] == "source-model@1"
            assert usage["provider_id"] == "provider.fixture"
            assert usage["model_location"] is None
    run = store.list_runs()[0]
    assert run["total_usage"]["calls"] == 9
    assert run["total_usage"]["receipts"] == 9


@pytest.mark.parametrize("financial_mode", ["mixed", "none"])
def test_multi_symbol_missing_financial_evidence_blocks_all_model_calls(
    financial_mode: str, team_runner_factory,
) -> None:
    evidence = _evidence()
    second_instrument = "CN.SH.600001"
    second_entries = json.loads(json.dumps(evidence["entries"]).replace(INSTRUMENT, second_instrument))
    if financial_mode == "mixed":
        second_entries = [entry for entry in second_entries if entry["kind"] != "FINANCIAL"]
    evidence["entries"] += second_entries
    if financial_mode == "none":
        evidence["entries"] = [entry for entry in evidence["entries"] if entry["kind"] != "FINANCIAL"]
    task = ResearchTask(
        "t-two-symbols-" + financial_mode, evidence["snapshot_ref"], "B@1",
        (INSTRUMENT, second_instrument), tuple(entry["evidence_ref"] for entry in evidence["entries"]),
        NOW, "2026-09-15T09:15:00+08:00", "SYNTHETIC", decision_schema_version=2,
    )
    fake = FakeModel()
    runner = team_runner_factory()
    with pytest.raises(ResearchTeamError) as failure:
        _run(runner, fake, evidence, task=task)
    assert failure.value.code == TEAM_REQUIRED_EVIDENCE_UNAVAILABLE
    assert fake.calls == []
    assert runner.record_store.list_roles() == ()
    assert runner.record_store.list_runs() == ()


def test_runtime_writes_a_lesson_and_recalls_it_on_the_next_run(
    tmp_path: Path, request, *, isolated_profile_lease_factory
) -> None:
    """End-to-end long-term memory through the real product runtime.

    Run 1 must persist a lesson; run 2 must recall it and actually put it in the
    synthesizer prompt.  Nothing here is stubbed except the model transport.
    """
    captured: list[tuple[str, list[dict]]] = []

    def capturing(request_id, messages, response_format):
        captured.append((request_id, messages))
        return _team_response(request_id, messages, response_format)

    runtime, client, store, clock, snapshots = _build_team_runtime(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory,
        request=request,
    )
    client._responder = capturing
    profile = tmp_path / "paper-profile"

    def research(task_id: str):
        captured.clear()
        snapshot = runtime.import_snapshot(
            _snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True,
        )
        return runtime.research_snapshot(
            snapshot, task_id=task_id, expires_at=datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
            symbols=("600519.SH",), mode="PAPER",
        )

    # --- run 1: the team decides, and the decision becomes a durable lesson ---
    research("team-task-1")

    knowledge = KnowledgeStore(profile, profile_lease=isolated_profile_lease_factory(profile))
    lessons = knowledge.recall(["CN.SH.600519"])
    assert lessons, "the product runtime did not persist a lesson"
    assert lessons[0]["action"] == "BUY"
    assert lessons[0]["counter_evidence"], "counter evidence must be part of the lesson"
    assert lessons[0]["invalidation_conditions"], "invalidation conditions must be part of the lesson"

    # --- run 2 (a later session): the lesson must reach the synthesizer prompt --
    research("team-task-2")

    synth = next(
        messages for request_id, messages in captured if _binding(messages)["role_id"] == "synthesizer"
    )
    binding = json.loads(synth[1]["content"].split("\n", 1)[0])
    assert binding["past_lessons"], "the earlier lesson was not recalled into the next run"
    assert binding["past_lessons"][0]["action"] == "BUY"
    assert binding["past_lessons"][0]["rationale"] in synth[1]["content"]


def test_runtime_team_failure_raises_research_failed_and_creates_no_intents(
    tmp_path: Path, request, *, isolated_profile_lease_factory
) -> None:
    runtime, client, store, clock, snapshots = _build_team_runtime(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory,
        request=request,
    )
    # Make the market role fail at the model boundary.
    client._fail_role = "market_analyst"
    snapshot = runtime.import_snapshot(
        _snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True,
    )
    before = runtime.read_ledger()

    with pytest.raises(ApplicationRuntimeError) as error:
        runtime.research_snapshot(
            snapshot, task_id="team-fail", expires_at=datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
            symbols=("600519.SH",), mode="PAPER",
        )

    assert error.value.code == "TEAM_RUNTIME_RESEARCH_FAILED"
    assert TEAM_ROLE_REQUEST_FAILED in str(error.value)
    assert runtime.read_ledger() == before
    # R3: no partial result, and a FAILED run record is still persisted for observability.
    assert store.list_runs()[0]["status"] == "FAILED"
