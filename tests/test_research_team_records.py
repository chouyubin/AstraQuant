"""T01 acceptance: team data contracts, append-only storage and role schemas."""

from __future__ import annotations

import json
from dataclasses import asdict, replace
from pathlib import Path

import pytest

from aq_next.research.decision_pipeline import (
    ResearchFailure,
    ResearchTask,
    canonical_intent_payload,
    parse_intents,
)
from aq_next.research.team import (
    V2_ROLE_SPECS,
    ROLE_SPEC_VERSION,
    MODEL,
    PROGRAM_SERVICE,
    CounterEvidenceChecklist,
    ResearchRoleSpec,
    ResearchTeamError,
    ResearchTeamRunner,
    RoleRecord,
    TeamRunRecord,
    research_team_v2_response_format,
)
from aq_next.research.team_records import IMMUTABILITY_VIOLATION, TeamRecordStore


def _role_record(**overrides) -> RoleRecord:
    base = dict(
        record_id="TR-TEAMRUN-x-market_analyst",
        run_id="TEAMRUN-x",
        task_id="t1",
        role_id="market_analyst",
        role_kind=MODEL,
        snapshot_hash="a" * 64,
        depends_on=("evidence_service",),
        input_digest="b" * 64,
        model_version="provider:model",
        config_version=ROLE_SPEC_VERSION,
        created_at="2026-09-14T18:01:00+08:00",
        completed_at="2026-09-14T18:01:00+08:00",
        status="COMPLETED",
        conclusion={"analyses": [{"instrument_id": "CN.SH.600000"}]},
        evidence_refs=("instrument:h:CN.SH.600000",),
        counter_evidence=(),
        invalidation_conditions=("price moves against",),
        limitations=(),
        upstream_refs=("TR-TEAMRUN-x-evidence_service",),
        usage={"calls": 1, "output_tokens": 10, "reserved_cost": "0.01"},
        error=None,
        persisted_at="2026-09-14T18:01:00+08:00",
        team_binding_hash="d" * 64,
    )
    base.update(overrides)
    return RoleRecord(**base)


def _run_record(**overrides) -> TeamRunRecord:
    base = dict(
        run_id="TEAMRUN-x",
        task_id="t1",
        snapshot_ref="snap:r1:ctx",
        snapshot_hash="a" * 64,
        strategy_version="B@1",
        data_origin="SYNTHETIC",
        mode="PAPER",
        role_spec_version=ROLE_SPEC_VERSION,
        role_order=tuple(spec.role_id for spec in V2_ROLE_SPECS),
        status="COMPLETED",
        result_id=None,
        intent_actions=({"instrument_id": "CN.SH.600000", "action": "BUY"},),
        limitations=(),
        total_usage={"calls": 5, "output_tokens": 50, "reserved_cost": "0.05"},
        error=None,
        created_at="2026-09-14T18:01:00+08:00",
        completed_at="2026-09-14T18:02:00+08:00",
        team_binding_hash="d" * 64,
    )
    base.update(overrides)
    return TeamRunRecord(**base)


def _task() -> ResearchTask:
    return ResearchTask(
        "t1", "snap:r1:ctx", "B@1", ("CN.SH.600000",), ("e1", "e2"),
        "2026-09-14T18:01:00+08:00", "2026-09-15T09:15:00+08:00", "SYNTHETIC",
        decision_schema_version=2,
    )


def test_v2_role_specs_match_the_frozen_topology() -> None:
    runner = ResearchTeamRunner()
    assert runner.roles == V2_ROLE_SPECS
    assert runner.role_spec_version == ROLE_SPEC_VERSION
    ids = [spec.role_id for spec in V2_ROLE_SPECS]
    assert ids == ["evidence_service", "market_analyst", "fundamental_analyst", "news_announcement_analyst", "counter_reviewer", "synthesizer"]
    assert len([spec for spec in V2_ROLE_SPECS if spec.role_kind == MODEL]) == 5
    assert V2_ROLE_SPECS[0].role_kind == PROGRAM_SERVICE
    assert V2_ROLE_SPECS[0].response_schema == "NONE"
    assert all(spec.required_for_synthesis and not spec.degradable for spec in V2_ROLE_SPECS[1:])


def test_retired_roles_rejected_but_legacy_run_ids_remain_available() -> None:
    custom = (ResearchRoleSpec("custom", "Custom", MODEL, "x", (), 1, True, False, ("INSTRUMENT",), "ROLE_ANALYSIS"),)
    for version in ("research-team-roles@1", "custom@1"):
        with pytest.raises(ResearchTeamError) as error:
            ResearchTeamRunner(roles=custom, role_spec_version=version)
        assert error.value.code == "TEAM_ROLE_SPEC_INVALID"
    assert ResearchTeamRunner._run_id(_task()).startswith("TEAMRUN2-")
    assert ResearchTeamRunner._run_id(_task(), "research-team-roles@1").startswith("TEAMRUN-")


def test_role_and_run_records_serialize_canonically() -> None:
    record = _role_record()
    first = json.dumps(asdict(record), ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    second = json.dumps(asdict(record), ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    assert first == second
    assert json.loads(first)["usage"]["reserved_cost"] == "0.01"
    assert _run_record().status == "COMPLETED"


def test_store_put_role_is_idempotent(tmp_path: Path, isolated_profile_lease_factory) -> None:
    store = TeamRecordStore(
        tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path)
    )
    record = _role_record()
    assert store.put_role(record) == record
    assert store.put_role(record) == record
    assert len(store.list_roles()) == 1


def test_store_put_role_rejects_immutable_conflict(tmp_path: Path, isolated_profile_lease_factory) -> None:
    store = TeamRecordStore(
        tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path)
    )
    store.put_role(_role_record())
    with pytest.raises(ValueError) as error:
        store.put_role(_role_record(status="FAILED"))
    assert IMMUTABILITY_VIOLATION in str(error.value)


def test_store_put_run_is_idempotent_and_immutable(tmp_path: Path, isolated_profile_lease_factory) -> None:
    store = TeamRecordStore(
        tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path)
    )
    record = _run_record()
    assert store.put_run(record) == record
    assert store.put_run(record) == record
    with pytest.raises(ValueError):
        store.put_run(_run_record(status="FAILED"))


def test_store_lists_are_ordered_and_filterable(tmp_path: Path, isolated_profile_lease_factory) -> None:
    store = TeamRecordStore(
        tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path)
    )
    store.put_role(_role_record(record_id="TR-b", created_at="2026-09-14T18:05:00+08:00", run_id="TEAMRUN-b"))
    store.put_role(_role_record(record_id="TR-a", created_at="2026-09-14T18:02:00+08:00", run_id="TEAMRUN-a"))
    ordered = [row["record_id"] for row in store.list_roles()]
    assert ordered == ["TR-a", "TR-b"]
    only_a = store.list_roles("TEAMRUN-a")
    assert [row["record_id"] for row in only_a] == ["TR-a"]
    store.put_run(_run_record(run_id="TEAMRUN-z", created_at="2026-09-14T18:09:00+08:00"))
    store.put_run(_run_record(run_id="TEAMRUN-a", created_at="2026-09-14T18:03:00+08:00"))
    assert [row["run_id"] for row in store.list_runs()] == ["TEAMRUN-a", "TEAMRUN-z"]


def test_store_survives_reopen(tmp_path: Path, isolated_profile_lease_factory) -> None:
    lease = isolated_profile_lease_factory(tmp_path)
    TeamRecordStore(tmp_path, profile_lease=lease).put_role(_role_record())
    reopened = TeamRecordStore(tmp_path, profile_lease=lease)
    assert reopened.list_roles()[0]["record_id"] == "TR-TEAMRUN-x-market_analyst"


@pytest.mark.parametrize(
    "builder",
    [
        lambda: research_team_v2_response_format("market_analyst", _task()),
        lambda: research_team_v2_response_format("market_analyst", _task(), compact=True),
        lambda: research_team_v2_response_format("news_announcement_analyst", _task()),
        lambda: research_team_v2_response_format("counter_reviewer", _task()),
        lambda: research_team_v2_response_format("counter_reviewer", _task(), compact=True),
        lambda: research_team_v2_response_format("synthesizer", _task()),
        lambda: research_team_v2_response_format("synthesizer", _task(), compact=True),
    ],
)
def test_role_schemas_are_strict_json_schema(builder) -> None:
    schema = builder()
    assert schema["type"] == "json_schema"
    assert schema["json_schema"]["strict"] is True
    assert schema["json_schema"]["schema"]["additionalProperties"] is False


def test_synthesis_schema_binds_task_and_requires_counter_refs() -> None:
    schema = research_team_v2_response_format("synthesizer", _task())["json_schema"]["schema"]
    assert schema["properties"]["task_id"]["const"] == "t1"
    intent = schema["properties"]["intents"]["items"]
    assert "counter_evidence_refs" in intent["required"]
    assert "target_weight_bps" in intent["required"]
    assert "next_research" in schema["required"]
    assert intent["properties"]["counter_evidence_refs"]["items"]["minimum"] == 1
    assert "quantity" not in json.dumps(schema)


def test_compact_role_bounds_are_sized_to_the_local_output_budget() -> None:
    """The compact grammars bound each role and keep universe synthesis small."""
    analysis = research_team_v2_response_format("market_analyst", _task(), compact=True)["json_schema"]["schema"]
    assert analysis["properties"]["rationale"]["maxLength"] <= 200
    assert analysis["properties"]["evidence_refs"]["maxItems"] <= 2
    assert analysis["properties"]["invalidation_conditions"]["maxItems"] <= 2
    assert analysis["properties"]["invalidation_conditions"]["items"]["maxLength"] <= 120

    counter = research_team_v2_response_format("counter_reviewer", _task(), compact=True)["json_schema"]["schema"]
    assert counter["properties"]["counter_items"]["maxItems"] <= 2
    assert counter["properties"]["counter_items"]["items"]["maxLength"] <= 160
    assert counter["properties"]["invalidation_conditions"]["items"]["maxLength"] <= 120

    synth = research_team_v2_response_format("synthesizer", _task(), compact=True)["json_schema"]["schema"]
    intent = synth["properties"]["intents"]["items"]
    assert intent["properties"]["rationale"]["maxLength"] <= 200
    assert intent["properties"]["evidence_refs"]["maxItems"] == 1
    assert intent["properties"]["counter_evidence_refs"]["maxItems"] == 1
    assert intent["properties"]["invalidation_conditions"]["maxItems"] == 1

    # the full (non-compact) transport path is deliberately left uncapped.
    full = research_team_v2_response_format("market_analyst", _task())["json_schema"]["schema"]
    assert full["properties"]["rationale"]["maxLength"] == 8000
    assert full["properties"]["evidence_refs"]["maxItems"] == 100


def test_canonical_payload_passes_strict_parse_intents() -> None:
    task = _task()
    intents = [{
        "instrument_id": "CN.SH.600000",
        "action": "BUY",
        "rationale": "cited",
        "evidence_refs": ["e1"],
        "counter_evidence": ["counter claim"],
        "invalidation_conditions": ["invalidate"],
        "target_weight_bps": 2500,
    }]
    text = canonical_intent_payload(task=task, intents=intents)
    parsed = parse_intents(text, task, completed_at="2026-09-14T18:02:00+08:00", model_origin="TEST")
    assert len(parsed) == 1
    assert parsed[0].counter_evidence == ("counter claim",)


def test_parse_intents_still_rejects_extra_intent_fields() -> None:
    task = _task()
    payload = {
        "task_id": "t1", "snapshot_id": "snap:r1:ctx", "strategy_version": "B@1",
        "intents": [{
            "instrument_id": "CN.SH.600000", "action": "BUY", "rationale": "r",
            "evidence_refs": ["e1"], "counter_evidence": ["c"], "invalidation_conditions": ["i"],
            "quantity": 100,
            "target_weight_bps": 2500,
        }],
    }
    with pytest.raises(ResearchFailure) as error:
        parse_intents(json.dumps(payload), task, completed_at="2026-09-14T18:02:00+08:00", model_origin="TEST")
    assert str(error.value) == "INTENT_SCHEMA_INVALID"


def test_runner_rejects_cyclic_or_missing_dependency_specs() -> None:
    broken = (
        ResearchRoleSpec("a", "A", MODEL, "x", ("b",), 1, True, False, ("INSTRUMENT",), "ROLE_ANALYSIS"),
        ResearchRoleSpec("b", "B", MODEL, "y", ("a",), 2, True, False, ("INSTRUMENT",), "ROLE_ANALYSIS"),
    )
    with pytest.raises(ResearchTeamError) as error:
        ResearchTeamRunner(roles=broken)
    assert error.value.code == "TEAM_ROLE_SPEC_INVALID"

    missing = (ResearchRoleSpec("a", "A", MODEL, "x", ("ghost",), 1, True, False, ("INSTRUMENT",), "ROLE_ANALYSIS"),)
    with pytest.raises(ResearchTeamError):
        ResearchTeamRunner(roles=missing)


def test_counter_evidence_checklist_is_program_produced() -> None:
    evidence = {
        "snapshot_hash": "c" * 64,
        "knowledge_cutoff": "2026-09-14T18:00:00+08:00",
        "entries": [
            {"evidence_ref": "raw", "kind": "RAW_PRICE", "instrument_id": "CN.SH.600000", "value": {"rows": [{"trade_date": "2026-09-14"}]}},
            {"evidence_ref": "fin", "kind": "FINANCIAL", "instrument_id": "CN.SH.600000", "value": {"reports": []}},
            {"evidence_ref": "pos", "kind": "POSITION_STATE", "instrument_id": "CN.SH.600000", "value": {"position": "HELD", "sellable": False}},
        ],
    }
    checklist = ResearchTeamRunner.build_counter_evidence_checklist(evidence, "CN.SH.600000")
    assert isinstance(checklist, CounterEvidenceChecklist)
    assert checklist.produced_by == PROGRAM_SERVICE
    assert "FINANCIAL" in checklist.missing_evidence
    assert checklist.checklist_id.startswith("CE-cccccccccccccccc-")
    assert checklist.sellability == {"position": "HELD", "sellable": False}
    assert any("not sellable" in hint for hint in checklist.invalidation_hints)
