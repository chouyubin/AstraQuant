"""Independent CONFIG/7 research request and its original owner boundary."""
from test_paused_daily_source_transition import configure, host, request
from test_config6_http_flow import _bootstrap_http, _post
from test_personal_team_run import _acquired_inputs, _model_transport, original_personal_case
import json


def test_current_vintage_http_requires_this_hosts_acquisition(tmp_path):
    with host(tmp_path / "profile") as (app, bench, lease):
        before = configure(bench, app.profile_dir, lease)
        switched = bench.execute("switch_daily_source_to_personal", request(before))
        assert switched["status"] == "SWITCHED"
        bench.execute("prepare_paper_application", {"command_key": "prepare-vintage"})
        config = app.account_configuration()["configuration"]
        body = {
            "command_key": "current-vintage-2026-11-27",
            "account_id": config["account_id"], "configuration_digest": config["digest"],
            "instrument_id": "002023.SZ", "market_day": "2026-11-27",
            "snapshot_hash": "a" * 64, "knowledge_cutoff": "2026-11-30T04:16:24+08:00",
        }
        ledger_before = app.paper_application._runtime._ledger.snapshot()
        with _bootstrap_http(app) as (url, token):
            status, reply = _post(url, token, json.dumps(body), path="/api/workbench/current_vintage_research")
            assert status == 422 and reply["error"] == "CURRENT_VINTAGE_SOURCE_NOT_VERIFIED"
            status, reply = _post(url, token, json.dumps({**body, "account_id": "other"}),
                                  path="/api/workbench/current_vintage_research")
            assert status == 422 and reply["error"] == "CURRENT_VINTAGE_ACCOUNT_MISMATCH"
            collect = {key: body[key] for key in ("command_key", "account_id", "configuration_digest", "instrument_id")}
            collect["collect_only"] = True
            endpoint = "/api/workbench/research_observation_only"
            status, reply = _post(url, token, json.dumps({**collect, "account_id": "other"}), path=endpoint)
            assert status == 422 and reply["error"] == "DAILY_OBSERVATION_ACCOUNT_MISMATCH"
            status, reply = _post(url, token, json.dumps({**collect, "refresh_only": True}), path=endpoint)
            assert status == 422 and reply["error"] == "PAPER_RESEARCH_OBSERVATION_REQUEST_INVALID"
        assert app.paper_application._runtime._ledger.snapshot() == ledger_before


def test_current_vintage_wire_cites_only_visible_bound_aliases():
    from copy import deepcopy

    from aq_next.research.team import ResearchTeamRunner

    record = {
        "claim": "Full canonical-raw wording and E2 stay in the claim.",
        "evidence_refs": ["canonical-raw", "unrecognized", "canonical-hidden", "canonical-raw"],
    }
    binding = {
        "role_id": "synthesizer",
        "prior": {"market_analyst": [record, {"rationale": "no references"}]},
        "counter_items": [record, {"claim": "empty", "evidence_refs": []}],
        "evidence_refs": ["canonical-raw"],
    }
    original = deepcopy(binding)
    result = ResearchTeamRunner._current_vintage_wire_binding(
        binding, {"entries": [{"evidence_ref": "E1"}]}, {"E1": "canonical-raw", "E2": "canonical-hidden"},
    )
    projected = {**record, "evidence_refs": ["E1", "unrecognized", "canonical-hidden", "E1"]}
    assert result["prior"]["market_analyst"] == [projected, {"rationale": "no references"}]
    assert result["counter_items"] == [projected, {"claim": "empty", "evidence_refs": []}]
    assert result["evidence_refs"] == ["canonical-raw"]
    assert binding == original


def test_current_vintage_synthesis_rejects_wrong_wire_identity_or_citations():
    from dataclasses import replace

    import pytest

    from aq_next.research.team import (
        TEAM_BINDING_MISMATCH, TEAM_SYNTHESIS_INVALID, ResearchTeamError,
        _build_current_vintage_synthesis_wire, research_team_v2_role_digests,
    )
    from test_research_team_v2_five_roles import _task

    evidence = {"snapshot_ref": "canonical-snapshot", "entries": [
        {"evidence_ref": "canonical-close"}, {"evidence_ref": "canonical-news"},
    ]}
    task = _task(evidence)
    wire = _build_current_vintage_synthesis_wire(task, evidence)
    another = _build_current_vintage_synthesis_wire(replace(task, task_id="other-task"), evidence)
    body = {"task_id": wire.task_id, "snapshot_id": wire.snapshot_id, "evidence_refs": ["E2"]}
    assert wire.restore(body) == {
        "task_id": task.task_id, "snapshot_id": task.snapshot_id, "evidence_refs": ["canonical-news"],
    }
    for changes in (
        {"task_id": another.task_id}, {"task_id": task.task_id}, {"snapshot_id": another.snapshot_id},
        {"snapshot_id": wire.task_id}, {"evidence_refs": ["E3"]}, {"evidence_refs": ["canonical-close"]},
        {"evidence_refs": ["E1", "E2"]}, {"evidence_refs": []}, {"evidence_refs": [{}]},
    ):
        with pytest.raises(ResearchTeamError, match=TEAM_SYNTHESIS_INVALID):
            wire.restore({**body, **changes})
    with pytest.raises(ResearchTeamError, match=TEAM_BINDING_MISMATCH):
        _build_current_vintage_synthesis_wire(task, {**evidence, "entries": evidence["entries"][:1]})
    original = research_team_v2_role_digests(task, compact=True, limited_synthesis=True)
    current = research_team_v2_role_digests(task, compact=True, limited_synthesis=True, current_vintage_wire=wire)
    assert {role for role in current if current[role] != original[role]} == {"synthesizer"}


def test_current_vintage_five_roles_and_exact_replay(original_personal_case, monkeypatch):
    from datetime import timedelta

    import pytest

    from aq_next.research.team_binding import MODEL_ROLE_IDS
    from aq_next.runtime import ApplicationRuntimeError

    case = original_personal_case
    runtime = case.app._runtime
    snapshot = _acquired_inputs(case, monkeypatch)
    case.app.control("current-vintage-pause", "PAUSE")
    calls = []
    for client in case.resources.research_team_runner_factory._route_clients.values():
        monkeypatch.setattr(client, "_opener", _model_transport(calls))
    before = runtime.read_ledger()
    body = {
        "command_key": "current-vintage-five-roles",
        "account_id": case.app.spec.account_id,
        "configuration_digest": case.app.spec.account_configuration_digest,
        "instrument_id": "600000.SH", "market_day": "2026-11-04",
        "snapshot_hash": snapshot.content_hash, "knowledge_cutoff": snapshot.knowledge_cutoff.isoformat(),
    }
    with pytest.raises(ApplicationRuntimeError) as cutoff:
        runtime.current_vintage_research(case.app, **{
            **body, "knowledge_cutoff": (snapshot.knowledge_cutoff + timedelta(seconds=1)).isoformat(),
        })
    assert cutoff.value.code == "CURRENT_VINTAGE_CUTOFF_INVALID"
    reply = runtime.current_vintage_research(case.app, **body)
    assert reply["state"] == "LIMITED_ANALYSIS", reply
    assert calls == list(MODEL_ROLE_IDS)
    assert reply["usage"]["calls"] == len(MODEL_ROLE_IDS)
    assert len(set(reply["request_ids"])) == len(MODEL_ROLE_IDS)
    assert reply["trade_eligible"] is reply["hold_eligible"] is False
    assert reply["orders_created"] == 0 and reply["intents"] == []
    store = runtime._team_record_store
    assert store.get_run(reply["run_id"])["mode"] == "CURRENT_VINTAGE_RESEARCH"
    requests = store.list_requests(reply["run_id"])
    counter = next(row for row in requests if row["request"]["role_id"] == "counter_reviewer")
    counter_binding, _ = map(
        json.loads, counter["request"]["messages"][1]["content"].split("\nEvidence:\n", 1),
    )
    assert all(row["evidence_refs"] == ["E1"] for row in counter_binding["prior"].values())
    analysis_records = {row["role_id"]: row for row in store.list_roles(reply["run_id"])}
    market_ref = analysis_records["market_analyst"]["conclusion"]["analyses"][0]["evidence_refs"][0]
    assert market_ref not in counter_binding["evidence_refs"]

    synthesis = next(row for row in requests if row["request"]["role_id"] == "synthesizer")
    prepared = synthesis["attempts"][0]["start"]["wire_body"]
    invocation, evidence = map(json.loads, prepared["messages"][1]["content"].split("\nEvidence:\n", 1))
    assert "personal_model_input" not in evidence
    assert {entry["kind"] for entry in evidence["entries"]} == {
        "INSTRUMENT", "RAW_PRICE", "FINANCIAL", "NEWS_ANNOUNCEMENT",
    }
    assert evidence["knowledge_cutoff"] == body["knowledge_cutoff"]
    assert all(row["evidence_refs"] == ["E1"] for rows in invocation["prior"].values() for row in rows)
    expected_aliases = [entry["evidence_ref"] for entry in evidence["entries"]]
    assert invocation["evidence_refs"] == expected_aliases
    wire_properties = prepared["response_format"]["json_schema"]["schema"]["properties"]
    canonical_binding = store.get_binding(reply["run_id"])
    for name in ("task_id", "snapshot_id"):
        assert wire_properties[name]["enum"] == [invocation[name]]
        assert len(invocation[name]) < len(canonical_binding[name])
    assert wire_properties["evidence_refs"]["items"]["enum"] == expected_aliases
    synth_result = analysis_records["synthesizer"]["conclusion"]
    assert synth_result["task_id"] == reply["task_id"]
    assert synth_result["snapshot_id"] == canonical_binding["snapshot_id"]
    assert synth_result["evidence_refs"] == [market_ref]
    assert invocation["execution_authority"] is False and "CURRENT_VINTAGE_RESEARCH_ONLY" in invocation["limitations"]
    assert runtime.current_vintage_research(case.app, **body) == reply
    assert calls == list(MODEL_ROLE_IDS)
    with pytest.raises(ApplicationRuntimeError) as conflict:
        runtime.current_vintage_research(case.app, **{**body, "market_day": "2026-11-03"})
    assert conflict.value.code == "CURRENT_VINTAGE_COMMAND_CONFLICT"
    assert runtime.read_ledger() == before

