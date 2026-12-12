"""T03 acceptance: product resource wiring and workbench team exposure.

Covers the falsifiable product risks:

* the research team is on by default and can be disabled explicitly;
* ``Workbench.status()`` reports an honest empty team state with no records and
  the real persisted run once one exists (R7: it restores across a restart);
* the Shadow and validation-session paths never carry the team (R8/R16);
* model roles expose the *actual* model version, never a placeholder (U20).
"""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

from aq_next.data.snapshots import SnapshotStore
from aq_next.paper_runtime_resources import build_product_runtime_resources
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
from aq_next.research.team import ROLE_SPEC_VERSION, V2_ROLE_SPECS
from test_research_team_runtime import _bound_runner, _run
from aq_next.research.team_records import TeamRecordStore
from aq_next.runtime import ShadowResearchRuntime
from aq_next.validation_session import create_validation_session
from aq_next.workbench import Workbench


INSTRUMENT = "CN.SH.600000"
NOW = "2026-09-14T18:01:00+08:00"
DONE = "2026-09-14T18:02:00+08:00"
REAL_MODEL = "source-model@1"


# --- fixtures ----------------------------------------------------------------


def _evidence() -> dict:
    entries = [
        {"evidence_ref": f"instrument:h:{INSTRUMENT}", "kind": "INSTRUMENT", "instrument_id": INSTRUMENT,
         "value": {"symbol": "600000.SH", "name": "浦发银行", "exchange": "SSE"}},
        {"evidence_ref": f"raw_price:h:{INSTRUMENT}", "kind": "RAW_PRICE", "instrument_id": INSTRUMENT,
         "value": {"rows": [{"trade_date": "2026-09-14", "close": "9.07", "volume": 100}]}},
        {"evidence_ref": f"research_price:h:{INSTRUMENT}", "kind": "RESEARCH_PRICE", "instrument_id": INSTRUMENT,
         "value": {"rows": [{"trade_date": "2026-09-14", "close": "9.07", "volume": 100}]}},
        {"evidence_ref": f"calendar:h:{INSTRUMENT}", "kind": "CALENDAR", "instrument_id": INSTRUMENT,
         "value": {"rows": [{"trade_date": "2026-09-14"}]}},
        {"evidence_ref": f"equity_event:h:{INSTRUMENT}", "kind": "EQUITY_EVENT", "instrument_id": INSTRUMENT,
         "value": {"status": "NO_EVENT"}},
        {"evidence_ref": f"position:h:{INSTRUMENT}", "kind": "POSITION_STATE", "instrument_id": INSTRUMENT,
         "value": {"position": "FLAT", "sellable": False}},
        {"evidence_ref": f"financial:h:{INSTRUMENT}", "kind": "FINANCIAL", "instrument_id": INSTRUMENT,
         "value": {"reports": [{"period_end": "2026-06-30", "available_at": "2026-08-30T18:01:00+08:00",
                                "fields": {"revenue": "100.00"}}]}},
    ]
    entries.append({
        "evidence_ref": f"news:h:{INSTRUMENT}", "kind": "NEWS_ANNOUNCEMENT", "instrument_id": INSTRUMENT,
        "value": {"status": "NO_EVENT", "available_at": "2026-09-14T17:59:00+08:00",
                  "coverage_start": "2026-09-14", "coverage_end": "2026-09-14", "events": []},
    })
    return {
        "schema": "AQN-RUNTIME-EVIDENCE/0.1",
        "snapshot_ref": "snap:team:product",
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
        NOW, "2026-09-15T09:15:00+08:00", "SYNTHETIC", decision_schema_version=2,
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
            "role_id": role, "instrument_id": binding["instrument_id"], "direction": "BUY",
            "rationale": f"{role} view", "evidence_refs": [first_ref],
            "invalidation_conditions": ["thesis invalidated"],
        })
    if role == "counter_reviewer":
        if compact:
            return json.dumps({
                "role_id": "counter_reviewer", "instrument_id": binding["instrument_id"],
                "counter_items": ["claim one", "claim two"], "invalidation_conditions": ["counter invalidation"],
            })
        return json.dumps({
            "role_id": "counter_reviewer", "instrument_id": binding["instrument_id"],
            "items": [
                {"item_id": "c1", "claim": "claim one", "category": "MISSING_EVIDENCE", "evidence_refs": [first_ref]},
                {"item_id": "c2", "claim": "claim two", "category": "STALENESS", "evidence_refs": [first_ref]},
            ],
            "invalidation_conditions": ["counter invalidation"],
        })
    if role == "synthesizer":
        return json.dumps({
            "task_id": binding["task_id"], "snapshot_id": binding["snapshot_id"],
            "strategy_version": binding["strategy_version"],
            "next_research": {"next_research_delay_seconds": 3600, "reason": "review new evidence"},
            "intents": [
                {
                    "instrument_id": instrument_id, "action": "BUY", "rationale": "synthesis",
                    "evidence_refs": [binding["evidence_refs"][0]],
                    "counter_evidence_refs": [1], "invalidation_conditions": ["synthesis invalidation"],
                    "target_weight_bps": 2500,
                }
                for instrument_id in binding["instruments"]
            ],
        })
    raise AssertionError(f"unexpected role {role}")


def _receipt(request_id: str, content: str) -> ModelCompletion:
    return ModelCompletion(
        request_id, content, 10, Decimal("0.01"), EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL,
        "STUB", REAL_MODEL, False,
    )


class _FakeComplete:
    """A deterministic ``complete`` callable mirroring the runtime boundary."""

    def __call__(self, request_id: str, messages: list[dict], response_format: dict) -> ModelCompletion:
        return _receipt(request_id, _team_response(request_id, messages, response_format))


def _resource_configuration(**overrides) -> dict:
    configuration = {
        "model_provider_id": "deferred-local",
        "model_name": REAL_MODEL,
        "model_account_id": "account@1",
        "model_grant_id": "model@1",
        "model_grant_version": 1,
    }
    configuration.update(overrides)
    return configuration


def _run_team(profile: Path, *, isolated_profile_lease_factory) -> None:
    store = TeamRecordStore(profile, profile_lease=isolated_profile_lease_factory(profile))
    fake = _FakeComplete()
    runner = _bound_runner(store, fake)
    evidence = _evidence()
    result = _run(runner, fake, evidence, task=_task(evidence))
    runner.finalize_run(result.run_record, "result-abc")


# --- product resource wiring -------------------------------------------------


def test_resources_enable_the_team_by_default_and_allow_explicit_opt_out(
    tmp_path: Path, monkeypatch, *, isolated_profile_lease_factory,
) -> None:
    from aq_next.paper_runtime_resources import PaperRuntimeResourceError

    def unavailable_clock(**_kwargs):
        raise PaperRuntimeResourceError("PAPER_TRUSTED_CLOCK_NOT_READY")

    # This is resource wiring coverage, with the external time transport unavailable.
    monkeypatch.setattr("aq_next.paper_runtime_resources.WindowsNtpClock", unavailable_clock)
    profile = tmp_path / "profile"
    profile.mkdir()
    profile_lease = isolated_profile_lease_factory(profile)
    resources = build_product_runtime_resources(
        profile, _resource_configuration(), profile_lease=profile_lease,
    )
    try:
        assert resources.research_team_runner is not None
        assert resources.research_team_runner.role_spec_version == ROLE_SPEC_VERSION
        # building resources must not create the team database.
        assert not (profile / "research-team-records.sqlite3").exists()
    finally:
        resources.close()

    disabled = build_product_runtime_resources(
        profile, _resource_configuration(enable_research_team=False),
        profile_lease=profile_lease,
    )
    try:
        assert disabled.research_team_runner is None
    finally:
        disabled.close()


# --- workbench exposure ------------------------------------------------------


def test_workbench_reports_honest_empty_team_state_without_records(
    tmp_path: Path, *, isolated_profile_lease_factory,
) -> None:
    profile = tmp_path / "profile"
    profile.mkdir()
    profile_lease = isolated_profile_lease_factory(profile)
    team = Workbench(profile, profile_lease=profile_lease).status()["research_team"]

    assert team["status"] == "NO_TEAM_RUN_YET"
    assert team["latest_run"] is None
    assert team["roles_latest"] == []
    assert [spec["role_id"] for spec in team["roles"]] == [spec.role_id for spec in V2_ROLE_SPECS]
    assert len(team["roles"]) == 6
    assert not (profile / "research-team-records.sqlite3").exists()


def test_workbench_exposes_persisted_team_run_and_survives_restart(tmp_path: Path, *, isolated_profile_lease_factory) -> None:
    profile = tmp_path / "profile"
    profile.mkdir()
    profile_lease = isolated_profile_lease_factory(profile)
    _run_team(profile, isolated_profile_lease_factory=isolated_profile_lease_factory)

    first = Workbench(profile, profile_lease=profile_lease).status()["research_team"]
    assert first["status"] == "COMPLETED"
    assert len(first["roles_latest"]) == 6
    service = next(record for record in first["roles_latest"] if record["role_id"] == "evidence_service")
    assert service["role_kind"] == "PROGRAM_SERVICE"
    assert service["model_version"] is None
    assert first["latest_run"]["status"] == "COMPLETED"
    assert first["latest_run"]["task_id"] == "t1"
    # every model role exposes the real receipt model, never a placeholder.
    model_roles = [record for record in first["roles_latest"] if record["role_kind"] == "MODEL"]
    assert len(model_roles) == 5
    for record in model_roles:
        assert record["model_version"] == REAL_MODEL
        assert record["model_version"] != "budgeted-model"
        assert record["provider_id"] == "provider.fixture"

    # R7: a fresh workbench restores the same run from persistence.
    second = Workbench(profile, profile_lease=profile_lease).status()["research_team"]
    assert second["latest_run"]["run_id"] == first["latest_run"]["run_id"]
    assert len(second["roles_latest"]) == 6
    assert second["status"] == "COMPLETED"


# --- team stays off the shadow and validation paths (R8/R16) -----------------


def test_shadow_runtime_never_enables_the_team(tmp_path: Path, *, isolated_profile_lease_factory) -> None:
    profile = tmp_path / "shadow"
    profile.mkdir()
    budget = BudgetStore(profile / "budget.sqlite3", profile_lease=isolated_profile_lease_factory(profile / "budget.sqlite3", parent=True))
    budget.register_grant(BudgetGrant(
        "shadow@1", 1, "shadow-account", BudgetKind.MODEL, "USD",
        Decimal("2"), Decimal("1"), 2, 128,
    ))
    client = BudgetedModelClient(
        store=budget, grant_id="shadow@1",
        provider_config=LLMProviderConfig("openai-compatible", "http://127.0.0.1:1/v1", "m", "m", 30, 0),
        api_key=None, evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "SHADOW"),
        request_worst_cost="1", max_output_tokens=128, timeout_seconds=2,
    )
    shadow = ShadowResearchRuntime(
        profile_dir=profile, snapshot_store=SnapshotStore(profile / "imports", profile_lease=isolated_profile_lease_factory(profile)),
        budget_client=client, strategy_version="B@1", research_clock=lambda: DONE,
    )
    assert shadow.status()["research_team"] is False


def test_validation_session_runtime_never_enables_the_team(tmp_path: Path) -> None:
    session = create_validation_session(tmp_path / "validation-profiles")
    try:
        assert session.runtime.status()["research_team"] is False
        # Both fallback and explicit lease binding retain the ValidationSession
        # owner's exact lease before the Workbench opens its profile stores.
        for supplied_lease in (None, session.profile_lease):
            workbench = Workbench(
                session.profile_dir, validation_session=session,
                profile_lease=supplied_lease,
            )
            assert workbench._profile_lease is session._profile_lease
            assert workbench._archive_lease is session._profile_lease
            team = workbench.status()["research_team"]
            assert team["status"] == "NO_TEAM_RUN_YET"
            assert team["latest_run"] is None
    finally:
        session.close()
