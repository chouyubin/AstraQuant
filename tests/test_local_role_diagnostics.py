"""One controlled regression through the Bootstrap Workbench entry."""
import json
from types import SimpleNamespace

import pytest

from aq_next.data.eastmoney_listing_dates import ListingDateError
from aq_next.paper_bootstrap import bootstrap_workbench_for
from aq_next.providers.budgeted import BudgetedModelClient
from aq_next.research.team_binding import MODEL_ROLE_IDS
from test_personal_research_source import personal_source


@pytest.mark.parametrize("personal_source", [{
    "mode": "PERSONAL_LOCAL_RESEARCH", "official_listing": True, "local_model": True, "model_grant": True,
}], indirect=True)
def test_local_role_diagnostics_with_missing_listing(personal_source, monkeypatch):
    case = personal_source
    case.app.control("controlled-diagnostic-pause", "PAUSE")
    before = case.app._runtime._ledger.snapshot()
    qualification = case.app.qualify_model_inference(command_key="controlled-formal-qualify")
    assert qualification["state"] == "NOT_READY"
    assert qualification["attempted_role_ids"] == []
    with pytest.raises(ListingDateError, match="PAPER_DAILY_LISTING_WAITING_OBSERVATION"):
        case.market._daily_listing_provider.evidence_binding()

    calls = []
    routes = case.bootstrap.account_configuration()["configuration"]["team_role_routes"]

    def complete(self, request_id, messages, *, response_format):
        probe = json.loads(messages[-1]["content"])
        role = probe["role_id"]
        calls.append(role)
        schema = response_format["json_schema"]["schema"]
        expected_cap = 320 if role == "synthesizer" else 224
        route = routes[len(calls) - 1]["primary"]
        assert self.max_output_tokens == min(expected_cap, route["capacity"]["output_tokens"])
        assert self.timeout_seconds == route["timeout_seconds"]
        prompt_limit = 450 if role == "synthesizer" else 220
        assert sum(len(message["content"].encode("utf-8")) for message in messages) < prompt_limit
        assert schema["properties"].get("rationale", {"maxLength": 64})["maxLength"] <= 64
        assert probe["instrument_id"] == "CONTROLLED_DIAGNOSTIC"
        assert "600000" not in messages[-1]["content"]
        value = {"role_id": role, "instrument_id": probe["instrument_id"],
                 "invalidation_conditions": ["evidence available"]}
        if role == "synthesizer":
            value = {name: schema["properties"][name]["enum"][0]
                     for name in ("schema_id", "task_id", "snapshot_id", "strategy_version")}
            value.update(summary="Evidence unavailable", intents=[], evidence_refs=probe["evidence_refs"],
                         unavailable=probe["unavailable"],
                         next_research={"next_research_delay_seconds": 60, "reason": "reassess"})
        elif role == "counter_reviewer":
            value["counter_items"] = ["No conclusion is supported"]
        else:
            value.update(direction="ABSTAIN", rationale="Evidence unavailable",
                         evidence_refs=probe["evidence_refs"])
        return SimpleNamespace(content=json.dumps(value), request_id=request_id, cached=False, output_tokens=24)

    monkeypatch.setattr(BudgetedModelClient, "complete", complete)
    bench = bootstrap_workbench_for(case.bootstrap)
    result = bench.execute("model_role_diagnostics", {"command_key": "controlled-role-diagnostic"})
    assert result["status"] == "COMPLETED"
    assert result["execution_authority"] is False
    assert result["qualification_published"] is False
    assert calls == list(MODEL_ROLE_IDS)
    assert result["attempted_role_ids"] == calls
    assert [row["role_id"] for row in result["roles"] if row["status"] == "VALIDATED"] == calls
    with pytest.raises(ListingDateError, match="PAPER_DAILY_LISTING_WAITING_OBSERVATION"):
        case.market._daily_listing_provider.evidence_binding()
    assert case.app.spec.model_ready is False
    assert case.app._scheduler.status()["plan_state"] == "PAUSED"
    assert not case.directory_fetches
    assert case.app._runtime._ledger.snapshot() == before
