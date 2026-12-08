"""D1 consumer checks for the unavailable cumulative PAF source owner.

These cases exercise the current fail-closed contract with isolated TEST
profiles. They do not issue or simulate a production counter-chain grant.
"""

import aq_next.data.paper_phase_evidence as phase
import pytest
from aq_next.execution.paper_phase_orders import cumulative_paf_readiness
from test_paper_phase_counter_chain import _cumulative_chain
from test_paper_phase_order_v2_consumer import (
    TARGET,
    _accept,
    _market,
    _open_store,
    _resolve_empty,
)
import test_paper_phase_selection_source as selection_fixture


@pytest.fixture(autouse=True)
def _bind_shared_selection_fixture_date(monkeypatch):
    monkeypatch.setattr(selection_fixture, "DAY", TARGET)
    monkeypatch.setattr(selection_fixture, "PREVIOUS", "2026-09-11")


def test_cumulative_paf_consumer_requires_owner_chain_and_qualified_baseline(
    tmp_path, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, clock, policy, block = _open_store(
        tmp_path,
        profile_lease=lease,
        phase_id="FIXED_PRICE_MATCH",
        fixed_scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE",
    )
    _terms, order_id = _accept(
        store, policy, block, "FIXED_PRICE_MATCH", key="team-paf-consumer-accept",
    )
    market, registry, source_calls = _market(store, clock)
    before = store.snapshot()

    resolution = _resolve_empty(
        market, store, order_id, clock, "FIXED_PRICE_MATCH",
    )
    assert resolution.evidence_result.status == "NOT_READY"
    assert resolution.evidence_result.code == "PHASE_PROVIDER_NOT_READY"
    assert resolution.evidence_request.required_volume_scope == (
        "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"
    )

    chain_resolution = registry.issue_phase_counter_chain(
        "phase.paf.test.contract", resolution.evidence_request,
    )
    assert chain_resolution.status == "NOT_READY"
    assert chain_resolution.code == "PHASE_COUNTER_CHAIN_OWNER_NOT_IMPLEMENTED"
    assert chain_resolution.capability is None
    assert chain_resolution.counter_chain_digest is None

    _request, _evidence, _previous_request, baseline, _provider = _cumulative_chain()
    assert baseline.qualification == "UNQUALIFIED"
    readiness = cumulative_paf_readiness(
        request=resolution.evidence_request,
        baseline=baseline,
        result=resolution.evidence_result,
    )
    assert readiness.status == "NOT_READY"
    assert readiness.code == "PAF_COUNTER_BASELINE_UNQUALIFIED"
    assert readiness.increment_shares is None

    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}
    assert source_calls == []
    assert store.snapshot() == before
    assert store.command_receipt("team-paf-consumer-confirm")["status"] == "ABSENT"
