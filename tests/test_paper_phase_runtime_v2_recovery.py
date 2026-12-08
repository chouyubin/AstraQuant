"""SOURCE/CONTROLLED coverage of the original /9 and /13 financial owners.

Test-only event authority and the existing controlled terminal source factory
are explicit fixtures. No production catalog, model, market feed, active
account, installation or user acceptance is qualified by these cases.
"""
from dataclasses import replace
from decimal import Decimal
import hashlib
from types import SimpleNamespace

import pytest

import aq_next.data.paper_phase_evidence as phase
from aq_next.data.paper_market_data import (
    PAPER_PHASE_TERMINAL_ORDER_RESOLUTION_V2_SCHEMA_ID,
    PhaseOrderTerminalOrderResolutionV2,
)
from aq_next.data.snapshots import SnapshotStore
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.paper_session import PaperSessionStore
from aq_next.paper_application import _PolicyBoundGate
from aq_next.execution.paper_risk_gate import PaperRiskGate
from aq_next.persistence.ledger import LedgerError, PaperLedgerStore, canonical
from aq_next.persistence.ledger import fixed_price_acceptance_windows
from aq_next.runtime import ApplicationRuntime, ApplicationRuntimeError
from test_paper_phase_continuous_consumer_v1 import _runtime_with_session
from test_paper_phase_order_v2_consumer import (
    CALENDAR_ID, TARGET, _controlled_resolution, _market, _resolve_empty, _terms, _open_store,
)
from test_paper_phase_lifecycle_v2 import _selection
from test_paper_phase_terminal_v2_source import _bundle
import test_paper_phase_terminal_v2_source as terminal_fixture
import test_paper_phase_order_v2_consumer as event_fixture
import test_paper_phase_selection_source as selection_fixture


def _accepted_profile(tmp_path, monkeypatch, phase_id, instrument="600000.SH", *, request):
    # This slice exercises the original financial Runtime/Session consumers.
    # Cancellation/App factory issuance has its separate lifecycle fixture.
    lease = request.getfixturevalue("isolated_profile_lease_factory")(tmp_path)
    store, clock, policy, block = _open_store(tmp_path, profile_lease=lease, phase_id=phase_id)
    monkeypatch.setattr(selection_fixture, "DAY", TARGET)
    monkeypatch.setattr(selection_fixture, "PREVIOUS", "2026-09-11")
    monkeypatch.setattr("aq_next.persistence.ledger._current_minute_bar_provider_contract_ids", lambda: {"minute.v7.contract"})
    gate = _PolicyBoundGate(
        PaperRiskGate(), SimpleNamespace(read=lambda _account: {
            "risk_policy_version": 1, "policy": {"rules": {}, "mode": "NORMAL"},
        }), store.snapshot()["account_id"], ledger=store,
        locks=SimpleNamespace(active=lambda: []),
    )
    store.require_current_risk_policy = True
    store.risk_admission_validator = gate.validate_admission
    quantity = 200 if instrument == "688001.SH" else 100
    terms = _terms(policy, block, phase_id, instrument=instrument, quantity=quantity)
    if phase_id == "FIXED_PRICE_MATCH":
        windows = fixed_price_acceptance_windows(instrument, TARGET)
        start, end = next((start, end) for start, end in windows if start <= clock.value < end)
        terms = replace(terms, market_session_start=start.isoformat(), market_session_end=end.isoformat(), expires_at=end.isoformat())
    admission, selection, _registry = _selection(store, clock, policy, gate, terms, "accept")
    receipt = store.accept("accept", store.snapshot()["version"], terms,
                          risk_admission=admission, phase_selection=selection)
    gate.clear_admission_inputs()
    return store, clock, policy, terms, receipt["order_id"], lease


def _reopen(profile, store, policy, lease):
    def forbidden_clock():
        raise AssertionError("cold confirmation replay must not read current clock")
    reopened = PaperLedgerStore(
        store.path, policies={policy.policy_id: policy},
        calendars={CALENDAR_ID: (TARGET, "2026-09-15", "2026-09-16")},
        profile_lease=lease, clock=forbidden_clock,
    )
    session = PaperSessionStore(profile, profile_lease=lease,
                                configuration_digest="c" * 64)
    coordinator = PaperCoordinator(reopened, profile / "jobs.sqlite3", profile_lease=lease)
    runtime = ApplicationRuntime(
        profile_dir=profile, snapshot_store=SnapshotStore(profile / "imports", profile_lease=lease),
        budget_client=object(), ledger=reopened, coordinator=coordinator,
        strategy_version="phase-runtime@1", research_clock=forbidden_clock, session_store=session,
    )
    return runtime, session, reopened


def _terminal_resolution(store, monkeypatch, order_id, key, *, identities=()):
    """Let the original controlled source owner issue an exact current proof."""
    original_payload = terminal_fixture._source_payload
    def payload(request):
        value = original_payload(request)
        finality = value["session_finality"]
        finality["event_identities"] = [dict(item) for item in identities]
        finality["event_set_digest"] = hashlib.sha256(
            canonical(finality["event_identities"]).encode("utf-8")
        ).hexdigest()
        return value
    monkeypatch.setattr(terminal_fixture, "_source_payload", payload)
    bundle = _bundle("PAF_SESSION_FINALITY", rights_change=True)
    registry = bundle[0]
    request = store.phase_terminal_request_v2(order_id, key, "PAF_SESSION_FINALITY")
    result = registry.issue_phase_order_terminal_evidence_v2(request)
    assert result.status == "QUALIFIED", (result.status, result.code)
    resolution = PhaseOrderTerminalOrderResolutionV2(
        schema_id=PAPER_PHASE_TERMINAL_ORDER_RESOLUTION_V2_SCHEMA_ID,
        order_id=order_id, ledger_version=request.expected_ledger_version,
        terms_digest=request.terms_digest, execution_policy_digest=request.execution_policy_digest,
        phase_manifest_digest=request.phase_manifest_digest,
        request=request, result=result, registry=registry,
    )
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}
    return resolution, bundle


@pytest.mark.parametrize("phase_id", ["OPEN_AUCTION", "CLOSE_AUCTION", "FIXED_PRICE_MATCH"])
@pytest.mark.parametrize("instrument", ["600000.SH", "000001.SZ", "300001.SZ", "688001.SH"])
def test_original_runtime_session_phase_fill_cold_replay_and_no_double_charge(
    tmp_path, monkeypatch, request, phase_id, instrument,
):
    store, clock, policy, terms, order_id, lease = _accepted_profile(tmp_path, monkeypatch, phase_id, instrument, request=request)
    profile = store.path.parent
    runtime, session, _ = _runtime_with_session(profile, store, clock, profile_lease=lease)
    market, _, source_calls = _market(store, clock)
    base = _resolve_empty(market, store, order_id, clock, phase_id)
    assert base.evidence_result.status == "NOT_READY"
    assert source_calls == []
    original_builder = event_fixture.make_evidence
    def scoped_event(request, **kwargs):
        raw, parsed, provider, pre, post = original_builder(request, **kwargs)
        return raw, parsed, replace(provider, exchanges=(request.exchange,)), pre, post
    monkeypatch.setattr(event_fixture, "make_evidence", scoped_event)
    resolution, rights = _controlled_resolution(monkeypatch, {}, base, quantity=500)
    receipt = runtime.confirm_phase_order_v2(command_key="fill", order_id=order_id,
                                             resolution=resolution)
    assert receipt["result"]["fill_quantity"] == 50
    state = store.snapshot()
    assert state["orders"][order_id]["fill_progress"]["filled_quantity"] == 50
    assert sum(lot["quantity"] for lot in state["lots"]) == 50
    assert Decimal(state["cash"]) == Decimal("100000.00") - Decimal("500.00") - Decimal(receipt["result"]["fees"])
    assert all(lot["sellable_date"] == "2026-09-15" for lot in state["lots"])
    calls = rights["calls"]
    rights["active"] = False
    assert runtime.confirm_phase_order_v2(command_key="fill", order_id=order_id) == receipt
    assert rights["calls"] == calls
    reopened, reopened_session, reopened_store = _reopen(profile, store, policy, lease)
    assert reopened.confirm_phase_order_v2(command_key="fill", order_id=order_id) == receipt
    assert reopened_store.snapshot() == state
    assert reopened_session.load() == session.load()
    assert len([row for row in session.load()[1] if row[1] == "CONFIRMATION"]) == 1
    with pytest.raises(ApplicationRuntimeError, match="IDEMPOTENCY_CONFLICT"):
        reopened.confirm_phase_order_v2(command_key="fill", order_id="foreign-order")
    assert reopened_store.snapshot() == state


@pytest.mark.parametrize("instrument", ["600000.SH", "000001.SZ", "300001.SZ", "688001.SH"])
def test_original_runtime_source_finality_releases_only_exact_order_and_recovers(
    tmp_path, monkeypatch, request, instrument,
):
    store, clock, policy, terms, order_id, lease = _accepted_profile(tmp_path, monkeypatch, "FIXED_PRICE_MATCH", instrument, request=request)
    quantity, profile = terms.quantity, store.path.parent
    runtime, session, _ = _runtime_with_session(profile, store, clock, profile_lease=lease)
    resolution, bundle = _terminal_resolution(store, monkeypatch, order_id, "terminal")
    clock.set("15:31:00")
    receipt = runtime.confirm_phase_terminal_order_v2(command_key="terminal", order_id=order_id,
                                                     resolution=resolution)
    state = store.snapshot()
    assert receipt["state"] == "NO_EVENT"
    assert state["cash"] == state["available_cash"] == "100000.00"
    assert state["orders"][order_id]["fill_progress"]["cancelled_quantity"] == quantity
    assert state["lots"] == []
    assert receipt["result"]["phase_terminal_v2"]["evidence_digest"] == resolution.result.evidence.evidence_digest
    counts = (len(bundle[2]), len(bundle[3]), len(bundle[4]))
    bundle[7][0] += 1  # Source rights withdrawal cannot rewrite a committed receipt.
    reopened, reopened_session, reopened_store = _reopen(profile, store, policy, lease)
    assert reopened.confirm_phase_terminal_order_v2(command_key="terminal", order_id=order_id) == receipt
    assert reopened_store.snapshot() == state
    assert reopened_session.load() == session.load()
    assert (len(bundle[2]), len(bundle[3]), len(bundle[4])) == counts


@pytest.mark.parametrize("failure", ["rights-revoked", "exact-endpoint", "unprocessed-endpoint"])
def test_source_finality_refusal_preserves_original_ledger_and_session(
    tmp_path, monkeypatch, request, failure,
):
    store, clock, policy, _terms_value, order_id, lease = _accepted_profile(tmp_path, monkeypatch, "FIXED_PRICE_MATCH", request=request)
    runtime, session, _ = _runtime_with_session(store.path.parent, store, clock, profile_lease=lease)
    identities = ({"event_fingerprint": "d" * 64, "event_at": phase._instant_text(terminal_fixture._at(TARGET, "15:30:00"))},) if failure == "unprocessed-endpoint" else ()
    resolution, bundle = _terminal_resolution(store, monkeypatch, order_id, "terminal", identities=identities)
    clock.set("15:30:00" if failure == "exact-endpoint" else "15:31:00")
    if failure == "rights-revoked":
        bundle[7][0] += 1
    before, session_before = store.snapshot(), session.load()
    with pytest.raises(ApplicationRuntimeError, match="PHASE_TERMINAL"):
        runtime.confirm_phase_terminal_order_v2(command_key="terminal", order_id=order_id,
                                                resolution=resolution)
    assert store.snapshot() == before
    assert session.load() == session_before
    assert store.command_receipt("terminal")["status"] == "ABSENT"
    assert Decimal(before["orders"][order_id]["reserved_cash"]) > 0

