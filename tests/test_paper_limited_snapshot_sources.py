"""Original saved-source permissions through App and five controlled model roles."""
from contextlib import contextmanager
from datetime import timedelta
import json
from threading import RLock
from types import SimpleNamespace

import pytest

from aq_next.data.snapshot_model_input import (
    SnapshotModelInputError, SnapshotModelInputRegistry, SnapshotModelInputRightsEvidence,
    SnapshotModelInputSourceRegistration,
)
from aq_next.data.snapshots import SnapshotImportError, SnapshotStore
from aq_next.paper_application import PaperApplication
from aq_next.paper_runtime_resources import PaperRuntimeResources
from aq_next.persistence.ledger import ClockReading
from aq_next.research.team import MODEL_ROLE_IDS
from test_data_snapshots import _payload
from test_limited_analysis_pipeline import make_limited_analysis_case
from test_team_role_router import _POINT, _Response


@pytest.mark.parametrize("scenario", ["authorized", "authorized_cold", "financial_denied", "revoked_after_first"])
def test_saved_fields_reach_original_roles_and_revocation_stops_later_sends(
    tmp_path, isolated_profile_lease_factory, scenario,
):
    payloads, verifications, checkpoints = [], [], []
    right = {"valid": True}

    def opener(request, *, timeout):
        body = json.loads(request.data)
        payload = json.loads(body["messages"][1]["content"])
        payloads.append(payload)
        if scenario == "revoked_after_first":
            right["valid"] = False
        answer = {"summary": "Controlled saved-source analysis.", "observations": [], "concerns": [],
                  "evidence_refs": [row["evidence_ref"] for row in payload["source_bundle"]["entries"]],
                  "limitations": ["Controlled inputs; no trade or hold authority."], "next_research": None}
        return _Response({"model": body["model"], "choices": [{"message": {"content": json.dumps(answer)}}],
                          "usage": {"prompt_tokens": 120, "completion_tokens": 80}}, request.full_url)

    case = make_limited_analysis_case(tmp_path, isolated_profile_lease_factory, opener=opener)
    store = SnapshotStore(case.lease.profile_root / "imports", profile_lease=case.lease)
    document = _payload()
    # A second security has a report known only after this analysis cutoff.
    future = document["financials"][1]
    future["published_at"] = (_POINT + timedelta(days=1)).isoformat()
    future["available_at"] = (_POINT + timedelta(days=1, minutes=1)).isoformat()
    stored_cutoff = _POINT + timedelta(days=2)
    snapshot = store.import_json(json.dumps(document), knowledge_cutoff=stored_cutoff)
    if scenario == "authorized_cold":
        # Recreate the store reader without any issued/research Runtime maps.
        # The still-current original lease is deliberately retained here.
        store = SnapshotStore(store.import_dir, profile_lease=case.lease)

    def verify(request):
        verifications.append((request.instrument_id, request.domain, request.field, request.required_uses))
        assert request.snapshot_store is store
        assert request.snapshot.content_hash == snapshot.content_hash
        assert request.account_id == "limited-account" and request.configuration_digest == "c" * 64
        assert request.knowledge_cutoff == _POINT.isoformat()
        assert request.snapshot_knowledge_cutoff == stored_cutoff.isoformat()
        assert set(request.required_uses) == {"LOCAL_MODEL_INPUT", "REMOTE_MODEL_INPUT"}
        if not right["valid"] or (scenario == "financial_denied" and request.domain == "FINANCIAL"):
            raise SnapshotModelInputError("CONTROLLED_RIGHTS_REVOKED")
        return SnapshotModelInputRightsEvidence(
            request.request_digest, request.required_uses, "a" * 64, "b" * 64, "controlled-v1", "controlled-r1",
        )

    registry = SnapshotModelInputRegistry(
        snapshot_store=store, profile_lease=case.lease,
        registrations=(SnapshotModelInputSourceRegistration("CONTROLLED-ONLY", "USER_SELECTED_JSON", verify),),
    )
    clock = ClockReading(_POINT, _POINT, "CONTROLLED_SAVED_SOURCE_CLOCK")
    resources = PaperRuntimeResources(
        store, case.client, lambda: clock, lambda: _POINT,
        lambda *_args, **_kwargs: pytest.fail("limited analysis must not acquire a new snapshot"),
        snapshot_model_input_registry=registry,
    )
    app = object.__new__(PaperApplication)
    app._lock = RLock()
    app._closed = app._closing = False
    app._spec = SimpleNamespace(symbols=("600519.SH", "000001.SZ"), account_id="limited-account",
                                account_configuration_digest="c" * 64)
    app._account_configuration_digest = "c" * 64
    app._profile_lease = case.lease
    app._runtime = SimpleNamespace(
        _snapshot_store=store, profile_lease=case.lease,
        _issued_snapshots=({} if scenario == "authorized_cold" else {
            id(snapshot): (snapshot, "controlled-fingerprint", snapshot.stored_path),
        }),
        _result_snapshot_bindings={}, _assert_emergency_stop_clear=lambda: None,
    )
    app._runtime_qualification_resources = resources
    app._research_team_runner_factory = SimpleNamespace(record_store=case.records, disclosure_registry=None)
    app._scheduler = SimpleNamespace(
        research_window_state=lambda _clock: {"active": True},
        record_research_followup=lambda **kwargs: checkpoints.append(kwargs),
    )
    permit = object()

    @contextmanager
    def automatic_run():
        yield permit

    @contextmanager
    def dispatcher_context(*, application, profile_lease):
        assert application is app and profile_lease is case.lease
        yield case.dispatcher

    resources.analysis_only_dispatcher = dispatcher_context
    app._intervention_gate = SimpleNamespace(automatic_run=automatic_run)
    app._assert_followup_current = lambda current: current is permit or pytest.fail("wrong original permit")
    app._limited_analysis_due = None
    app._limited_analysis_running = False
    app._limited_analysis_cursor = 0
    ledger = {"account_id": app._spec.account_id, "cash": "100000", "frozen_cash": "0", "version": 1, "lots": []}
    before = json.dumps(ledger, sort_keys=True)

    result = app._run_limited_analysis_if_due(clock, ledger, {"reasons": ["CONTROLLED_NOT_FULLY_QUALIFIED"]})
    report = result["limited_analysis"]
    assert len(payloads) == (1 if scenario == "revoked_after_first" else 5)
    assert [row["role_id"] for row in payloads] == list(MODEL_ROLE_IDS[:len(payloads)])
    for payload in payloads:
        rows = {(row["kind"], row["instrument_id"]): row for row in payload["source_bundle"]["entries"]}
        market = rows[("MARKET", "CN.SH.600519")]
        financial = rows[("FINANCIAL", "CN.SH.600519")]
        assert market["status"] == "AVAILABLE" and market["model_input_authorized"] is True
        assert "1500" in json.dumps(market["value"])
        if scenario == "financial_denied":
            assert financial["status"] == "NOT_QUALIFIED" and financial["value"] is None
        else:
            assert financial["status"] == "AVAILABLE" and financial["model_input_authorized"] is True
            assert "100" in json.dumps(financial["value"])
        future_row = rows[("FINANCIAL", "CN.SZ.000001")]
        assert future_row["status"] != "AVAILABLE" and future_row["value"] is None
        assert "MARKET_AND_FINANCIAL_INPUT_NOT_PROVIDED" not in payload["source_bundle"]["limitations"]
    assert report["state"] == ("PARTIAL" if scenario == "revoked_after_first" else "COMPLETED")
    assert report["trade_eligible"] is report["hold_eligible"] is False
    assert report["orders_created"] == 0 and json.dumps(ledger, sort_keys=True) == before
    assert case.records.get_run(report["run_id"])["intent_actions"] == []
    assert case.budget.state("limited-test").used_calls == len(payloads)
    assert verifications and len(verifications) > len(payloads)
    assert checkpoints[-1]["checkpoint"]["report"]["source_summary"] == report["source_summary"]
    assert not any("value" in row for row in report["source_summary"]["entries"])
    first_input = next(row for row in case.records.list_roles(report["run_id"])
                       if row["conclusion"]["phase"] == "INPUT")
    assert first_input["conclusion"]["source_summary"] == report["source_summary"]
    assert app._limited_analysis_running is False


def test_candidate_index_failure_is_an_explicit_source_gap(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    lease = isolated_profile_lease_factory(tmp_path / "candidate-index-gap")
    store = SnapshotStore(lease.profile_root / "imports", profile_lease=lease)

    def unreadable_index(*, limit):
        assert limit == 32
        raise SnapshotImportError("IMMUTABLE_STORE_CONFLICT", "controlled invalid saved candidate")

    monkeypatch.setattr(store, "list_model_input_candidates", unreadable_index)
    app = object.__new__(PaperApplication)
    app._lock, app._profile_lease = RLock(), lease
    app._runtime = SimpleNamespace(_snapshot_store=store, _issued_snapshots={}, _result_snapshot_bindings={})
    context = app._limited_analysis_snapshot_context(SimpleNamespace(snapshot_store=store))
    assert context["snapshot_hashes"] == ()
    assert context["limitations"] == ["SNAPSHOT_CANDIDATE_INDEX_IMMUTABLE_STORE_CONFLICT"]
