"""Original CONFIG/7 source acquisition + result-consumer seam (controlled).

The real App, Lease, guarded DATA acquisition, Snapshot receipt, Scheduler
source view, Session handle and D013 builder run, with a test-only resource
digest if the upstream selected-task source-rights route cannot issue.
Model response/issuance is fixture input: no BUY acceptance is asserted.
"""
from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace

import pytest

from aq_next.daily_scope_automatic_exit import select_daily_scope_research_batch
from aq_next.daily_scope_source import (
    bind_daily_scope_research_batch_input,
    daily_scope_completed_result_execution,
    daily_scope_source_view,
    require_daily_research_source_rights,
)
from aq_next.data import paper_daily_source_consumer as source_consumer
from aq_next.data.paper_daily_acquisition import acquire_daily_snapshot_from_runtime
from aq_next.data.paper_daily_acquisition_receipt import validate_daily_snapshot_acquisition
from aq_next.data.paper_daily_source_consumer import (
    DAILY_FACTS_PURPOSE,
    _context,
    _completed_daily_valuation,
    _CompletedDailyValuationBasis,
    _CompletedDailyValuationUnavailable,
    _completed_daily_valuation_scopes,
)
from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.paper_application import _cycle_index
from aq_next.research.decision_pipeline import ResearchIntent, ResearchTask
from aq_next.runtime import (
    ResearchProvenance,
    RuntimeResearchResult,
    _fingerprint,
    _research_result_fingerprint,
    _research_result_unsigned,
)
from test_daily_acquisition_receipt import _controlled_host_clock
from test_daily_scope_preparation import _calendar_proposal, _proposals
from test_daily_scope_task import _due_tick, _request
from test_paper_daily_acquisition import MODEL_SOURCE_USE, acquisition_case
import test_daily_source_consumer_binding as source_host
import test_paper_daily_acquisition as acquisition_fixture


_SYMBOLS = ("000001.SZ", "600000.SH")
_INSTRUMENTS = ("CN.SH.600000", "CN.SZ.000001")


@pytest.fixture
def sealed_valuation_host(tmp_path, monkeypatch):
    request = source_host.request

    def two_name_configuration(*args, **kwargs):
        value = request(*args, **kwargs)
        return {**value, "symbols": list(_SYMBOLS)}

    # The fixture helper still saves/assembles the real CONFIG/7 body with
    # its matching policy. This changes only the controlled input universe.
    import json
    import os
    import socket

    import aq_next.paper_application as application_module
    from aq_next.providers import secret_store

    def no_network(*args, **kwargs):
        pytest.fail("controlled valuation fixtures must never access real sockets")

    def fixture_crypt(raw, *, decrypt):
        prefix = b"CONTROLLED-VALUATION-DPAPI:"
        if decrypt:
            assert raw.startswith(prefix)
            return raw[len(prefix):]
        body = json.loads(raw)
        assert (body.get("schema") == "AQN-CONNECTION/1" and body.get("api_key") == "controlled-test-only-secret"
                or body.get("schema") == "AQN-DATA-CONNECTIONS/1"
                and set(body["connections"]) == {"EFINANCE"}
                and not body["connections"]["EFINANCE"]["credentials"])
        return prefix + raw

    monkeypatch.setattr(socket.socket, "connect", no_network)
    monkeypatch.setattr(socket.socket, "sendto", no_network)
    monkeypatch.setattr(socket.socket, "connect_ex", no_network)
    monkeypatch.setattr(socket, "getaddrinfo", no_network)
    monkeypatch.setattr(socket, "create_connection", no_network)
    # Keep the protected settings file and parser; replace only OS DPAPI for
    # this unrelated fixture secret inside the synthetic pytest temp profile.
    if os.name != "nt":
        monkeypatch.setattr(secret_store, "_crypt", fixture_crypt)
    original_open = application_module.open_assembled_paper_application
    monkeypatch.setattr(application_module, "open_assembled_paper_application",
                        lambda **kwargs: original_open(**{**kwargs, "auto_tick": False}))
    monkeypatch.setattr(source_host, "request", two_name_configuration)
    opened = source_host.daily_source_host.__wrapped__(tmp_path, monkeypatch)
    try:
        case = acquisition_case.__wrapped__(next(opened), monkeypatch)
        _controlled_host_clock(case, monkeypatch)
        if not hasattr(case.clock, "_source"):
            case.clock._source = object()  # in-process sampler identity, no network
        from aq_next.daily_scope_adoption import _register_and_bind
        from aq_next.daily_scope_lineage import root_daily_scope_version
        from aq_next.daily_scope_preparation import prepare_daily_scope_task_draft

        scheduler = case.app._scheduler
        _due_tick(scheduler)
        spec = case.app.spec
        root = root_daily_scope_version(spec)
        proposal = replace(_calendar_proposal(current_id=root.calendar_id, items=spec.calendar_days[1:]),
                           effective_from=spec.calendar_days[1],
                           source_observed_at=spec.calendar_days[0] + "T15:00:00+08:00")
        successor = prepare_daily_scope_task_draft(
            case.resources.snapshot_store, account_id=spec.account_id,
            configuration_digest=spec.account_configuration_digest,
            parent_scope_id=root.scope_id, parent_policy=root.policy,
            calendar_id=root.calendar_id, trading_days=root.trading_days,
            universe_id=root.universe_id, schedule=spec.schedule,
            proposals=_proposals(root.policy, calendar=proposal, universe=None),
        )
        _register_and_bind(case.app._runtime._ledger, successor.policy_draft.policy,
                           successor.policy_draft.calendar_id, successor.policy_draft.trading_days,
                           command_key="controlled-valuation-successor-bind", application=case.app)
        scheduler.install_manifest("controlled-valuation-successor-install", successor.schedule)
        task = _request(scheduler, _due_tick(scheduler))
        assert task.daily_scope_binding_json == successor.binding_json
        trade_day = task.scheduled_for[:10]
        case.clock.value = trade_day + "T16:30:00+08:00"
        original_wire = acquisition_fixture._daily_body
        monkeypatch.setattr(acquisition_fixture, "_daily_body",
                            lambda query: original_wire(query).replace(b"2026-09-21", trade_day.encode()))
        root_rights = case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
        snapshot = acquire_daily_snapshot_from_runtime(
            case.market, SimpleNamespace(task_key="controlled-two-name-source-capture"), symbols=_SYMBOLS,
        )
        receipt = validate_daily_snapshot_acquisition(case.market, snapshot, instrument_ids=_INSTRUMENTS)
        with daily_scope_source_view(
            owner=case.market, resources=case.resources, application=case.app, task=task,
        ) as view:
            from aq_next.paper_runtime_resources import PaperRuntimeResourceError, PaperRuntimeResources

            def issue_task_rights():
                return tuple(require_daily_research_source_rights(
                    case.market, purpose=purpose,
                ) for purpose in (DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))

            try:
                rights = issue_task_rights()
            except PaperRuntimeResourceError as exc:
                # Isolate this downstream fixture from the original upstream
                # successor resource-digest mismatch. If that flow supports
                # RESEARCH_TASK directly, use it as-is. No Root grant is
                # relabelled; original SOURCE issuers still execute below.
                if exc.code != "PAPER_DAILY_READ_RESOURCES_SCOPE_INVALID":
                    raise

                def controlled_scope_digest(resources, *, application, profile_lease, execution_policy):
                    assert resources is case.resources and application is case.app
                    assert profile_lease is case.app._profile_lease and execution_policy is case.app.spec.policy
                    assert view.task is task and task.daily_scope_binding_json == successor.binding_json
                    return "c" * 64

                monkeypatch.setattr(PaperRuntimeResources, "daily_read_resources_scope_digest", controlled_scope_digest)
                rights = issue_task_rights()
            assert all(right is not root_rights[right.purpose] for right in rights)
            assert validate_daily_snapshot_acquisition(case.market, snapshot, instrument_ids=_INSTRUMENTS) is receipt
            batch = select_daily_scope_research_batch(
                view.research_read_context, business_symbols=view.spec.symbols,
                screened_symbols=_SYMBOLS, cycle_index=_cycle_index(view.spec.schedule, task.scheduled_for),
            )
            bind_daily_scope_research_batch_input(
                view, task=task, runner=scheduler._runner, snapshot=snapshot,
                batch=batch, screened_symbols=_SYMBOLS, excluded_symbols=(),
            )
            yield SimpleNamespace(case=case, view=view, task=task, snapshot=snapshot,
                                  receipt=receipt, rights=rights)
    finally:
        opened.close()


def _register_model_fixture_result(host, actions=("BUY", "BUY")):
    """Recreate only the typed already-issued-result seam, not a model call."""
    runtime = host.case.app._runtime
    state = runtime._ledger.snapshot()
    snapshot = host.snapshot
    decision = host.case.clock().lower
    snapshot_ref = runtime._snapshot_ref(snapshot)
    task = ResearchTask(
        host.task.task_key, snapshot_ref, runtime._strategy_version, _INSTRUMENTS,
        (), decision.isoformat(), (decision + timedelta(minutes=10)).isoformat(),
        snapshot.source.origin.value, decision_schema_version=2,
    )
    intents = tuple(
        ResearchIntent(
            task.task_id, task.snapshot_id, task.strategy_version, instrument, action,
            "explicitly controlled result, not a live model", (), (), (), task.expires_at,
            "a" * 64, "CONTROLLED", task.data_origin, decision_schema_version=2,
            target_weight_bps=300 if action == "BUY" else 0,
        )
        for instrument, action in zip(_INSTRUMENTS, actions)
    )
    provenance = ResearchProvenance(
        snapshot_ref, snapshot.content_hash, task.data_origin, "CONTROLLED", "LOCAL",
        "CONTROLLED", "fixture", False, "b" * 64, (),
    )
    result = RuntimeResearchResult(
        "", "PAPER", task, intents, provenance, True, state["version"], decision.isoformat(),
    )
    result = replace(result, result_id=_fingerprint(_research_result_unsigned(result)))
    binding = {
        "snapshot_ref": snapshot_ref, "snapshot_content_hash": snapshot.content_hash,
        "snapshot_id": snapshot.snapshot_id, "snapshot_revision_id": snapshot.revision_id,
        "snapshot_cutoff": snapshot.knowledge_cutoff.isoformat(), "snapshot_origin": task.data_origin,
    }
    fingerprint = _research_result_fingerprint(result)
    runtime._session_store.record_research(
        result, snapshot_cutoff=binding["snapshot_cutoff"], snapshot_id=snapshot.snapshot_id,
        snapshot_revision_id=snapshot.revision_id, result_fingerprint=fingerprint,
    )
    runtime._issued_results[result.result_id] = fingerprint
    runtime._result_snapshot_bindings[result.result_id] = binding
    runtime._result_expected_versions[result.result_id] = state["version"]
    return result


def _settled(host, result):
    case = host.case
    return daily_scope_completed_result_execution(
        owner=case.market, resources=case.resources, application=case.app, task=host.task, result=result,
    )


def _decision_arguments(host, result, basis):
    return dict(knowledge_cutoff=basis.knowledge_cutoff, decision_at=result.research_completed_at,
                reading=host.case.clock(), policy=host.view.spec.policy, trading_days=basis.trading_days,
                account_id=basis.account_id, ledger_version=result.ledger_version)


def test_original_two_name_acquisition_projects_the_exact_sealed_rows_without_discovery(
    sealed_valuation_host, monkeypatch,
):
    host = sealed_valuation_host
    case = host.case
    runtime, market = case.app._runtime, case.market
    result = _register_model_fixture_result(host)
    pulls = len(case.daily_calls)
    assert pulls == 4 and host.receipt.scope == _INSTRUMENTS and len(host.receipt.data_usage_ids) == 4

    def forbidden(*args, **kwargs):
        pytest.fail("completed result must not enumerate or discover any candidate Snapshot")

    monkeypatch.setattr(runtime._snapshot_store, "list_model_input_candidates", forbidden)
    before = runtime._ledger.snapshot()

    with _settled(host, result):
        def forbidden_row_builder(*args, **kwargs):
            pytest.fail("financial projection must only use prequalified immutable row bytes")

        monkeypatch.setattr(source_consumer, "build_daily_decision_marks", forbidden_row_builder)
        execution = host.view._completed_result_execution
        basis = execution.daily_valuation_basis
        assert type(basis) is _CompletedDailyValuationBasis
        assert basis.snapshot is host.snapshot and basis.acquisition is host.receipt and basis.rights == host.rights
        assert basis.requested_subsets == tuple((instrument,) for instrument in _INSTRUMENTS)
        assert basis.market_input_day == host.task.scheduled_for[:10]
        args = _decision_arguments(host, result, basis)
        projections = {}
        for instrument in _INSTRUMENTS:
            marks = market.daily_decision_valuation_marks((instrument,), basis.target_date, **args)
            projections[instrument] = marks
            assert marks["ledger_version"] == before["version"]
            assert marks["content_hash"] == host.snapshot.content_hash and marks["market_input_day"] == basis.market_input_day
            assert [row["instrument_id"] for row in marks["marks"]] == [instrument]
            assert [row["price_basis"] for row in marks["marks"]] == ["RAW"]
            assert marks["marks"][0]["raw_row_digest"]

        # A later current trusted reading changes the D013 envelope and
        # digest, never the exact sealed input row or original decision time.
        instrument = _INSTRUMENTS[0]
        case.clock.value = (basis.prepared_clock.lower + timedelta(seconds=1)).isoformat()
        later = case.clock()
        later_marks = market.daily_decision_valuation_marks(
            (instrument,), basis.target_date, **{**args, "reading": later},
        )
        first_marks = projections[instrument]
        assert later_marks["clock_lower"] == later.lower.isoformat()
        assert later_marks["clock_lower"] != first_marks["clock_lower"]
        assert later_marks["digest"] != first_marks["digest"]
        assert later_marks["marks"] == first_marks["marks"]
        assert later_marks["decision_at"] == first_marks["decision_at"]

        with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SOURCE_CLOCK_INVALID"):
            market.daily_decision_valuation_marks((instrument,), basis.target_date, **{
                **args, "reading": replace(later, origin="WRONG_CONTROLLED_CLOCK"),
            })
        with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SCOPE_FINANCIAL_ONLY"):
            _completed_daily_valuation(object(), (instrument,), basis.target_date, args)
        for changed_scope in (_INSTRUMENTS, ("CN.SH.600001",), ("600000.SH",)):
            with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_RESULT_VALUATION_BINDING_INVALID"):
                market.daily_decision_valuation_marks(changed_scope, basis.target_date, **args)
        with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_RESULT_VALUATION_BINDING_INVALID"):
            market.daily_decision_valuation_marks(_INSTRUMENTS[:1], basis.target_date, **{
                **args, "knowledge_cutoff": basis.market_input_day + "T16:00:00+08:00",
            })
        with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_DECISION_BINDING_INVALID"):
            market.daily_decision_valuation_marks(_INSTRUMENTS[:1], basis.target_date, **{
                **args, "ledger_version": before["version"] + 1,
            })
        with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SCOPE_FINANCIAL_ONLY"):
            _context(market)
        with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SCOPE_FINANCIAL_ONLY"):
            market.daily_closing_valuation_marks(_INSTRUMENTS[:1], basis.market_input_day)
        original_receipt = market._daily_acquisition_receipts.pop(host.snapshot.content_hash)
        try:
            with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED"):
                market.daily_decision_valuation_marks(_INSTRUMENTS[:1], basis.target_date, **args)
        finally:
            market._daily_acquisition_receipts[host.snapshot.content_hash] = original_receipt
        # Isolate exact-handle revocation from the broader owner-generation
        # fence (the original public revoke checks both in production).
        revoked = id(basis.rights[0])
        market._qualification_source_rights_revoked.add(revoked)
        try:
            with pytest.raises(PaperMarketDataError, match="PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT"):
                market.daily_decision_valuation_marks(_INSTRUMENTS[:1], basis.target_date, **args)
        finally:
            market._qualification_source_rights_revoked.remove(revoked)

    assert runtime._ledger.snapshot() == before and len(case.daily_calls) == pulls


@pytest.mark.parametrize("actions", [("BUY", "BUY"), ("HOLD", "HOLD")])
def test_unavailable_exact_receipt_never_discovers_disjoint_data_or_blocks_a_hold_scope(
    sealed_valuation_host, actions,
):
    host = sealed_valuation_host
    result = _register_model_fixture_result(host, actions)
    runtime, market = host.case.app._runtime, host.case.market
    before = runtime._ledger.snapshot()
    market._daily_acquisition_receipts.pop(host.snapshot.content_hash)
    with _settled(host, result):
        basis = host.view._completed_result_execution.daily_valuation_basis
        if actions[0] == "HOLD":
            assert basis is None
        else:
            assert type(basis) is _CompletedDailyValuationUnavailable
            assert basis.code == "PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED"
            with pytest.raises(PaperMarketDataError, match=basis.code):
                market.daily_decision_valuation_marks(_INSTRUMENTS[:1], "2026-09-22")
    assert runtime._ledger.snapshot() == before

def test_common_scope_covers_positive_holds_and_targets_without_truncating():
    targets = ("CN.SH.600100", "CN.SZ.000001")
    state = {"lots": [{"instrument_id": f"60000{i}.SH", "quantity": 100} for i in range(6)]}
    state["lots"].append({"instrument_id": "600009.SH", "quantity": 0})
    held, common, subsets = _completed_daily_valuation_scopes(state, targets)
    assert len(held) == 6 and len(common) == 8
    assert all(set(scope) == set(held) | {target} for scope, target in zip(subsets, targets))
    state["lots"][-1]["quantity"] = 100
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_RESULT_VALUATION_SCOPE_LIMIT"):
        _completed_daily_valuation_scopes(state, targets)
