"""Controlled batch admission boundary, not CONFIG/7/SOURCE qualification."""
from dataclasses import replace
import json
from threading import local
from types import SimpleNamespace

import pytest

from aq_next.daily_scope_automatic_exit import select_daily_scope_research_batch
from aq_next.daily_scope_binding import SCHEMA_ID, canonical_daily_scope_task_binding
from aq_next import daily_scope_source as scope
from aq_next.paper_application import _AutomaticPermitGate, _cycle_index
from aq_next.paper_scheduler import PaperScheduler, ScheduledPaperResearch
from aq_next.persistence.ledger import ClockReading, LedgerError, canonical_instrument_identity
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.research.decision_pipeline import ResearchIntent, ResearchTask
from aq_next.runtime import (
    ApplicationRuntime, ApplicationRuntimeError, ResearchProvenance, RuntimeResearchResult,
    _fingerprint, _research_result_fingerprint, _research_result_unsigned,
)
from test_daily_scope_automatic_exit import _controlled_read_context
from test_paper_application import _snapshot_bytes
from test_paper_scheduler import _clock, _manifest
from test_paper_source_refresh_worker import POINT, source_app


CANDIDATE, HELD_SELECTED, HELD_ONLY, PENDING_ONLY, EXCLUDED, OUTSIDE_HELD = (
    f"{600519 + index}.SH" for index in range(6)
)
BUSINESS = (CANDIDATE, HELD_SELECTED, HELD_ONLY, PENDING_ONLY, EXCLUDED)
SCREENED = (CANDIDATE, HELD_SELECTED, PENDING_ONLY, EXCLUDED)


@pytest.fixture
def controlled_batch(source_app, monkeypatch):
    case = source_app
    app = case.app
    runtime = app._runtime
    root_spec = replace(app._spec, exclude_symbols=(EXCLUDED,))
    effective_spec = replace(root_spec, symbols=BUSINESS)
    manifest = effective_spec.schedule
    task = ScheduledPaperResearch(
        task_key="CONTROLLED-key", schedule_id=manifest.schedule_id,
        manifest_version=manifest.version, manifest_digest="a" * 64,
        calendar_id=manifest.calendar_id, scheduled_for="2026-09-15T18:02:00+08:00",
        clock_lower=POINT.isoformat(), clock_upper=POINT.isoformat(), clock_origin="CONTROLLED",
    )
    context = replace(_controlled_read_context(
        business=BUSINESS, held=(HELD_SELECTED, HELD_ONLY, OUTSIDE_HELD),
        pending=(PENDING_ONLY, HELD_SELECTED),
    ), task_key=task.task_key, ledger_version=runtime._ledger.snapshot()["version"])

    doc = json.loads(_snapshot_bytes())
    items = doc["instruments"]
    raw, adjusted = doc["prices"]["raw"], doc["prices"]["research_adjusted"]
    for symbol in (*BUSINESS[1:], OUTSIDE_HELD):
        instrument = canonical_instrument_identity(symbol)
        items.append({**items[0], "symbol": symbol, "instrument_id": instrument, "name": symbol})
        raw.append({**raw[0], "instrument_id": instrument})
        adjusted.append({**adjusted[0], "instrument_id": instrument})
    snapshot = runtime.import_snapshot(json.dumps(doc).encode(), cutoff=POINT, synthetic=True)
    batch = select_daily_scope_research_batch(
        context, business_symbols=BUSINESS, screened_symbols=SCREENED,
        cycle_index=_cycle_index(manifest, task.scheduled_for),
    )
    owner = object()
    view = scope._DailyScopeSourceView(
        owner=owner, resources=case.resources, application=app, task=task,
        root_spec=root_spec, spec=effective_spec, _factory=object(), _factory_revision="controlled",
        _qualification=object(), _owner_generation=1, _lease_generation=case.lease.lifecycle_generation,
        _issuer=scope._ISSUER, _research_read_context=context,
    )
    # Test the new binding checks beyond a verified view. This is a deliberate
    # synthetic seam, not a substitute for the unmodified real owner's checks.
    monkeypatch.setattr(scope._DailyScopeSourceView, "assert_current", lambda self: None)
    monkeypatch.setattr(scope._SELECTIONS, "entry", (owner, view), raising=False)

    def bind(**changes):
        args = dict(
            task=task, runner=app._scheduler._runner, snapshot=snapshot, batch=batch,
            screened_symbols=SCREENED, excluded_symbols=(canonical_instrument_identity(EXCLUDED),),
        )
        scope.bind_daily_scope_research_batch_input(view, **{**args, **changes})

    return SimpleNamespace(runtime=runtime, view=view, task=task, context=context,
                           snapshot=snapshot, batch=batch, bind=bind)


def _result(case, actions, *, snapshot=None):
    """Controlled issued-result image; no model/source readiness claim."""
    runtime, point = case.runtime, POINT.isoformat()
    snapshot = snapshot or case.snapshot
    snapshot_ref = runtime._snapshot_ref(snapshot)
    ids = tuple(canonical_instrument_identity(symbol) for symbol in actions)
    task = ResearchTask(
        case.task.task_key, snapshot_ref, runtime._strategy_version, ids, (),
        point, "2026-09-15T18:10:00+08:00", snapshot.source.origin.value,
        decision_schema_version=2,
    )
    intents = tuple(ResearchIntent(
        task.task_id, task.snapshot_id, task.strategy_version, instrument, action,
        "controlled", (), (), (), task.expires_at, "b" * 64, "TEST_SERVER", task.data_origin,
        decision_schema_version=2, target_weight_bps=1 if action in {"BUY", "ADD"} else 0,
    ) for instrument, action in zip(ids, actions.values()))
    provenance = ResearchProvenance(
        snapshot_ref, snapshot.content_hash, task.data_origin, "TEST_SERVER",
        "LOCAL", "CONTROLLED", "fixture", False, "c" * 64, (),
    )
    result = RuntimeResearchResult(
        "", "PAPER", task, intents, provenance, True, case.context.ledger_version, point,
    )
    result = replace(result, result_id=_fingerprint(_research_result_unsigned(result)))
    binding = dict(
        snapshot_ref=snapshot_ref, snapshot_content_hash=snapshot.content_hash,
        snapshot_id=snapshot.snapshot_id, snapshot_revision_id=snapshot.revision_id,
        snapshot_cutoff=snapshot.knowledge_cutoff.isoformat(), snapshot_origin=task.data_origin,
    )
    fingerprint = _research_result_fingerprint(result)
    runtime._issued_results[result.result_id] = fingerprint
    runtime._result_snapshot_bindings[result.result_id] = binding
    runtime._result_expected_versions[result.result_id] = result.ledger_version
    execution = scope._CompletedResultExecution(
        result=result, result_fingerprint=fingerprint, snapshot_binding=binding,
        snapshot_binding_fingerprint=_fingerprint(binding), initial_book_json="{}",
        session_id="controlled", session_profile_binding="controlled", session_head=(),
        research_batch_input=case.view._research_batch_input,
    )
    object.__setattr__(case.view, "_completed_result_execution", execution)
    return result


def test_research_input_is_one_shot_original_batch_and_exact_snapshot(controlled_batch):
    case = controlled_batch
    with pytest.raises(scope.DailyScopeSourceViewError, match="DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT"):
        case.bind(batch=replace(case.batch, cycle_index=1))
    with pytest.raises(scope.DailyScopeSourceViewError, match="DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT"):
        case.bind(excluded_symbols=())
    case.bind()
    with pytest.raises(scope.DailyScopeSourceViewError, match="DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT"):
        case.bind()
    inputs = dict(task=case.task, snapshot=case.snapshot, symbols=case.batch.research_symbols)
    scope.assert_daily_scope_research_input(case.runtime, **inputs)
    with pytest.raises(scope.DailyScopeSourceViewError, match="DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT"):
        scope.assert_daily_scope_research_input(case.runtime, **{**inputs, "symbols": inputs["symbols"][1:]})
    with pytest.raises(scope.DailyScopeSourceViewError, match="DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT"):
        scope.assert_daily_scope_research_input(case.runtime, **{**inputs, "snapshot": replace(case.snapshot)})


def test_binding_keeps_absent_instrument_refusal_but_does_not_treat_missing_rows_as_ready(controlled_batch):
    case = controlled_batch
    instrument = canonical_instrument_identity(OUTSIDE_HELD)
    absent = replace(case.snapshot, instruments=tuple(
        item for item in case.snapshot.instruments if item.instrument_id != instrument
    ))
    with pytest.raises(ApplicationRuntimeError, match="INSTRUMENT_NOT_IN_SNAPSHOT"):
        case.bind(snapshot=absent)
    assert case.view._research_batch_input is None

    # A data owner can publish a named record with incomplete evidence. The
    # batch pass only binds membership; the original role evidence gate is
    # still responsible for filtering that record, not this binding.
    limited = replace(case.snapshot, raw_prices=tuple(
        bar for bar in case.snapshot.raw_prices if bar.instrument_id != instrument
    ))
    case.bind(snapshot=limited)
    scope.assert_daily_scope_research_input(
        case.runtime, task=case.task, snapshot=limited, symbols=case.batch.research_symbols,
    )


def test_completed_result_allows_only_original_screen_or_reduction_and_exact_terms(controlled_batch):
    case = controlled_batch
    case.bind()
    result = _result(case, {
        CANDIDATE: "BUY", HELD_SELECTED: "ADD", HELD_ONLY: "BUY",
        PENDING_ONLY: "BUY", EXCLUDED: "BUY", OUTSIDE_HELD: "EXIT",
    })
    execution = case.view._completed_result_execution
    assert scope._assert_completed_result_registration(case.view, execution) is result

    def guard(symbol):
        intent = result.intent_for(canonical_instrument_identity(symbol))
        return scope.daily_scope_research_intent_guard(case.runtime, task=case.task, result=result, intent=intent)

    for symbol, side in ((CANDIDATE, "BUY"), (HELD_SELECTED, "BUY"), (OUTSIDE_HELD, "SELL")):
        guard(symbol)(terms={"instrument_id": symbol, "side": side})
    for symbol in (HELD_ONLY, EXCLUDED):
        with pytest.raises(LedgerError, match="DAILY_SCOPE_RESEARCH_INCREASE_NOT_SCREENED"):
            guard(symbol)()
    with pytest.raises(LedgerError, match="DAILY_SCOPE_PENDING_ORDER_REVIEW_ONLY"):
        guard(PENDING_ONLY)()

    checked = guard(CANDIDATE)
    with pytest.raises(LedgerError, match="DAILY_SCOPE_RESEARCH_BATCH_TERMS_MISMATCH"):
        checked(terms={"instrument_id": HELD_ONLY, "side": "BUY"})
    with pytest.raises(LedgerError, match="DAILY_SCOPE_RESEARCH_BATCH_TERMS_MISMATCH"):
        checked(terms={"instrument_id": CANDIDATE, "side": "SELL"})
    # Successful batch proof cannot override the original commit-clock TTL.
    gate = _AutomaticPermitGate()
    ledger = SimpleNamespace(clock=SimpleNamespace(
        commit_reading=lambda: ClockReading(POINT, POINT, "CONTROLLED"),
    ))
    with gate.automatic_run() as permit:
        with pytest.raises(LedgerError, match="PAPER_WEIGHT_PLAN_EXPIRED"):
            with gate.commit_context(
                permit, valid_until=POINT.isoformat(), ledger=ledger,
                checks=(lambda: checked(terms={"instrument_id": CANDIDATE, "side": "BUY"}),),
            ):
                pytest.fail("expired proof cannot enter commit")
    execution.active = False
    with pytest.raises(LedgerError, match="DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT"):
        checked()


def test_issued_result_cannot_swap_snapshot_or_claim_unrequested_identity(controlled_batch):
    case = controlled_batch
    case.bind()
    subset = _result(case, {CANDIDATE: "HOLD"})
    assert scope._assert_completed_result_registration(case.view, case.view._completed_result_execution) is subset

    mismatch = replace(case.snapshot, knowledge_cutoff=case.snapshot.knowledge_cutoff.replace(second=0))
    _result(case, {CANDIDATE: "HOLD"}, snapshot=mismatch)
    with pytest.raises(scope.DailyScopeSourceViewError, match="DAILY_SCOPE_RESULT_REGISTRATION_NOT_CURRENT"):
        scope._assert_completed_result_registration(case.view, case.view._completed_result_execution)

    _result(case, {"600999.SH": "HOLD"})
    with pytest.raises(scope.DailyScopeSourceViewError, match="DAILY_SCOPE_RESULT_REGISTRATION_NOT_CURRENT"):
        scope._assert_completed_result_registration(case.view, case.view._completed_result_execution)


def _declared_scope_binding(manifest):
    return canonical_daily_scope_task_binding({
        "schema_id": SCHEMA_ID, "account_id": "controlled-account",
        "root_configuration_digest": "a" * 64, "scope_id": "controlled-scope", "parent_scope_id": "root",
        "parent_policy_id": "root-policy", "parent_policy_digest": "b" * 64, "policy_id": "scope-policy",
        "calendar_id": manifest.calendar_id, "universe_id": "controlled-universe",
        "source_state_digest": "c" * 64, "calendar_proposal_ref": None,
        "universe_proposal_ref": "snapshot-content:sha256:" + "d" * 64,
        "source_authority": False, "activation_authority": False,
    })


def test_cold_scoped_record_refuses_fresh_intent_without_recreating_proof(tmp_path):
    manifest = _manifest()
    binding = _declared_scope_binding(manifest)
    with ProfileLease.acquire(tmp_path) as lease:
        scheduler = PaperScheduler.create(
            tmp_path, profile_lease=lease, manifest=replace(manifest, daily_scope_binding_json=binding),
            command_key="controlled-schedule", runner=lambda _task: {},
        )
        key = scheduler.tick(_clock("2026-09-15T09:00:01"))["task_key"]
        scheduler.close()
        cold = PaperScheduler.open(tmp_path, profile_lease=lease, runner=lambda _task: pytest.fail("do not claim"))
        try:
            runtime = SimpleNamespace(
                _daily_research_spec=SimpleNamespace(account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/7"),
                _daily_research_execution=local(), _emergency_control_owner=cold, profile_lease=lease,
            )
            result = SimpleNamespace(task=SimpleNamespace(task_id=key))
            head = cold._read_verified()["head"]
            with pytest.raises(LedgerError, match="DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT"):
                ApplicationRuntime._fresh_daily_research_batch_guard(runtime, result, object())
            assert cold._read_verified()["head"] == head
            # A prefix is not evidence that an original daily task existed.
            result.task.task_id = "paper-task-" + "1" * 32
            assert ApplicationRuntime._fresh_daily_research_batch_guard(runtime, result, object()) is None
        finally:
            cold.close()


def test_cold_same_version_prepared_only_is_not_an_exact_no_order_replay(controlled_batch, monkeypatch):
    case = controlled_batch
    runtime, app = case.runtime, case.view.application
    scheduler = app._scheduler
    manifest = app._spec.schedule
    scheduler.install_manifest("controlled-daily-lineage", replace(
        manifest, version=manifest.version + 1, daily_scope_binding_json=_declared_scope_binding(manifest),
    ))
    monkeypatch.setattr(scheduler, "_runner", lambda _task: {})
    task_key = scheduler.tick(_clock("2026-09-15T18:02:01"))["task_key"]
    case.task = replace(case.task, task_key=task_key)
    result = _result(case, {CANDIDATE: "BUY"})
    instrument_id = canonical_instrument_identity(CANDIDATE)
    kwargs = dict(
        instrument_id=instrument_id, target_date=POINT.date().isoformat(),
        policy_id=app._spec.policy.policy_id, calendar_id=app._spec.calendar_id,
    )
    monkeypatch.delattr(scope._SELECTIONS, "entry")
    monkeypatch.setattr(runtime, "_daily_research_spec", replace(
        app._spec, account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/7",
    ))

    def forbidden(*args, **kwargs):
        pytest.fail("missing live proof cannot create a preparation or plan")

    monkeypatch.setattr(runtime._session_store, "record_acceptance_prepared", forbidden)
    monkeypatch.setattr(runtime._coordinator, "submit_intent", forbidden)
    before = runtime._ledger.snapshot()
    with pytest.raises(LedgerError, match="DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT"):
        runtime.accept_intent(result, **kwargs)
    key = (result.result_id, instrument_id)
    digest = _fingerprint({"result_id": result.result_id, **kwargs})
    runtime._prepared_acceptances[key] = (digest, result.ledger_version, "controlled-prepared")
    with pytest.raises(LedgerError, match="DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT"):
        runtime.accept_intent(result, **kwargs)

    # Positive replay control starts at the already verified Session receipt
    # dispatch seam; recovery's own exact receipt verification is unchanged.
    runtime._accepted_intents[key] = (digest, result.ledger_version)
    exact = {"state": "NO_ORDER", "reason": "CONTROLLED_PRIOR_RECEIPT", "orders_created": 0}

    def reconcile(intent, *, require_durable_order_receipt, expected_version, **request):
        assert intent is result.intents[0] and not require_durable_order_receipt
        assert expected_version == result.ledger_version
        assert request["policy_id"] == kwargs["policy_id"]
        return exact

    monkeypatch.setattr(runtime._coordinator, "reconcile_intent", reconcile)
    assert runtime.accept_intent(result, **kwargs) == exact
    assert runtime._ledger.snapshot() == before
