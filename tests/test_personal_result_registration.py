"""Controlled registration proof for personal tasks with no daily-scope view.

This exercises the original Runtime/Snapshot/Session owners in a synthetic
profile. It is not a model, source, paper-order, or product-qualification test.
"""
from copy import deepcopy
from dataclasses import replace
import json
from types import SimpleNamespace

import pytest

from aq_next import daily_scope_source as scope
from aq_next._paper_model_qualification import _InferenceQualificationLifecycle
from aq_next.runtime import _fingerprint, _research_result_fingerprint
from test_daily_research_batch_admission import CANDIDATE, _result

pytest_plugins = ["test_daily_research_batch_admission"]


def _personal_capability(case, result, proof):
    app, runtime = case.view.application, case.runtime
    task = case.task
    root_spec = replace(
        app.spec,
        account_configuration_digest=runtime._session_store._configuration_digest,
    )
    return SimpleNamespace(
        application=app,
        root_spec=root_spec,
        task=task,
        _proof=proof,
        _permit=SimpleNamespace(
            _task=SimpleNamespace(instrument_ids=result.task.instrument_ids),
            _ledger_version=result.ledger_version,
            _scope=SimpleNamespace(
                _snapshot=case.snapshot,
                _account_id=app.spec.account_id,
                _resources_ref=lambda: case.view.resources,
            ),
        ),
        execution_consumers=(None, case.view.owner),
        configuration_digest=app.spec.account_configuration_digest,
        _scheduler_head=app._scheduler._read_verified()["head"],
        _source_view=None,
        snapshot_id=case.snapshot.snapshot_id,
        snapshot_hash=case.snapshot.content_hash,
    )


def _proof_for(case, result):
    runtime = case.runtime
    binding = runtime._result_snapshot_bindings[result.result_id]
    session = runtime._session_store
    session.record_research(
        result,
        snapshot_cutoff=case.snapshot.knowledge_cutoff.isoformat(),
        snapshot_id=case.snapshot.snapshot_id,
        snapshot_revision_id=case.snapshot.revision_id,
        result_fingerprint=_research_result_fingerprint(result),
    )
    meta, _rows, head, _previous = session._read_verified()
    initial = runtime.read_ledger()
    return SimpleNamespace(
        result=result,
        result_fingerprint=_research_result_fingerprint(result),
        snapshot_binding=binding,
        snapshot_binding_fingerprint=_fingerprint(binding),
        initial_book_json=json.dumps(initial, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
        session_id=meta["session_id"],
        session_profile_binding=meta["profile_binding"],
        session_head=tuple(head),
    )


def test_personal_root_result_uses_runtime_snapshot_session_and_ledger_proofs(
    controlled_batch, monkeypatch,
):
    case = controlled_batch
    case.bind()
    result = _result(case, {CANDIDATE: "HOLD"})
    proof = _proof_for(case, result)
    capability = _personal_capability(case, result, proof)
    # The actual fixture has a selected research view for testing batch logic.
    # A root personal task must have none, so remove the selection for this call.
    monkeypatch.delattr(scope._SELECTIONS, "entry")

    runtime = case.runtime
    before = runtime.read_ledger()
    lifecycle = object.__new__(_InferenceQualificationLifecycle)
    assert scope._assert_research_result_registration(
        runtime, task_key=case.task.task_key, proof=proof,
        expected_ledger_version=result.ledger_version, expected_snapshot=case.snapshot,
    ) is result
    # This reaches the real current Session proof verifier and the unchanged
    # no-order Ledger receipt check. No receipt or acceptance is created.
    lifecycle._personal_execution_book_current(capability)
    assert runtime.read_ledger() == before
    assert not before["orders"] and not before["lots"]


def test_personal_root_result_rejects_forged_result_binding_and_snapshot(
    controlled_batch, monkeypatch,
):
    case = controlled_batch
    case.bind()
    result = _result(case, {CANDIDATE: "HOLD"})
    proof = _proof_for(case, result)
    capability = _personal_capability(case, result, proof)
    monkeypatch.delattr(scope._SELECTIONS, "entry")
    lifecycle = object.__new__(_InferenceQualificationLifecycle)

    with pytest.raises(scope.DailyScopeSourceViewError, match="DAILY_SCOPE_RESULT_REGISTRATION_NOT_CURRENT"):
        scope._assert_research_result_registration(
            case.runtime, task_key="foreign-task", proof=proof,
            expected_ledger_version=result.ledger_version, expected_snapshot=case.snapshot,
        )

    changed_fingerprint = SimpleNamespace(**vars(proof))
    changed_fingerprint.result_fingerprint = "0" * 64
    with pytest.raises(Exception) as rejected_result:
        lifecycle._personal_execution_book_current(SimpleNamespace(**{
            **vars(capability), "_proof": changed_fingerprint,
        }))
    assert getattr(rejected_result.value, "code", None) == "PERSONAL_TASK_EXECUTION_RESULT_INVALID"

    forged_result = SimpleNamespace(**vars(proof))
    forged_result.result = replace(result, acceptable_for_paper=False)
    with pytest.raises(Exception) as rejected_forged_result:
        lifecycle._personal_execution_book_current(SimpleNamespace(**{
            **vars(capability), "_proof": forged_result,
        }))
    assert getattr(rejected_forged_result.value, "code", None) == "PERSONAL_TASK_EXECUTION_RESULT_INVALID"

    changed_binding = SimpleNamespace(**vars(proof))
    changed_binding.snapshot_binding = deepcopy(proof.snapshot_binding)
    changed_binding.snapshot_binding_fingerprint = _fingerprint(changed_binding.snapshot_binding)
    with pytest.raises(Exception) as rejected_binding:
        lifecycle._personal_execution_book_current(SimpleNamespace(**{
            **vars(capability), "_proof": changed_binding,
        }))
    assert getattr(rejected_binding.value, "code", None) == "PERSONAL_TASK_EXECUTION_RESULT_INVALID"

    foreign_snapshot = SimpleNamespace(**vars(capability))
    foreign_snapshot._permit = SimpleNamespace(
        _task=capability._permit._task,
        _ledger_version=capability._permit._ledger_version,
        _scope=SimpleNamespace(_snapshot=replace(case.snapshot), _account_id=case.view.application.spec.account_id, _resources_ref=lambda: case.view.resources),
    )
    with pytest.raises(Exception) as rejected_snapshot:
        lifecycle._personal_execution_book_current(foreign_snapshot)
    assert getattr(rejected_snapshot.value, "code", None) == "UNTRUSTED_SNAPSHOT"

    foreign_account = SimpleNamespace(**vars(capability))
    foreign_account.root_spec = replace(
        capability.root_spec, account_id="foreign-paper-account",
    )
    with pytest.raises(scope.DailyScopeSourceViewError, match="DAILY_SCOPE_RESULT_SESSION_NOT_CURRENT"):
        lifecycle._personal_execution_book_current(foreign_account)

    current = case.runtime.read_ledger()
    assert not current["orders"] and not current["lots"]


def test_personal_task_cannot_mix_unscoped_and_daily_scope_views(controlled_batch, monkeypatch):
    case = controlled_batch
    case.bind()
    result = _result(case, {CANDIDATE: "HOLD"})
    proof = _proof_for(case, result)
    capability = _personal_capability(case, result, proof)
    lifecycle = object.__new__(_InferenceQualificationLifecycle)
    before = case.runtime.read_ledger()

    # A no-binding task with a live daily view is not a root personal task.
    with pytest.raises(Exception) as live_view_rejected:
        lifecycle._personal_execution_book_current(capability)
    assert getattr(live_view_rejected.value, "code", None) == "PERSONAL_TASK_EXECUTION_SCOPE_CHANGED"

    # Conversely, a scoped task without its exact source view cannot use the
    # unscoped registration helper as a fallback.
    monkeypatch.delattr(scope._SELECTIONS, "entry")
    scoped_capability = SimpleNamespace(**vars(capability))
    scoped_capability.task = replace(case.task, daily_scope_binding_json="{}")
    with pytest.raises(Exception) as missing_view_rejected:
        lifecycle._personal_execution_book_current(scoped_capability)
    assert getattr(missing_view_rejected.value, "code", None) == "PERSONAL_TASK_EXECUTION_SCOPE_CHANGED"
    assert case.runtime.read_ledger() == before
    assert not before["orders"] and not before["lots"]
