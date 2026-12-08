"""Adversarial source/Replay protocol checks using temporary local fixtures only.

The production PIT catalog remains immutable-empty in source. Fixture rights
are test-local and CONTROLLED except one SOURCE-labelled fixture whose source
revalidator is forced to deny; no case asserts model/source READY or issues a
Replay admission for fixture data.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

pytest_plugins = ("test_paper_historical_source_owner",)

import aq_next.paper_replay_qualification as replay_module
from aq_next.data.paper_market_data import (
    ObservedPaperMarketData,
    PaperMarketDataError,
)
from aq_next.paper_replay_qualification import PaperReplayQualificationError
from test_paper_historical_source_owner import (
    _ATTEMPT_ID,
    _READING_END,
    _READING_START,
    _TASK_ID,
    _admit_fixture_owner,
    _selection,
)


class _SequenceClock:
    def __init__(self, outcomes):
        self._outcomes = list(outcomes)
        self.calls = 0
        self.calibration_generation = 1

    def commit_reading(self):
        self.calls += 1
        outcome = self._outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome


def _new_timeline(opened_market_owner, outcomes):
    owner, inputs, resources, application, lease = opened_market_owner
    runtime_owner = resources._runtime_qualification_owner
    clock = _SequenceClock(outcomes)
    source = SimpleNamespace(
        binding_id="CONTROLLED_TEST_CLOCK",
        provider_id=_READING_START.origin,
    )
    context = {
        "owner": runtime_owner,
        "resources": resources,
        "application": application,
        "runtime": application._runtime,
        "profile_lease": lease,
        "execution_policy": application.spec.policy,
        "market_owner": owner,
        "clock": clock,
        "configuration_digest": inputs["configuration_digest"],
        "resource_binding_digest": inputs["resource_binding_digest"],
        "source": source,
    }
    timeline = replay_module._ReplayTimelineOwner(
        runtime_owner,
        resources,
        lease.profile_root.resolve(strict=True),
        _token=replay_module._OWNER_TOKEN,
    )
    # No trusted production clock is available in this isolated fixture. The
    # injected context drives the original Timeline sampler with two fixed
    # ClockReading objects while all source owner / Runtime checks stay active.
    timeline._context = lambda **_kwargs: context
    # Source/provider readiness is intentionally not simulated. These tests
    # target the post-preflight protocol using explicit local CONTROLLED rights.
    timeline._validate_preflight = lambda _context, *, issue_rights: None
    return timeline, context, clock


def _grant_entry(owner, rights):
    return owner._qualification_source_rights_issued[id(rights)]


def _replace_callback(contract, field, callback):
    original = getattr(contract, field)
    object.__setattr__(contract, field, callback)
    return original


def _resolve_inputs(opened_market_owner):
    owner, inputs, resources, application, lease = opened_market_owner
    selection = _selection(inputs["symbols"][0])
    return owner, inputs, resources, application, lease, selection


def _call_timeline(timeline, opened_market_owner, selection):
    _owner, _inputs, resources, application, lease = opened_market_owner
    return timeline.resolve_source(
        selection,
        task_id=_TASK_ID,
        attempt_id=_ATTEMPT_ID,
        resources=resources,
        application=application,
        profile_lease=lease,
        execution_policy=application.spec.policy,
    )


def test_original_timeline_imports_through_runtime_and_keeps_exact_pair_then_rejects_controlled(
    opened_market_owner, monkeypatch,
):
    owner, inputs, resources, application, lease, selection = _resolve_inputs(opened_market_owner)
    _rights, state = _admit_fixture_owner(
        owner, inputs, monkeypatch, qualification="CONTROLLED",
    )
    timeline, _context, clock = _new_timeline(
        opened_market_owner, (_READING_START, _READING_END),
    )

    with pytest.raises(PaperReplayQualificationError) as rejected:
        _call_timeline(timeline, opened_market_owner, selection)

    assert rejected.value.code == "PAPER_REPLAY_HISTORICAL_SOURCE_LINEAGE_INVALID"
    attempt = timeline._attempts[(_TASK_ID, _ATTEMPT_ID)]
    assert attempt.runtime is application._runtime
    assert attempt.market_owner is owner
    assert attempt.snapshot is not None and attempt.lineage is not None
    assert attempt.snapshot is attempt.lineage._snapshot
    application._runtime._verify_issued_snapshot(attempt.snapshot)
    assert attempt.snapshot.stored_path.parent == resources.snapshot_store.import_dir
    assert attempt.source_finished is True
    assert attempt.source_readings == [_READING_START, _READING_END]
    assert attempt.lineage.actual_retrieval_readings == tuple(attempt.source_readings)
    assert all(
        attempt.lineage.actual_retrieval_readings[index] is attempt.source_readings[index]
        for index in range(2)
    )
    assert clock.calls == 2
    assert state["reader_calls"] == [(_TASK_ID, _ATTEMPT_ID)]
    assert attempt.lineage.qualification == "CONTROLLED"
    assert timeline._admissions == {}

    with pytest.raises(PaperReplayQualificationError) as retry:
        _call_timeline(timeline, opened_market_owner, selection)
    assert retry.value.code == "PAPER_REPLAY_HISTORICAL_SOURCE_LINEAGE_INVALID"
    assert clock.calls == 2
    assert state["reader_calls"] == [(_TASK_ID, _ATTEMPT_ID)]


@pytest.mark.parametrize(
    (
        "outcomes", "expected_read_count", "expected_sample_count",
        "expected_clock_calls", "rights_revoked",
    ),
    [
        pytest.param(
            (object(),), 0, 0, 1, False, id="begin-sampler-invalid",
        ),
        pytest.param(
            (_READING_START, object()), 1, 1, 2, True, id="end-sampler-invalid",
        ),
    ],
)
def test_sampler_errors_poison_attempt_without_retry_or_source_fallback(
    opened_market_owner, monkeypatch, outcomes,
    expected_read_count, expected_sample_count, expected_clock_calls, rights_revoked,
):
    owner, inputs, resources, application, lease, selection = _resolve_inputs(opened_market_owner)
    rights, state = _admit_fixture_owner(
        owner, inputs, monkeypatch, qualification="CONTROLLED",
    )
    timeline, _context, clock = _new_timeline(opened_market_owner, outcomes)

    with pytest.raises(PaperReplayQualificationError) as rejected:
        _call_timeline(timeline, opened_market_owner, selection)

    assert rejected.value.code == "PAPER_REPLAY_WALL_CLOCK_NOT_READY"
    attempt = timeline._attempts[(_TASK_ID, _ATTEMPT_ID)]
    assert attempt.source_started is True
    assert attempt.source_failed_after_start is True
    assert len(attempt.source_readings) == expected_sample_count
    assert clock.calls == expected_clock_calls
    assert len(state["reader_calls"]) == expected_read_count
    grant = _grant_entry(owner, rights)[4]
    assert (id(rights) in owner._qualification_source_rights_revoked) is rights_revoked
    assert (id(grant) in state["revoked_grants"]) is rights_revoked
    assert attempt.snapshot is None and attempt.lineage is None

    with pytest.raises(PaperReplayQualificationError) as retry:
        _call_timeline(timeline, opened_market_owner, selection)
    assert retry.value.code == "PAPER_REPLAY_SOURCE_ATTEMPT_UNKNOWN"
    assert len(state["reader_calls"]) == expected_read_count
    assert clock.calls == expected_clock_calls


def test_reader_failure_after_begin_records_effect_revokes_rights_and_blocks_retry(
    opened_market_owner, monkeypatch,
):
    owner, inputs, _resources, _application, _lease, selection = _resolve_inputs(opened_market_owner)
    rights, state = _admit_fixture_owner(
        owner, inputs, monkeypatch, qualification="CONTROLLED",
    )
    timeline, _context, clock = _new_timeline(
        opened_market_owner, (_READING_START, _READING_END),
    )
    contract = _grant_entry(owner, rights)[3]
    original = contract._read_historical_snapshot
    reader_effects = []

    def reader_then_fail(actual_owner, grant, selected, **kwargs):
        reader_effects.append((actual_owner, grant, selected, kwargs["task_id"], kwargs["attempt_id"]))
        raise RuntimeError("controlled reader failed after its observable call")

    _replace_callback(contract, "_read_historical_snapshot", reader_then_fail)
    try:
        with pytest.raises(PaperReplayQualificationError) as rejected:
            _call_timeline(timeline, opened_market_owner, selection)
        assert rejected.value.code == "PAPER_REPLAY_HISTORICAL_SOURCE_NOT_READY"
    finally:
        object.__setattr__(contract, "_read_historical_snapshot", original)

    attempt = timeline._attempts[(_TASK_ID, _ATTEMPT_ID)]
    grant = _grant_entry(owner, rights)[4]
    assert reader_effects == [(owner, grant, selection, _TASK_ID, _ATTEMPT_ID)]
    assert attempt.source_readings == [_READING_START, _READING_END]
    assert attempt.source_finished is True
    assert attempt.source_failed_after_start is True
    assert attempt.snapshot is None and attempt.lineage is None
    assert id(rights) in owner._qualification_source_rights_revoked
    assert id(grant) in state["revoked_grants"]
    assert clock.calls == 2

    with pytest.raises(PaperReplayQualificationError) as retry:
        _call_timeline(timeline, opened_market_owner, selection)
    assert retry.value.code == "PAPER_REPLAY_SOURCE_ATTEMPT_UNKNOWN"
    assert len(reader_effects) == 1 and clock.calls == 2


def test_rights_revoked_during_reader_preserves_runtime_import_side_effect_and_poison(
    opened_market_owner, monkeypatch,
):
    owner, inputs, resources, application, _lease, selection = _resolve_inputs(opened_market_owner)
    rights, state = _admit_fixture_owner(
        owner, inputs, monkeypatch, qualification="CONTROLLED",
    )
    timeline, _context, clock = _new_timeline(
        opened_market_owner, (_READING_START, _READING_END),
    )
    contract = _grant_entry(owner, rights)[3]
    original = contract._read_historical_snapshot
    callback_effects = []

    def reader_then_revoke(actual_owner, grant, selected, **kwargs):
        material = original(actual_owner, grant, selected, **kwargs)
        callback_effects.append((actual_owner, kwargs["task_id"], kwargs["attempt_id"]))
        actual_owner.revoke_qualification_source_rights(kwargs["source_rights"])
        return material

    _replace_callback(contract, "_read_historical_snapshot", reader_then_revoke)
    try:
        with pytest.raises(PaperReplayQualificationError) as rejected:
            _call_timeline(timeline, opened_market_owner, selection)
        assert rejected.value.code == "PAPER_REPLAY_HISTORICAL_SOURCE_NOT_READY"
    finally:
        object.__setattr__(contract, "_read_historical_snapshot", original)

    attempt = timeline._attempts[(_TASK_ID, _ATTEMPT_ID)]
    grant = _grant_entry(owner, rights)[4]
    assert callback_effects == [(owner, _TASK_ID, _ATTEMPT_ID)]
    assert state["reader_calls"] == [(_TASK_ID, _ATTEMPT_ID)]
    assert id(rights) in owner._qualification_source_rights_revoked
    assert id(grant) in state["revoked_grants"]
    assert attempt.source_readings == [_READING_START, _READING_END]
    assert attempt.source_failed_after_start is True
    assert attempt.snapshot is None and attempt.lineage is None
    assert resources.snapshot_store.import_dir.exists()
    assert tuple(resources.snapshot_store.import_dir.glob("*.json"))
    issued_after_failure = len(application._runtime._issued_snapshots)
    assert issued_after_failure >= 1
    assert clock.calls == 2

    with pytest.raises(PaperReplayQualificationError) as retry:
        _call_timeline(timeline, opened_market_owner, selection)
    assert retry.value.code == "PAPER_REPLAY_SOURCE_ATTEMPT_UNKNOWN"
    assert state["reader_calls"] == [(_TASK_ID, _ATTEMPT_ID)]
    assert len(application._runtime._issued_snapshots) == issued_after_failure
    assert clock.calls == 2


def test_lease_loss_inside_reader_keeps_effect_and_revokes_without_snapshot_import(
    opened_market_owner, monkeypatch,
):
    owner, inputs, resources, application, lease, selection = _resolve_inputs(opened_market_owner)
    rights, state = _admit_fixture_owner(
        owner, inputs, monkeypatch, qualification="CONTROLLED",
    )
    timeline, _context, clock = _new_timeline(
        opened_market_owner, (_READING_START, _READING_END),
    )
    contract = _grant_entry(owner, rights)[3]
    original = contract._read_historical_snapshot
    reader_effects = []

    def reader_then_close_lease(actual_owner, grant, selected, **kwargs):
        material = original(actual_owner, grant, selected, **kwargs)
        reader_effects.append((actual_owner, kwargs["task_id"], kwargs["attempt_id"]))
        lease.close()
        return material

    _replace_callback(contract, "_read_historical_snapshot", reader_then_close_lease)
    try:
        with pytest.raises(PaperReplayQualificationError) as rejected:
            _call_timeline(timeline, opened_market_owner, selection)
        assert rejected.value.code == "PAPER_REPLAY_HISTORICAL_SOURCE_NOT_READY"
    finally:
        object.__setattr__(contract, "_read_historical_snapshot", original)

    attempt = timeline._attempts[(_TASK_ID, _ATTEMPT_ID)]
    grant = _grant_entry(owner, rights)[4]
    assert reader_effects == [(owner, _TASK_ID, _ATTEMPT_ID)]
    assert state["reader_calls"] == [(_TASK_ID, _ATTEMPT_ID)]
    assert id(rights) in owner._qualification_source_rights_revoked
    assert id(grant) in state["revoked_grants"]
    assert attempt.source_readings == [_READING_START, _READING_END]
    assert attempt.source_failed_after_start is True
    assert attempt.snapshot is None and attempt.lineage is None
    assert not resources.snapshot_store.import_dir.exists()
    assert len(application._runtime._issued_snapshots) == 0
    assert clock.calls == 2

    with pytest.raises(PaperReplayQualificationError) as retry:
        _call_timeline(timeline, opened_market_owner, selection)
    assert retry.value.code == "PAPER_REPLAY_SOURCE_ATTEMPT_UNKNOWN"
    assert state["reader_calls"] == [(_TASK_ID, _ATTEMPT_ID)]
    assert clock.calls == 2


def test_original_contract_revalidator_gets_exact_owner_lineage_and_lease_bindings(
    opened_market_owner, monkeypatch,
):
    owner, inputs, resources, application, lease, selection = _resolve_inputs(opened_market_owner)
    rights, state = _admit_fixture_owner(
        owner, inputs, monkeypatch, qualification="CONTROLLED",
    )
    contract = _grant_entry(owner, rights)[3]
    grant = _grant_entry(owner, rights)[4]
    original = contract._revalidate_historical_snapshot
    callback_calls = []

    def trace(actual_owner, actual_grant, capability, snapshot, selected, **kwargs):
        callback_calls.append({
            "owner": actual_owner,
            "grant": actual_grant,
            "capability": capability,
            "snapshot": snapshot,
            "selection": selected,
            "source_rights": kwargs.get("source_rights"),
            "resources": kwargs.get("resources"),
            "application": kwargs.get("application"),
            "runtime": kwargs.get("runtime"),
            "snapshot_store": kwargs.get("snapshot_store"),
            "profile_lease": kwargs.get("profile_lease"),
            "execution_policy": kwargs.get("execution_policy"),
        })
        return original(actual_owner, actual_grant, capability, snapshot, selected, **kwargs)

    _replace_callback(contract, "_revalidate_historical_snapshot", trace)
    try:
        timeline, _context, _clock = _new_timeline(
            opened_market_owner, (_READING_START, _READING_END),
        )
        with pytest.raises(PaperReplayQualificationError) as rejected:
            _call_timeline(timeline, opened_market_owner, selection)
        assert rejected.value.code == "PAPER_REPLAY_HISTORICAL_SOURCE_LINEAGE_INVALID"
        attempt = timeline._attempts[(_TASK_ID, _ATTEMPT_ID)]
        assert attempt.snapshot is not None and attempt.lineage is not None
        # Owner resolution itself must use its original contract callback. The
        # Replay owner rejects CONTROLLED before invoking the SOURCE callback.
        assert len(callback_calls) == 1
        call = callback_calls[0]
        assert call["owner"] is owner
        assert call["grant"] is grant
        assert call["capability"] is attempt.lineage
        assert call["snapshot"] is attempt.snapshot
        assert call["selection"] is selection
        assert call["source_rights"] is rights
        assert call["resources"] is resources
        assert call["application"] is application
        assert call["runtime"] is application._runtime
        assert call["snapshot_store"] is resources.snapshot_store
        assert call["profile_lease"] is lease
        assert call["execution_policy"] is application.spec.policy
        assert state["reader_calls"] == [(_TASK_ID, _ATTEMPT_ID)]
        assert timeline._admissions == {}
    finally:
        object.__setattr__(contract, "_revalidate_historical_snapshot", original)


def test_replay_source_revalidation_denial_must_revoke_rights_lineage_and_attempt(
    opened_market_owner, monkeypatch,
):
    owner, inputs, resources, application, lease, selection = _resolve_inputs(opened_market_owner)
    rights, _state = _admit_fixture_owner(
        owner, inputs, monkeypatch, qualification="SOURCE",
    )
    timeline, _context, clock = _new_timeline(
        opened_market_owner, (_READING_START, _READING_END),
    )
    entry = _grant_entry(owner, rights)
    contract, grant = entry[3], entry[4]
    original = contract._revalidate_historical_snapshot
    callback_calls = []

    def accept_owner_check_then_deny_replay(
        actual_owner, actual_grant, capability, snapshot, selected, **kwargs,
    ):
        callback_calls.append({
            "owner": actual_owner,
            "grant": actual_grant,
            "lineage": capability,
            "snapshot": snapshot,
            "selection": selected,
            "source_rights": kwargs.get("source_rights"),
            "resources": kwargs.get("resources"),
            "application": kwargs.get("application"),
            "runtime": kwargs.get("runtime"),
            "snapshot_store": kwargs.get("snapshot_store"),
            "profile_lease": kwargs.get("profile_lease"),
            "execution_policy": kwargs.get("execution_policy"),
        })
        if len(callback_calls) == 1:
            return original(actual_owner, actual_grant, capability, snapshot, selected, **kwargs)
        return False

    _replace_callback(contract, "_revalidate_historical_snapshot", accept_owner_check_then_deny_replay)
    try:
        with pytest.raises(PaperReplayQualificationError) as rejected:
            _call_timeline(timeline, opened_market_owner, selection)
        assert rejected.value.code == "PAPER_REPLAY_HISTORICAL_SOURCE_REVOKED"
    finally:
        object.__setattr__(contract, "_revalidate_historical_snapshot", original)

    attempt = timeline._attempts[(_TASK_ID, _ATTEMPT_ID)]
    assert attempt.snapshot is not None and attempt.lineage is not None
    assert attempt.runtime is application._runtime
    assert attempt.snapshot is attempt.lineage._snapshot
    application._runtime._verify_issued_snapshot(attempt.snapshot)
    assert attempt.lineage.actual_retrieval_readings == tuple(attempt.source_readings)
    assert all(
        attempt.lineage.actual_retrieval_readings[index] is attempt.source_readings[index]
        for index in range(2)
    )
    assert clock.calls == 2
    assert len(callback_calls) == 2
    call = callback_calls[-1]
    assert call["owner"] is owner
    assert call["grant"] is grant
    assert call["lineage"] is attempt.lineage
    assert call["snapshot"] is attempt.snapshot
    assert call["selection"] is selection
    assert call["source_rights"] is rights
    assert call["resources"] is resources
    assert call["application"] is application
    assert call["runtime"] is application._runtime
    assert call["snapshot_store"] is resources.snapshot_store
    assert call["profile_lease"] is lease
    assert call["execution_policy"] is application.spec.policy
    assert timeline._admissions == {}

    # A late denial after source retrieval must terminally poison this attempt
    # and revoke the exact static and historical rights; it may not revive if
    # a later callback result changes.
    observed_terminal_state = {
        "attempt_revoked": attempt.revoked,
        "source_rights_revoked": id(rights) in owner._qualification_source_rights_revoked,
        "lineage_revoked": id(attempt.lineage) in owner._historical_lineage_revoked,
    }
    assert observed_terminal_state == {
        "attempt_revoked": True,
        "source_rights_revoked": True,
        "lineage_revoked": True,
    }
    with pytest.raises(PaperReplayQualificationError) as retry:
        _call_timeline(timeline, opened_market_owner, selection)
    assert retry.value.code == "PAPER_REPLAY_ATTEMPT_REVOKED"
    assert len(callback_calls) == 2
    assert clock.calls == 2


def test_cleanup_callback_failure_still_attempts_both_revokes_and_poison_is_terminal(
    opened_market_owner, monkeypatch,
):
    owner, inputs, resources, application, lease, selection = _resolve_inputs(opened_market_owner)
    rights, _state = _admit_fixture_owner(
        owner, inputs, monkeypatch, qualification="SOURCE",
    )
    timeline, _context, clock = _new_timeline(
        opened_market_owner, (_READING_START, _READING_END),
    )
    _entry = _grant_entry(owner, rights)
    contract, grant = _entry[3], _entry[4]
    original_revalidator = contract._revalidate_historical_snapshot
    original_owner_revoke = contract._revoke_owner_grant
    revalidator_calls = []

    def accept_owner_check_then_deny_replay(
        actual_owner, actual_grant, capability, snapshot, selected, **kwargs,
    ):
        revalidator_calls.append((actual_owner, actual_grant, capability))
        if len(revalidator_calls) == 1:
            return original_revalidator(actual_owner, actual_grant, capability, snapshot, selected, **kwargs)
        return False

    def fail_owner_cleanup(actual_owner, actual_grant):
        assert actual_owner is owner
        assert actual_grant is grant
        raise RuntimeError("injected source grant cleanup failure")

    _replace_callback(contract, "_revalidate_historical_snapshot", accept_owner_check_then_deny_replay)
    _replace_callback(contract, "_revoke_owner_grant", fail_owner_cleanup)
    original_rights_revoke = ObservedPaperMarketData.revoke_qualification_source_rights
    original_lineage_revoke = ObservedPaperMarketData.revoke_historical_snapshot_lineage
    attempted_revokes = []

    def record_rights_revoke(actual_owner, capability):
        attempted_revokes.append(("rights", actual_owner, capability))
        return original_rights_revoke(actual_owner, capability)

    def record_lineage_revoke(actual_owner, capability):
        attempted_revokes.append(("lineage", actual_owner, capability))
        return original_lineage_revoke(actual_owner, capability)

    monkeypatch.setattr(ObservedPaperMarketData, "revoke_qualification_source_rights", record_rights_revoke)
    monkeypatch.setattr(ObservedPaperMarketData, "revoke_historical_snapshot_lineage", record_lineage_revoke)
    try:
        with pytest.raises(PaperReplayQualificationError) as rejected:
            _call_timeline(timeline, opened_market_owner, selection)
        assert rejected.value.code == "PAPER_REPLAY_HISTORICAL_SOURCE_REVOKED"
    finally:
        object.__setattr__(contract, "_revalidate_historical_snapshot", original_revalidator)
        object.__setattr__(contract, "_revoke_owner_grant", original_owner_revoke)

    attempt = timeline._attempts[(_TASK_ID, _ATTEMPT_ID)]
    assert attempt.snapshot is not None and attempt.lineage is not None
    assert attempt.source_failed_after_start is True
    assert attempt.revoked is True
    assert id(rights) in owner._qualification_source_rights_revoked
    assert id(attempt.lineage) in owner._historical_lineage_revoked
    assert attempt.revocation_errors == ("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_REVOKE_FAILED",)
    assert len(revalidator_calls) == 2
    assert revalidator_calls[0][0] is owner and revalidator_calls[0][1] is grant
    assert revalidator_calls[1][0] is owner and revalidator_calls[1][1] is grant
    assert attempted_revokes == [
        ("rights", owner, rights),
        ("lineage", owner, attempt.lineage),
    ]
    assert timeline._admissions == {}

    with pytest.raises(PaperReplayQualificationError) as retry:
        _call_timeline(timeline, opened_market_owner, selection)
    assert retry.value.code == "PAPER_REPLAY_ATTEMPT_REVOKED"
    assert len(revalidator_calls) == 2
    assert attempted_revokes == [
        ("rights", owner, rights),
        ("lineage", owner, attempt.lineage),
    ]
    assert clock.calls == 2

