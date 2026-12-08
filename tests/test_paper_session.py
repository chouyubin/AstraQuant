from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
from pathlib import Path
import shutil
import sqlite3
import json
import hashlib
import subprocess
import sys
import weakref

import pytest

from aq_next.data.snapshots import SnapshotStore
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.paper_session import (
    PaperSessionError,
    PaperSessionStore,
    _digest as _session_digest,
    _profile_binding as _session_profile_binding,
    _session_make_owner_rebinding,
    create_paper_runtime,
    recover_paper_runtime,
)
from aq_next.persistence.ledger import LedgerError, PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.runtime import ApplicationRuntimeError
from aq_next.workbench import Workbench
from test_runtime_chain import (
    CALENDAR,
    VirtualClock,
    _accept,
    _build_paper,
    _event,
    _snapshot_bytes,
    model_server,
    scheduler_for,
)

import os


import _lease_support


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    """Publish one real Lease for this test's own tmp_path root.

    The live Lease is held process-wide by ``_lease_support`` rather than in a
    module global: a helper defined in *another* test module must still resolve
    the running test's lease when it is called across module boundaries.
    """
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


CONFIGURATION_DIGEST = "b" * 64


def _persistent(tmp_path, server_url, clock, *, secondary=False, decision_schema_version=1):
    base, profile, snapshots, client, _budget, policy = _build_paper(
        tmp_path, server_url, clock, secondary=secondary,
        decision_schema_version=decision_schema_version,
    )
    lease = _lease_support.at(profile)
    valuation_resolver = _controlled_marks(base._ledger) if decision_schema_version == 2 else None
    runtime = create_paper_runtime(
        profile_dir=profile,
        profile_lease=lease,
        snapshot_store=snapshots,
        budget_client=client,
        ledger=base._ledger,
        coordinator=base._coordinator,
        strategy_version="B-SYNTHETIC@1",
        configuration_digest=CONFIGURATION_DIGEST,
        research_clock=lambda: clock.value,
        decision_schema_version=decision_schema_version,
        valuation_resolver=valuation_resolver,
    )
    runtime.bind_emergency_control_owner(scheduler_for(profile))
    return runtime, profile, snapshots, client, policy, lease


def _recover(profile, snapshots, client, policy, clock, lease, *, decision_schema_version=1):
    ledger = PaperLedgerStore(
        profile / "paper.sqlite3", profile_lease=lease,
        policies={policy.policy_id: policy},
        calendars={"runtime-calendar@1": CALENDAR},
        clock=clock,
    )
    coordinator = PaperCoordinator(ledger, profile / "jobs.sqlite3", profile_lease=lease)
    snapshots = SnapshotStore(snapshots.import_dir, profile_lease=lease)
    runtime = recover_paper_runtime(
        profile_dir=profile,
        profile_lease=lease,
        snapshot_store=snapshots,
        budget_client=client,
        ledger=ledger,
        coordinator=coordinator,
        strategy_version="B-SYNTHETIC@1",
        configuration_digest=CONFIGURATION_DIGEST,
        research_clock=lambda: clock.value,
        decision_schema_version=decision_schema_version,
        valuation_resolver=_controlled_marks(ledger) if decision_schema_version == 2 else None,
    )
    # A rebuilt runtime starts with an empty latch-owner slot, but the profile
    # still owns exactly one scheduler.  Re-bind that same instance rather than
    # creating a second one (``SCHEDULER_ALREADY_EXISTS``) or leaving the runtime
    # unable to answer whether the emergency latch was pulled.
    #
    # Only an owner on *this* lease may be bound: a scheduler acquired under a
    # retired lease cannot speak for the new one, and the runtime rejects it with
    # ``PAPER_EMERGENCY_STOP_OWNER_INVALID``.  A recovery under a fresh lease is
    # exactly the case the retired-authority tests below exercise, so it has to
    # stay unbound instead of silently borrowing stale authority.
    scheduler = scheduler_for(profile, required=False)
    if scheduler is not None and getattr(scheduler, "_profile_lease", None) is lease:
        runtime.bind_emergency_control_owner(scheduler)
    return runtime


def _controlled_marks(ledger):
    """Fresh, ledger-bound marks for the controlled v2 session contract test."""
    def resolve(instrument_ids, target_date):
        state = ledger.snapshot()
        marks = [{
            "instrument_id": instrument_id,
            "price": "10.00",
            "provider_id": "CONTROLLED_TEST_MARKS",
            "price_basis": "RAW",
            "event_time": f"{target_date}T14:59:00+08:00",
            "raw_row_digest": "a" * 64,
        } for instrument_id in instrument_ids]
        unsigned = {
            "schema": "AQN-PAPER-VALUATION-MARKS/1",
            "account_id": state["account_id"],
            "ledger_version": state["version"],
            "target_date": target_date,
            "instrument_ids": list(instrument_ids),
            "marks": marks,
            "provider_id": "CONTROLLED_TEST_MARKS",
            "clock_origin": "SYNTHETIC",
        }
        unsigned["digest"] = hashlib.sha256(json.dumps(
            unsigned, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")).hexdigest()
        return unsigned
    return resolve


def _research_one(runtime, task_id="adjacent", *, expires_at=None):
    snapshot = runtime.import_snapshot(
        _snapshot_bytes(),
        cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
        synthetic=True,
    )
    result = runtime.research_snapshot(
        snapshot, task_id=task_id,
        expires_at=expires_at or datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
        symbols=("600519.SH",), mode="PAPER",
    )
    return snapshot, result


def _uat_identity_context(store):
    metadata, _rows, _head, _previous_head = store._read_verified()
    return {
        "schema": "AQN-PAPER-USER-UAT-IDENTITY/1",
        "account_id": metadata["account_id"],
        "session_id": metadata["session_id"],
        "profile_binding": metadata["profile_binding"],
        "configuration_digest": metadata["configuration_digest"],
        "assembly_digest": "1" * 64,
        "strategy_digest": "2" * 64,
        "risk_digest": "3" * 64,
        "calendar_digest": "4" * 64,
        "model_digest": "5" * 64,
    }


def _uat_attempt_id(number):
    return f"00000000-0000-4000-8000-{number:012x}"


def _uat_time_evidence():
    return {
        "schema": "AQN-PAPER-USER-UAT-TIME/1",
        "clock_origin": "ISOLATED_TEST_CLOCK",
        "lower": "2026-11-16T10:30:00+08:00",
        "upper": "2026-11-16T10:30:01+08:00",
    }


def _uat_technical_review_report(identity, *, candidate="c" * 64,
                                 installation_instance="d" * 64,
                                 review_id=None):
    return {
        "schema": "AQN-PAPER-ENGINEERING-REVIEW/1",
        "source": "REVIEWER_ATTESTED",
        "conclusion": "POSITIVE",
        "review_id": review_id or _uat_attempt_id(299),
        "engineering_reviewer_id": "synthetic-reviewer-a",
        "independent_reviewer_id": "synthetic-reviewer-b",
        "candidate": {
            "candidate_fingerprint_sha256": candidate,
            "installation_instance_fingerprint_sha256": installation_instance,
        },
        "identity_context": identity,
        "items": [{
            "item_id": f"A{index:02d}", "status": "PASS",
            "scope": "Synthetic isolated review scope.",
            "inspection": "Synthetic controlled fixture only.",
            "evidence": [{
                "path": f"evidence/A{index:02d}.txt",
                "sha256": hashlib.sha256(f"A{index:02d}".encode()).hexdigest(),
            }],
        } for index in range(1, 12)],
        "independent_review": {
            "status": "COMPLETE", "reviewer_id": "synthetic-reviewer-b",
            "findings": [],
            "evidence": [{
                "path": "evidence/independent-review.txt",
                "sha256": hashlib.sha256(b"synthetic-independent-review").hexdigest(),
            }],
        },
    }


def _record_uat_bundle(
    store, *, candidate="c" * 64, first_attempt=100,
    decision="ACCEPT", include_final=True,
):
    """Write synthetic UAT rows into this test's isolated profile only."""
    identity = _uat_identity_context(store)
    refs = []
    for index, task_id in enumerate((
        "START", "EXPLAIN_ROUND", "VIEW_ORDERS", "PAUSE_OR_EMERGENCY",
        "RESUME", "REVIEW",
    )):
        attempt_id = _uat_attempt_id(first_attempt + index)
        operation_ref = "operation:" + task_id.lower()
        operation = hashlib.sha256(("operation:" + task_id).encode()).hexdigest()
        content_ref = "content:" + task_id.lower()
        content = hashlib.sha256(content_ref.encode()).hexdigest()
        user_note = "Synthetic isolated task result."
        time_evidence = _uat_time_evidence()
        task_report = {
            "schema": "AQN-PAPER-USER-UAT-TASK-REPORT/1",
            "outcome": "COMPLETED",
            "operation_receipt_ref": operation_ref,
            "operation_receipt_sha256": operation,
            "content_receipt_ref": content_ref,
            "content_receipt_sha256": content,
            "user_note": user_note,
            "time_evidence": time_evidence,
        }
        store.record_user_uat_task_confirmation(
            task_id=task_id,
            attempt_id=attempt_id,
            candidate_fingerprint=candidate,
            identity_context=identity,
            outcome="COMPLETED",
            operation_receipt_ref=operation_ref,
            operation_receipt_sha256=operation,
            content_receipt_ref=content_ref,
            content_receipt_sha256=content,
            user_note=user_note,
            time_evidence=time_evidence,
        )
        refs.append({
            "task_id": task_id,
            "attempt_id": attempt_id,
            "report_sha256": _session_digest(task_report),
        })
    installation_instance = "d" * 64
    review = _uat_technical_review_report(
        identity, candidate=candidate, installation_instance=installation_instance,
        review_id=_uat_attempt_id(first_attempt + 200),
    )
    review_bytes = json.dumps(
        review, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    technical = store.record_user_uat_technical_review(
        review_report=review,
        review_sha256=_session_digest(review),
        report_file_sha256=hashlib.sha256(review_bytes).hexdigest(),
        report_relative_path="review.json",
        candidate_fingerprint=candidate,
        installation_instance_fingerprint=installation_instance,
        identity_context=identity,
        time_evidence=_uat_time_evidence(),
    )
    if not include_final:
        return identity, refs, technical
    final = store.record_user_uat_final_acceptance(
        attempt_id=_uat_attempt_id(first_attempt + 100),
        candidate_fingerprint=candidate,
        identity_context=identity,
        installation_instance_fingerprint=installation_instance,
        task_attempt_refs=refs,
        technical_acceptance_sha256=technical["technical_acceptance_sha256"],
        natural_observation_sha256="b" * 64,
        residuals=[{"code": "TEST_FIXTURE", "detail": "Synthetic isolated test record."}],
        decision=decision,
        time_evidence=_uat_time_evidence(),
    )
    return identity, refs, final


def test_user_uat_reports_are_cold_readable_with_existing_research_handles(
    model_server, tmp_path,
):
    server, url = model_server
    server.actions["uat-cold-research"] = "HOLD"
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    try:
        _snapshot, result = _research_one(runtime, "uat-cold-research")
        _identity, refs, _final = _record_uat_bundle(runtime._session_store)
        observed = runtime._session_store.read_user_uat_records()
        technical = runtime._session_store.read_technical_review_records()
        assert observed["assessment"] == "USER_REPORTED_ONLY"
        assert observed["integrity"]["session_chain"] == "VERIFIED"
        assert observed["integrity"]["jobs_anchor"] == "VERIFIED"
        assert technical["integrity"]["session_chain"] == "VERIFIED"
        assert len(technical["records"]) == 1
        assert technical["records"][0]["source"] == "REVIEWER_ATTESTED"
        assert technical["records"][0]["reviewer_independence"] == "DECLARED_NOT_VERIFIED"
        assert technical["records"][0]["item_count"] == 11
        assert technical["records"][0]["report_relative_path"] == "review.json"
        assert len(technical["records"][0]["report_file_sha256"]) == 64
        assert {item["status"] for item in technical["records"][0]["report"]["review"]["items"]} == {"PASS"}
        assert [item["task_id"] for item in observed["task_confirmations"]] == [
            "START", "EXPLAIN_ROUND", "VIEW_ORDERS", "PAUSE_OR_EMERGENCY",
            "RESUME", "REVIEW",
        ]
        assert [item["outcome"] for item in observed["task_confirmations"]] == [
            "COMPLETED"
        ] * 6
        assert observed["final_acceptances"][0]["task_attempt_refs"] == refs
        assert observed["final_acceptances"][0]["decision"] == "ACCEPT"
        assert observed["final_acceptances"][0]["profile_binding_status"] == "CURRENT"
        assert observed["task_confirmations"][0]["operation_receipt_ref"] == "operation:start"
        assert observed["task_confirmations"][0]["content_receipt_ref"] == "content:start"
        _business_meta, business_rows = runtime._session_store.load()
        assert [row[1] for row in business_rows] == ["RESEARCH"]

        reopened = _recover(profile, snapshots, client, policy, clock, lease)
        assert reopened.recovered_results()[0].result_id == result.result_id
        assert reopened._session_store.read_user_uat_records() == observed
        assert reopened._session_store.read_technical_review_records() == technical
    finally:
        lease.close()


def test_technical_review_requires_all_a_items_to_pass_and_loads_verified_evidence(
    tmp_path,
):
    from aq_next.paper_bootstrap import (
        BootstrapApplicationError,
        _load_technical_review_package,
    )

    identity = {
        "schema": "AQN-PAPER-USER-UAT-IDENTITY/1",
        "account_id": "synthetic-account",
        "session_id": "synthetic-session",
        "profile_binding": "a" * 64,
        "configuration_digest": "b" * 64,
        "assembly_digest": "c" * 64,
        "strategy_digest": "d" * 64,
        "risk_digest": "e" * 64,
        "calendar_digest": "f" * 64,
        "model_digest": "1" * 64,
    }
    report = _uat_technical_review_report(identity)
    normalized = PaperSessionStore.validate_technical_review_report(report)
    assert {item["status"] for item in normalized["items"]} == {"PASS"}
    for status in ("COMPLETE", "FAIL", "NOT_RUN"):
        invalid = json.loads(json.dumps(report))
        invalid["items"][0]["status"] = status
        with pytest.raises(PaperSessionError, match="TECHNICAL_REVIEW_ITEMS_INVALID"):
            PaperSessionStore.validate_technical_review_report(invalid)

    root = tmp_path / "review-evidence"
    root.mkdir()
    evidence = [ref for item in report["items"] for ref in item["evidence"]]
    evidence.extend(report["independent_review"]["evidence"])
    expected_bytes = 0
    for ref in evidence:
        content = ("synthetic evidence: " + ref["path"]).encode("utf-8")
        destination = root.joinpath(*ref["path"].split("/"))
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(content)
        ref["sha256"] = hashlib.sha256(content).hexdigest()
        expected_bytes += len(content)
    raw = json.dumps(
        report, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    report_path = root / "review.json"
    report_path.write_bytes(raw)
    loaded = _load_technical_review_package(report_path, root)
    assert loaded["report_file_sha256"] == hashlib.sha256(raw).hexdigest()
    assert loaded["report_relative_path"] == "review.json"
    assert loaded["evidence_count"] == 12
    assert loaded["evidence_bytes"] == expected_bytes

    invalid_report = json.loads(json.dumps(report))
    invalid_report["items"][0]["status"] = "FAIL"
    report_path.write_text(json.dumps(invalid_report), encoding="utf-8")
    with pytest.raises(BootstrapApplicationError) as invalid:
        _load_technical_review_package(report_path, root)
    assert invalid.value.code == "PAPER_TECHNICAL_REVIEW_REPORT_INVALID"

    report_path.write_bytes(raw)
    changed_path = root.joinpath(*evidence[0]["path"].split("/"))
    changed_path.write_bytes(b"changed evidence")
    with pytest.raises(BootstrapApplicationError) as changed:
        _load_technical_review_package(report_path, root)
    assert changed.value.code == "PAPER_TECHNICAL_REVIEW_EVIDENCE_DIGEST_MISMATCH"


def test_technical_review_cold_reader_rejects_broken_session_chain(model_server, tmp_path):
    _server, url = model_server
    clock = VirtualClock()
    runtime, _profile, _snapshots, _client, _policy, lease = _persistent(
        tmp_path, url, clock,
    )
    try:
        _record_uat_bundle(runtime._session_store, include_final=False)
        review = runtime._session_store.read_technical_review_records()["records"][0]
        with sqlite3.connect(runtime._session_store.path) as db:
            db.execute(
                "UPDATE handle_events SET body = body || ' ' WHERE seq=?",
                (review["sequence"],),
            )
        with pytest.raises(PaperSessionError, match="HANDLE_INTEGRITY_FAILURE"):
            runtime._session_store.read_technical_review_records()
    finally:
        lease.close()


def test_user_uat_reports_reject_wrong_binding_candidate_and_incomplete_refs(
    model_server, tmp_path,
):
    _server, url = model_server
    clock = VirtualClock()
    runtime, _profile, _snapshots, _client, _policy, lease = _persistent(tmp_path, url, clock)
    try:
        store = runtime._session_store
        identity = _uat_identity_context(store)
        base = {
            "task_id": "START",
            "attempt_id": _uat_attempt_id(300),
            "candidate_fingerprint": "c" * 64,
            "identity_context": identity,
            "outcome": "COMPLETED",
            "operation_receipt_ref": "operation:start",
            "operation_receipt_sha256": "d" * 64,
            "content_receipt_ref": None,
            "content_receipt_sha256": None,
            "user_note": "Synthetic isolated task result.",
            "time_evidence": _uat_time_evidence(),
        }
        with pytest.raises(PaperSessionError, match="USER_UAT_CANDIDATE_INVALID"):
            store.record_user_uat_task_confirmation(**{**base, "candidate_fingerprint": ""})
        with pytest.raises(PaperSessionError, match="USER_UAT_IDENTITY_MISMATCH"):
            store.record_user_uat_task_confirmation(**{
                **base, "identity_context": {**identity, "account_id": "OTHER-ACCOUNT"},
            })
        with pytest.raises(PaperSessionError, match="USER_UAT_IDENTITY_MISMATCH"):
            store.record_user_uat_task_confirmation(**{
                **base, "identity_context": {**identity, "session_id": "other-session"},
            })
        with pytest.raises(PaperSessionError, match="USER_UAT_RECORD_INVALID"):
            store.record_user_uat_task_confirmation(**{
                **base, "task_id": "VIEW_ORDERS",
                "attempt_id": _uat_attempt_id(301),
            })

        _identity, refs, technical = _record_uat_bundle(
            store, first_attempt=310, include_final=False,
        )
        _meta, stored_rows, _head, _previous = store._read_verified()
        stored_task = next(row for row in stored_rows if row[1] == "USER_UAT_TASK_CONFIRMATION")
        forged_origin_binding = dict(stored_task[2]["binding"])
        forged_origin_binding["origin_profile_binding"] = "0" * 64
        with pytest.raises(PaperSessionError, match="USER_UAT_RECORD_INVALID"):
            PaperSessionStore._user_uat_validate_binding(
                "USER_UAT_TASK_CONFIRMATION", forged_origin_binding, _meta,
            )
        final_args = {
            "attempt_id": _uat_attempt_id(410),
            "candidate_fingerprint": "e" * 64,
            "identity_context": identity,
            "installation_instance_fingerprint": "d" * 64,
            "task_attempt_refs": refs,
            "technical_acceptance_sha256": technical["technical_acceptance_sha256"],
            "natural_observation_sha256": "b" * 64,
            "residuals": [],
            "decision": "DEFER",
            "time_evidence": _uat_time_evidence(),
        }
        with pytest.raises(PaperSessionError, match="USER_UAT_FINAL_TECHNICAL_REFERENCE_INVALID"):
            store.record_user_uat_final_acceptance(**final_args)
        with pytest.raises(PaperSessionError, match="USER_UAT_FINAL_REFERENCES_INVALID"):
            store.record_user_uat_final_acceptance(**{
                **final_args,
                "candidate_fingerprint": "c" * 64,
                "task_attempt_refs": refs[:-1],
            })
        bad_report_ref = [dict(item) for item in refs]
        bad_report_ref[0]["report_sha256"] = "0" * 64
        with pytest.raises(PaperSessionError, match="USER_UAT_FINAL_REFERENCES_INVALID"):
            store.record_user_uat_final_acceptance(**{
                **final_args,
                "candidate_fingerprint": "c" * 64,
                "task_attempt_refs": bad_report_ref,
            })
        assert store.read_user_uat_records()["final_acceptances"] == []
    finally:
        lease.close()


def test_user_uat_task_attempt_retry_is_idempotent_conflicting_and_append_only(
    model_server, tmp_path,
):
    _server, url = model_server
    clock = VirtualClock()
    runtime, _profile, _snapshots, _client, _policy, lease = _persistent(tmp_path, url, clock)
    try:
        store = runtime._session_store
        identity = _uat_identity_context(store)
        original = {
            "task_id": "START",
            "attempt_id": _uat_attempt_id(500),
            "candidate_fingerprint": "c" * 64,
            "identity_context": identity,
            "outcome": "COMPLETED",
            "operation_receipt_ref": "operation:start",
            "operation_receipt_sha256": "d" * 64,
            "content_receipt_ref": None,
            "content_receipt_sha256": None,
            "user_note": "",
            "time_evidence": _uat_time_evidence(),
        }
        first = store.record_user_uat_task_confirmation(**original)
        store.record_user_uat_task_confirmation(**{
            **original,
            "task_id": "EXPLAIN_ROUND",
            "attempt_id": _uat_attempt_id(501),
            "operation_receipt_ref": "operation:explain-round",
            "content_receipt_ref": "content:explain-round",
            "content_receipt_sha256": "e" * 64,
        })
        assert store.record_user_uat_task_confirmation(**original) == first
        with pytest.raises(PaperSessionError, match="USER_UAT_ATTEMPT_CONFLICT"):
            store.record_user_uat_task_confirmation(**{
                **original, "outcome": "BLOCKED", "user_note": "Synthetic blocked report.",
            })
        store.record_user_uat_task_confirmation(**{
            **original,
            "attempt_id": _uat_attempt_id(502),
            "outcome": "NEEDS_GUIDANCE",
            "user_note": "Synthetic report that guidance was needed.",
        })
        tasks = [
            item for item in store.read_user_uat_records()["task_confirmations"]
            if item["task_id"] == "START"
        ]
        assert [(item["attempt_id"], item["outcome"]) for item in tasks] == [
            (_uat_attempt_id(500), "COMPLETED"),
            (_uat_attempt_id(502), "NEEDS_GUIDANCE"),
        ]
        assert tasks[0]["user_note"] == ""
    finally:
        lease.close()


@pytest.mark.parametrize("control", ["pause", "stop"])
def test_restart_keeps_control_and_recovers_exact_result_and_acceptance(
    model_server, tmp_path, control,
):
    server, url = model_server
    server.actions["persistent-two"] = "BUY"
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(
        tmp_path, url, clock, secondary=True,
    )
    try:
        snapshot = runtime.import_snapshot(
            _snapshot_bytes(),
            cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
            synthetic=True,
        )
        result = runtime.research_snapshot(
            snapshot,
            task_id="persistent-two",
            expires_at=datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
            symbols=("600519.SH", "000001.SZ"),
            mode="PAPER",
        )
        accepted = runtime.accept_intent(
            result,
            instrument_id="CN.SH.600519",
            target_date="2026-09-15",
            policy_id="runtime-policy@1",
            calendar_id="runtime-calendar@1",
        )
        getattr(runtime, control)("persisted-" + control)

        reopened = _recover(profile, snapshots, client, policy, clock, lease)
        state = reopened.status()
        assert state["ledger"]["new_enabled"] is False
        assert state["broker_capability"] is False
        assert state["live_capability"] is False
        assert state["session"]["recovered_result_count"] == 1
        assert [item.result_id for item in reopened.recovered_results()] == [result.result_id]
        assert [item["result_id"] for item in Workbench(profile, runtime=reopened, profile_lease=lease).status()["results"]] == [
            result.result_id
        ]

        # Recovery verifies and replays only the exact existing receipt. It
        # does not make a new sibling intent eligible or call the model.
        assert reopened.accept_intent(
            reopened.recovered_results()[0],
            instrument_id="CN.SH.600519",
            target_date="2026-09-15",
            policy_id="runtime-policy@1",
            calendar_id="runtime-calendar@1",
        ) == accepted
        before_calls = len(server.requests)
        reopened_snapshot = reopened.import_snapshot(
            _snapshot_bytes(),
            cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
            synthetic=True,
        )
        with pytest.raises(ApplicationRuntimeError, match="PAPER_SESSION_PAUSED"):
            reopened.research_snapshot(
                reopened_snapshot,
                task_id="must-not-dispatch",
                expires_at=datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
                symbols=("600519.SH",),
                mode="PAPER",
            )
        assert len(server.requests) == before_calls

        reopened.resume("explicit-restart-resume")
        with pytest.raises(ApplicationRuntimeError) as sibling:
            reopened.accept_intent(
                reopened.recovered_results()[0],
                instrument_id="CN.SZ.000001",
                target_date="2026-09-15",
                policy_id="runtime-policy@1",
                calendar_id="runtime-calendar@1",
            )
        assert sibling.value.code == "ACCEPTANCE_NOT_COMMITTED"
    finally:
        lease.close()


def test_v2_weight_is_persisted_and_restored_without_changing_legacy_session_shape(
    model_server, tmp_path,
):
    server, url = model_server
    server.actions["v2-session"] = "HOLD"
    server.target_weights["v2-session"] = 3750
    # V2 valuation must use the target date's exact legal AUTO phase; the
    # legacy default is the prior evening, which cannot select a route.
    clock = VirtualClock("2026-09-15T10:00:00+08:00")
    runtime, profile, snapshots, client, policy, lease = _persistent(
        tmp_path, url, clock, decision_schema_version=2,
    )
    try:
        snapshot, result = _research_one(
            runtime,
            "v2-session",
            expires_at=datetime.fromisoformat("2026-09-15T10:15:00+08:00"),
        )
        intent = result.intent_for("CN.SH.600519")
        assert intent.decision_schema_version == 2
        assert intent.target_weight_bps == 3750

        with sqlite3.connect(profile / "paper-session.sqlite3") as db:
            (body,) = db.execute(
                "SELECT body FROM handles WHERE key=?", ("research:" + result.result_id,),
            ).fetchone()
        stored = json.loads(body)["result"]
        assert stored["task"]["decision_schema_version"] == 2
        assert stored["intents"][0]["decision_schema_version"] == 2
        assert stored["intents"][0]["target_weight_bps"] == 3750

        hold = runtime.accept_intent(
            result, instrument_id="CN.SH.600519", target_date="2026-09-15",
            policy_id="runtime-policy@1", calendar_id="runtime-calendar@1",
        )
        assert hold == {"state": "HOLD", "reason": intent.rationale, "orders_created": 0}
        with sqlite3.connect(profile / "paper-session.sqlite3") as db:
            (body,) = db.execute(
                "SELECT body FROM handles WHERE key=?",
                ("acceptance:" + result.result_id + ":CN.SH.600519",),
            ).fetchone()
        persisted_acceptance = json.loads(body)
        assert set(persisted_acceptance) == {"receipt", "binding"}
        assert "sizing_hash" not in persisted_acceptance["binding"]

        reopened = _recover(
            profile, snapshots, client, policy, clock, lease, decision_schema_version=2,
        )
        restored = reopened.recovered_results()[0]
        assert restored.result_id == result.result_id
        assert restored.task.decision_schema_version == 2
        assert restored.intent_for("CN.SH.600519").target_weight_bps == 3750
        assert reopened.read_ledger()["orders"] == {}
        assert reopened.accept_intent(
            restored, instrument_id="CN.SH.600519", target_date="2026-09-15",
            policy_id="runtime-policy@1", calendar_id="runtime-calendar@1",
        ) == hold
    finally:
        lease.close()


def test_pause_during_call_persists_only_an_ineligible_late_result(model_server, tmp_path):
    server, url = model_server
    server.actions["late"] = "BUY"
    server.blocked.add("late")
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    try:
        snapshot = runtime.import_snapshot(
            _snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True,
        )
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=1) as executor:
            pending = executor.submit(
                runtime.research_snapshot,
                snapshot,
                task_id="late",
                expires_at=datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
                symbols=("600519.SH",),
                mode="PAPER",
            )
            assert server.started.wait(timeout=2)
            runtime.pause("pause-during-persistent-research")
            server.release.set()
            late = pending.result(timeout=3)
        assert late.acceptable_for_paper is False

        reopened = _recover(profile, snapshots, client, policy, clock, lease)
        recovered = reopened.recovered_results()[0]
        assert recovered.result_id == late.result_id
        assert recovered.acceptable_for_paper is False
        with pytest.raises(ApplicationRuntimeError) as blocked:
            reopened.accept_intent(
                recovered,
                instrument_id="CN.SH.600519",
                target_date="2026-09-15",
                policy_id="runtime-policy@1",
                calendar_id="runtime-calendar@1",
            )
        assert blocked.value.code == "LEDGER_CHANGED_DURING_RESEARCH"
    finally:
        lease.close()


def test_lost_acceptance_handle_retries_only_the_exact_durable_receipt(
    model_server, tmp_path, monkeypatch,
):
    server, url = model_server
    server.actions["lost-handle"] = "BUY"
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    try:
        snapshot = runtime.import_snapshot(
            _snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True,
        )
        result = runtime.research_snapshot(
            snapshot, task_id="lost-handle",
            expires_at=datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
            symbols=("600519.SH",), mode="PAPER",
        )
        original = runtime._session_store.record_acceptance
        calls = 0

        def lose_once(**kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise OSError("injected unavailable session store")
            return original(**kwargs)

        monkeypatch.setattr(runtime._session_store, "record_acceptance", lose_once)
        with pytest.raises(ApplicationRuntimeError) as unknown:
            runtime.accept_intent(
                result, instrument_id="CN.SH.600519", target_date="2026-09-15",
                policy_id="runtime-policy@1", calendar_id="runtime-calendar@1",
            )
        assert unknown.value.code == "ACCEPTANCE_RESULT_UNKNOWN"
        assert len(runtime.read_ledger()["orders"]) == 1

        receipt = runtime.accept_intent(
            result, instrument_id="CN.SH.600519", target_date="2026-09-15",
            policy_id="runtime-policy@1", calendar_id="runtime-calendar@1",
        )
        assert receipt["state"] == "ACCEPTED"
        assert len(runtime.read_ledger()["orders"]) == 1
        assert _recover(profile, snapshots, client, policy, clock, lease).recovered_results()[0] == result
    finally:
        lease.close()


def test_recovery_never_recreates_missing_session_database(model_server, tmp_path):
    _server, url = model_server
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    del runtime
    try:
        session_path = profile / "paper-session.sqlite3"
        session_path.rename(profile / "paper-session.removed")
        with pytest.raises(PaperSessionError, match="REQUIRED_FILE_MISSING"):
            _recover(profile, snapshots, client, policy, clock, lease)
        assert not session_path.exists()
    finally:
        lease.close()


def test_recovery_rejects_recreated_empty_jobs_database(model_server, tmp_path):
    _server, url = model_server
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    del runtime
    try:
        jobs_path = profile / "jobs.sqlite3"
        # Corruption fixture: the original Jobs DB is emptied in place.
        #
        # It has to be truncated rather than renamed-and-recreated: the live
        # Lease binds every store path to the file identity it first saw, so a
        # brand new file under the old name is rejected one layer earlier with
        # ``PROFILE_STORE_PATH_INVALID`` and this test would stop measuring the
        # session binding it is about.  Truncating keeps the identity and leaves
        # a zero-length database, which is the corruption under test.
        for suffix in ("", "-wal", "-shm"):
            sidecar = Path(str(jobs_path) + suffix)
            if sidecar.exists():
                with open(sidecar, "r+b") as handle:
                    handle.truncate(0)
        ledger = PaperLedgerStore(
            profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={policy.policy_id: policy},
            calendars={"runtime-calendar@1": CALENDAR}, clock=clock,
        )
        coordinator = PaperCoordinator(ledger, jobs_path, profile_lease=ledger.profile_lease)
        with pytest.raises(PaperSessionError, match="JOBS_BINDING_MISMATCH"):
            recover_paper_runtime(
                profile_dir=profile, profile_lease=lease, snapshot_store=snapshots,
                budget_client=client, ledger=ledger, coordinator=coordinator,
                strategy_version="B-SYNTHETIC@1",
                configuration_digest=CONFIGURATION_DIGEST,
                research_clock=lambda: clock.value,
            )
    finally:
        lease.close()


def test_strategy_or_account_binding_change_fails_closed(model_server, tmp_path):
    _server, url = model_server
    clock = VirtualClock()
    _runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    try:
        ledger = PaperLedgerStore(
            profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={policy.policy_id: policy},
            calendars={"runtime-calendar@1": CALENDAR}, clock=clock,
        )
        coordinator = PaperCoordinator(ledger, profile / "jobs.sqlite3", profile_lease=ledger.profile_lease)
        with pytest.raises(PaperSessionError, match="PAPER_SESSION_BINDING_MISMATCH"):
            recover_paper_runtime(
                profile_dir=profile, profile_lease=lease, snapshot_store=SnapshotStore(profile / "imports", profile_lease=_lease_support.for_import_dir(profile / 'imports')),
                budget_client=client, ledger=ledger, coordinator=coordinator,
                strategy_version="CHANGED@2",
                configuration_digest=CONFIGURATION_DIGEST,
                research_clock=lambda: clock.value,
            )
    finally:
        lease.close()


def test_session_store_cannot_be_used_after_profile_lease_release(model_server, tmp_path):
    _server, url = model_server
    clock = VirtualClock()
    runtime, _profile, _snapshots, _client, _policy, lease = _persistent(tmp_path, url, clock)
    store = runtime._session_store

    lease.close()

    with pytest.raises(ProfileLeaseError, match="PROFILE_LEASE_NOT_OWNER"):
        store.load()


def test_recovery_requires_exact_snapshot_bytes_and_binding(model_server, tmp_path):
    server, url = model_server
    server.actions["snapshot-required"] = "BUY"
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    try:
        snapshot = runtime.import_snapshot(
            _snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True,
        )
        runtime.research_snapshot(
            snapshot, task_id="snapshot-required",
            expires_at=datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
            symbols=("600519.SH",), mode="PAPER",
        )
        snapshot.stored_path.unlink()
        with pytest.raises(ApplicationRuntimeError, match="PAPER_SESSION_RECOVERY_FAILED"):
            _recover(profile, snapshots, client, policy, clock, lease)
    finally:
        lease.close()


def test_recovery_rejects_ledger_rolled_back_before_persisted_pause(model_server, tmp_path):
    _server, url = model_server
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    backup = tmp_path / "paper-before-pause.sqlite3"
    try:
        shutil.copy2(profile / "paper.sqlite3", backup)
        runtime.pause("durable-pause")
        shutil.copy2(backup, profile / "paper.sqlite3")
        with pytest.raises(ApplicationRuntimeError, match="rolled back"):
            _recover(profile, snapshots, client, policy, clock, lease)
    finally:
        lease.close()


def test_jobs_marker_rejects_session_database_rollback(model_server, tmp_path):
    server, url = model_server
    server.actions["session-anchor"] = "HOLD"
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    backup = tmp_path / "session-before-handle.sqlite3"
    try:
        shutil.copy2(profile / "paper-session.sqlite3", backup)
        snapshot = runtime.import_snapshot(
            _snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True,
        )
        runtime.research_snapshot(
            snapshot, task_id="session-anchor",
            expires_at=datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
            symbols=("600519.SH",), mode="PAPER",
        )
        shutil.copy2(backup, profile / "paper-session.sqlite3")
        with pytest.raises(PaperSessionError, match="JOBS_BINDING_MISMATCH"):
            _recover(profile, snapshots, client, policy, clock, lease)
    finally:
        lease.close()


def test_old_runtime_loses_all_authority_after_new_lease_recovers(model_server, tmp_path):
    _server, url = model_server
    clock = VirtualClock()
    old, profile, snapshots, client, policy, old_lease = _persistent(tmp_path, url, clock)
    old_lease.close()
    with _lease_support.at(profile) as new_lease:
        reopened = _recover(profile, snapshots, client, policy, clock, new_lease)
        version = reopened.read_ledger()["version"]
        with pytest.raises(ProfileLeaseError, match="PROFILE_LEASE_NOT_OWNER"):
            old.pause("stale-runtime-pause")
        assert reopened.read_ledger()["version"] == version


def test_jobs_chain_anchor_rejects_dropped_plan_history(model_server, tmp_path):
    _server, url = model_server
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    try:
        runtime.pause("jobs-history-pause")
        with sqlite3.connect(profile / "jobs.sqlite3") as db:
            db.execute("DROP TABLE jobs")
            db.execute("DROP TABLE job_events")
        with pytest.raises(PaperSessionError, match="JOBS_BINDING_MISMATCH"):
            _recover(profile, snapshots, client, policy, clock, lease)
    finally:
        lease.close()


def test_handle_reads_use_one_snapshot_during_concurrent_records(model_server, tmp_path):
    _server, url = model_server
    clock = VirtualClock()
    runtime, _profile, _snapshots, _client, _policy, lease = _persistent(tmp_path, url, clock)
    try:
        store = runtime._session_store

        def controls():
            for index in range(12):
                runtime.pause(f"concurrent-pause-{index}")
                runtime.resume(f"concurrent-resume-{index}")

        def reads():
            for _ in range(80):
                store.load()

        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [executor.submit(controls), executor.submit(reads)]
            for future in futures:
                # Each control writes the original ledger, session, and jobs
                # anchor. Reads hold the same Lease SQLite serializer, so the
                # concurrency probe can wait on durable commits on Windows.
                future.result(timeout=60)
        assert runtime.status()["ledger"]["new_enabled"] is True
    finally:
        lease.close()


def test_same_control_key_repairs_interrupted_cross_database_anchor(
    model_server, tmp_path, monkeypatch,
):
    _server, url = model_server
    clock = VirtualClock()
    runtime, _profile, _snapshots, _client, _policy, lease = _persistent(tmp_path, url, clock)
    try:
        store = runtime._session_store
        update = store._update_jobs_anchor
        attempts = 0

        def fail_once(previous_head, new_head):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise OSError("injected anchor write failure")
            return update(previous_head, new_head)

        monkeypatch.setattr(store, "_update_jobs_anchor", fail_once)
        with pytest.raises(ApplicationRuntimeError) as unknown:
            runtime.pause("repair-anchor")
        assert unknown.value.code == "CONTROL_RESULT_UNKNOWN"
        with pytest.raises(PaperSessionError, match="JOBS_BINDING_MISMATCH"):
            runtime.status()

        repaired = runtime.pause("repair-anchor")
        assert repaired["new_enabled"] is False
        assert runtime.status()["ledger"]["new_enabled"] is False
    finally:
        lease.close()


def test_inflight_control_is_fenced_when_callback_releases_lease(model_server, tmp_path, monkeypatch):
    _server, url = model_server
    clock = VirtualClock()
    old, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    old.pause("initial-pause")
    actual_resume = old._coordinator.resume
    successor = []

    def switch_owner(control_key):
        lease.close()
        next_lease = _lease_support.at(profile)
        successor.append(next_lease)
        successor.append(_recover(profile, snapshots, client, policy, clock, next_lease))
        return actual_resume(control_key)

    monkeypatch.setattr(old._coordinator, "resume", switch_owner)
    try:
        with pytest.raises(ProfileLeaseError, match="PROFILE_LEASE_NOT_OWNER"):
            old.resume("old-in-flight-resume")
        assert successor[1].read_ledger()["new_enabled"] is False
    finally:
        lease.close()
        if successor:
            successor[0].close()


def test_accept_rechecks_recovered_snapshot_bytes(model_server, tmp_path):
    server, url = model_server
    server.actions["snapshot-before-accept"] = "BUY"
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    try:
        snapshot, _result = _research_one(runtime, "snapshot-before-accept")
        reopened = _recover(profile, snapshots, client, policy, clock, lease)
        snapshot.stored_path.rename(snapshot.stored_path.with_suffix(".gone"))
        with pytest.raises(ApplicationRuntimeError, match="SNAPSHOT_STORAGE_INVALID"):
            _accept(reopened, reopened.recovered_results()[0], "2026-09-15")
        assert not reopened.read_ledger()["orders"]
    finally:
        lease.close()


def test_confirmation_ledger_anchor_rejects_ledger_only_rollback(model_server, tmp_path):
    server, url = model_server
    server.actions["confirm-ledger-anchor"] = "BUY"
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    backup = tmp_path / "paper-after-accept.sqlite3"
    try:
        _snapshot, result = _research_one(runtime, "confirm-ledger-anchor")
        accepted = _accept(runtime, result, "2026-09-15")
        shutil.copy2(profile / "paper.sqlite3", backup)
        clock.value = "2026-09-15T16:01:00+08:00"
        runtime.confirm("confirm-ledger-anchor", accepted["order_id"], _event("2026-09-15"))
        shutil.copy2(backup, profile / "paper.sqlite3")
        with pytest.raises(ApplicationRuntimeError, match="rolled back or diverged"):
            _recover(profile, snapshots, client, policy, clock, lease)
    finally:
        lease.close()


def test_earlier_control_does_not_claim_later_nested_state(model_server, tmp_path, monkeypatch):
    _server, url = model_server
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    try:
        original_stop = runtime._coordinator.stop

        def interleaved(control_key, **kwargs):
            receipt = original_stop(control_key, **kwargs)
            runtime.resume("later-resume")
            return receipt

        monkeypatch.setattr(runtime._coordinator, "stop", interleaved)
        runtime.pause("earlier-pause")
        assert runtime.read_ledger()["new_enabled"] is True
        assert _recover(profile, snapshots, client, policy, clock, lease).read_ledger()["new_enabled"] is True
    finally:
        lease.close()


def test_pending_anchor_repair_rejects_jobs_rollback(model_server, tmp_path, monkeypatch):
    _server, url = model_server
    clock = VirtualClock()
    runtime, profile, _snapshots, _client, _policy, lease = _persistent(tmp_path, url, clock)
    backup = tmp_path / "jobs-before-pause.sqlite3"
    try:
        shutil.copy2(profile / "jobs.sqlite3", backup)
        store = runtime._session_store
        update = store._update_jobs_anchor
        monkeypatch.setattr(store, "_update_jobs_anchor", lambda *_args: (_ for _ in ()).throw(OSError("crash")))
        with pytest.raises(ApplicationRuntimeError, match="CONTROL_RESULT_UNKNOWN"):
            runtime.pause("pending-rollback")
        shutil.copy2(backup, profile / "jobs.sqlite3")
        monkeypatch.setattr(store, "_update_jobs_anchor", update)
        with pytest.raises(PaperSessionError, match="JOBS_BINDING_MISMATCH"):
            runtime.pause("pending-rollback")
    finally:
        lease.close()


def test_confirmation_jobs_anchor_rejects_jobs_only_rollback(model_server, tmp_path):
    server, url = model_server
    server.actions["confirm-jobs-anchor"] = "BUY"
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    backup = tmp_path / "jobs-after-accept.sqlite3"
    try:
        _snapshot, result = _research_one(runtime, "confirm-jobs-anchor")
        accepted = _accept(runtime, result, "2026-09-15")
        shutil.copy2(profile / "jobs.sqlite3", backup)
        clock.value = "2026-09-15T16:01:00+08:00"
        runtime.confirm("confirm-jobs-anchor", accepted["order_id"], _event("2026-09-15"))
        shutil.copy2(backup, profile / "jobs.sqlite3")
        with pytest.raises(PaperSessionError, match="JOBS_BINDING_MISMATCH"):
            _recover(profile, snapshots, client, policy, clock, lease)
    finally:
        lease.close()


def test_same_thread_close_during_ledger_commit_is_rejected(model_server, tmp_path):
    _server, url = model_server
    clock = VirtualClock()
    runtime, profile, _snapshots, _client, _policy, lease = _persistent(tmp_path, url, clock)
    runtime.pause("precommit-initial-pause")
    fired = False

    def fault(stage):
        nonlocal fired
        if stage == "before_commit" and not fired:
            fired = True
            lease.close()

    runtime._ledger.fault = fault
    try:
        with pytest.raises(LedgerError, match="PROFILE_LEASE_BUSY"):
            runtime.resume("precommit-stale-resume")
        assert fired
        assert runtime._ledger.snapshot()["new_enabled"] is False
        with pytest.raises(ProfileLeaseError, match="PROFILE_IN_USE"):
            ProfileLease.acquire(profile)
    finally:
        lease.close()


def test_snapshot_is_rechecked_at_accept_commit_boundary(model_server, tmp_path, monkeypatch):
    server, url = model_server
    server.actions["snapshot-commit-fence"] = "BUY"
    clock = VirtualClock()
    runtime, _profile, _snapshots, _client, _policy, lease = _persistent(tmp_path, url, clock)
    try:
        snapshot, result = _research_one(runtime, "snapshot-commit-fence")
        coordinator = runtime._coordinator._coordinator
        submit = coordinator.submit_intent

        def corrupt_then_submit(*args, **kwargs):
            snapshot.stored_path.write_bytes(b"corrupt after entry validation")
            return submit(*args, **kwargs)

        monkeypatch.setattr(coordinator, "submit_intent", corrupt_then_submit)
        with pytest.raises(ApplicationRuntimeError):
            _accept(runtime, result, "2026-09-15")
        assert not runtime._ledger.snapshot()["orders"]
    finally:
        lease.close()


def test_confirmation_handle_replays_after_later_control(model_server, tmp_path):
    server, url = model_server
    server.actions["confirm-replay"] = "BUY"
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    try:
        _snapshot, result = _research_one(runtime, "confirm-replay")
        accepted = _accept(runtime, result, "2026-09-15")
        clock.value = "2026-09-15T16:01:00+08:00"
        evidence = _event("2026-09-15")
        receipt = runtime.confirm("confirm-replay", accepted["order_id"], evidence)
        runtime.pause("after-confirm")
        reopened = _recover(profile, snapshots, client, policy, clock, lease)
        assert reopened.confirm("confirm-replay", accepted["order_id"], evidence) == receipt
        changed = dict(evidence)
        changed["price"] = "10.01"
        with pytest.raises(ApplicationRuntimeError, match="CONFIRMATION_REPLAY_CONFLICT"):
            reopened.confirm("confirm-replay", accepted["order_id"], changed)
    finally:
        lease.close()


def test_running_runtime_rejects_ledger_rollback_before_accept(model_server, tmp_path):
    server, url = model_server
    server.actions["runtime-rollback"] = "BUY"
    clock = VirtualClock()
    runtime, profile, _snapshots, _client, _policy, lease = _persistent(tmp_path, url, clock)
    try:
        _snapshot, result = _research_one(runtime, "runtime-rollback")
        old_ledger = (profile / "paper.sqlite3").read_bytes()
        runtime.pause("persisted-runtime-pause")
        (profile / "paper.sqlite3").write_bytes(old_ledger)
        with pytest.raises(ApplicationRuntimeError, match="PAPER_SESSION_LEDGER_DIVERGED"):
            _accept(runtime, result, "2026-09-15")
        assert not runtime._ledger.snapshot()["orders"]
    finally:
        lease.close()


def test_prepared_second_acceptance_recovers_lost_final_handle(model_server, tmp_path, monkeypatch):
    server, url = model_server
    server.actions["prepared-sibling"] = "BUY"
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(
        tmp_path, url, clock, secondary=True,
    )
    try:
        snapshot = runtime.import_snapshot(
            _snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True,
        )
        result = runtime.research_snapshot(
            snapshot, task_id="prepared-sibling",
            expires_at=datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
            symbols=("600519.SH", "000001.SZ"), mode="PAPER",
        )
        _accept(runtime, result, "2026-09-15")
        monkeypatch.setattr(
            runtime._session_store, "record_acceptance",
            lambda **_kwargs: (_ for _ in ()).throw(OSError("lost final handle")),
        )
        with pytest.raises(ApplicationRuntimeError, match="ACCEPTANCE_RESULT_UNKNOWN"):
            runtime.accept_intent(
                result, instrument_id="CN.SZ.000001", target_date="2026-09-15",
                policy_id="runtime-policy@1", calendar_id="runtime-calendar@1",
            )
        assert len(runtime._ledger.snapshot()["orders"]) == 2
        reopened = _recover(profile, snapshots, client, policy, clock, lease)
        receipt = reopened.accept_intent(
            reopened.recovered_results()[0], instrument_id="CN.SZ.000001", target_date="2026-09-15",
            policy_id="runtime-policy@1", calendar_id="runtime-calendar@1",
        )
        assert receipt["state"] == "ACCEPTED"
        assert len(reopened._ledger.snapshot()["orders"]) == 2
    finally:
        lease.close()


def test_uncommitted_prepared_sibling_does_not_block_completed_sibling_recovery(
    model_server, tmp_path, monkeypatch,
):
    server, url = model_server
    server.actions["prepared-uncommitted-sibling"] = "BUY"
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(
        tmp_path, url, clock, secondary=True,
    )
    try:
        snapshot = runtime.import_snapshot(
            _snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True,
        )
        result = runtime.research_snapshot(
            snapshot, task_id="prepared-uncommitted-sibling",
            expires_at=datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
            symbols=("600519.SH", "000001.SZ"), mode="PAPER",
        )
        coordinator = runtime._coordinator._coordinator
        submit = coordinator.submit_intent
        monkeypatch.setattr(
            coordinator, "submit_intent",
            lambda *_args, **_kwargs: (_ for _ in ()).throw(OSError("before plan")),
        )
        with pytest.raises(ApplicationRuntimeError):
            _accept(runtime, result, "2026-09-15")
        monkeypatch.setattr(coordinator, "submit_intent", submit)
        second = runtime.accept_intent(
            result, instrument_id="CN.SZ.000001", target_date="2026-09-15",
            policy_id="runtime-policy@1", calendar_id="runtime-calendar@1",
        )
        reopened = _recover(profile, snapshots, client, policy, clock, lease)
        recovered = reopened.recovered_results()[0]
        assert reopened.accept_intent(
            recovered, instrument_id="CN.SZ.000001", target_date="2026-09-15",
            policy_id="runtime-policy@1", calendar_id="runtime-calendar@1",
        ) == second
        with pytest.raises(ApplicationRuntimeError, match="ACCEPTANCE_NOT_COMMITTED"):
            _accept(reopened, recovered, "2026-09-15")
        assert len(reopened._ledger.snapshot()["orders"]) == 1
    finally:
        lease.close()


def test_prepared_jobs_head_read_failure_leaves_exact_retry_usable(
    model_server, tmp_path, monkeypatch,
):
    server, url = model_server
    server.actions["prepared-jobs-read"] = "BUY"
    clock = VirtualClock()
    runtime, _profile, _snapshots, _client, _policy, lease = _persistent(tmp_path, url, clock)
    try:
        _snapshot, result = _research_one(runtime, "prepared-jobs-read")
        store = runtime._session_store
        jobs_head = store._jobs_head
        called = False

        def fail_once():
            nonlocal called
            if not called:
                called = True
                raise OSError("transient jobs tail read")
            return jobs_head()

        monkeypatch.setattr(store, "_jobs_head", fail_once)
        with pytest.raises(ApplicationRuntimeError, match="ACCEPTANCE_NOT_PREPARED"):
            _accept(runtime, result, "2026-09-15")
        assert not runtime._ledger.snapshot()["orders"]
        assert _accept(runtime, result, "2026-09-15")["state"] == "ACCEPTED"
        assert len(runtime._ledger.snapshot()["orders"]) == 1
    finally:
        lease.close()


def test_known_provisional_pause_rejects_rollback_to_older_persisted_anchor(
    model_server, tmp_path, monkeypatch,
):
    server, url = model_server
    server.actions["provisional-pause"] = "BUY"
    clock = VirtualClock()
    runtime, profile, _snapshots, _client, _policy, lease = _persistent(tmp_path, url, clock)
    try:
        _snapshot, result = _research_one(runtime, "provisional-pause")
        older_ledger = (profile / "paper.sqlite3").read_bytes()
        monkeypatch.setattr(
            runtime._session_store, "record_control",
            lambda **_kwargs: (_ for _ in ()).throw(OSError("lost control handle")),
        )
        with pytest.raises(ApplicationRuntimeError, match="CONTROL_RESULT_UNKNOWN"):
            runtime.pause("provisional-pause")
        assert runtime._ledger.snapshot()["new_enabled"] is False
        assert runtime._session_store.provisional_ledger_anchor() is not None
        (profile / "paper.sqlite3").write_bytes(older_ledger)
        with pytest.raises(ApplicationRuntimeError, match="PAPER_SESSION_LEDGER_DIVERGED"):
            _accept(runtime, result, "2026-09-15")
        assert not runtime._ledger.snapshot()["orders"]
    finally:
        lease.close()


def test_session_profile_binding_rebind_preserves_business_and_jobs_history(
    model_server, tmp_path,
):
    from aq_next.persistence.profile_backup import _v8_source_root_identity

    _server, url = model_server
    clock = VirtualClock()
    runtime, source_profile, _snapshots, _client, _policy, source_lease = _persistent(
        tmp_path, url, clock,
    )
    try:
        _snapshot, _result = _research_one(runtime, "session-profile-rebind")
        _uat_identity, _uat_refs, _uat_final = _record_uat_bundle(
            runtime._session_store, candidate="f" * 64,
            first_attempt=600, decision="ACCEPT",
        )
        source_uat = runtime._session_store.read_user_uat_records()
        assert source_uat["final_acceptances"][0]["profile_binding_status"] == "CURRENT"
        account_id = runtime._ledger.snapshot()["account_id"]
        with source_lease.snapshot_barrier() as source_cut:
            source_owner_row = runtime._session_store.capture_profile_backup_v8_cut_owner_row(
                snapshot_cut=source_cut,
                expected_account_id=account_id,
            )
            source_root_identity = _v8_source_root_identity(source_lease)
            source_generation = source_cut.generation

        source_metadata, source_rows, _source_head, _source_previous = (
            runtime._session_store._read_verified()
        )
        source_jobs_path = source_profile / "jobs.sqlite3"
        source_session_path = source_profile / PaperSessionStore.FILE_NAME
        target_profile = tmp_path / "restored-profile"
        target_profile.mkdir()
        shutil.copy2(source_session_path, target_profile / PaperSessionStore.FILE_NAME)
        shutil.copy2(source_jobs_path, target_profile / "jobs.sqlite3")
        target_lease = _lease_support.at(target_profile)
        target_binding = _session_profile_binding(target_profile)
        source_binding = _session_profile_binding(source_profile)
        assert source_binding != target_binding

        def jobs_snapshot():
            with sqlite3.connect(
                target_profile / PaperSessionStore.FILE_NAME,
                timeout=10,
                isolation_level=None,
            ) as db:
                db.execute(
                    "ATTACH DATABASE ? AS coordinator",
                    (str(target_profile / "jobs.sqlite3"),),
                )
                db.execute("BEGIN")
                try:
                    value = PaperSessionStore._profile_backup_v8_rebind_jobs_snapshot(db)
                    db.rollback()
                    return value
                except BaseException:
                    if db.in_transaction:
                        db.rollback()
                    raise

        jobs_before = jobs_snapshot()
        with target_lease.snapshot_barrier() as operation_cut:
            operation_generation = operation_cut.generation
        rebinding = _session_make_owner_rebinding(
            source_binding=source_binding,
            target_binding=target_binding,
            source_proof_sha256=_session_digest(source_owner_row),
            target_lease_generation=operation_generation,
        )
        with target_lease.commit_operation():
            PaperSessionStore._profile_backup_v8_apply_path_rebind(
                target_profile_lease=target_lease,
                source_binding=source_binding,
                target_binding=target_binding,
                owner_rebinding=rebinding,
                source_proof_sha256=_session_digest(source_owner_row),
            )

        target_store = PaperSessionStore(
            target_profile,
            profile_lease=target_lease,
            configuration_digest=source_metadata["configuration_digest"],
        )
        target_metadata, target_rows, _target_head, _target_previous = target_store._read_verified()
        target_uat = target_store.read_user_uat_records()
        assert target_uat["scope"]["profile_binding"] == target_binding
        assert target_uat["assessment"] == "USER_REPORTED_ONLY"
        assert len(target_uat["task_confirmations"]) == 6
        assert len(target_uat["final_acceptances"]) == 1
        assert all(
            item["profile_binding_status"] == "NOT_CURRENT"
            and item["rebind_history_source"]["verified"] is True
            for item in target_uat["task_confirmations"] + target_uat["final_acceptances"]
        )
        assert target_uat["final_acceptances"][0]["candidate_fingerprint"] == "f" * 64
        assert target_uat["final_acceptances"][0]["decision"] == "ACCEPT"
        assert target_uat["final_acceptances"][0]["residuals"] == source_uat[
            "final_acceptances"
        ][0]["residuals"]
        assert target_uat["final_acceptances"][0]["task_attempt_refs"] == source_uat[
            "final_acceptances"
        ][0]["task_attempt_refs"]
        assert [
            (item["task_id"], item["attempt_id"], item["operation_receipt_ref"],
             item["operation_receipt_sha256"], item["content_receipt_ref"],
             item["content_receipt_sha256"], item["report_sha256"])
            for item in target_uat["task_confirmations"]
        ] == [
            (item["task_id"], item["attempt_id"], item["operation_receipt_ref"],
             item["operation_receipt_sha256"], item["content_receipt_ref"],
             item["content_receipt_sha256"], item["report_sha256"])
            for item in source_uat["task_confirmations"]
        ]
        assert target_uat["final_acceptances"][0]["technical_acceptance_sha256"] == "a" * 64
        assert target_uat["final_acceptances"][0]["natural_observation_sha256"] == "b" * 64
        invariant_metadata = {
            "session_id", "account_id", "mode", "strategy_version",
            "configuration_digest", "ledger_binding_hash", "initial_ledger_version",
            "initial_ledger_state_hash", "jobs_file", "jobs_binding_token",
            "broker_capability", "live_capability",
        }
        assert {key: source_metadata[key] for key in invariant_metadata} == {
            key: target_metadata[key] for key in invariant_metadata
        }
        assert target_metadata["profile_binding"] == target_binding
        assert target_metadata["owner_path_rebindings"] == [asdict(rebinding)]
        assert len(source_rows) == len(target_rows) == 8
        for source_row, target_row in zip(source_rows, target_rows, strict=True):
            assert (source_row[0], source_row[1], source_row[4]) == (
                target_row[0], target_row[1], target_row[4],
            )
            source_body, target_body = source_row[2], target_row[2]
            assert {
                key: value for key, value in source_body.items() if key != "binding"
            } == {
                key: value for key, value in target_body.items() if key != "binding"
            }
            assert source_body["binding"]["profile_binding"] == source_binding
            assert target_body["binding"]["profile_binding"] == target_binding
            assert {
                key: value for key, value in source_body["binding"].items()
                if key != "profile_binding"
            } == {
                key: value for key, value in target_body["binding"].items()
                if key != "profile_binding"
            }

        jobs_after = jobs_snapshot()
        before_pointer = jobs_before["pointer"]
        after_pointer = jobs_after["pointer"]
        assert jobs_after["jobs"] == jobs_before["jobs"]
        assert jobs_after["events"] == jobs_before["events"]
        assert after_pointer[0] == before_pointer[0]
        assert after_pointer[1] == before_pointer[1]
        assert after_pointer[2] == before_pointer[2]
        assert after_pointer[3] != before_pointer[3]
        assert after_pointer[4:] == before_pointer[4:]
        with target_lease.snapshot_barrier() as current_cut:
            assert operation_generation < current_cut.generation
        assert source_generation > 0

        # A retry after the owner commit must work in a fresh process by
        # cold-verifying the signed source and the exact durable hop.
        retry_payload = tmp_path / "session-rebind-retry.json"
        retry_payload.write_text(json.dumps({
            "source_path": str(source_session_path),
            "source_jobs_path": str(source_jobs_path),
            "target_profile": str(target_profile),
            "source_binding": source_binding,
            "target_binding": target_binding,
            "source_owner_row": source_owner_row,
            "source_root_identity": source_root_identity,
            "source_lease_generation": source_generation,
        }), encoding="utf-8")
        target_lease.close()
        retry_script = """
import json
import sys
from dataclasses import asdict
from pathlib import Path
from aq_next.paper_session import PaperSessionStore
from aq_next.persistence.profile_lease import ProfileLease

payload = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
lease = ProfileLease.acquire(payload["target_profile"])
try:
    result = PaperSessionStore._profile_backup_v8_verify_existing_rebinding(
        source_path=Path(payload["source_path"]),
        source_jobs_path=Path(payload["source_jobs_path"]),
        target_profile_lease=lease,
        source_binding=payload["source_binding"],
        target_binding=payload["target_binding"],
        source_owner_row=payload["source_owner_row"],
        source_root_identity=payload["source_root_identity"],
        source_lease_generation=payload["source_lease_generation"],
    )
    print(json.dumps(asdict(result), sort_keys=True))
finally:
    lease.close()
"""
        retry_process = subprocess.run(
            [sys.executable, "-c", retry_script, str(retry_payload)],
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True,
            check=False,
            text=True,
            timeout=30,
        )
        assert retry_process.returncode == 0, retry_process.stderr
        assert json.loads(retry_process.stdout) == asdict(rebinding)
        target_lease = _lease_support.at(target_profile)

        def retry_existing_hop():
            return PaperSessionStore._profile_backup_v8_verify_existing_rebinding(
                source_path=source_session_path,
                source_jobs_path=source_jobs_path,
                target_profile_lease=target_lease,
                source_binding=source_binding,
                target_binding=target_binding,
                source_owner_row=source_owner_row,
                source_root_identity=source_root_identity,
                source_lease_generation=source_generation,
            )

        def assert_retry_rejects_jobs_change(mutate, error_code):
            nonlocal target_lease
            jobs_before_mutation = (target_profile / "jobs.sqlite3").read_bytes()
            target_lease.close()
            try:
                with sqlite3.connect(target_profile / "jobs.sqlite3") as db:
                    mutate(db)
                target_lease = _lease_support.at(target_profile)
                with pytest.raises(PaperSessionError, match=error_code):
                    retry_existing_hop()
            finally:
                try:
                    target_lease.close()
                finally:
                    (target_profile / "jobs.sqlite3").write_bytes(jobs_before_mutation)
                    target_lease = _lease_support.at(target_profile)

        def change_pointer_token(db):
            token = db.execute(
                "SELECT token FROM paper_session_binding WHERE id=1",
            ).fetchone()[0]
            changed_token = ("0" if token[0] != "0" else "1") + token[1:]
            cursor = db.execute(
                "UPDATE paper_session_binding SET token=? WHERE id=1",
                (changed_token,),
            )
            assert cursor.rowcount == 1

        def change_job_projection(db):
            key, plan = db.execute(
                "SELECT key,plan FROM jobs ORDER BY key LIMIT 1",
            ).fetchone()
            db.execute("UPDATE jobs SET plan=? WHERE key=?", (plan + " ", key))

        def change_event_chain(db):
            sequence, plan = db.execute(
                "SELECT seq,plan FROM job_events ORDER BY seq LIMIT 1",
            ).fetchone()
            db.execute(
                "UPDATE job_events SET plan=? WHERE seq=?",
                (plan + " ", sequence),
            )

        assert_retry_rejects_jobs_change(
            change_pointer_token, "PAPER_SESSION_REBIND_COORDINATOR_POINTER_INVALID",
        )
        assert_retry_rejects_jobs_change(
            change_job_projection, "PAPER_SESSION_REBIND_COORDINATOR_PROJECTION_INVALID",
        )
        assert_retry_rejects_jobs_change(
            change_event_chain, "PAPER_SESSION_REBIND_COORDINATOR_CHAIN_INVALID",
        )
        assert retry_existing_hop() == rebinding
    finally:
        source_lease.close()


def _public_restore_adoption_case(tmp_path, monkeypatch):
    from aq_next import runtime_paths
    from aq_next.paper_bootstrap import (
        bootstrap_workbench_for,
        create_bootstrap_application,
    )
    from aq_next.persistence.profile_backup import (
        capture_profile_backup_v8,
        verify_profile_backup,
    )
    from aq_next.persistence.profile_cut_authority import ProfileCutAuthority
    from aq_next.persistence.profile_restore_stage import (
        restore_profile_backup_to_stage,
    )

    run = tmp_path / "public-restore-adoption"
    run.mkdir()
    user_data = run / "user-data"
    user_data.mkdir()
    monkeypatch.setattr(runtime_paths, "user_data_dir", lambda: user_data)
    authority = ProfileCutAuthority.open(run / "authority")
    authority.initialize()

    source = run / "source-profile"
    source.mkdir()
    bundles = run / "bundles"
    bundles.mkdir()
    with ProfileLease.acquire(source) as source_lease:
        app = create_bootstrap_application(source, source_lease)
        try:
            bench = bootstrap_workbench_for(app)
            initialized = bench.execute(
                "initialize_account",
                {"command_key": "session-adoption-init", "initial_cash": "100000.00"},
            )
            assert initialized["status"] == "INITIALIZED"
            derived = bench.execute(
                "derive_account_configuration",
                {"minimal": {
                    "symbols": ["600519.SH"],
                    "strategy_version": "paper-default@1",
                    "model_name": "controlled-no-inference",
                    "model_provider_id": "openai-compatible",
                    "trading_days": ["2026-09-28", "2026-09-29"],
                }},
            )
            assert derived["status"] == "DERIVED"
            configured = bench.execute(
                "configure_account",
                {"command_key": "session-adoption-config", "configuration": derived["configuration"]},
            )
            assert configured["status"] == "CONFIGURED"
            assembled = bench.execute(
                "assemble_account", {"command_key": "session-adoption-assemble"},
            )
            assert assembled["status"] == "ASSEMBLED"
            receipt = capture_profile_backup_v8(
                profile_lease=source_lease,
                destination_parent=bundles,
                profile_cut_authority=authority,
                timeout_seconds=10,
            )
            assert receipt.cut_receipt is not None
        finally:
            app.close()

    bundle = Path(receipt.bundle_path)
    cold = verify_profile_backup(
        bundle, expected_manifest_sha256=receipt.manifest_sha256,
    )
    assert cold.status == "PASS"
    target = run / "target"
    restored = restore_profile_backup_to_stage(
        target_profile_id=receipt.cut_receipt.profile_id,
        bundle_dir=bundle,
        destination_profile_root=target,
        expected_manifest_sha256=receipt.manifest_sha256,
        profile_cut_authority=authority,
        cut_receipt=receipt.cut_receipt,
    )
    assert restored == target
    return authority, bundle, target, receipt.cut_receipt.profile_id, initialized["account_id"]


def _tamper_session_id_with_valid_metadata_binding(session_path: Path) -> None:
    with sqlite3.connect(session_path, isolation_level=None) as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT body FROM metadata WHERE id=1").fetchone()
        assert row is not None
        metadata = json.loads(row[0])
        metadata.pop("binding_hash")
        metadata["session_id"] = "paper-" + "f" * 32
        metadata["binding_hash"] = _session_digest(metadata)
        encoded = json.dumps(
            metadata,
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        cursor = db.execute("UPDATE metadata SET body=? WHERE id=1", (encoded,))
        assert cursor.rowcount == 1
        db.commit()
    with sqlite3.connect(
        f"file:{session_path.resolve().as_posix()}?mode=ro", uri=True,
    ) as db:
        verified, _rows, _head, _previous = PaperSessionStore._verify_db(db)
    assert verified["session_id"] == metadata["session_id"]


def test_public_restore_adoption_accepts_owner_rebound_session_and_revalidates(
    tmp_path, monkeypatch,
):
    from aq_next.providers.budgeted import BudgetStore, BudgetedProviderError
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.persistence.profile_cut_authority import ProfileCutAuthority

    authority, bundle, target, profile_id, account_id = _public_restore_adoption_case(
        tmp_path, monkeypatch,
    )
    assert type(authority) is ProfileCutAuthority
    original_budget_successor_assert = (
        BudgetStore.assert_profile_backup_v8_owner_successor_row_current
    )
    issued_budget_rows = []

    def observe_budget_successor_assert(cls, value, **kwargs):
        assert weakref.ref(value)() is value
        result = original_budget_successor_assert(value, **kwargs)
        if not issued_budget_rows:
            issued_budget_rows.append((value, kwargs))
            reconstructed = replace(value)
            with pytest.raises(
                BudgetedProviderError,
                match="BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_STALE",
            ):
                original_budget_successor_assert(reconstructed, **kwargs)
        return result

    monkeypatch.setattr(
        BudgetStore,
        "assert_profile_backup_v8_owner_successor_row_current",
        classmethod(observe_budget_successor_assert),
    )
    with ProfileLease.acquire(target) as target_lease:
        app = create_bootstrap_application(target, target_lease)
        try:
            grant = app.load_restore_target_grant(
                profile_cut_authority=authority, bundle_dir=bundle,
            )
            migration = app.record_profile_restore_adoption(
                profile_cut_authority=authority, bundle_dir=bundle,
            )
            checked = authority.revalidate_migration(
                migration,
                bundle_dir=bundle,
                target_profile_lease=target_lease,
            )
            assert grant.account_id == migration.account_id == account_id
            assert grant.grant_id == migration.grant_id
            assert migration.profile_id == profile_id
            assert checked.record.migration_id == migration.migration_id
            assert app.restore_marker_status() == "PENDING"
        finally:
            app.close()
    assert issued_budget_rows
    expired_row, expired_kwargs = issued_budget_rows[0]
    with pytest.raises(
        BudgetedProviderError,
        match="BUDGET_PROFILE_BACKUP_OWNER_SUCCESSOR_STALE",
    ):
        original_budget_successor_assert(expired_row, **expired_kwargs)


def test_public_restore_adoption_rejects_valid_session_semantic_tamper(
    tmp_path, monkeypatch,
):
    from aq_next.paper_bootstrap import (
        BootstrapApplicationError,
        create_bootstrap_application,
    )
    from aq_next.persistence.profile_cut_authority import ProfileCutAuthority

    authority, bundle, target, _profile_id, _account_id = _public_restore_adoption_case(
        tmp_path, monkeypatch,
    )
    assert type(authority) is ProfileCutAuthority
    with ProfileLease.acquire(target) as target_lease:
        app = create_bootstrap_application(target, target_lease)
        try:
            app.load_restore_target_grant(
                profile_cut_authority=authority, bundle_dir=bundle,
            )
            _tamper_session_id_with_valid_metadata_binding(
                target / PaperSessionStore.FILE_NAME,
            )
            with pytest.raises(BootstrapApplicationError) as raised:
                app.record_profile_restore_adoption(
                    profile_cut_authority=authority, bundle_dir=bundle,
                )
            assert raised.value.code == "PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED"
            chain = []
            current = raised.value
            while current is not None:
                chain.append(getattr(current, "code", None))
                current = current.__cause__ or current.__context__
            assert any(
                type(code) is str
                and code.endswith("PROFILE_BACKUP_SESSION_OWNER_REBIND_TARGET_MISMATCH")
                for code in chain
            )
            assert app.restore_marker_status() == "PENDING"
        finally:
            app.close()


def test_session_successor_uses_fresh_lease_cut_not_historical_rebind_generation(
    tmp_path, monkeypatch,
):
    from aq_next.paper_session import _session_validate_owner_rebinding_history
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.persistence.profile_cut_authority import (
        ProfileCutAuthority,
        ProfileCutAuthorityError,
    )

    authority, bundle, target, _profile_id, _account_id = _public_restore_adoption_case(
        tmp_path, monkeypatch,
    )
    assert type(authority) is ProfileCutAuthority

    with ProfileLease.acquire(target) as original_lease:
        app = create_bootstrap_application(target, original_lease)
        try:
            grant = app.load_restore_target_grant(
                profile_cut_authority=authority, bundle_dir=bundle,
            )
            receipt = authority.load_profile_cut(grant.cut_id)
            revalidation = authority.revalidate_restore_target(
                grant,
                receipt,
                bundle_dir=bundle,
                target_profile_lease=original_lease,
            )
            source_session_row = next(
                row for row in revalidation.source_evidence.owners
                if row.owner_id == "PaperSessionStore"
            )
            try:
                authority.record_restore_adoption(
                    grant,
                    receipt,
                    bundle_dir=bundle,
                    target_profile_lease=original_lease,
                )
            except ProfileCutAuthorityError as exc:
                # The separate Coordinator owner can still block the full cut.
                assert exc.code == "PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED"
        finally:
            app.close()

    with sqlite3.connect(
        f"file:{(target / PaperSessionStore.FILE_NAME).resolve().as_posix()}?mode=ro",
        uri=True,
    ) as db:
        persisted, _rows, _head, _previous = PaperSessionStore._verify_db(db)
    history = _session_validate_owner_rebinding_history(persisted)
    assert history
    historical_rebinding = history[-1]
    assert historical_rebinding.target_lease_generation > 0

    with ProfileLease.acquire(target) as fresh_lease:
        with fresh_lease.snapshot_barrier() as fresh_cut:
            assert historical_rebinding.target_lease_generation > fresh_cut.generation
            current = PaperSessionStore.verify_profile_backup_v8_owner_successor(
                authority_verified_cut_evidence=revalidation,
                authority_verified_owner_row=source_session_row,
                restore_target_grant=grant,
                bundle_dir=bundle,
                target_profile_lease=fresh_lease,
                target_snapshot_cut=fresh_cut,
            )
            assert current.checkpoint_row.path_rebindings == (historical_rebinding,)
            PaperSessionStore.assert_profile_backup_v8_owner_successor_row_current(
                current,
                authority_verified_cut_evidence=revalidation,
                restore_target_grant=grant,
                target_profile_lease=fresh_lease,
                target_snapshot_cut=fresh_cut,
            )
        with pytest.raises(PaperSessionError, match="PAPER_SESSION_OWNER_SUCCESSOR_STALE"):
            PaperSessionStore.assert_profile_backup_v8_owner_successor_row_current(
                current,
                authority_verified_cut_evidence=revalidation,
                restore_target_grant=grant,
                target_profile_lease=fresh_lease,
                target_snapshot_cut=fresh_cut,
            )


def test_accept_pending_durability_bridge_is_exact_and_rollback_safe(
    model_server, tmp_path, monkeypatch,
):
    from aq_next.persistence.ledger import anchor_state

    server, url = model_server
    server.actions.update({
        "durability-bridge-success": "BUY",
        "durability-bridge-tampered": "BUY",
    })
    clock = VirtualClock()
    runtime, _profile, _snapshots, _client, _policy, lease = _persistent(
        tmp_path, url, clock,
    )
    ledger = runtime._ledger
    store = runtime._session_store
    initial_fault = ledger.fault
    original_proof_validator = ledger._validate_pending_durability_commit_proof
    captured_proofs = []
    foreign_proof_rejected = []

    def validate_proof(proof, *, stage):
        if stage == "PENDING":
            foreign = object.__new__(type(proof))
            for name in type(proof).__slots__:
                object.__setattr__(foreign, name, getattr(proof, name))
            with pytest.raises(LedgerError, match="LEDGER_PENDING_DURABILITY_PROOF_INVALID"):
                original_proof_validator(foreign, stage=stage)
            foreign_proof_rejected.append(True)
            captured_proofs.append(proof)
        return original_proof_validator(proof, stage=stage)

    monkeypatch.setattr(ledger, "_validate_pending_durability_commit_proof", validate_proof)
    pending_observations = []

    def observe_fault(stage):
        if stage == "before_commit":
            state = ledger.snapshot()
            pending_keys = state.get("timing_pending", [])
            if pending_keys:
                key = pending_keys[0]
                receipt = ledger.command_receipt(key)
                assert receipt["status"] == "PENDING"
                assert store.provisional_ledger_anchor() == (
                    state["version"], _session_digest(anchor_state(state)),
                )
                acceptance_key = "acceptance:" + result.result_id + ":CN.SH.600519"
                _meta, rows = store.load()
                assert acceptance_key not in {row[0] for row in rows}
                pending_observations.append((key, receipt["result"]["version"]))
        return initial_fault(stage)

    ledger.fault = observe_fault
    try:
        _snapshot, result = _research_one(runtime, "durability-bridge-success")
        accepted = _accept(runtime, result, "2026-09-15")
        assert accepted["state"] == "ACCEPTED"
        assert len(pending_observations) == 1
        assert pending_observations[0][1] == accepted["version"]
        assert foreign_proof_rejected == [True]
        assert len(captured_proofs) == 1
        with pytest.raises(LedgerError, match="LEDGER_PENDING_DURABILITY_PROOF_INVALID"):
            original_proof_validator(captured_proofs[0], stage="PENDING")
        _meta, rows = store.load()
        assert "acceptance:" + result.result_id + ":CN.SH.600519" in {row[0] for row in rows}
        assert store.provisional_ledger_anchor() is None

        _snapshot, changed_result = _research_one(runtime, "durability-bridge-tampered")
        coordinator = runtime._coordinator
        original_anchor_check = coordinator._assert_session_ledger_anchor
        anchor_rejections = []

        def tracked_anchor_check():
            try:
                return original_anchor_check()
            except ApplicationRuntimeError as exc:
                anchor_rejections.append(exc.code)
                raise

        monkeypatch.setattr(coordinator, "_assert_session_ledger_anchor", tracked_anchor_check)

        def tamper_provisional(stage):
            if stage == "before_commit":
                state = ledger.snapshot()
                if state.get("timing_pending"):
                    forged = dict(state)
                    forged["cash"] = "999999999.00"
                    store.note_provisional_ledger_state(forged)
            return initial_fault(stage)

        ledger.fault = tamper_provisional
        with pytest.raises(ApplicationRuntimeError):
            _accept(runtime, changed_result, "2026-09-15")
        assert "PAPER_SESSION_LEDGER_DIVERGED" in anchor_rejections
        assert len(captured_proofs) == 2
        assert foreign_proof_rejected == [True, True]
        for proof in captured_proofs:
            with pytest.raises(LedgerError, match="LEDGER_PENDING_DURABILITY_PROOF_INVALID"):
                original_proof_validator(proof, stage="PENDING")
        assert store.provisional_ledger_anchor() is None
        _meta, rows = store.load()
        assert "acceptance:" + changed_result.result_id + ":CN.SH.600519" not in {
            row[0] for row in rows
        }
        assert ledger.snapshot()["timing_pending"]
    finally:
        lease.close()
