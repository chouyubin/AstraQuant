"""CONTROLLED: real original stores, loopback research, isolated leased profiles."""
from copy import deepcopy
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import hashlib
import json
import sqlite3

import pytest

from aq_next.execution.round_attribution import diagnose_round_attribution, RoundAttributionError
from aq_next.persistence.ledger import canonical, LedgerError, OrderTerms
from aq_next.runtime import ApplicationRuntimeError
from test_round_attribution import historical_round, original_rows
from test_runtime_chain import model_server
from test_paper_session import _recover
from test_paper_session import CONFIGURATION_DIGEST
from aq_next.paper_session import recover_paper_runtime, PaperSessionError
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.execution.coordinator import PaperCoordinator
from test_runtime_chain import CALENDAR
from test_runtime_chain import _snapshot_bytes
from datetime import datetime
from test_paper_scheduler import _clock
from aq_next.paper_application import _research_outcome, _acceptance_receipt_summary
from test_ledger_round_quota import admission
from test_paper_risk_chain_b import bind, save
from aq_next.paper_scheduler import PaperScheduler

import os
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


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


def preview(runtime, scheduler, *, key="controlled-maintenance"):
    report = diagnose_round_attribution(runtime, scheduler)
    row = next(row for row in report["rows"] if row["status"] == "ROUND_SOURCE_PROVEN")
    return dict(order_id=row["order_id"], proof_digest=row["proof"]["proof_digest"],
                expected_ledger_version=report["ledger_version"], command_key=key)


def maintain(runtime, scheduler, request):
    return runtime.record_round_attribution(scheduler=scheduler, **request)


@pytest.mark.parametrize("state", ["accepted", "filled", "cancelled", "paused"])
def test_source_maintenance_preserves_finance_and_original_receipts_then_reopens(tmp_path, model_server, state):
    with historical_round(tmp_path, model_server, confirmed=state == "filled") as (runtime, scheduler, saved, env):
        order_id = saved["accepted"]["order_id"]
        if state == "cancelled":
            runtime.cancel_order(command_key="before-maintenance-cancel", order_id=order_id)
        if state == "paused":
            runtime.pause("before-maintenance-pause", cancel_pending=False)
        request = preview(runtime, scheduler)
        before = runtime._ledger.snapshot()
        rows_before = original_rows(env[0])
        expected_versions = dict(runtime._result_expected_versions)
        receipt = maintain(runtime, scheduler, request)
        after = runtime._ledger.snapshot()
        assert receipt["status"] == "RECORDED_SOURCE_ONLY" and receipt["historical_risk_approved"] is False
        assert receipt["new_orders_authorized"] is False and receipt["version"] == before["version"] + 1
        restored = deepcopy(after)
        proof = restored["orders"][order_id].pop("historical_round_attribution")
        restored["version"] = before["version"]
        assert restored == before
        commands_after = dict((row[0], row[1:]) for row in original_rows(env[0])[("paper.sqlite3", "commands")])
        assert all(commands_after[row[0]] == row[1:] for row in rows_before[("paper.sqlite3", "commands")])
        assert runtime._result_expected_versions == expected_versions, "maintenance cannot refresh research execution versions"
        usage = runtime._ledger.quota_view(proof["round_key"])
        terms = before["orders"][order_id]["terms"]
        assert usage["orders_used"] == 1
        assert usage["total_qty"] == (0 if state == "cancelled" else terms["quantity"])
        assert Decimal(usage["buy_amount"]) == (0 if state == "cancelled" else Decimal(terms["limit_price"]) * terms["quantity"])
        assert usage["risk_policy_version"] is None, "historical Risk was never approved"
        before_replay = original_rows(env[0])
        assert maintain(runtime, scheduler, request) == receipt
        assert original_rows(env[0]) == before_replay
        profile, snapshots, client, policy, clock, lease = env
        recovered = _recover(profile, snapshots, client, policy, clock, lease)
        report = diagnose_round_attribution(recovered, scheduler)
        assert report["rows"][0]["status"] == "ROUND_SOURCE_RECORDED" and report["quota_history_code"] is None
        assert report["repair_available"] is False
        assert recovered._ledger.snapshot() == after and maintain(recovered, scheduler, request) == receipt


@pytest.mark.parametrize("field,value", [("proof_digest", "f" * 64), ("expected_ledger_version", 999),
                                        ("order_id", "other-order"), ("expected_ledger_version", True)])
def test_stale_preview_and_invalid_scalars_have_no_owner_writes(tmp_path, model_server, field, value):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, env):
        request = preview(runtime, scheduler)
        request[field] = value
        before = original_rows(env[0])
        with pytest.raises(RoundAttributionError):
            maintain(runtime, scheduler, request)
        assert original_rows(env[0]) == before


def test_same_key_payload_conflict_and_other_key_cannot_attribute_twice(tmp_path, model_server):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, env):
        request = preview(runtime, scheduler)
        maintain(runtime, scheduler, request)
        before = original_rows(env[0])
        with pytest.raises(RoundAttributionError, match="IDEMPOTENCY_CONFLICT"):
            maintain(runtime, scheduler, dict(request, proof_digest="f" * 64))
        with pytest.raises(RoundAttributionError):
            maintain(runtime, scheduler, dict(request, command_key="other-maintenance", expected_ledger_version=request["expected_ledger_version"] + 1))
        assert original_rows(env[0]) == before
        assert runtime._ledger.quota_view(diagnose_round_attribution(runtime, scheduler)["rows"][0]["round_key"])["orders_used"] == 1


@pytest.mark.parametrize("stage", ["after_state", "after_command", "before_commit", "after_round_attribution_commit", "final_handle"])
def test_maintenance_fault_reopens_without_reexecuting_ledger(tmp_path, model_server, monkeypatch, stage):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, env):
        request = preview(runtime, scheduler)
        before = runtime._ledger.snapshot()
        fired = False
        def fault(at):
            nonlocal fired
            if at == stage and not fired:
                fired = True
                raise RuntimeError("CONTROLLED_MAINTENANCE_FAULT")
        original_final = runtime._session_store.record_round_attribution
        if stage == "final_handle":
            monkeypatch.setattr(runtime._session_store, "record_round_attribution",
                                lambda **_kwargs: (_ for _ in ()).throw(RuntimeError("CONTROLLED_MAINTENANCE_FAULT")))
        else:
            runtime._ledger.fault = fault
        with pytest.raises(RuntimeError, match="CONTROLLED_MAINTENANCE_FAULT"):
            maintain(runtime, scheduler, request)
        runtime._ledger.fault = lambda _stage: None
        monkeypatch.setattr(runtime._session_store, "record_round_attribution", original_final)
        committed = stage in {"after_round_attribution_commit", "final_handle"}
        if committed:
            assert runtime._pending_attribution_recovery_repairs
            with pytest.raises(ApplicationRuntimeError, match="RECOVERY_REPAIR_REQUIRED"):
                runtime.cancel_order(command_key="forbidden-gap-cancel", order_id=request["order_id"])
            assert diagnose_round_attribution(runtime, scheduler)["rows"][0]["status"] == "ROUND_MAINTENANCE_PENDING"
        else:
            assert runtime._ledger.snapshot() == before
        profile, snapshots, client, policy, clock, lease = env
        loaded_before = original_rows(profile)
        recovered = _recover(profile, snapshots, client, policy, clock, lease)
        if committed:
            assert original_rows(profile)[("paper.sqlite3", "commands")] == loaded_before[("paper.sqlite3", "commands")]
            assert original_rows(profile)[("paper.sqlite3", "audit")] == loaded_before[("paper.sqlite3", "audit")]
        receipt = maintain(recovered, scheduler, request)
        assert receipt["version"] == before["version"] + 1
        assert recovered._ledger.quota_view(diagnose_round_attribution(recovered, scheduler)["rows"][0]["round_key"])["orders_used"] == 1


@pytest.mark.parametrize("kind", ["ROUND_ATTRIBUTION_PREPARED", "ROUND_ATTRIBUTION"])
@pytest.mark.parametrize("append_plan", [False, True])
def test_handle_to_jobs_anchor_gap_is_exactly_recovered_without_finance_replay(tmp_path, model_server, monkeypatch, kind, append_plan):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, env):
        request = preview(runtime, scheduler)
        store = runtime._session_store
        update = store._update_jobs_anchor
        fired = False
        def interrupted(previous, current):
            nonlocal fired
            _meta, rows = store.load()
            if not fired and max(rows, key=lambda row: row[4])[1] == kind:
                fired = True
                if append_plan:
                    runtime._coordinator._coordinator._saved_plan("controlled-concurrent-plan", {"action": "NOT_EXECUTED"}, lambda: {"version": 0})
                raise RuntimeError("CONTROLLED_JOBS_POINTER_GAP")
            return update(previous, current)
        monkeypatch.setattr(store, "_update_jobs_anchor", interrupted)
        with pytest.raises(RuntimeError, match="CONTROLLED_JOBS_POINTER_GAP"):
            maintain(runtime, scheduler, request)
        profile, snapshots, client, policy, clock, lease = env
        before = original_rows(profile)
        recovered = _recover(profile, snapshots, client, policy, clock, lease)
        assert original_rows(profile)[("paper.sqlite3", "audit")] == before[("paper.sqlite3", "audit")]
        assert original_rows(profile)[("paper.sqlite3", "commands")] == before[("paper.sqlite3", "commands")]
        assert maintain(recovered, scheduler, request)["status"] == "RECORDED_SOURCE_ONLY"


def test_append_only_plan_between_handle_sampling_and_anchor_update_is_safe(tmp_path, model_server, monkeypatch):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, env):
        update = runtime._session_store._update_jobs_anchor
        calls = 0
        def interleave(previous, current):
            nonlocal calls
            calls += 1
            runtime._coordinator._coordinator._saved_plan("controlled-plan-" + str(calls), {"action": "NOT_EXECUTED"}, lambda: {"version": 0})
            return update(previous, current)
        monkeypatch.setattr(runtime._session_store, "_update_jobs_anchor", interleave)
        maintain(runtime, scheduler, preview(runtime, scheduler))
        profile, snapshots, client, policy, clock, lease = env
        recovered = _recover(profile, snapshots, client, policy, clock, lease)
        assert diagnose_round_attribution(recovered, scheduler)["rows"][0]["status"] == "ROUND_SOURCE_RECORDED"


def test_unexplained_later_ledger_mutation_cannot_close_the_missing_final_gap(tmp_path, model_server, monkeypatch):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, env):
        request = preview(runtime, scheduler)
        monkeypatch.setattr(runtime._session_store, "record_round_attribution",
                            lambda **_kwargs: (_ for _ in ()).throw(RuntimeError("CONTROLLED_FINAL_GAP")))
        with pytest.raises(RuntimeError, match="CONTROLLED_FINAL_GAP"):
            maintain(runtime, scheduler, request)
        runtime._ledger.control("unexplained-raw-control", runtime._ledger.snapshot()["version"], "pause")
        profile, snapshots, client, policy, clock, lease = env
        before = original_rows(profile)
        with pytest.raises(ApplicationRuntimeError, match="RECOVERY_FAILED"):
            _recover(profile, snapshots, client, policy, clock, lease)
        assert original_rows(profile) == before


@pytest.mark.parametrize("change", ["remove_field", "extra_proof", "different_round", "renamed_audit"])
def test_loader_rejects_attribution_tampering_even_with_rehashed_current_state(tmp_path, model_server, change):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, env):
        request = preview(runtime, scheduler)
        maintain(runtime, scheduler, request)
        with sqlite3.connect(env[0] / "paper.sqlite3") as db:
            state = json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])
            order = state["orders"][request["order_id"]]
            if change == "remove_field":
                order.pop("historical_round_attribution")
            elif change == "extra_proof":
                order["historical_round_attribution"]["extra"] = "forged"
            elif change == "different_round":
                order["historical_round_attribution"]["round_key"] = "forged-round"
            db.execute("UPDATE state SET body=? WHERE id=1", (canonical(state),))
            rows = db.execute("SELECT seq,body FROM audit ORDER BY seq").fetchall()
            prior = "0" * 64
            for index, (seq, raw) in enumerate(rows):
                event = json.loads(raw)
                if index == len(rows) - 1:
                    event["state_hash"] = hashlib.sha256(canonical(state).encode()).hexdigest()
                    if change == "renamed_audit":
                        event["action"] = "FORGED_DIAGNOSTIC"
                raw = canonical(event)
                digest = hashlib.sha256((prior + raw).encode()).hexdigest()
                db.execute("UPDATE audit SET body=?,previous=?,digest=? WHERE seq=?", (raw, prior, digest, seq))
                prior = digest
        with pytest.raises(LedgerError, match="ROUND_ATTRIBUTION"):
            runtime._ledger.snapshot()


def test_replace_keeps_current_caps_and_historical_count(tmp_path, model_server):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, saved, _env):
        request = preview(runtime, scheduler)
        maintain(runtime, scheduler, request)
        state = runtime._ledger.snapshot()
        old = state["orders"][saved["accepted"]["order_id"]]
        proof = old["historical_round_attribution"]
        terms = OrderTerms(**old["terms"])
        small = admission(runtime._ledger, terms, round_key=proof["round_key"], caps={"round_max_orders": 1})
        with pytest.raises(LedgerError, match="QUOTA_EXCEEDED_ORDER_COUNT"):
            runtime._ledger.replace("controlled-cap-refusal", state["version"], request["order_id"], terms, risk_admission=small)
        assert runtime._ledger.snapshot() == state
        wrong = admission(runtime._ledger, terms, round_key="other-round")
        with pytest.raises(LedgerError):
            runtime._ledger.replace("controlled-other-round", state["version"], request["order_id"], terms, risk_admission=wrong)
        assert runtime._ledger.snapshot() == state


def test_source_recording_still_requires_current_policy_and_counts_old_accept(tmp_path, model_server):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, saved, env):
        maintain(runtime, scheduler, preview(runtime, scheduler))
        state = runtime._ledger.snapshot()
        old = state["orders"][saved["accepted"]["order_id"]]
        round_key = old["historical_round_attribution"]["round_key"]
        env[4].value = old["terms"]["target_date"] + "T09:00:01+08:00"
        coordinator, policies, _locks, _snapshots = bind(
            _lease_support.at, runtime._ledger, env[0],
            active_round=round_key,
        )
        request = dict(instrument_id=old["terms"]["instrument_id"], side="BUY", quantity=100,
                       limit_price=old["terms"]["limit_price"], source="REPLACE", round_key=round_key)
        context = dict(terms=old["terms"], expected_version=state["version"], exclude_order_id=saved["accepted"]["order_id"])
        save(policies, runtime._ledger, mode="RESEARCH_ONLY")
        refused = coordinator.risk_gate.evaluate(request, context)
        assert refused["allowed"] is False and refused["code"] == "STRICT_RESEARCH_ONLY_ACTIVE", refused
        save(policies, runtime._ledger, mode="NORMAL", rules={"round_max_orders": 1})
        refused = coordinator.risk_gate.evaluate(request, context)
        assert refused["allowed"] is False and refused["code"] == "QUOTA_EXCEEDED_ORDER_COUNT", refused
        save(policies, runtime._ledger, rules={"round_max_orders": 2})
        allowed = coordinator.risk_gate.evaluate(request, context)
        assert allowed["allowed"] is True, allowed
        assert allowed["risk_admission"]["risk_policy_version"] == policies.read(state["account_id"])["risk_policy_version"]
        assert allowed["risk_admission"]["ledger_version"] == state["version"]
        assert runtime._ledger.snapshot() == state, "preflight never changes the historical order or Ledger"


def test_unknown_task_and_orphan_quota_are_not_repaired(tmp_path, model_server):
    with historical_round(tmp_path, model_server, failed=True) as (runtime, scheduler, saved, env):
        before = original_rows(env[0])
        with pytest.raises(RoundAttributionError):
            maintain(runtime, scheduler, dict(order_id=saved["accepted"]["order_id"], proof_digest="f" * 64,
                expected_ledger_version=runtime._ledger.snapshot()["version"], command_key="forbidden-unknown"))
        assert original_rows(env[0]) == before
    (tmp_path / "orphan").mkdir()
    with historical_round(tmp_path / "orphan", model_server) as (runtime, scheduler, _saved, env):
        path = env[0] / "paper-risk.sqlite3"
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE round_quota_reservation(reservation_key TEXT, state TEXT)")
            db.execute("INSERT INTO round_quota_reservation VALUES('orphan','UNKNOWN')")
        bytes_before, before = path.read_bytes(), original_rows(env[0])
        with pytest.raises(RoundAttributionError, match="QUOTA_MIGRATION_REQUIRED"):
            runtime.record_round_attribution(scheduler=scheduler, legacy_quota_path=path, **preview(runtime, scheduler))
        assert path.read_bytes() == bytes_before and original_rows(env[0]) == before


@pytest.mark.parametrize("same_key", [False, True])
def test_two_concurrent_maintenance_requests_cannot_double_count(tmp_path, model_server, same_key):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, _env):
        request = preview(runtime, scheduler)
        other = request if same_key else dict(request, command_key="different-concurrent-key")
        def run(payload):
            try:
                return maintain(runtime, scheduler, payload)
            except RoundAttributionError as error:
                return error.code
        with ThreadPoolExecutor(max_workers=2) as pool:
            values = list(pool.map(run, [request, other]))
        assert sum(isinstance(value, dict) for value in values) == (2 if same_key else 1)
        if same_key:
            assert values[0] == values[1]
        else:
            assert "VERSION_CONFLICT" in values
        assert runtime._ledger.snapshot()["version"] == request["expected_ledger_version"] + 1
        assert runtime._ledger.quota_view(diagnose_round_attribution(runtime, scheduler)["rows"][0]["round_key"])["orders_used"] == 1


def test_completed_maintenance_is_a_predecessor_for_later_cancel_recovery(tmp_path, model_server, monkeypatch):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, env):
        request = preview(runtime, scheduler)
        maintain(runtime, scheduler, request)
        monkeypatch.setattr(runtime._session_store, "record_control",
                            lambda **_kwargs: (_ for _ in ()).throw(OSError("CONTROLLED_CANCEL_HANDLE_GAP")))
        with pytest.raises(ApplicationRuntimeError, match="ORDER_RESULT_UNKNOWN"):
            runtime.cancel_order(command_key="after-maintenance-cancel", order_id=request["order_id"])
        profile, snapshots, client, policy, clock, lease = env
        before = original_rows(profile)
        recovered = _recover(profile, snapshots, client, policy, clock, lease)
        assert original_rows(profile)[("paper.sqlite3", "commands")] == before[("paper.sqlite3", "commands")]
        assert recovered._ledger.snapshot()["orders"][request["order_id"]]["state"] == "CANCELLED"
        assert diagnose_round_attribution(recovered, scheduler)["rows"][0]["status"] == "ROUND_SOURCE_RECORDED"


def test_host_deferred_recovery_gates_mutations_until_exact_finalization(tmp_path, model_server, monkeypatch):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, env):
        request = preview(runtime, scheduler)
        monkeypatch.setattr(runtime._session_store, "record_round_attribution",
                            lambda **_kwargs: (_ for _ in ()).throw(RuntimeError("CONTROLLED_FINAL_GAP")))
        with pytest.raises(RuntimeError, match="CONTROLLED_FINAL_GAP"):
            maintain(runtime, scheduler, request)
        profile, snapshots, client, policy, clock, lease = env
        ledger = PaperLedgerStore(profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={policy.policy_id: policy},
                                  calendars={"runtime-calendar@1": CALENDAR}, clock=clock)
        coordinator = PaperCoordinator(ledger, profile / "jobs.sqlite3", profile_lease=ledger.profile_lease)
        before = original_rows(profile)
        recovered = recover_paper_runtime(profile_dir=profile, profile_lease=lease, snapshot_store=snapshots,
            budget_client=client, ledger=ledger, coordinator=coordinator, strategy_version="B-SYNTHETIC@1",
            configuration_digest=CONFIGURATION_DIGEST, research_clock=lambda: clock.value, defer_repairs=True)
        assert original_rows(profile) == before
        assert recovered._pending_attribution_recovery_repairs
        with pytest.raises(ApplicationRuntimeError, match="RECOVERY_REPAIR_REQUIRED"):
            recovered.cancel_order(command_key="forbidden-preflight-cancel", order_id=request["order_id"])
        recovered._finalize_recovery_repairs()
        assert original_rows(profile)[("paper.sqlite3", "commands")] == before[("paper.sqlite3", "commands")]
        assert not recovered._pending_attribution_recovery_repairs
        assert diagnose_round_attribution(recovered, scheduler)["rows"][0]["status"] == "ROUND_SOURCE_RECORDED"


@pytest.mark.parametrize("stage", ["prepared", "plan"])
def test_precommit_preparation_or_plan_interruption_retries_exactly(tmp_path, model_server, monkeypatch, stage):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, env):
        request = preview(runtime, scheduler)
        before = runtime._ledger.snapshot()
        if stage == "prepared":
            target, name = runtime._session_store, "record_round_attribution_prepared"
        else:
            target, name = runtime._coordinator._coordinator, "_saved_plan"
        original = getattr(target, name)
        def interruption(*args, **kwargs):
            result = original(*args, **kwargs)
            if stage == "prepared" or args[0].startswith("round-attribution:"):
                raise RuntimeError("CONTROLLED_PRECOMMIT_GAP")
            return result
        monkeypatch.setattr(target, name, interruption)
        with pytest.raises(RuntimeError, match="CONTROLLED_PRECOMMIT_GAP"):
            maintain(runtime, scheduler, request)
        assert runtime._ledger.snapshot() == before
        profile, snapshots, client, policy, clock, lease = env
        recovered = _recover(profile, snapshots, client, policy, clock, lease)
        assert maintain(recovered, scheduler, request)["version"] == before["version"] + 1


def test_full_audit_rehash_cannot_relabel_round_even_when_field_and_command_agree(tmp_path, model_server):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, env):
        request = preview(runtime, scheduler)
        maintain(runtime, scheduler, request)
        with sqlite3.connect(env[0] / "paper.sqlite3") as db:
            state = json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])
            proof = state["orders"][request["order_id"]]["historical_round_attribution"]
            proof["round_key"] = "forged-round"
            proof["proof_digest"] = hashlib.sha256(canonical({k: v for k, v in proof.items() if k != "proof_digest"}).encode()).hexdigest()
            db.execute("UPDATE state SET body=? WHERE id=1", (canonical(state),))
            prior = "0" * 64
            for seq, raw in db.execute("SELECT seq,body FROM audit ORDER BY seq").fetchall():
                event = json.loads(raw)
                if event["action"] == "RECORD_ROUND_ATTRIBUTION":
                    command = event["details"]["command"]
                    body = json.loads(command["body"])
                    body["payload"]["proof"] = proof
                    event["details"]["payload"] = body["payload"]
                    command["body"] = canonical(body)
                    result = json.loads(command["result"])
                    result.update(round_key=proof["round_key"], proof_digest=proof["proof_digest"])
                    command["result"] = canonical(result)
                    db.execute("UPDATE commands SET body=?,result=? WHERE key=?", (command["body"], command["result"], command["key"]))
                    event["state_hash"] = hashlib.sha256(canonical(state).encode()).hexdigest()
                raw = canonical(event)
                digest = hashlib.sha256((prior + raw).encode()).hexdigest()
                db.execute("UPDATE audit SET body=?,previous=?,digest=? WHERE seq=?", (raw, prior, digest, seq))
                prior = digest
        with pytest.raises(LedgerError, match="ROUND_ATTRIBUTION"):
            runtime._ledger.snapshot()


def test_t1_legacy_sell_round_is_attributed_and_cancel_releases_only_quantity(tmp_path, model_server):
    with historical_round(tmp_path, model_server, confirmed=True) as (runtime, scheduler, _saved, env):
        server, _url = model_server
        env[4].value = "2026-09-16T09:00:01+08:00"
        def sell_runner(task):
            server.actions[task.task_key] = "EXIT"
            snapshot = runtime.import_snapshot(_snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True)
            result = runtime.research_snapshot(snapshot, task_id=task.task_key, symbols=("600519.SH",), mode="PAPER",
                expires_at=datetime.fromisoformat("2026-09-16T09:15:00+08:00"))
            receipt = runtime.accept_intent(result, instrument_id="CN.SH.600519", target_date="2026-09-16",
                policy_id="runtime-policy@1", calendar_id="runtime-calendar@1")
            return _research_outcome(result, automatic_acceptance="COMPLETED",
                acceptance_binding=dict(task_key=task.task_key, schedule_id=task.schedule_id, manifest_version=task.manifest_version,
                    target_date="2026-09-16", policy_id="runtime-policy@1", calendar_id="runtime-calendar@1"),
                automatic_acceptances=[dict(instrument_id="CN.SH.600519", action="EXIT", status=receipt["state"],
                    receipt=_acceptance_receipt_summary(receipt))])
        scheduler._runner = sell_runner
        tick = scheduler.tick(_clock("2026-09-16T09:00:01"))
        assert tick["status"] == "SUCCEEDED", tick
        report = diagnose_round_attribution(runtime, scheduler)
        sell_row = next(row for row in report["rows"] if row["proof"]["trading_day"] == "2026-09-16")
        request = dict(order_id=sell_row["order_id"], proof_digest=sell_row["proof"]["proof_digest"],
            expected_ledger_version=report["ledger_version"], command_key="controlled-sell-attribution")
        maintain(runtime, scheduler, request)
        usage = runtime._ledger.quota_view(sell_row["round_key"])
        assert (usage["sold_qty"], usage["bought_qty"], usage["buy_amount"], usage["orders_used"]) == (100, 0, "0", 1)
        runtime.cancel_order(command_key="controlled-sell-cancel", order_id=sell_row["order_id"])
        usage = runtime._ledger.quota_view(sell_row["round_key"])
        assert (usage["sold_qty"], usage["orders_used"]) == (0, 1)
        profile, snapshots, client, policy, clock, lease = env
        recovered = _recover(profile, snapshots, client, policy, clock, lease)
        assert next(row for row in diagnose_round_attribution(recovered, scheduler)["rows"] if row["order_id"] == sell_row["order_id"])["status"] == "ROUND_SOURCE_RECORDED"


def test_exact_source_selection_survives_constructed_coordinator_chain_over_5000(tmp_path, model_server):
    """CONTROLLED constructed plans, original full-chain readers; no natural history."""
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, env):
        request = preview(runtime, scheduler)
        receipt = maintain(runtime, scheduler, request)
        coordinator = runtime._coordinator._coordinator
        before = runtime._ledger.snapshot()
        # Batch fixture construction avoids O(N squared) independent append
        # transactions. No financial plan, command or receipt is constructed.
        with closing(coordinator._db(write=True)) as db:
            db.execute("BEGIN IMMEDIATE")
            count, prior = coordinator._verify(db)
            for seq in range(count + 1, 5001):
                key = f"controlled-constructed-nonfinancial-plan:{seq}"
                body, plan = canonical({"fixture_index": seq}), canonical({"fixture": "NONFINANCIAL"})
                digest = hashlib.sha256(canonical([seq, key, body, plan, prior]).encode()).hexdigest()
                db.execute("INSERT INTO jobs VALUES(?,?,?)", (key, body, plan))
                db.execute("INSERT INTO job_events VALUES(?,?,?,?,?,?)", (seq, key, body, plan, prior, digest))
                prior = digest
            assert coordinator._verify(db)[0] == 5000
            db.commit()
        coordinator._saved_plan("controlled-original-tail", {"fixture": "TAIL"}, lambda: {"fixture": "NONFINANCIAL"})
        assert coordinator.event_facts()["head_seq"] == 5001
        with pytest.raises(RoundAttributionError, match="ROUND_SOURCE_LIMIT_EXCEEDED"):
            diagnose_round_attribution(runtime, scheduler)
        with closing(coordinator._db()) as db:
            tail = db.execute("SELECT seq,digest FROM job_events ORDER BY seq DESC LIMIT 1").fetchone()
        exact = coordinator.event_facts(references=[dict(seq=tail[0], digest=tail[1])])
        assert len(exact["rows"]) == 1 and exact["rows"][0]["key"] == "controlled-original-tail"
        assert exact["has_more"] is False
        profile, snapshots, client, policy, clock, lease = env
        records = original_rows(profile)
        recovered = _recover(profile, snapshots, client, policy, clock, lease)
        assert maintain(recovered, scheduler, request) == receipt
        assert recovered._ledger.snapshot() == before and original_rows(profile) == records


@pytest.mark.parametrize("confirmed", [False, True])
def test_completed_maintenance_ignores_synthetic_head_projection_but_rechecks_sources(tmp_path, model_server, monkeypatch, confirmed):
    """Only the head is projected; selected rows stay in real original stores."""
    with historical_round(tmp_path, model_server, confirmed=confirmed) as (runtime, scheduler, _saved, env):
        request = preview(runtime, scheduler)
        receipt = maintain(runtime, scheduler, request)
        original = PaperScheduler.event_facts
        def synthetic_head(self, **kwargs):
            return dict(original(self, **kwargs), head_seq=5001)
        monkeypatch.setattr(PaperScheduler, "event_facts", synthetic_head)
        records = original_rows(env[0])
        profile, snapshots, client, policy, clock, lease = env
        recovered = _recover(profile, snapshots, client, policy, clock, lease)
        assert maintain(recovered, scheduler, request) == receipt
        assert original_rows(profile) == records


@pytest.mark.parametrize("malformed", [[], [{"seq": True, "digest": "0" * 64}],
    [{"seq": 1, "digest": "g" * 64}], [{"seq": 1, "digest": "0" * 64}] * 2,
    [{"seq": 1, "digest": "0" * 64, "owner": "client"}]])
def test_exact_selector_rejects_malformed_references_without_writes(tmp_path, model_server, malformed):
    with historical_round(tmp_path, model_server) as (runtime, _scheduler, _saved, env):
        before = original_rows(env[0])
        with pytest.raises(ValueError, match="SOURCE_FACTS_INVALID"):
            runtime._ledger.event_facts(references=malformed)
        assert original_rows(env[0]) == before


def test_reference_selection_rejects_changed_digest_and_invalid_unselected_tail(tmp_path, model_server):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, env):
        maintain(runtime, scheduler, preview(runtime, scheduler))
        coordinator = runtime._coordinator._coordinator
        reference = coordinator.event_facts(limit=1)["cursor"]
        with pytest.raises(ValueError, match="SOURCE_FACTS_INVALID"):
            coordinator.event_facts(references=[dict(reference, digest="f" * 64)])
        with closing(coordinator._db(write=True)) as db:
            db.execute("UPDATE job_events SET digest=? WHERE seq=(SELECT MAX(seq) FROM job_events)", ("0" * 64,))
        with pytest.raises(LedgerError, match="JOB_INTEGRITY_FAILURE"):
            coordinator.event_facts(references=[reference])
        profile, snapshots, client, policy, clock, lease = env
        with pytest.raises(PaperSessionError, match="PAPER_SESSION_JOBS_INTEGRITY_FAILURE"):
            _recover(profile, snapshots, client, policy, clock, lease)


def test_exact_ledger_selector_retains_accept_and_its_separate_durability_anchor(tmp_path, model_server):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, _env):
        proof = diagnose_round_attribution(runtime, scheduler)["rows"][0]["proof"]
        _meta, handles = runtime._session_store.load()
        accepted = next(row for row in handles if row[0] == proof["accepted"]["key"])[2]["binding"]
        page = runtime._ledger.event_facts(references=[{key: proof["ledger"][key] for key in ("seq", "digest")}],
            anchors=[dict(version=accepted["command_version"], state_hash=accepted["ledger_state_hash"])])
        events = {row["body"]["action"]: row["body"] for row in page["rows"]}
        assert events["ACCEPT"]["state_hash"] != accepted["ledger_state_hash"]
        assert events["DURABILITY_OBSERVATION"]["state_hash"] == accepted["ledger_state_hash"]
        assert len(runtime._ledger.event_facts(command_key=proof["accept_command_key"])["rows"]) == 1
