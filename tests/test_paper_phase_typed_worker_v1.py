"""CONTROLLED / SELF_CHECK cases for the typed /8 fill worker.

The phase fixture's empty provider registry and issuer seam are controlled.
Ledger, Coordinator, Runtime, Session, ProfileLease, command receipts, fees,
and position lots remain the original local implementations.  These tests do
not establish a production provider, market qualification, or Paper UAT.
"""

from __future__ import annotations

from dataclasses import replace
import sqlite3

import pytest

from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.paper_phase_evidence import PhaseEvidenceProviderRegistry
from aq_next.runtime import ApplicationRuntimeError
from aq_next.paper_application import PaperApplication
import test_paper_phase_lifecycle_v2 as lifecycle_fixture
import test_paper_phase_continuous_consumer_v1 as phase_fixture


_SOURCE_PHASE_EVIDENCE_ISSUER = PhaseEvidenceProviderRegistry.issue_phase_evidence


def _command_rows(store):
    """Read the actual command table without creating or mutating commands."""
    connection = sqlite3.connect(str(store.path), timeout=1.0)
    try:
        connection.execute("PRAGMA query_only=ON")
        return tuple(connection.execute(
            "SELECT key, body, result FROM commands ORDER BY key"
        ).fetchall())
    finally:
        connection.close()


def _confirmation_rows(session, command_key=None):
    _metadata, rows = session.load()
    prefix = "confirmation:" + command_key if command_key is not None else "confirmation:"
    return tuple(row for row in rows if row[1] == "CONFIRMATION" and row[0].startswith(prefix))


def _worker_profile(tmp_path, monkeypatch, *, source_volume=500, present=True):
    # Reuse the actual Config/6 bootstrap owner.  Its production phase catalog
    # remains empty; only the typed acceptance and returned evidence below are
    # test-controlled.  In particular, the worker keeps the original issued
    # App, Resources, Runtime, market owner, Session, Ledger, and ProfileLease.
    # These tests invoke one worker turn explicitly. Suppress only automatic
    # thread startup while the original App is issued, so a background pump
    # cannot consume the order or race the fault hooks before the tested turn.
    with monkeypatch.context() as startup:
        startup.setattr(PaperApplication, "start_scheduler", lambda self: None)
        fixture = lifecycle_fixture._fixture(tmp_path, monkeypatch, "OPEN_AUCTION")
    store, clock, policy, block, gate, _cancel_owner, lease, bootstrap = fixture
    app = bootstrap.paper_application
    resources = bootstrap._paper_resources
    profile = app._profile_dir
    assert app._scheduler_thread is None
    assert app._research_thread is None
    try:
        # The lifecycle cancellation fixture globally forbids source issuance.
        # Restore the real implementation here: it sees the exact production
        # registry's immutable empty catalog and returns NOT_READY before any
        # source clock, adapter, reader, or transport is invoked.
        monkeypatch.setattr(
            PhaseEvidenceProviderRegistry,
            "issue_phase_evidence",
            _SOURCE_PHASE_EVIDENCE_ISSUER,
        )
        assert app._profile_lease is lease
        assert app._runtime._ledger is store
        assert store.profile_lease is lease
        assert app._runtime_qualification_resources is resources
        assert resources.event_resolver is None
        assert app._event_resolver is None
        assert app.spec.paper_fill_ready is False

        market = resources.snapshot_resolver.__self__
        assert type(market) is ObservedPaperMarketData
        assert resources.snapshot_resolver.__func__ is ObservedPaperMarketData.snapshot
        assert market.is_bound_to_runtime(app._runtime) is True
        assert market._phase_evidence_registry.contracts == ()

        # This worker case exercises the established /8 continuous path.  Its
        # ordinary Risk admission is produced against the real App Ledger and
        # the same issued Lease; no /9 selector or readiness is introduced.
        terms = replace(
            phase_fixture._terms(policy, block),
            calendar_id=app.spec.calendar_id,
        )
        clock.set("09:30:00")
        state = store.snapshot()
        command_key = "typed-worker-phase-v8-accept"
        provider_ids = tuple(policy.manifest()["minute_bar_source"]["provider_contract_ids"])
        assert provider_ids
        monkeypatch.setattr(
            "aq_next.persistence.ledger._current_minute_bar_provider_contract_ids",
            lambda: set(provider_ids),
        )
        # Feed the frozen /8 terms through the existing Runtime -> Coordinator
        # manual acceptance path. The current manual planner targets newer
        # terms; only this input producer is controlled, not the acceptance,
        # risk checks, durable Jobs plan, Lease fence or Session anchor writer.
        runtime = app._runtime
        coordinator = runtime._coordinator._coordinator
        assert coordinator.ledger is store
        monkeypatch.setattr(coordinator, "_manual_plan", lambda **_kwargs: {
            "terms": terms.persisted(), "expected_version": state["version"],
        })
        monkeypatch.setattr(gate, "_round_resolver", lambda _reading: "controlled-typed-worker-round")
        monkeypatch.setattr(coordinator, "risk_gate", gate)
        accepted = runtime.submit_manual_order(
            command_key=command_key,
            instrument_id=terms.instrument_id,
            side=terms.side,
            quantity=terms.quantity,
            limit_price=terms.limit_price,
            policy_id=terms.policy_id,
            calendar_id=terms.calendar_id,
        )
        assert runtime.read_ledger() == store.snapshot()
        assert store.snapshot()["orders"][accepted["order_id"]]["terms"] == terms.persisted()
        assert accepted["state"] == "ACCEPTED"
        order_id = accepted["order_id"]

        clock.set("09:34:00")
        unresolved = phase_fixture._resolve_empty_registry(store, clock, order_id)
        assert unresolved.registry is not market._phase_evidence_registry
        if present:
            resolution, rights, _raw = phase_fixture._controlled_present(
                monkeypatch, unresolved, quantity=source_volume,
            )
            assert resolution.result.code == "CONTROLLED_ONLY_AUTHORITY"
            assert resolution.registry is unresolved.registry
        else:
            resolution, rights = unresolved, None

        # Bind the controlled test clock to the existing source owner without
        # changing its identity, catalog, resolver wiring, or readiness.
        market._clock = clock
        source_clock_calls = []
        original_source_clock = market._phase_source_clock

        def tracked_source_clock():
            source_clock_calls.append("read")
            return original_source_clock()

        market._phase_source_clock = tracked_source_clock
        original_resolve = market.resolve_phase_order
        resolver_calls = []
        resolver_gate = {"forbid": False}

        def resolve_phase_order(snapshot, requested_order_id):
            resolver_calls.append((requested_order_id, snapshot.get("version")))
            if resolver_gate["forbid"]:
                raise AssertionError("typed retry must not ask the source resolver again")
            observed = original_resolve(snapshot, requested_order_id)
            assert requested_order_id == order_id
            assert observed.order_id == order_id
            assert observed.result.status == "NOT_READY"
            assert observed.result.code == "PHASE_PROVIDER_NOT_READY"
            assert observed.registry is market._phase_evidence_registry
            assert observed.registry.contracts == ()
            assert observed.request == unresolved.request
            assert observed.terms_digest == unresolved.terms_digest
            assert observed.execution_policy_digest == unresolved.execution_policy_digest
            if present:
                assert resolution.request == observed.request
                assert resolution.terms_digest == observed.terms_digest
                assert resolution.execution_policy_digest == observed.execution_policy_digest
                return resolution
            return observed

        monkeypatch.setattr(market, "resolve_phase_order", resolve_phase_order)
        runtime = app._runtime
        session = runtime._session_store
        assert session is not None
        return {
            "app": app,
            "bootstrap": bootstrap,
            "clock": clock,
            "lease": lease,
            "market": market,
            "order_id": order_id,
            "policy": policy,
            "profile": profile,
            "resolution": resolution,
            "resolver_calls": resolver_calls,
            "resolver_gate": resolver_gate,
            "rights": rights,
            "runtime": runtime,
            "session": session,
            "source_clock_calls": source_clock_calls,
            "store": store,
            "terms": terms,
        }
    except BaseException:
        try:
            bootstrap.close()
        finally:
            lease.close()
        raise


def _close_worker_profile(env):
    try:
        env["bootstrap"].close()
    finally:
        env["lease"].close()


def _tap_confirm_phase(runtime, monkeypatch):
    original = runtime.confirm_phase
    calls = []

    def tracked(*, command_key, order_id, resolution):
        receipt = original(command_key=command_key, order_id=order_id, resolution=resolution)
        calls.append({
            "command_key": command_key,
            "order_id": order_id,
            "resolution": resolution,
            "receipt": receipt,
        })
        return receipt

    monkeypatch.setattr(runtime, "confirm_phase", tracked)
    return calls


@pytest.mark.parametrize(
    ("source_volume", "expected_fill", "expected_state"),
    [(500, 50, "PARTIALLY_FILLED"), (1000, 100, "FILLED")],
    ids=("partial", "full"),
)
def test_worker_dispatches_partial_and_full_phase_commit_through_original_runtime_session_lease(
    tmp_path, monkeypatch, source_volume, expected_fill, expected_state,
):
    env = _worker_profile(tmp_path, monkeypatch, source_volume=source_volume)
    calls = _tap_confirm_phase(env["runtime"], monkeypatch)
    before = env["store"].snapshot()
    try:
        env["app"]._process_pending_fills()

        assert env["resolver_calls"] == [(env["order_id"], before["version"])]
        assert len(calls) == 1
        assert calls[0]["resolution"] is env["resolution"]
        receipt = calls[0]["receipt"]
        assert receipt["result"]["fill_quantity"] == expected_fill
        after = env["store"].snapshot()
        order = after["orders"][env["order_id"]]
        assert order["state"] == expected_state
        assert order["fill_progress"]["filled_quantity"] == expected_fill
        assert order["fill_progress"]["remaining_quantity"] == env["terms"].quantity - expected_fill
        assert sum(lot["quantity"] for lot in after["lots"] if lot["instrument_id"] == env["terms"].instrument_id) == expected_fill
        assert after["cash"] != before["cash"]
        command = env["store"].command_receipt(calls[0]["command_key"])
        assert command["status"] == "COMMITTED"
        assert command["result"] == receipt
        assert len(_confirmation_rows(env["session"], calls[0]["command_key"])) == 1
    finally:
        _close_worker_profile(env)


def test_lost_outer_response_replays_terminal_receipt_before_any_readiness_or_source_gate(
    tmp_path, monkeypatch,
):
    env = _worker_profile(tmp_path, monkeypatch, source_volume=1000)
    runtime = env["runtime"]
    original_confirm = runtime.confirm_phase
    confirm_calls = []
    fail_outer_once = {"value": True}

    def lose_response_after_real_confirm(*, command_key, order_id, resolution):
        receipt = original_confirm(
            command_key=command_key, order_id=order_id, resolution=resolution,
        )
        confirm_calls.append((command_key, order_id, resolution, receipt))
        if fail_outer_once["value"]:
            fail_outer_once["value"] = False
            assert len(_confirmation_rows(env["session"], command_key)) == 1
            raise ApplicationRuntimeError("CONFIRM_RESULT_UNKNOWN", "controlled response lost after durable confirmation")
        return receipt

    monkeypatch.setattr(runtime, "confirm_phase", lose_response_after_real_confirm)
    original_read_ledger = runtime.read_ledger
    read_attempts = []
    reject_reads = {"value": False}

    def guarded_read_ledger():
        if reject_reads["value"]:
            raise AssertionError("terminal typed retry must precede read_ledger")
        read_attempts.append("read")
        return original_read_ledger()

    monkeypatch.setattr(runtime, "read_ledger", guarded_read_ledger)
    before_version = env["store"].snapshot()["version"]
    try:
        with pytest.raises(ApplicationRuntimeError) as first_error:
            env["app"]._process_pending_fills()
        assert first_error.value.code == "CONFIRM_RESULT_UNKNOWN"
        assert len(confirm_calls) == 1
        first_key, first_order_id, first_resolution, first_receipt = confirm_calls[0]
        committed = env["store"].snapshot()
        assert committed["orders"][env["order_id"]]["state"] == "FILLED"
        assert committed["version"] == before_version + 1
        assert env["store"].command_receipt(first_key)["result"] == first_receipt
        assert len(_confirmation_rows(env["session"], first_key)) == 1
        first_progress = committed["orders"][env["order_id"]]["fill_progress"]
        first_cash = committed["cash"]
        first_lots = committed["lots"]
        first_commands = _command_rows(env["store"])
        first_clock_calls = env["clock"].calls
        first_rights_calls = env["rights"]["calls"]
        first_resolver_calls = tuple(env["resolver_calls"])
        read_count_after_first_worker = len(read_attempts)
        assert read_count_after_first_worker >= 1

        # Deny every fresh-input path. Only the immutable typed pending entry
        # and the original terminal receipt/Session handle can complete retry.
        env["rights"]["active"] = False
        env["resolver_gate"]["forbid"] = True
        env["clock"].value = "not-a-valid-clock"
        reject_reads["value"] = True
        env["app"]._process_pending_fills()

        assert len(confirm_calls) == 2
        second_key, second_order_id, second_resolution, second_receipt = confirm_calls[1]
        assert second_key == first_key
        assert second_order_id == first_order_id == env["order_id"]
        assert second_resolution is first_resolution is env["resolution"]
        assert second_receipt == first_receipt
        assert tuple(env["resolver_calls"]) == first_resolver_calls
        assert env["clock"].calls == first_clock_calls
        assert env["rights"]["calls"] == first_rights_calls
        assert len(read_attempts) == read_count_after_first_worker
        after = env["store"].snapshot()
        assert after["version"] == committed["version"]
        assert after["cash"] == first_cash
        assert after["lots"] == first_lots
        assert after["orders"][env["order_id"]]["fill_progress"] == first_progress
        assert _command_rows(env["store"]) == first_commands
        assert len(_confirmation_rows(env["session"], first_key)) == 1
    finally:
        _close_worker_profile(env)


def _fail_first_session_confirmation(env, monkeypatch):
    original_record = env["session"].record_confirmation
    attempts = []

    def fail_once(**kwargs):
        attempts.append(kwargs)
        if len(attempts) == 1:
            order = env["store"].snapshot()["orders"][env["order_id"]]
            assert order["fill_progress"]["filled_quantity"] == 50
            raise OSError("controlled first Session append failure")
        return original_record(**kwargs)

    monkeypatch.setattr(env["session"], "record_confirmation", fail_once)
    return attempts


def _track_phase_runtime_calls(env, monkeypatch):
    original = env["runtime"].confirm_phase
    calls = []

    def tracked(*, command_key, order_id, resolution):
        calls.append((command_key, order_id, resolution))
        return original(command_key=command_key, order_id=order_id, resolution=resolution)

    monkeypatch.setattr(env["runtime"], "confirm_phase", tracked)
    return calls


def test_session_record_failure_repairs_only_exact_committed_anchor(tmp_path, monkeypatch):
    env = _worker_profile(tmp_path, monkeypatch, source_volume=500)
    record_attempts = _fail_first_session_confirmation(env, monkeypatch)
    phase_calls = _track_phase_runtime_calls(env, monkeypatch)
    try:
        with pytest.raises(ApplicationRuntimeError) as first_error:
            env["app"]._process_pending_fills()
        assert first_error.value.code == "CONFIRM_RESULT_UNKNOWN"
        assert len(phase_calls) == 1
        key, order_id, resolution = phase_calls[0]
        committed = env["store"].snapshot()
        receipt_row = env["store"].command_receipt(key)
        assert receipt_row["status"] == "COMMITTED"
        assert committed["orders"][order_id]["fill_progress"]["filled_quantity"] == 50
        assert env["session"].provisional_ledger_anchor()[0] == committed["version"]
        assert _confirmation_rows(env["session"], key) == ()

        # Revoke the producer and make all fresh reads fail. Runtime's exact
        # committed receipt plus the original provisional anchor must repair
        # Session once, with the same key and same capability object.
        first_command_rows = _command_rows(env["store"])
        first_progress = committed["orders"][order_id]["fill_progress"]
        first_clock_calls = env["clock"].calls
        first_rights_calls = env["rights"]["calls"]
        first_resolver_calls = tuple(env["resolver_calls"])
        def forbidden_read_ledger():
            raise AssertionError("anchor repair must drain the retained typed item before read_ledger")

        monkeypatch.setattr(env["runtime"], "read_ledger", forbidden_read_ledger)
        env["rights"]["active"] = False
        env["resolver_gate"]["forbid"] = True
        env["clock"].value = "not-a-valid-clock"
        env["app"]._process_pending_fills()

        assert len(phase_calls) == 2
        assert phase_calls[1] == (key, order_id, resolution)
        assert phase_calls[1][2] is resolution
        assert len(record_attempts) == 2
        assert record_attempts[1]["command_key"] == key
        assert record_attempts[1]["receipt"] == receipt_row["result"]
        assert record_attempts[1]["ledger_state"] == env["store"].snapshot()
        assert _confirmation_rows(env["session"], key)
        assert env["session"].provisional_ledger_anchor() is None
        assert tuple(env["resolver_calls"]) == first_resolver_calls
        assert env["clock"].calls == first_clock_calls
        assert env["rights"]["calls"] == first_rights_calls
        after = env["store"].snapshot()
        assert after["version"] == committed["version"]
        assert after["orders"][order_id]["fill_progress"] == first_progress
        assert _command_rows(env["store"]) == first_command_rows
        assert env["runtime"].read_ledger is forbidden_read_ledger
    finally:
        _close_worker_profile(env)


def test_ledger_advance_after_missing_session_handle_stays_unknown_without_second_fill(tmp_path, monkeypatch):
    env = _worker_profile(tmp_path, monkeypatch, source_volume=500)
    record_attempts = _fail_first_session_confirmation(env, monkeypatch)
    phase_calls = _track_phase_runtime_calls(env, monkeypatch)
    try:
        with pytest.raises(ApplicationRuntimeError) as first_error:
            env["app"]._process_pending_fills()
        assert first_error.value.code == "CONFIRM_RESULT_UNKNOWN"
        assert len(phase_calls) == 1
        key, order_id, resolution = phase_calls[0]
        committed = env["store"].snapshot()
        receipt = env["store"].command_receipt(key)["result"]
        old_anchor = env["session"].provisional_ledger_anchor()
        assert old_anchor is not None and old_anchor[0] == committed["version"]
        first_progress = committed["orders"][order_id]["fill_progress"]
        first_cash = committed["cash"]
        first_lots = committed["lots"]
        assert _confirmation_rows(env["session"], key) == ()

        # Advance the original Ledger through its real command API after the
        # commit but before Runtime can append the Session handle.
        advanced = env["store"].control(
            "worker-repair-race-pause",
            committed["version"],
            "pause",
        )
        assert advanced["version"] == committed["version"] + 1
        commands_after_advance = _command_rows(env["store"])
        first_rights_calls = env["rights"]["calls"]
        env["rights"]["active"] = False
        env["resolver_gate"]["forbid"] = True
        env["clock"].value = "not-a-valid-clock"
        def forbidden_read_ledger():
            raise AssertionError("pending typed confirmation must be handled before fresh ledger reads")

        monkeypatch.setattr(env["runtime"], "read_ledger", forbidden_read_ledger)
        with pytest.raises(ApplicationRuntimeError) as retry_error:
            env["app"]._process_pending_fills()
        assert retry_error.value.code == "CONFIRM_RESULT_UNKNOWN"
        assert len(phase_calls) == 2
        assert phase_calls[1][0] == key
        assert phase_calls[1][1] == order_id
        assert phase_calls[1][2] is resolution
        assert len(record_attempts) == 1
        assert env["store"].command_receipt(key)["result"] == receipt
        assert env["session"].provisional_ledger_anchor() == old_anchor
        assert _confirmation_rows(env["session"], key) == ()
        after = env["store"].snapshot()
        assert after["version"] == advanced["version"]
        assert after["cash"] == first_cash
        assert after["lots"] == first_lots
        assert after["orders"][order_id]["fill_progress"] == first_progress
        assert _command_rows(env["store"]) == commands_after_advance
        assert env["rights"]["calls"] == first_rights_calls
        assert env["runtime"].read_ledger is forbidden_read_ledger
    finally:
        _close_worker_profile(env)


def test_non_present_empty_registry_does_not_create_ledger_command_or_change_session(tmp_path, monkeypatch):
    env = _worker_profile(tmp_path, monkeypatch, present=False)
    assert env["resolution"].result.status == "NOT_READY"
    assert env["resolution"].diagnostic()["action"] == "NO_LEDGER_COMMAND"
    before = env["store"].snapshot()
    commands_before = _command_rows(env["store"])
    _metadata, rows_before = env["session"].load()
    try:
        env["app"]._process_pending_fills()

        after = env["store"].snapshot()
        _metadata, rows_after = env["session"].load()
        assert env["resolver_calls"] == [(env["order_id"], before["version"])]
        assert env["source_clock_calls"] == []
        assert after == before
        assert _command_rows(env["store"]) == commands_before
        assert rows_after == rows_before
        assert after["cash"] == before["cash"]
        assert after["lots"] == before["lots"]
        assert after["orders"][env["order_id"]]["fill_progress"] == before["orders"][env["order_id"]]["fill_progress"]
        assert _confirmation_rows(env["session"]) == ()
    finally:
        _close_worker_profile(env)
