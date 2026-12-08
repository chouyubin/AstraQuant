"""CONTROLLED lifecycle recovery across the real runtime and persistent stores."""
from dataclasses import replace
import sqlite3
from threading import Event, Thread

import pytest

from aq_next.data.snapshots import SnapshotStore
from aq_next.paper_session import recover_paper_runtime
from aq_next.persistence.ledger import LedgerError, OrderTerms, PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.runtime import ApplicationRuntimeError
from test_paper_session import CONFIGURATION_DIGEST, _persistent, _recover, _research_one
from test_runtime_chain import CALENDAR, VirtualClock, _accept, _event, model_server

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


def _setup(tmp_path, url, server):
    server.actions['lifecycle-recovery'] = 'BUY'
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    _, result = _research_one(runtime, 'lifecycle-recovery')
    accepted = _accept(runtime, result, '2026-09-15')
    order_id = accepted['order_id']
    terms = replace(OrderTerms(**runtime.read_ledger()['orders'][order_id]['terms']), limit_price='10.10')
    return runtime, profile, snapshots, client, policy, lease, clock, order_id, terms


def _execute(runtime, action, order_id, terms, key='lifecycle-command'):
    if action == 'CANCEL_ORDER':
        return runtime.cancel_order(command_key=key, order_id=order_id)
    return runtime.replace_order(command_key=key, order_id=order_id, terms=terms)


def _ledger_history(profile, *, path=None):
    with sqlite3.connect((path or profile/'paper.sqlite3').as_uri() + '?mode=ro', uri=True) as db:
        return (db.execute('SELECT * FROM audit ORDER BY seq').fetchall(),
                db.execute('SELECT * FROM commands ORDER BY key').fetchall())


def _new_lease(profile, lease):
    lease.close()
    return _lease_support.at(profile)


def _commit_mutex_available_from_another_thread(runtime):
    acquired = []
    def probe():
        mutex = runtime._session_store._record_lock
        available = mutex.acquire(blocking=False)
        acquired.append(available)
        if available:
            mutex.release()
    thread = Thread(target=probe, daemon=True)
    thread.start()
    thread.join(5)
    assert not thread.is_alive()
    assert len(acquired) == 1
    return acquired[0]


@pytest.mark.parametrize('action', ['CANCEL_ORDER', 'REPLACE_ORDER', 'pause', 'stop', 'resume', 'accept', 'confirm'])
def test_single_command_holds_commit_mutex_until_session_handle_is_durable(
    model_server, tmp_path, monkeypatch, action
):
    server, url = model_server
    runtime, profile, snapshots, client, policy, lease, clock, order_id, terms = _setup(tmp_path, url, server)
    entered, release = Event(), Event()
    results, failures = {}, {}
    method = 'record_control'
    if action == 'accept':
        server.actions['second-research'] = 'BUY'
        _, result = _research_one(runtime, 'second-research')
        execute = lambda: _accept(runtime, result, '2026-09-15')
        method = 'record_acceptance'
    elif action == 'confirm':
        clock.value = '2026-09-15T16:01:00+08:00'
        execute = lambda: runtime.confirm('first-command', order_id, _event('2026-09-15'))
        method = 'record_confirmation'
    elif action in {'CANCEL_ORDER', 'REPLACE_ORDER'}:
        execute = lambda: _execute(runtime, action, order_id, terms, key='first-command')
    elif action == 'resume':
        execute = lambda: runtime.resume('first-command')
    else:
        execute = lambda: getattr(runtime, action)('first-command', cancel_pending=False)
    initial_version = runtime.read_ledger()['version']
    original_record = getattr(runtime._session_store, method)
    def delayed_handle(**kwargs):
        entered.set()
        if not release.wait(10):
            raise TimeoutError('CONTROLLED handle barrier was not released')
        return original_record(**kwargs)
    monkeypatch.setattr(runtime._session_store, method, delayed_handle)
    def first_command():
        try:
            results['first'] = execute()
        except BaseException as exc:
            failures['first'] = exc
    def second_command():
        try:
            results['second'] = runtime.pause('second-command', cancel_pending=False)
        except BaseException as exc:
            failures['second'] = exc
    first, second = Thread(target=first_command, daemon=True), None
    try:
        first.start()
        assert entered.wait(10)
        # This probes the real shared mutex from another thread, without a
        # timing race about whether the competing command has been scheduled.
        # Ledger reads also wait behind the retained commit scope, so capture
        # the starting version before the command and inspect state after it.
        assert not _commit_mutex_available_from_another_thread(runtime)
        second = Thread(target=second_command, daemon=True)
        second.start()
        release.set()
        first.join(10)
        second.join(10)
        assert not first.is_alive() and not second.is_alive()
        assert failures == {}
        before, history, calls = runtime.read_ledger(), _ledger_history(profile), len(server.requests)
        assert before['version'] == initial_version + 2
        assert before['new_enabled'] is False
        lease = _new_lease(profile, lease)
        reopened = _recover(profile, snapshots, client, policy, clock, lease)
        assert reopened.read_ledger() == before
        assert reopened.pause('second-command', cancel_pending=False) == results['second']
        assert _ledger_history(profile) == history and len(server.requests) == calls
    finally:
        release.set()
        first.join(10)
        if second is not None:
            second.join(10)
        lease.close()


def test_replacement_planning_does_not_hold_the_command_completion_mutex(model_server, tmp_path, monkeypatch):
    server, url = model_server
    runtime, _profile, _snapshots, _client, _policy, lease, _clock, order_id, terms = _setup(tmp_path, url, server)
    try:
        raw = runtime._coordinator._coordinator
        original = raw._risk_valuation
        probes = []
        def valuation(*args, **kwargs):
            probes.append(_commit_mutex_available_from_another_thread(runtime))
            return original(*args, **kwargs)
        monkeypatch.setattr(raw, '_risk_valuation', valuation)
        _execute(runtime, 'REPLACE_ORDER', order_id, terms)
        assert probes and all(probes)
        assert _commit_mutex_available_from_another_thread(runtime)
    finally:
        lease.close()


@pytest.mark.parametrize('action', ['CANCEL_ORDER', 'REPLACE_ORDER'])
@pytest.mark.parametrize('paused', [False, True])
def test_lifecycle_restart_preserves_receipt_and_pause_without_dispatch(model_server, tmp_path, action, paused):
    server, url = model_server
    runtime, profile, snapshots, client, policy, lease, clock, order_id, terms = _setup(tmp_path, url, server)
    try:
        receipt = _execute(runtime, action, order_id, terms)
        if paused:
            runtime.pause('after-lifecycle', cancel_pending=False)
        before, history, calls = runtime.read_ledger(), _ledger_history(profile), len(server.requests)
        lease = _new_lease(profile, lease)
        reopened = _recover(profile, snapshots, client, policy, clock, lease)
        assert reopened.read_ledger() == before
        assert reopened.read_ledger()['new_enabled'] is (not paused)
        assert _execute(reopened, action, order_id, terms) == receipt
        assert len(server.requests) == calls
        assert _ledger_history(profile) == history
        with pytest.raises(ApplicationRuntimeError, match='ORDER_REPLAY_CONFLICT'):
            if action == 'CANCEL_ORDER':
                _execute(reopened, action, order_id + '-different', terms)
            else:
                _execute(reopened, action, order_id, replace(terms, limit_price='10.20'))
        assert _ledger_history(profile) == history
    finally:
        lease.close()


@pytest.mark.parametrize('action', ['CANCEL_ORDER', 'REPLACE_ORDER'])
@pytest.mark.parametrize('deferred', [False, True])
def test_exact_committed_lifecycle_repairs_missing_handle_after_preflight(model_server, tmp_path, monkeypatch,
                                                                        action, deferred):
    server, url = model_server
    runtime, profile, snapshots, client, policy, lease, clock, order_id, terms = _setup(tmp_path, url, server)
    try:
        original_record = runtime._session_store.record_control
        def fail_handle(**kwargs):
            if kwargs['action'] == action:
                raise OSError('CONTROLLED session write interruption')
            return original_record(**kwargs)
        monkeypatch.setattr(runtime._session_store, 'record_control', fail_handle)
        with pytest.raises(ApplicationRuntimeError, match='ORDER_RESULT_UNKNOWN'):
            _execute(runtime, action, order_id, terms)
        assert _commit_mutex_available_from_another_thread(runtime)
        before, history, calls = runtime.read_ledger(), _ledger_history(profile), len(server.requests)
        receipt = runtime._ledger.command_receipt('lifecycle-command')['result']
        lease = _new_lease(profile, lease)
        ledger = PaperLedgerStore(profile/'paper.sqlite3', profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={policy.policy_id: policy},
                                 calendars={'runtime-calendar@1': CALENDAR}, clock=clock)
        coordinator = PaperCoordinator(ledger, profile/'jobs.sqlite3', profile_lease=ledger.profile_lease)
        reopened = recover_paper_runtime(profile_dir=profile, profile_lease=lease,
            snapshot_store=SnapshotStore(snapshots.import_dir, profile_lease=lease),
            budget_client=client, ledger=ledger, coordinator=coordinator,
            strategy_version='B-SYNTHETIC@1', configuration_digest=CONFIGURATION_DIGEST,
            research_clock=lambda: clock.value, defer_repairs=deferred)
        assert reopened.read_ledger() == before
        key = 'control:' + action + ':lifecycle-command'
        _, rows = reopened._session_store.load()
        assert (key in {row[0] for row in rows}) is (not deferred)
        if deferred:
            with pytest.raises(ApplicationRuntimeError, match='PAPER_SESSION_RECOVERY_REPAIR_REQUIRED'):
                reopened.resume('must-not-dispatch-during-preflight')
            assert _ledger_history(profile) == history
            reopened._finalize_recovery_repairs()
        assert _execute(reopened, action, order_id, terms) == receipt
        assert len(server.requests) == calls
        assert _ledger_history(profile) == history
        _, rows = reopened._session_store.load()
        assert sum(row[0] == key for row in rows) == 1
        again = _recover(profile, snapshots, client, policy, clock, lease)
        assert again.read_ledger() == before
        assert _execute(again, action, order_id, terms) == receipt
    finally:
        lease.close()


@pytest.mark.parametrize('action', ['CANCEL_ORDER', 'REPLACE_ORDER'])
def test_plan_without_receipt_does_not_execute_on_recovery(model_server, tmp_path, action):
    server, url = model_server
    runtime, profile, snapshots, client, policy, lease, clock, order_id, terms = _setup(tmp_path, url, server)
    try:
        def interrupt(stage):
            if stage == 'before_commit':
                raise OSError('CONTROLLED Ledger rollback before commit')
        runtime._ledger.fault = interrupt
        with pytest.raises(ApplicationRuntimeError):
            _execute(runtime, action, order_id, terms)
        runtime._ledger.fault = lambda stage: None
        before, history, calls = runtime.read_ledger(), _ledger_history(profile), len(server.requests)
        assert runtime._ledger.command_receipt('lifecycle-command')['status'] == 'ABSENT'
        lease = _new_lease(profile, lease)
        reopened = _recover(profile, snapshots, client, policy, clock, lease)
        assert reopened.read_ledger() == before
        assert len(server.requests) == calls
        assert _ledger_history(profile) == history
        assert before['orders'][order_id]['state'] == 'ACCEPTED'
    finally:
        lease.close()


@pytest.mark.parametrize('action', ['CANCEL_ORDER', 'REPLACE_ORDER'])
def test_pending_durability_cannot_be_repaired_or_reissued(model_server, tmp_path, action):
    server, url = model_server
    runtime, profile, snapshots, client, policy, lease, clock, order_id, terms = _setup(tmp_path, url, server)
    try:
        def interrupt(stage):
            if stage == 'after_commit':
                raise OSError('CONTROLLED before durability observation')
        runtime._ledger.fault = interrupt
        with pytest.raises(ApplicationRuntimeError):
            _execute(runtime, action, order_id, terms)
        assert runtime._ledger.command_receipt('lifecycle-command')['status'] == 'PENDING'
        history, calls = _ledger_history(profile), len(server.requests)
        lease = _new_lease(profile, lease)
        with pytest.raises(ApplicationRuntimeError, match='PAPER_SESSION_RECOVERY_FAILED'):
            _recover(profile, snapshots, client, policy, clock, lease)
        assert len(server.requests) == calls
        assert _ledger_history(profile) == history
    finally:
        lease.close()


@pytest.mark.parametrize('action', ['CANCEL_ORDER', 'REPLACE_ORDER'])
def test_unexplained_predecessor_stays_blocked(model_server, tmp_path, action):
    server, url = model_server
    runtime, profile, snapshots, client, policy, lease, clock, order_id, terms = _setup(tmp_path, url, server)
    try:
        runtime._ledger.control('unexplained-raw-control', runtime.read_ledger()['version'], 'resume')
        raw = runtime._coordinator._coordinator
        if action == 'CANCEL_ORDER':
            raw.cancel_order('unanchored-lifecycle', order_id)
        else:
            raw.replace_order('unanchored-lifecycle', order_id, terms)
        history, calls = _ledger_history(profile), len(server.requests)
        lease = _new_lease(profile, lease)
        with pytest.raises(ApplicationRuntimeError, match='PAPER_SESSION_RECOVERY_FAILED'):
            _recover(profile, snapshots, client, policy, clock, lease)
        assert len(server.requests) == calls
        assert _ledger_history(profile) == history
    finally:
        lease.close()


@pytest.mark.parametrize('action', ['CANCEL_ORDER', 'REPLACE_ORDER'])
def test_recovery_uses_the_executed_retry_version(model_server, tmp_path, monkeypatch, action):
    server, url = model_server
    runtime, profile, snapshots, client, policy, lease, clock, order_id, terms = _setup(tmp_path, url, server)
    try:
        raw = runtime._coordinator._coordinator
        original_saved = raw._saved_plan
        original_valuation = raw._risk_valuation
        valuation_probes = []
        def valuation_without_retained_parent(*args, **kwargs):
            valuation_probes.append(_commit_mutex_available_from_another_thread(runtime))
            return original_valuation(*args, **kwargs)
        interleaved = False
        def save_then_control(key, request, make_plan):
            nonlocal interleaved
            plan = original_saved(key, request, make_plan)
            if key == 'lifecycle-command' and not interleaved:
                interleaved = True
                runtime.resume('interleaved-resume')
            return plan
        monkeypatch.setattr(raw, '_saved_plan', save_then_control)
        monkeypatch.setattr(raw, '_risk_valuation', valuation_without_retained_parent)
        receipt = _execute(runtime, action, order_id, terms)
        assert interleaved
        if action == 'REPLACE_ORDER':
            assert len(valuation_probes) >= 2 and all(valuation_probes)
        assert any(plan['command_key'] == 'lifecycle-command:replan:1'
                   for plan in raw.order_lifecycle_plans())
        before, history = runtime.read_ledger(), _ledger_history(profile)
        lease = _new_lease(profile, lease)
        reopened = _recover(profile, snapshots, client, policy, clock, lease)
        assert _execute(reopened, action, order_id, terms) == receipt
        assert reopened.read_ledger() == before
        assert _ledger_history(profile) == history
    finally:
        lease.close()


def test_deferred_finalization_rechecks_state_and_lease(model_server, tmp_path, monkeypatch):
    server, url = model_server
    runtime, profile, snapshots, client, policy, lease, clock, order_id, terms = _setup(tmp_path, url, server)
    try:
        monkeypatch.setattr(runtime._session_store, 'record_control',
                            lambda **kwargs: (_ for _ in ()).throw(OSError('CONTROLLED handle failure')))
        with pytest.raises(ApplicationRuntimeError, match='ORDER_RESULT_UNKNOWN'):
            _execute(runtime, 'CANCEL_ORDER', order_id, terms)
        lease = _new_lease(profile, lease)
        ledger = PaperLedgerStore(profile/'paper.sqlite3', profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={policy.policy_id: policy},
                                 calendars={'runtime-calendar@1': CALENDAR}, clock=clock)
        coordinator = PaperCoordinator(ledger, profile/'jobs.sqlite3', profile_lease=ledger.profile_lease)
        reopened = recover_paper_runtime(profile_dir=profile, profile_lease=lease,
            snapshot_store=SnapshotStore(snapshots.import_dir, profile_lease=lease),
            budget_client=client, ledger=ledger, coordinator=coordinator,
            strategy_version='B-SYNTHETIC@1', configuration_digest=CONFIGURATION_DIGEST,
            research_clock=lambda: clock.value, defer_repairs=True)
        _, before_rows = reopened._session_store.load()
        ledger.control('changed-after-preflight', ledger.snapshot()['version'], 'pause')
        history = _ledger_history(profile)
        with pytest.raises(ApplicationRuntimeError, match='state changed before finalization'):
            reopened._finalize_recovery_repairs()
        assert reopened._session_store.load()[1] == before_rows
        assert _ledger_history(profile) == history
        lease.close()
        with pytest.raises(LedgerError) as error:
            reopened._finalize_recovery_repairs()
        assert error.value.code == 'PROFILE_LEASE_NOT_OWNER'
        assert _ledger_history(profile) == history
    finally:
        lease.close()


def test_reconcile_preserves_actual_round_admission_and_accepted_count(tmp_path):
    from test_paper_risk_chain_b import bind, save
    from test_risk_gate_hook_coordinator import manual_env, manual_order
    ledger, policy = manual_env(tmp_path, profile_lease=_lease_support.at(tmp_path))
    coordinator, policies, _, _ = bind(_lease_support.at, ledger, tmp_path)
    save(policies, ledger, rules={'round_max_buy_qty': 200, 'round_max_orders': 2})
    accepted = manual_order(coordinator, policy, 'accepted-with-admission')
    original = ledger.snapshot()['orders'][accepted['order_id']]
    terms = OrderTerms(**original['terms'])
    replacement = coordinator.replace_order('replacement-with-admission', accepted['order_id'], terms)
    quota_before, history = ledger.quota_view('persistent-task-1'), _ledger_history(tmp_path, path=ledger.path)
    assert quota_before['orders_used'] == 2
    assert quota_before['bought_qty'] == 100
    proof = coordinator.reconcile_order_lifecycle('replacement-with-admission')
    assert proof['receipt'] == replacement
    assert ledger.snapshot()['orders'][replacement['order_id']]['risk_admission']['round_key'] == 'persistent-task-1'
    assert ledger.quota_view('persistent-task-1') == quota_before
    assert _ledger_history(tmp_path, path=ledger.path) == history
