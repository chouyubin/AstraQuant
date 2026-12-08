from datetime import datetime

import pytest

from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
from aq_next.daily_scope_ledger import (
    DailyScopeLedgerError,
    rehydrate_paper_execution_bindings,
)
from aq_next.execution.daily_open_policy import daily_order_terms
from aq_next.execution.paper_default_policy import paper_default_daily_policy_from_config
from aq_next.persistence.ledger import ClockReading, PaperLedgerStore, canonical

import _lease_support


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


class _Clock:
    value = "2026-09-18T16:00:00+08:00"

    def __call__(self):
        point = datetime.fromisoformat(self.value)
        return ClockReading(point, point, "DAILY_SCOPE_LEDGER_TEST_CLOCK")


def _store(path, *, policies, calendars):
    return PaperLedgerStore(
        path,
        profile_lease=_lease_support.for_path(path),
        policies=policies,
        calendars=calendars,
        clock=_Clock(),
    )


def _daily_policy(policy_id, *, known_at, max_position_lots):
    return paper_default_daily_policy_from_config(
        policy_id=policy_id,
        known_at=known_at,
        instruments=("600000.SH",),
        max_order_quantity=1000,
        max_position_lots=max_position_lots,
        max_cash_fraction="0.20",
        participation_rate="0.10",
        daily_bar_source_provider_contract_ids=(EFINANCE_PROVIDER_ID,),
    )


def _monkeypatch_daily_adapter(monkeypatch):
    monkeypatch.setattr(
        "aq_next.persistence.ledger._current_daily_fact_adapter_contract_ids",
        lambda: {EFINANCE_PROVIDER_ID},
    )


def test_changed_registry_during_snapshot_recheck_has_no_partial_apply(tmp_path, monkeypatch):
    root = _daily_policy("scope-root", known_at="2026-09-18T00:00:00+08:00", max_position_lots=1)
    future = _daily_policy("scope-future", known_at="2026-09-18T00:00:00+08:00", max_position_lots=1)
    days = ("2026-09-18", "2026-09-21")
    path = tmp_path / "paper.sqlite3"
    original = _store(path, policies={root.policy_id: root, future.policy_id: future},
                      calendars={"scope-root": days, "scope-future": days})
    original.initialize("controlled-registry-change", "100000.00", origin="PAPER_DEFAULT")
    before = original.snapshot()
    reopened = _store(path, policies={root.policy_id: root}, calendars={"scope-root": days})
    actual_snapshot = reopened.snapshot
    reads = 0

    def changed_snapshot():
        nonlocal reads
        result = actual_snapshot()
        reads += 1
        if reads == 2:
            reopened.calendars["controlled-concurrent-key"] = days
        return result

    monkeypatch.setattr(reopened, "snapshot", changed_snapshot)
    with pytest.raises(DailyScopeLedgerError, match="^DAILY_SCOPE_LEDGER_SNAPSHOT_CHANGED"):
        rehydrate_paper_execution_bindings(reopened)
    assert future.policy_id not in reopened.policies
    assert "scope-future" not in reopened.calendars
    assert reopened.policies[root.policy_id] is root
    assert actual_snapshot() == before


def test_rehydrate_restores_future_binding_and_preserves_history(tmp_path, monkeypatch):
    _monkeypatch_daily_adapter(monkeypatch)
    profile = tmp_path / "profile"
    profile.mkdir()
    path = profile / "paper.sqlite3"
    root_days = ("2026-09-18", "2026-09-21", "2026-09-22")
    future_days = ("2026-10-05", "2026-10-06")
    root = _daily_policy(
        "PAPER_DEFAULT_POLICY",
        known_at="2026-09-18T15:05:00+08:00",
        max_position_lots=1,
    )
    future = _daily_policy(
        "FUTURE_DAILY_POLICY",
        known_at="2026-10-01T15:05:00+08:00",
        max_position_lots=2,
    )
    genesis = _store(path, policies={}, calendars={})
    genesis.initialize("daily-root-account", "50000.00", origin="PAPER_DEFAULT")
    genesis.control("start", 0, "resume")
    store = _store(
        path,
        policies={root.policy_id: root, future.policy_id: future},
        calendars={"SSE-2026": root_days, "SSE-FUTURE": future_days},
    )
    store.bind_execution_policy(
        "bind-root",
        store.snapshot()["version"],
        policy=root,
        calendar_id="SSE-2026",
        calendar_days=root_days,
    )
    terms = daily_order_terms(
        root,
        instrument_id="CN.SH.600000",
        side="BUY",
        quantity=100,
        target_date="2026-09-21",
        decision_at="2026-09-18T16:00:00+08:00",
        knowledge_cutoff="2026-09-18T16:00:00+08:00",
        trading_days=root_days,
        calendar_id="SSE-2026",
        strategy_id="controlled-daily-scope",
        limit_price="10.00",
    )
    order_id = store.accept(
        "controlled-daily-scope-accept",
        store.snapshot()["version"],
        terms,
    )["order_id"]
    store.bind_execution_policy(
        "bind-future",
        store.snapshot()["version"],
        policy=future,
        calendar_id="SSE-FUTURE",
        calendar_days=future_days,
    )
    before = store.snapshot()
    assert before["origin"] == "PAPER_DEFAULT"
    assert before["policy_bindings"] == {
        root.policy_id: canonical(root.manifest()),
        future.policy_id: canonical(future.manifest()),
    }
    assert before["calendar_bindings"] == {
        "SSE-2026": list(root_days),
        "SSE-FUTURE": list(future_days),
    }
    assert order_id in before["orders"]

    reopened = _store(
        path,
        policies={root.policy_id: root},
        calendars={"SSE-2026": root_days},
    )
    replayed = reopened.snapshot()
    assert future.policy_id not in reopened.policies
    assert "SSE-FUTURE" not in reopened.calendars

    rehydrate_paper_execution_bindings(reopened)
    after = reopened.snapshot()

    assert reopened.policies[root.policy_id] is root
    assert reopened.calendars["SSE-2026"] is root_days
    assert canonical(reopened.policies[future.policy_id].manifest()) == canonical(
        future.manifest()
    )
    assert tuple(reopened.calendars["SSE-FUTURE"]) == future_days
    assert after["version"] == before["version"] == replayed["version"]
    assert after["cash"] == before["cash"]
    assert after["lots"] == before["lots"]
    assert after["orders"] == before["orders"]
    assert after["policy_bindings"] == before["policy_bindings"]
    assert after["calendar_bindings"] == before["calendar_bindings"]


def test_invalid_or_conflicting_bindings_reject_before_registry_mutation(tmp_path, monkeypatch):
    _monkeypatch_daily_adapter(monkeypatch)
    root_days = ("2026-09-18", "2026-09-21", "2026-09-22")
    root = _daily_policy(
        "PAPER_DEFAULT_POLICY",
        known_at="2026-09-18T15:05:00+08:00",
        max_position_lots=1,
    )

    malformed_profile = tmp_path / "malformed"
    malformed_profile.mkdir()
    malformed_path = malformed_profile / "paper.sqlite3"
    malformed_genesis = _store(malformed_path, policies={}, calendars={})
    malformed_genesis.initialize("malformed-account", "1000.00", origin="PAPER_DEFAULT")
    malformed = _store(
        malformed_path,
        policies={root.policy_id: root},
        calendars={"SSE-2026": root_days},
    )
    policy_before = dict(malformed.policies)
    calendar_before = dict(malformed.calendars)

    malformed.snapshot = lambda: {
        "origin": "PAPER_DEFAULT",
        "policy_bindings": {"BAD_POLICY": "{not-json"},
        "calendar_bindings": {},
    }
    with pytest.raises(DailyScopeLedgerError) as policy_failure:
        rehydrate_paper_execution_bindings(malformed)
    assert policy_failure.value.code == "DAILY_SCOPE_LEDGER_BINDING_INVALID"
    assert dict(malformed.policies) == policy_before
    assert malformed.policies[root.policy_id] is policy_before[root.policy_id]
    assert dict(malformed.calendars) == calendar_before

    malformed.snapshot = lambda: {
        "origin": "PAPER_DEFAULT",
        "policy_bindings": {},
        "calendar_bindings": {"BAD_CALENDAR": ["2026-9-1"]},
    }
    with pytest.raises(DailyScopeLedgerError) as calendar_failure:
        rehydrate_paper_execution_bindings(malformed)
    assert calendar_failure.value.code == "DAILY_SCOPE_LEDGER_BINDING_INVALID"
    assert dict(malformed.policies) == policy_before
    assert dict(malformed.calendars) == calendar_before

    conflict_profile = tmp_path / "conflict"
    conflict_profile.mkdir()
    conflict_path = conflict_profile / "paper.sqlite3"
    conflict_genesis = _store(conflict_path, policies={}, calendars={})
    conflict_genesis.initialize("conflict-account", "1000.00", origin="PAPER_DEFAULT")
    bound = _store(
        conflict_path,
        policies={root.policy_id: root},
        calendars={"SSE-2026": root_days},
    )
    bound.bind_execution_policy(
        "bind-conflict-root",
        bound.snapshot()["version"],
        policy=root,
        calendar_id="SSE-2026",
        calendar_days=root_days,
    )
    conflicting_policy = _daily_policy(
        root.policy_id,
        known_at="2026-09-17T15:05:00+08:00",
        max_position_lots=2,
    )
    policy_reopen = _store(
        conflict_path,
        policies={root.policy_id: conflicting_policy},
        calendars={"SSE-2026": root_days},
    )
    with pytest.raises(DailyScopeLedgerError) as conflict_failure:
        rehydrate_paper_execution_bindings(policy_reopen)
    assert conflict_failure.value.code == "DAILY_SCOPE_LEDGER_BINDING_CONFLICT"
    assert policy_reopen.policies[root.policy_id] is conflicting_policy

    conflicting_days = ("2026-09-18",)
    calendar_reopen = _store(
        conflict_path,
        policies={root.policy_id: root},
        calendars={"SSE-2026": conflicting_days},
    )
    with pytest.raises(DailyScopeLedgerError) as calendar_conflict_failure:
        rehydrate_paper_execution_bindings(calendar_reopen)
    assert calendar_conflict_failure.value.code == "DAILY_SCOPE_LEDGER_BINDING_CONFLICT"
    assert calendar_reopen.calendars["SSE-2026"] is conflicting_days


def test_legacy_empty_and_unbound_registries_retain_original_behavior(tmp_path, monkeypatch):
    _monkeypatch_daily_adapter(monkeypatch)
    profile = tmp_path / "legacy"
    profile.mkdir()
    path = profile / "paper.sqlite3"
    root_days = ("2026-09-18", "2026-09-21")
    extra_days = ("2026-10-05",)
    root = _daily_policy(
        "PAPER_DEFAULT_POLICY",
        known_at="2026-09-18T15:05:00+08:00",
        max_position_lots=1,
    )
    extra_policy = _daily_policy(
        "UNBOUND_POLICY",
        known_at="2026-10-01T15:05:00+08:00",
        max_position_lots=2,
    )
    genesis = _store(path, policies={}, calendars={})
    genesis.initialize("legacy-account", "2000.00", origin="PAPER_DEFAULT")
    store = _store(
        path,
        policies={root.policy_id: root, extra_policy.policy_id: extra_policy},
        calendars={"SSE-2026": root_days, "SSE-EXTRA": extra_days},
    )
    before = store.snapshot()
    assert before["policy_bindings"] == {}
    assert before["calendar_bindings"] == {}
    policy_identity = dict(store.policies)
    calendar_identity = dict(store.calendars)

    rehydrate_paper_execution_bindings(store)
    empty_after = store.snapshot()
    assert empty_after["version"] == before["version"]
    assert empty_after["policy_bindings"] == {}
    assert empty_after["calendar_bindings"] == {}
    assert store.policies[root.policy_id] is policy_identity[root.policy_id]
    assert store.policies[extra_policy.policy_id] is policy_identity[extra_policy.policy_id]
    assert store.calendars["SSE-2026"] is calendar_identity["SSE-2026"]
    assert store.calendars["SSE-EXTRA"] is calendar_identity["SSE-EXTRA"]

    store.bind_execution_policy(
        "bind-legacy-root",
        store.snapshot()["version"],
        policy=root,
        calendar_id="SSE-2026",
        calendar_days=root_days,
    )
    bound = store.snapshot()
    reopened = _store(
        path,
        policies={root.policy_id: root, extra_policy.policy_id: extra_policy},
        calendars={"SSE-2026": root_days, "SSE-EXTRA": extra_days},
    )
    rehydrate_paper_execution_bindings(reopened)
    restored = reopened.snapshot()
    assert restored["version"] == bound["version"]
    assert restored["policy_bindings"] == bound["policy_bindings"]
    assert restored["calendar_bindings"] == bound["calendar_bindings"]
    assert reopened.policies[root.policy_id] is root
    assert reopened.policies[extra_policy.policy_id] is extra_policy
    assert reopened.calendars["SSE-2026"] is root_days
    assert reopened.calendars["SSE-EXTRA"] is extra_days

