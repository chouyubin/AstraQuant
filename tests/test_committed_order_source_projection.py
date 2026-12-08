"""Read-only projection component; no App/Lease, SQLite or provider startup."""

from collections import Counter
from dataclasses import replace
from datetime import datetime
from hashlib import sha256
from types import SimpleNamespace

import pytest

from aq_next import daily_scope_source as selection
from aq_next.daily_scope_lineage import root_daily_scope_version
from aq_next.daily_scope_order import DailyScopeOrderContext
from aq_next.data import paper_daily_source_consumer as consumer
from aq_next.data.akshare_free_market_data import AKSHARE_TENCENT_CONTRACT_ID
from aq_next.data.configured_daily_paper import ConfiguredDailyPaperError, ConfiguredDailyPaperFactory
from aq_next.data.paper_daily_source_rights import _current_binding_context
from aq_next.data.paper_market_data import ObservedPaperMarketData, PaperMarketDataError
from aq_next.data.personal_research_policy import PERSONAL_LOCAL_RESEARCH
from aq_next.data.snapshots import SnapshotStore
from aq_next.execution.paper_default_policy import paper_default_daily_policy_from_config
from aq_next.paper_application import PaperApplicationSpec
from aq_next.paper_scheduler import ScheduleManifest
from aq_next.persistence.ledger import ClockReading, canonical
from aq_next.runtime import ApplicationRuntime


@pytest.fixture
def local_selection(monkeypatch):
    """Keep the original view/context machinery; use inert owner/DB seams."""
    day = "2026-11-04"
    days = ("2026-11-03", day)
    symbols = ("600000.SH",)
    stamp = datetime.fromisoformat(f"{day}T15:36:00+08:00")
    actual = ClockReading(stamp, stamp, "CONTROLLED_ORIGINAL_READING_SHAPE")
    calls = Counter()
    state = {"book": True, "factory": True}

    def counted(key, value):
        calls[key] += 1
        return value

    lease = SimpleNamespace(lifecycle_generation=1, assert_owner=lambda: counted("lease", None))
    factory = object.__new__(ConfiguredDailyPaperFactory)
    factory._profile_lease = lease
    factory._provider_id = "AKSHARE"
    factory._adapter_type = SimpleNamespace  # The descriptor alone names it.
    factory._public_revision = {"source_revision": "control-revision"}
    factory._local_policy_validation = SimpleNamespace()

    def validated_config():
        if not state["factory"]:
            raise ConfiguredDailyPaperError("CONFIGURED_DAILY_PAPER_SOURCE_REVISION_CHANGED")
        return counted("factory", {"research_policy_mode": PERSONAL_LOCAL_RESEARCH})

    monkeypatch.setattr(factory, "_validated_config", validated_config)
    policy = paper_default_daily_policy_from_config(
        policy_id="controlled-committed-policy", known_at="2026-11-03T15:00:00+08:00",
        instruments=symbols, max_order_quantity=1000, max_position_lots=2,
        max_cash_fraction="0.2", minimum_listing_calendar_months=12,
        participation_rate="0.1", daily_bar_source_provider_contract_ids=(AKSHARE_TENCENT_CONTRACT_ID,),
    )
    schedule = ScheduleManifest(
        schedule_id="controlled-committed-schedule", version=1, calendar_id="control-calendar",
        trading_days=days, run_times=("16:30:00",), window_start="15:35:00",
        window_end="17:00:00", freeze_time="17:00:00",
    )
    root = PaperApplicationSpec(
        mode="PAPER", account_id="control-account", initial_cash="100000.00", strategy_version="control-v1",
        policy=policy, calendar_id=schedule.calendar_id, calendar_days=days, schedule=schedule, symbols=symbols,
        model_grant_id="control-grant", model_grant_version=1, model_account_id="control-model-account",
        model_name="qwen3.6-35b-a3b", model_provider_id="control", data_binding_id="AKSHARE",
        clock_binding_id="control-clock", account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/7",
        account_configuration_digest="a" * 64,
    )
    spec = replace(root)
    order_id = "O-control"
    book = {"version": 9, "orders": {order_id: "ACCEPTED"}}
    book_digest = sha256(canonical(book).encode("utf-8")).hexdigest()
    context = DailyScopeOrderContext(
        order_id, root_daily_scope_version(root), policy, spec.calendar_id, days, root.account_configuration_digest,
    )
    account_context = SimpleNamespace(
        reading=actual, closing=False, observation_trading_day=day, reference_trading_day=days[0],
        read_symbols=symbols, ledger_version=9, ledger_state_digest="b" * 64,
    )
    clock = lambda: counted("clock", actual)
    store = object.__new__(SnapshotStore)
    store._profile_lease = lease
    runtime = object.__new__(ApplicationRuntime)
    runtime.profile_lease, runtime._daily_research_spec, runtime._snapshot_store = lease, root, store
    runtime._ledger = SimpleNamespace(
        profile_lease=lease, policies={policy.policy_id: policy}, calendars={spec.calendar_id: days}, clock=clock,
        snapshot=lambda: counted("book", {"version": book["version"], "orders": dict(book["orders"])}),
    )
    app, resources, qualification = SimpleNamespace(_spec=root), object(), object()
    owner = object.__new__(ObservedPaperMarketData)
    owner._runtime, owner.symbols, owner._clock = runtime, symbols, clock
    owner._provider_factories, owner._qualification_source_rights_generation = (factory,), 0

    def graph(actual_owner, actual_resources, actual_app):
        assert (actual_owner, actual_resources, actual_app) == (owner, resources, app)
        calls["graph"] += 1
        factory.assert_current()
        return factory, qualification, lease

    def order_owners(actual_owner, actual_resources, actual_app, target):
        assert target == order_id
        calls["order_replay"] += 1
        if not state["book"]:
            selection._reject()
        graph(actual_owner, actual_resources, actual_app)
        return spec, factory, qualification, lease, context, book_digest, book["version"], (4, "c" * 64)

    def account_owners(actual_owner, actual_resources, actual_app, **_kwargs):
        calls["account_replay"] += 1
        graph(actual_owner, actual_resources, actual_app)
        return spec, factory, qualification, lease, account_context

    monkeypatch.setattr(selection, "_owner_graph", graph)
    monkeypatch.setattr(selection, "_order_owners", order_owners)
    monkeypatch.setattr(selection, "_account_owners", account_owners)
    return SimpleNamespace(
        owner=owner, app=app, resources=resources, spec=spec, policy=policy, order_id=order_id, book=book,
        context=lambda: selection.daily_scope_order_source_view(
            owner=owner, resources=resources, application=app, order_id=order_id,
        ), account=lambda: selection.daily_scope_account_source_view(
            owner=owner, resources=resources, application=app, reading=actual,
        ), actual=actual, days=days, calls=calls, state=state, factory=factory, lease=lease,
        policy_digest=sha256(canonical(policy.manifest()).encode()).hexdigest(),
    )


def test_committed_context_validates_selection_once(local_selection):
    f = local_selection
    with f.context():
        f.calls.clear()
        runtime, spec, snapshot, days, reading = consumer._context(f.owner)
        assert runtime is f.owner._runtime and spec is f.spec
        assert snapshot == f.book
        assert days == f.days and reading is f.actual
        assert f.calls["clock"] == f.calls["book"] == 1
        assert f.calls["order_replay"] == 1, dict(f.calls)
        assert f.calls["lease"] == 1 and f.calls["factory"] == 3
    assert selection.current_daily_scope_source_view(f.owner) is None


def test_committed_context_refuses_changed_terminal_book_at_same_version(local_selection, monkeypatch):
    f = local_selection
    ledger = f.owner._runtime._ledger
    existing_snapshot = ledger.snapshot

    def changed_terminal_snapshot():
        state = existing_snapshot()
        state["orders"][f.order_id] = "CANCELLED"
        return state

    with f.context() as view:
        # Order proof remains the same, including its version and Scheduler
        # head. Only the normal terminal snapshot now presents different bytes.
        assert view._order_book_version == f.book["version"]
        assert view._order_book_digest == sha256(canonical(f.book).encode("utf-8")).hexdigest()
        with monkeypatch.context() as change:
            change.setattr(ledger, "snapshot", changed_terminal_snapshot)
            f.calls.clear()
            with pytest.raises(PaperMarketDataError) as changed:
                consumer._context(f.owner)
            assert changed.value.code == "PAPER_DAILY_SOURCE_LEDGER_CHANGED"
            assert f.calls["order_replay"] == f.calls["clock"] == f.calls["book"] == f.calls["lease"] == 1


def test_committed_rights_description_validates_selection_once(local_selection):
    f = local_selection
    with f.context() as view:
        ordinary_binding = consumer.daily_source_static_binding(f.owner, f.spec)
        assert ordinary_binding["daily_read_purpose"] == "COMMITTED_ORDER"
        assert ordinary_binding["daily_order_id"] == f.order_id
        f.calls.clear()
        chosen, binding, checked = _current_binding_context(
            f.owner, policy_digest=f.policy_digest, daily_source_binding=ordinary_binding,
        )
        assert chosen is f.spec and binding == ordinary_binding and checked is view
        assert f.calls["order_replay"] == 1, dict(f.calls)
        assert f.calls["factory"] == 3
    assert selection.current_daily_scope_source_view(f.owner) is None


def test_wrong_owner_purpose_or_expired_selection_cannot_be_reused(local_selection):
    f = local_selection
    with f.context() as view:
        foreign = object.__new__(ObservedPaperMarketData)
        foreign.__dict__.update(f.owner.__dict__)
        with pytest.raises(selection.DailyScopeSourceViewError):
            consumer._daily_source_static_binding(foreign, f.spec, _committed_order_view=view)
        with pytest.raises(selection.DailyScopeSourceViewError):
            consumer._daily_source_static_binding(f.owner, replace(f.spec), _committed_order_view=view)
    with pytest.raises(selection.DailyScopeSourceViewError):
        consumer._daily_source_static_binding(f.owner, f.spec, _committed_order_view=view)
    with f.account() as account_view:
        f.calls.clear()
        with pytest.raises(selection.DailyScopeSourceViewError):
            consumer._daily_source_static_binding(f.owner, f.spec, _committed_order_view=account_view)
        assert f.calls["account_replay"] == 0
        consumer._context(f.owner)
        assert f.calls["account_replay"] == 3  # Unchanged non-order path.


@pytest.mark.parametrize("invalidate", ("lease", "rights", "revision"))
def test_local_projection_rechecks_owner_generation(local_selection, monkeypatch, invalidate):
    f = local_selection
    with f.context() as view, monkeypatch.context() as change:
        if invalidate == "lease":
            change.setattr(f.lease, "lifecycle_generation", 2)
        elif invalidate == "rights":
            change.setattr(f.owner, "_qualification_source_rights_generation", 1)
        else:
            change.setitem(f.factory._public_revision, "source_revision", "changed")
        with pytest.raises(selection.DailyScopeSourceViewError):
            consumer._daily_source_static_binding(f.owner, f.spec, _committed_order_view=view)


def test_fresh_calls_and_changed_policy_fallback_still_revalidate(local_selection, monkeypatch):
    f = local_selection
    with f.context():
        payload = consumer.daily_source_static_binding(f.owner, f.spec)
        f.calls.clear()
        with pytest.raises(PaperMarketDataError) as changed_policy:
            _current_binding_context(f.owner, policy_digest="0" * 64, daily_source_binding=payload)
        assert changed_policy.value.code == "PAPER_DAILY_SOURCE_POLICY_CHANGED"
        assert f.calls["order_replay"] == 2
        with monkeypatch.context() as change:
            change.setitem(f.state, "book", False)
            with pytest.raises(selection.DailyScopeSourceViewError):
                consumer._context(f.owner)
            with pytest.raises(selection.DailyScopeSourceViewError):
                _current_binding_context(f.owner, policy_digest=f.policy_digest, daily_source_binding=payload)


def test_static_projection_still_checks_current_supplier(local_selection, monkeypatch):
    f = local_selection
    with f.context() as view, monkeypatch.context() as change:
        change.setitem(f.state, "factory", False)
        with pytest.raises(ConfiguredDailyPaperError) as unavailable:
            consumer._daily_source_static_binding(f.owner, f.spec, _committed_order_view=view)
        assert unavailable.value.code == "CONFIGURED_DAILY_PAPER_SOURCE_REVISION_CHANGED"
