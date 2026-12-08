"""Controlled automatic daily review and exit binding selectors."""
from dataclasses import replace

import pytest

from aq_next.daily_scope_automatic_exit import (
    DailyScopeAutomaticExitError,
    daily_scope_research_instruments_from_context,
    select_daily_scope_automatic_exit_binding,
    select_daily_scope_research_batch,
)
from aq_next.daily_scope_research_reads import DailyScopeResearchReadContext
from aq_next.execution.daily_held_exit import enforce_daily_held_exit_request
from aq_next.persistence.ledger import LedgerError, canonical
from test_daily_scope_account_holdings import (
    FUTURE_UNIVERSE,
    HELD_INSTRUMENT_ID,
    HELD_READ_SYMBOL,
)
from test_daily_scope_exit_selection import _archive_version, _bind, _select
from test_daily_scope_order import (
    SCOPED_DECISION,
    SCOPED_TARGET,
    _terms,
    scope_order_env,
)
from test_daily_scope_research_reads import _bare_context
from test_daily_scope_task import _due_tick, _request


def test_automatic_exit_selects_registered_binding_without_rewriting_base_policy(
    scope_order_env,
):
    env = scope_order_env
    binding = _archive_version(env)
    _bind(env, binding)
    selected = _select(env)
    base_policy = selected.current_risk_policy
    base_manifest = canonical(base_policy.manifest())
    before = canonical(env.ledger.snapshot())

    effective = select_daily_scope_automatic_exit_binding(
        selected,
        instrument_id=HELD_INSTRUMENT_ID,
        business_symbols=tuple(sorted(FUTURE_UNIVERSE)),
    )

    assert effective == binding
    assert canonical(effective.policy.manifest()) == canonical(
        env.ledger.policies[effective.policy.policy_id].manifest()
    )
    assert selected.current_risk_policy is base_policy
    assert canonical(base_policy.manifest()) == base_manifest
    assert canonical(env.ledger.snapshot()) == before


def test_automatic_exit_keeps_intrinsic_buy_rejection_and_refuses_wrong_binding(
    scope_order_env,
):
    env = scope_order_env
    archived = _archive_version(env)
    _bind(env, archived)
    selected = _select(env)
    binding = select_daily_scope_automatic_exit_binding(
        selected,
        instrument_id=HELD_INSTRUMENT_ID,
        business_symbols=tuple(sorted(FUTURE_UNIVERSE)),
    )

    # Selection does not rewrite the original planned action; /11 rejects BUY.
    with pytest.raises(LedgerError, match="DAILY_HELD_EXIT_SELL_ONLY"):
        enforce_daily_held_exit_request(
            binding.policy, instrument_id=HELD_INSTRUMENT_ID, side="BUY",
            calendar_id=binding.calendar_id,
        )

    incorrect = replace(
        binding,
        binding_id="daily-held-exit-binding-" + "0" * 64,
    )
    with pytest.raises(LedgerError, match="DAILY_HELD_EXIT_VERSION_BINDING_INVALID"):
        select_daily_scope_automatic_exit_binding(
            selected,
            instrument_id=HELD_INSTRUMENT_ID,
            business_symbols=tuple(sorted(FUTURE_UNIVERSE)),
            expected_binding=incorrect,
        )


def test_research_union_includes_held_and_live_order_but_preserves_screened_scope(
    scope_order_env,
):
    env = scope_order_env
    _archive_version(env)
    live_terms = _terms(
        env.spec.policy,
        calendar_id=env.spec.calendar_id,
        trading_days=env.spec.calendar_days,
        decision=SCOPED_DECISION,
        target=SCOPED_TARGET,
    )
    live_order = env.ledger.accept(
        "automatic-daily-review-live-order",
        env.ledger.snapshot()["version"],
        live_terms,
    )
    task = _request(env.scheduler, _due_tick(env.scheduler))
    context = _bare_context(env, task)
    screened = ("000001.SZ",)

    result = daily_scope_research_instruments_from_context(
        context,
        business_symbols=context.business_symbols,
        screened_symbols=screened,
    )

    assert context.business_symbols == tuple(sorted(FUTURE_UNIVERSE))
    assert HELD_READ_SYMBOL not in context.business_symbols
    assert result.screened_symbols == screened
    assert set(result.mandatory_symbols) == {HELD_READ_SYMBOL}
    assert set(result.research_symbols) == {
        *screened, HELD_READ_SYMBOL,
    }
    assert context.live_order_instruments == ((live_order["order_id"], HELD_INSTRUMENT_ID),)


_PENDING = tuple(f"{600010 + index}.SH" for index in range(10))
_HELD = (_PENDING[-1], "000020.SZ", "000021.SZ", "430020.BJ")
_OPPORTUNITIES = ("600099.SH", "000099.SZ")


def _instrument_id(symbol):
    code, exchange = symbol.split(".")
    return f"CN.{exchange}.{code}"


def _controlled_read_context(*, business, held, pending):
    # Deliberately inert: the real resolver separately pins these fields to
    # Scheduler/Ledger/Store and the Source owner validates the real view.
    return DailyScopeResearchReadContext(
        task_key="CONTROLLED-task", schedule_id="CONTROLLED-schedule",
        manifest_version=1, manifest_digest="a" * 64, scope_id="CONTROLLED-scope",
        daily_scope_binding_json=None, root_configuration_digest="b" * 64,
        business_symbols=business,
        read_symbols=tuple(sorted(set(business) | set(held) | set(pending))),
        held_instrument_ids=tuple(_instrument_id(symbol) for symbol in held),
        live_order_instruments=tuple(
            (f"CONTROLLED-order-{index}", _instrument_id(symbol))
            for index, symbol in enumerate(pending)
        ),
        ledger_version=3, ledger_state_digest="c" * 64, scheduler_head=(4, "d" * 64),
        task_clock_identity=("2026-09-15T09:00:00+08:00", "", "", "CONTROLLED-clock"),
    )


def _mixed_obligations():
    return _controlled_read_context(
        business=tuple(sorted(set(_PENDING + _HELD + _OPPORTUNITIES))),
        held=_HELD, pending=_PENDING,
    )


def _batch(context, screened, index, **options):
    return select_daily_scope_research_batch(
        context, business_symbols=context.business_symbols, screened_symbols=screened,
        cycle_index=index, **options,
    )


@pytest.mark.parametrize("limit", [1, 3, 8])
def test_bounded_batch_rotates_pending_and_held_even_when_pending_alone_exceeds_limit(limit):
    context = _mixed_obligations()
    screened = (_PENDING[0], _OPPORTUNITIES[1], _HELD[-1], _OPPORTUNITIES[0])
    original_binding = context.binding()
    expected = set(_PENDING + _HELD)
    turns = (len(expected) + limit - 1) // limit

    for start in (0, 1, 7, 37):
        seen = set()
        for index in range(start, start + turns):
            batch = _batch(context, screened, index, limit=limit)
            assert batch == _batch(context, screened, index, limit=limit)
            assert len(batch.research_symbols) == len(set(batch.research_symbols)) == limit
            assert batch.research_symbols == batch.selected_mandatory_symbols
            assert batch.pending_symbols == _PENDING and set(batch.held_symbols) == set(_HELD)
            assert set(batch.mandatory_symbols) == expected
            assert set(batch.selected_mandatory_symbols).isdisjoint(batch.deferred_mandatory_symbols)
            assert set(batch.selected_mandatory_symbols + batch.deferred_mandatory_symbols) == expected
            assert batch.open_candidate_symbols == _OPPORTUNITIES[::-1]
            assert not batch.selected_open_candidate_symbols
            assert batch.deferred_open_candidate_symbols == _OPPORTUNITIES[::-1]
            assert list(batch.selected_mandatory_symbols) == sorted(
                batch.selected_mandatory_symbols,
                key=lambda symbol: (symbol not in _PENDING, symbol),
            )
            seen.update(batch.selected_mandatory_symbols)
        assert seen == expected
    assert _batch(context, screened, 0, limit=limit).research_symbols == _PENDING[:limit]
    assert context.binding() == original_binding


def test_canonical_mixed_screen_keeps_holdings_pending_and_opportunities_distinct():
    held = "000021.SZ"
    pending_only = "430020.BJ"
    extra_candidate = "600122.SH"
    context = _controlled_read_context(
        business=(held, *_OPPORTUNITIES, extra_candidate),
        held=(held,), pending=(pending_only, held),
    )
    context = replace(
        context, held_instrument_ids=(*context.held_instrument_ids, " 000021.sz "),
        live_order_instruments=(*context.live_order_instruments, ("CONTROLLED-alias-order", pending_only)),
    )
    screened = (
        "CN.SZ.000021", _OPPORTUNITIES[1], _instrument_id(_OPPORTUNITIES[1]),
        _OPPORTUNITIES[0], extra_candidate,
    )
    batch = _batch(context, screened, 17, limit=4)
    assert batch.screened_symbols == (held, _OPPORTUNITIES[1], _OPPORTUNITIES[0], extra_candidate)
    assert batch.pending_symbols == (held, pending_only)
    assert batch.held_symbols == (held,)
    assert batch.mandatory_symbols == (held, pending_only)
    assert batch.selected_mandatory_symbols == (held, pending_only)
    assert batch.deferred_mandatory_symbols == ()
    assert batch.selected_open_candidate_symbols == _OPPORTUNITIES[::-1]
    assert batch.deferred_open_candidate_symbols == (extra_candidate,)
    assert batch.research_symbols == (held, pending_only, *_OPPORTUNITIES[::-1])
    # It is read-authorized, not a member of the approved business screen.
    with pytest.raises(DailyScopeAutomaticExitError, match="DAILY_SCOPE_RESEARCH_READ_SET_INVALID"):
        _batch(context, (pending_only,), 0)


def test_legacy_union_preserves_literal_screen_alias_and_outside_open_scope_reads():
    held = "430020.BJ"
    pending = "600019.SH"
    context = _controlled_read_context(
        business=(pending, *_OPPORTUNITIES), held=(held,), pending=(pending,),
    )
    screened_alias = _instrument_id(_OPPORTUNITIES[0])
    legacy = daily_scope_research_instruments_from_context(
        context, business_symbols=context.business_symbols, screened_symbols=(screened_alias,),
    )
    assert legacy.screened_symbols == (screened_alias,)
    assert legacy.mandatory_symbols == (held, pending)
    assert legacy.research_symbols == (screened_alias, held, pending)
    bounded = _batch(context, (screened_alias,), 0)
    assert bounded.research_symbols == (pending, held, _OPPORTUNITIES[0])
    assert bounded.open_candidate_symbols == (_OPPORTUNITIES[0],)


def test_potentially_deferred_unauthorized_obligation_cannot_be_hidden_by_capacity():
    context = _mixed_obligations()
    excluded_held = "430021.BJ"
    context = replace(
        context, held_instrument_ids=(*context.held_instrument_ids, _instrument_id(excluded_held)),
    )
    with pytest.raises(DailyScopeAutomaticExitError, match="DAILY_SCOPE_RESEARCH_READ_SET_INVALID"):
        _batch(context, _OPPORTUNITIES, 0)


@pytest.mark.parametrize("overrides", [
    {"limit": 9}, {"limit": 0}, {"limit": True}, {"cycle_index": -1}, {"cycle_index": True},
    {"business_symbols": _OPPORTUNITIES}, {"screened_symbols": _PENDING},
    {"screened_symbols": ("unrecognized",)},
])
def test_new_batch_refuses_invalid_cap_ordinal_or_input_scope(overrides):
    context = _mixed_obligations()
    args = {"business_symbols": context.business_symbols, "screened_symbols": _OPPORTUNITIES, "cycle_index": 0}
    with pytest.raises(DailyScopeAutomaticExitError, match="DAILY_SCOPE_RESEARCH_READ_SET_INVALID"):
        select_daily_scope_research_batch(context, **{**args, **overrides})


def test_batch_selection_reproduces_persisted_slot_after_scheduler_reopen(tmp_path):
    from aq_next.paper_application import _cycle_index
    from aq_next.paper_scheduler import PaperScheduler
    from test_paper_scheduler import _clock, _new

    base = _mixed_obligations()

    def from_persisted(scheduler, task_key):
        verified = scheduler._read_verified()
        row = verified["tasks"][task_key]
        manifest = verified["manifests"][(row["schedule_id"], row["manifest_version"])][0]
        context = replace(
            base, task_key=task_key, schedule_id=row["schedule_id"],
            manifest_version=row["manifest_version"], manifest_digest=row["manifest_digest"],
            scheduler_head=verified["head"],
            task_clock_identity=tuple(row[key] for key in (
                "scheduled_for", "clock_lower", "clock_upper", "clock_origin",
            )),
        )
        return _batch(context, _OPPORTUNITIES, _cycle_index(manifest, row["scheduled_for"]))

    profile, lease, scheduler, _ = _new(tmp_path)
    cold = None
    try:
        first_key = scheduler.tick(_clock("2026-09-15T09:00:01"))["task_key"]
        first = from_persisted(scheduler, first_key)
        assert first.cycle_index == 0 and first.research_symbols == _PENDING[:8]
        scheduler.close()
        cold = PaperScheduler.open(profile, profile_lease=lease, runner=lambda _task: {})
        assert from_persisted(cold, first_key) == first
        assert cold.tick(_clock("2026-09-15T09:00:02"))["status"] == "NO_DUE_TASK"

        second_key = cold.tick(_clock("2026-09-15T09:10:01"))["task_key"]
        second = from_persisted(cold, second_key)
        assert second.cycle_index == 1 and second.research_symbols != first.research_symbols
        assert set(first.research_symbols + second.research_symbols) == set(base.read_symbols) - set(_OPPORTUNITIES)
        assert from_persisted(cold, first_key) == first
    finally:
        if cold is not None:
            cold.close()
        else:
            scheduler.close()
        lease.close()
