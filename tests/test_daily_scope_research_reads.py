"""Task DATA read union pins; no Source admission, model call or Paper UAT."""
import pytest

from aq_next.daily_scope_research_reads import (
    DailyScopeResearchReadError,
    assert_daily_scope_research_read_context_current,
    resolve_daily_scope_research_read_context,
)
from aq_next.daily_scope_source import daily_scope_source_view
from aq_next.data.paper_market_data import _AUDITED_PIT_SOURCE_RIGHTS_CATALOG
from aq_next.paper_runtime_resources import PaperRuntimeResources
from test_daily_preset_owner import daily_preset_host
from test_daily_scope_account_holdings import (
    FUTURE_UNIVERSE,
    HELD_INSTRUMENT_ID,
    HELD_READ_SYMBOL,
    _create_held_lot,
)
from test_daily_scope_order import (
    ROOT_DECISION,
    ROOT_TARGET,
    SCOPED_DECISION,
    SCOPED_TARGET,
    _publish_universe_scope,
    _terms,
    scope_order_env,
)
from test_daily_scope_source_view import _future_task
from test_daily_scope_task import _due_tick, _request


def _bare_context(env, task):
    return resolve_daily_scope_research_read_context(
        scheduler=env.scheduler,
        ledger=env.ledger,
        snapshot_store=env.store,
        root_spec=env.spec,
        task=task,
    )


def test_task_reads_keep_excluded_positive_lot_and_live_order(scope_order_env):
    env = scope_order_env
    _create_held_lot(env)

    live_terms = _terms(
        env.spec.policy,
        calendar_id=env.spec.calendar_id,
        trading_days=env.spec.calendar_days,
        decision=SCOPED_DECISION,
        target=SCOPED_TARGET,
    )
    live_order_id = env.ledger.accept(
        "daily-research-live-order", env.ledger.snapshot()["version"], live_terms,
    )["order_id"]

    _publish_universe_scope(
        env, items=FUTURE_UNIVERSE,
        command_key="daily-research-excluded-read-scope", version_hex="e",
    )
    task = _request(env.scheduler, _due_tick(env.scheduler))
    context = _bare_context(env, task)

    assert context.business_symbols == tuple(sorted(FUTURE_UNIVERSE))
    assert HELD_READ_SYMBOL not in context.business_symbols
    assert context.held_instrument_ids == (HELD_INSTRUMENT_ID,)
    assert context.live_order_instruments == ((live_order_id, "CN.SH.600000"),)
    assert context.read_symbols == tuple(sorted((
        *FUTURE_UNIVERSE, HELD_READ_SYMBOL,
    )))
    assert context.ledger_version == env.ledger.snapshot()["version"]
    assert context.scheduler_head == env.scheduler._read_verified()["head"]


def test_task_read_context_refuses_changed_book_and_scheduler(scope_order_env):
    env = scope_order_env
    _publish_universe_scope(
        env, items=FUTURE_UNIVERSE,
        command_key="daily-research-context-scope", version_hex="d",
    )
    task = _request(env.scheduler, _due_tick(env.scheduler))
    context = _bare_context(env, task)
    assert assert_daily_scope_research_read_context_current(
        scheduler=env.scheduler, ledger=env.ledger, snapshot_store=env.store,
        root_spec=env.spec, task=task, context=context,
    ) == context

    changed_book_terms = _terms(
        env.spec.policy,
        calendar_id=env.spec.calendar_id,
        trading_days=env.spec.calendar_days,
        decision=ROOT_DECISION,
        target=ROOT_TARGET,
    )
    env.ledger.accept(
        "daily-research-context-book-change",
        env.ledger.snapshot()["version"], changed_book_terms,
    )
    with pytest.raises(DailyScopeResearchReadError) as changed_book:
        assert_daily_scope_research_read_context_current(
            scheduler=env.scheduler, ledger=env.ledger, snapshot_store=env.store,
            root_spec=env.spec, task=task, context=context,
        )
    assert changed_book.value.code == "DAILY_SCOPE_RESEARCH_READ_CHANGED"

    context = _bare_context(env, task)
    env.scheduler.control("daily-research-context-head-change", "PAUSE")
    with pytest.raises(DailyScopeResearchReadError) as changed_head:
        assert_daily_scope_research_read_context_current(
            scheduler=env.scheduler, ledger=env.ledger, snapshot_store=env.store,
            root_spec=env.spec, task=task, context=context,
        )
    assert changed_head.value.code == "DAILY_SCOPE_RESEARCH_READ_CHANGED"


def test_task_source_qualification_stays_missing_without_original_source_owner(
    daily_preset_host,
):
    host = daily_preset_host
    app = host.application
    market = host.resources.snapshot_resolver.__self__
    _draft, task = _future_task(host)
    assert dict(_AUDITED_PIT_SOURCE_RIGHTS_CATALOG) == {}

    with daily_scope_source_view(
        owner=market, resources=host.resources, application=app, task=task,
    ) as view:
        scope = PaperRuntimeResources.model_qualification_probe_scope(
            host.resources,
            application=app,
            profile_lease=host.lease,
            execution_policy=view.spec.policy,
            daily_scope_task=task,
        )
        assert scope.symbols == view.read_symbols

        dependencies = host.resources.daily_scope_execution_dependencies(
            application=app,
            profile_lease=host.lease,
            execution_policy=app.spec.policy,
            daily_scope_task=task,
        )
        dependencies_by_key = {row.key: row for row in dependencies}
        assert dependencies_by_key["daily.scope.research_reads"].state == "VERIFIED"
        assert dependencies_by_key["model.inference"].state != "VERIFIED"

        rows = host.owner._inference_qualification._static_source_dependencies(
            host.resources, app._runtime, application=app,
            profile_lease=host.lease, execution_policy=app.spec.policy,
            issue_rights=True,
        )
        by_key = {row.key: row for row in rows}
        assert by_key["market.pit.source_rights"].reason_code == (
            "PAPER_DAILY_SOURCE_USE_EVIDENCE_PENDING"
        )
        assert by_key["market.daily_facts.source_rights"].reason_code == (
            "PAPER_DAILY_SOURCE_USE_EVIDENCE_PENDING"
        )
        assert market._qualification_source_rights_issued == {}
        assert host.owner._published is None

