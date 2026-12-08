"""Manual daily preview scope selection; no model, SDK or SOURCE signing."""
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from aq_next.daily_scope_lineage import root_daily_scope_version
from aq_next import daily_scope_source as daily_scope_source
from aq_next.daily_scope_source import (
    DailyScopeSourceViewError, _DailyScopeSourceView, _SELECTIONS,
    _manual_account_selection, current_daily_scope_source_view,
    daily_scope_manual_source_view,
)
from aq_next.data import paper_market_data as market_module
from aq_next.data import paper_daily_acquisition as acquisition_module
from aq_next.data import paper_daily_source_consumer as consumer_module
from aq_next.data.paper_daily_source_rights import (
    DAILY_FACTS_PURPOSE, DAILY_MODEL_PURPOSE,
    RAW_DAILY_PRICE_BASIS, RESEARCH_ADJUSTED_DAILY_PRICE_BASIS,
    assert_daily_source_field_scope,
)
from test_daily_scope_task import _install_future_scope
from test_daily_source_consumer_binding import daily_source_host


def test_manual_scope_uses_actual_effective_day_and_original_field_matrix(daily_source_host):
    _bootstrap, app, _resources, _market, _settings, clock, _root_probe = daily_source_host
    root = root_daily_scope_version(app.spec)
    _future_root, future = _install_future_scope(SimpleNamespace(
        application=app, resources=_resources, clock=clock,
    ))

    # The scheduled target scope is already registered, but it is not in force
    # at this actual preview decision time.
    clock.value = "2026-09-21T16:30:00+08:00"
    selected_spec, context = _manual_account_selection(app)
    assert context.scope.scope_id == root.scope_id
    assert context.scope.scope_id != future.record()["scope_id"]
    assert selected_spec.symbols == context.scope.symbols
    assert set(context.read_symbols) == (
        set(context.scope.symbols)
        | {f"{instrument.split('.')[2]}.{instrument.split('.')[1]}"
           for instrument in context.held_instrument_ids}
    )

    # Once the original controlled clock reaches the scope's effective date,
    # the same App selector selects that published scope.
    clock.value = "2026-11-04T16:00:00+08:00"
    future_spec, future_context = _manual_account_selection(app)
    assert future_context.scope.scope_id == future.record()["scope_id"]
    assert future_spec.symbols == future_context.scope.symbols

    assert_daily_source_field_scope(
        purpose=DAILY_FACTS_PURPOSE, price_basis=RAW_DAILY_PRICE_BASIS,
        field="close",
    )
    with pytest.raises(market_module.PaperMarketDataError) as adjusted_facts:
        assert_daily_source_field_scope(
            purpose=DAILY_FACTS_PURPOSE,
            price_basis=RESEARCH_ADJUSTED_DAILY_PRICE_BASIS, field="close",
        )
    assert adjusted_facts.value.code == "PAPER_DAILY_SOURCE_FIELD_BASIS_OUT_OF_SCOPE"
    assert_daily_source_field_scope(
        purpose=DAILY_MODEL_PURPOSE,
        price_basis=RESEARCH_ADJUSTED_DAILY_PRICE_BASIS,
        field="turnover_rate_pct",
    )


def test_manual_view_requires_current_original_root_qualification_and_does_not_sign(daily_source_host):
    _bootstrap, app, resources, market, _settings, _clock, _root_probe = daily_source_host
    before = app._runtime._ledger.snapshot()
    assert resources._runtime_qualification_owner._published is None
    assert market_module._AUDITED_PIT_SOURCE_RIGHTS_CATALOG == {}

    with pytest.raises(DailyScopeSourceViewError):
        with daily_scope_manual_source_view(
            owner=market, resources=resources, application=app,
        ):
            pytest.fail("manual data view must require original Root qualification")

    assert market._qualification_source_rights_issued == {}
    assert app._runtime._ledger.snapshot() == before


def test_revoked_root_refuses_manual_new_work_before_any_source_or_sdk_use(daily_source_host):
    _bootstrap, app, resources, market, _settings, _clock, _root_probe = daily_source_host
    before = app._runtime._ledger.snapshot()
    app.revoke_runtime_qualification()
    qualification = resources._runtime_qualification_owner
    assert qualification._revoked is True

    with pytest.raises(DailyScopeSourceViewError):
        with daily_scope_manual_source_view(
            owner=market, resources=resources, application=app,
        ):
            pytest.fail("revoked Root qualification must refuse manual new work")

    assert market._qualification_source_rights_issued == {}
    assert app._runtime._ledger.snapshot() == before


def test_current_manual_view_requires_exact_fence_and_keeps_unfenced_recheck(monkeypatch):
    owner = object()
    resources = object()
    lease = object()
    ledger = object()
    runtime = SimpleNamespace(_ledger=ledger)
    application = SimpleNamespace(_profile_lease=lease, _runtime=runtime)
    view = _DailyScopeSourceView(
        owner=owner, resources=resources, application=application,
        task=None, root_spec=object(), spec=object(), _factory=object(),
        _factory_revision="fixture", _qualification=object(),
        _owner_generation=1, _lease_generation=1, _issuer=object(),
        purpose="MANUAL_NEW_ORDER",
    )
    fence_fields = {
        "active": True, "view": view, "application": application,
        "resources": resources, "profile_lease": lease,
        "runtime": runtime, "ledger": ledger,
    }
    fence = SimpleNamespace(**fence_fields)
    assert_calls = []

    def observe_assert_current(selected_view, *, _manual_scope_fence=None):
        assert selected_view is view
        assert_calls.append(_manual_scope_fence)
        if _manual_scope_fence is None:
            raise DailyScopeSourceViewError(
                "PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT",
            )

    monkeypatch.setattr(_DailyScopeSourceView, "assert_current", observe_assert_current)
    monkeypatch.setattr(_SELECTIONS, "entry", (owner, view), raising=False)
    assert current_daily_scope_source_view(
        owner, manual_scope_fence=fence,
    ) is view
    assert assert_calls == [fence]

    for field, foreign_value in (
        ("view", object()), ("application", object()),
        ("resources", object()), ("profile_lease", object()),
    ):
        invalid = dict(fence_fields, **{field: foreign_value})
        with pytest.raises(DailyScopeSourceViewError):
            current_daily_scope_source_view(
                owner, manual_scope_fence=SimpleNamespace(**invalid),
            )
    assert assert_calls == [fence]

    # The ordinary path still invokes the owner recheck without a fence; its
    # pending refusal is not converted into a silent view lookup.
    with pytest.raises(DailyScopeSourceViewError):
        current_daily_scope_source_view(owner)
    assert assert_calls == [fence, None]

    monkeypatch.setattr(_SELECTIONS, "entry", None, raising=False)
    with pytest.raises(DailyScopeSourceViewError):
        current_daily_scope_source_view(owner, manual_scope_fence=fence)
    assert current_daily_scope_source_view(owner) is None

    foreign_owner = object()
    monkeypatch.setattr(_SELECTIONS, "entry", (foreign_owner, view), raising=False)
    with pytest.raises(DailyScopeSourceViewError):
        current_daily_scope_source_view(owner, manual_scope_fence=fence)
    assert current_daily_scope_source_view(owner) is None


def _rights_scope_test_view(owner, spec, *, purpose="MANUAL_NEW_ORDER"):
    return _DailyScopeSourceView(
        owner=owner, resources=object(),
        application=SimpleNamespace(_profile_lease=object(), _spec=SimpleNamespace(policy=object())),
        task=None, root_spec=spec, spec=spec, _factory=object(),
        _factory_revision="fixture", _qualification=object(),
        _owner_generation=1, _lease_generation=1, _issuer=object(),
        purpose=purpose,
    )


def test_manual_current_rights_revalidates_inside_original_scopes_each_call(monkeypatch):
    owner, spec = object(), object()
    view = _rights_scope_test_view(owner, spec)
    monkeypatch.setattr(_SELECTIONS, "entry", (owner, view), raising=False)
    events = []

    @contextmanager
    def factory_scope(selected_owner):
        assert selected_owner is owner
        events.append("factory-enter")
        try:
            yield
        finally:
            events.append("factory-exit")

    @contextmanager
    def resource_scope(selected_owner):
        assert selected_owner is owner
        events.append("resource-enter")
        try:
            yield
        finally:
            events.append("resource-exit")

    monkeypatch.setattr(
        acquisition_module, "_factory_policy_validation_scope", factory_scope,
    )
    monkeypatch.setattr(
        daily_scope_source, "_manual_rights_resource_validation_scope", resource_scope,
    )
    revalidations = []
    monkeypatch.setattr(
        consumer_module, "_current_rights_unscoped",
        lambda *args, **kwargs: revalidations.append((args, kwargs)) or "original-rights",
    )

    for _ in range(2):
        assert consumer_module._current_rights(owner, spec, ("CN.SH.600519",)) == "original-rights"
    assert len(revalidations) == 2
    assert events == [
        "factory-enter", "resource-enter", "resource-exit", "factory-exit",
        "factory-enter", "resource-enter", "resource-exit", "factory-exit",
    ]


def test_manual_current_rights_borrows_only_same_outer_view(monkeypatch):
    owner, spec = object(), object()
    view = _rights_scope_test_view(owner, spec)
    outer_scope = (owner, view, object())
    scope_current = {"value": True}
    token = daily_scope_source._MANUAL_RIGHTS_RESOURCE_SCOPE.set(outer_scope)
    monkeypatch.setattr(_SELECTIONS, "entry", (owner, view), raising=False)
    monkeypatch.setattr(
        daily_scope_source, "_manual_resource_scope_matches",
        lambda scope, selected_owner, selected_view: (
            scope_current["value"] and scope is outer_scope
            and selected_owner is owner and selected_view is view
        ),
    )
    factory_calls = []

    @contextmanager
    def factory_scope(selected_owner):
        factory_calls.append(selected_owner)
        yield

    @contextmanager
    def forbidden_resource_scope(_selected_owner):
        pytest.fail("matching outer resource scope must be borrowed")
        yield

    monkeypatch.setattr(
        acquisition_module, "_factory_policy_validation_scope", factory_scope,
    )
    monkeypatch.setattr(
        daily_scope_source, "_manual_rights_resource_validation_scope",
        forbidden_resource_scope,
    )
    revalidations = []
    monkeypatch.setattr(
        consumer_module, "_current_rights_unscoped",
        lambda *args, **kwargs: revalidations.append(args) or "original-rights",
    )
    try:
        assert consumer_module._current_rights(owner, spec, ("CN.SH.600519",)) == "original-rights"
        assert factory_calls == [owner]
        assert len(revalidations) == 1

        scope_current["value"] = False
        with pytest.raises(market_module.PaperMarketDataError):
            consumer_module._current_rights(owner, spec, ("CN.SH.600519",))
        scope_current["value"] = True
        monkeypatch.setattr(_SELECTIONS, "entry", (object(), view), raising=False)
        with pytest.raises(market_module.PaperMarketDataError):
            consumer_module._current_rights(owner, spec, ("CN.SH.600519",))
        monkeypatch.setattr(_SELECTIONS, "entry", (owner, view), raising=False)
        with pytest.raises(market_module.PaperMarketDataError):
            consumer_module._current_rights(owner, object(), ("CN.SH.600519",))
        assert len(revalidations) == 1
    finally:
        daily_scope_source._MANUAL_RIGHTS_RESOURCE_SCOPE.reset(token)


def test_nonmanual_current_rights_keeps_unscoped_owner_path(monkeypatch):
    owner, spec = object(), object()
    view = _rights_scope_test_view(owner, spec, purpose="ACCOUNT_OBSERVATION")
    monkeypatch.setattr(_SELECTIONS, "entry", (owner, view), raising=False)

    def forbidden_scope(*_args, **_kwargs):
        pytest.fail("non-manual rights must not add the manual validation scope")

    monkeypatch.setattr(
        acquisition_module, "_factory_policy_validation_scope", forbidden_scope,
    )
    monkeypatch.setattr(
        daily_scope_source, "_manual_rights_resource_validation_scope", forbidden_scope,
    )
    called = []
    monkeypatch.setattr(
        consumer_module, "_current_rights_unscoped",
        lambda *args, **kwargs: called.append(args) or "original-rights",
    )
    assert consumer_module._current_rights(owner, spec, ("CN.SH.600519",)) == "original-rights"
    assert len(called) == 1
