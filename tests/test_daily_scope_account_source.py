"""D028 original account data-view checks, never real SOURCE or Paper UAT.

The existing original-owner fixture has a mutable CONTROLLED clock and blocks
all SDK/model construction. The sole positive rights case uses its explicitly
test-only catalog and fixture provenance, not third-party data permission.
"""
import json
from types import SimpleNamespace

import pytest

from aq_next.daily_scope_source import (
    DailyScopeSourceViewError, current_daily_scope_source_view,
    daily_account_source_rights_binding, daily_scope_account_source_view,
    daily_source_selected_spec, require_daily_account_source_rights,
)
from aq_next.data import paper_market_data as market_module
from aq_next.data.paper_daily_source_consumer import _context, daily_source_static_binding
from aq_next.data.paper_daily_source_rights import _verify_request
from aq_next.persistence.ledger import canonical
from test_daily_scope_source_view import _future_task
from test_daily_source_consumer_binding import (
    _FIXED_POOL_SYMBOLS, _controlled_catalog, _rights, daily_source_host,
)


def _host(parts):
    bootstrap, app, resources, market, settings, clock, scope = parts
    return SimpleNamespace(
        bootstrap=bootstrap, application=app, resources=resources, market=market,
        settings=settings, clock=clock, scope=scope,
    )


def _view(host, **kwargs):
    return daily_scope_account_source_view(
        owner=host.market, resources=host.resources, application=host.application,
        **kwargs,
    )


@pytest.mark.parametrize("daily_source_host", ["fixed_three_symbol_pool"], indirect=True)
def test_fixed_pool_account_scope_blocks_fourth_symbol_before_wire_or_ledger_change(daily_source_host):
    host = _host(daily_source_host)
    app, market = host.application, host.market
    expected = _FIXED_POOL_SYMBOLS

    # The fixture saves CONFIG/7 before constructing this fresh bootstrap owner.
    # Read the owner's bound canonical configuration, not the fixture payload.
    persisted = json.loads(host.resources.runtime_qualification_binding()["configuration_canonical_json"])
    assert persisted["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/7"
    assert tuple(persisted["symbols"]) == expected
    assert tuple(app.spec.symbols) == expected
    assert tuple(market.symbols) == expected

    ledger_before = canonical(app._runtime._ledger.snapshot())
    provider_calls = []
    diagnostic_calls_before = market.last_snapshot_provider_call_count

    def record_wire(*_args, **_kwargs):
        provider_calls.append("wire")
        return ()

    provider = SimpleNamespace(fetch_daily=record_wire)
    now = host.clock().lower
    with _view(host, trading_day=now.date().isoformat()) as view:
        assert view.purpose == "ACCOUNT_OBSERVATION"
        assert tuple(view.spec.symbols) == expected
        assert tuple(view.read_symbols) == expected
        assert tuple(view.account_context.scope.symbols) == expected
        assert daily_source_selected_spec(market) is view.spec
        assert market._request_symbols(expected) == expected

        with pytest.raises(market_module.PaperMarketDataError) as denied:
            market._daily(
                now, symbols=(*expected, "000001.SZ"), _provider=provider,
            )
        assert denied.value.code == "PAPER_DATA_SYMBOL_SCOPE_UNAUTHORIZED"

    assert provider_calls == []
    assert market.last_snapshot_provider_call_count == diagnostic_calls_before
    assert market._qualification_source_rights_issued == {}
    assert canonical(app._runtime._ledger.snapshot()) == ledger_before


def test_original_account_view_selects_effective_calendar_and_missing_source_stays_blocked(daily_source_host):
    host = _host(daily_source_host)
    draft, _task = _future_task(host)
    host.clock.value = "2026-11-05T16:00:00+08:00"  # CONTROLLED fixture only.
    app = host.application
    root = app.spec
    before = canonical(app._runtime._ledger.snapshot())
    head = app._scheduler._read_verified()["head"]
    assert dict(market_module._AUDITED_PIT_SOURCE_RIGHTS_CATALOG) == {}
    with _view(host) as view:
        assert view.purpose == "ACCOUNT_OBSERVATION" and view.task is None
        assert view.account_context.schedule == draft.schedule
        assert view.account_context.reference_trading_day == "2026-11-05"
        assert view.spec.calendar_id == draft.schedule.calendar_id
        assert daily_source_selected_spec(host.market) is view.spec
        assert _context(host.market)[3] == draft.schedule.trading_days
        selected_binding = daily_source_static_binding(host.market, view.spec)
        assert selected_binding["daily_read_purpose"] == "ACCOUNT_OBSERVATION"
        assert "daily_read_purpose" not in daily_source_static_binding(host.market, root)
        with pytest.raises(market_module.PaperMarketDataError) as missing:
            require_daily_account_source_rights(host.market)
        assert missing.value.code == "PAPER_DAILY_SOURCE_USE_EVIDENCE_PENDING"
        with pytest.raises(ValueError, match="PAPER_DAILY_RESEARCH_SCOPE_REQUIRED"):
            host.resources._runtime_qualification_owner._inference_qualification._source_bucket()
        assert not any((view.spec.model_ready, view.spec.real_data_ready,
                        view.spec.trusted_clock_ready, view.spec.paper_fill_ready))
    assert current_daily_scope_source_view(host.market) is None
    assert app.spec is root and app._runtime._daily_research_spec is root
    assert host.market.symbols == root.symbols
    assert host.market._qualification_source_rights_issued == {}
    assert canonical(app._runtime._ledger.snapshot()) == before
    assert app._scheduler._read_verified()["head"] == head
    assert host.resources._runtime_qualification_owner._published is None


def test_account_raw_right_uses_original_issuer_and_cannot_relabel_root_or_model_scope(daily_source_host, monkeypatch):
    host = _host(daily_source_host)
    app = host.application
    _controlled_catalog(monkeypatch, host.market, trusted_fixture_snapshot=True)
    root_right = _rights(app, host.resources, host.market, host.scope, "DAILY_PAPER_FACTS")
    before = canonical(app._runtime._ledger.snapshot())
    with _view(host, trading_day="2026-09-21") as view:
        binding = daily_account_source_rights_binding(host.market)
        assert binding["qualified_scope_digest"] != host.scope.qualified_scope_digest
        right = require_daily_account_source_rights(host.market)
        assert right is not root_right
        previous_root = app.spec
        app._invalidate_runtime_readiness()
        assert app.spec is not previous_root
        assert require_daily_account_source_rights(host.market) is right
        request, _symbols = host.market._qualification_rights_binding(**binding)
        # The original owner freezes symbols before the audited factory sees it.
        request = {**request, "symbols": tuple(request["symbols"])}
        assert _verify_request(host.market, request)["daily_read_purpose"] == "ACCOUNT_OBSERVATION"
        # Existing static field-use permission for the original acquisition
        # is separate from any product model-call permission.
        model_fields = require_daily_account_source_rights(host.market, purpose="MODEL_QUALIFICATION")
        assert model_fields is not right and model_fields.purpose == "MODEL_QUALIFICATION"
        with pytest.raises(ValueError, match="PAPER_DAILY_RESEARCH_SCOPE_REQUIRED"):
            host.resources._runtime_qualification_owner._inference_qualification._source_bucket()
        with pytest.raises(market_module.PaperMarketDataError) as denied:
            host.market.issue_qualification_source_rights(**{**binding, "purpose": "DAILY_FINANCIAL_INPUT"})
        assert denied.value.code == "PAPER_DAILY_SOURCE_PURPOSE_INVALID"
        closing = host.market.daily_closing_valuation_marks(("CN.SH.600000",), "2026-09-21")
        assert closing["marks"][0]["received_at"] == "2026-09-21T16:00:00+08:00"
        assert closing["marks"][0]["raw_row_digest"]
        assert view.spec.policy is app.spec.policy
    with pytest.raises(DailyScopeSourceViewError):
        require_daily_account_source_rights(host.market)
    assert canonical(app._runtime._ledger.snapshot()) == before
    assert host.resources._runtime_qualification_owner._published is None
    assert not host.resources.model_ready and not host.resources.paper_fill_ready


def test_account_view_rejects_foreign_selector_and_changed_source_generation_before_callbacks(daily_source_host, monkeypatch):
    host = _host(daily_source_host)
    calls = []
    with monkeypatch.context() as patch:
        patch.setattr(host.application, "_resolve_daily_scope_account_context", lambda **kwargs: calls.append(kwargs))
        with pytest.raises(DailyScopeSourceViewError):
            with _view(host):
                pytest.fail("foreign selector must not run")
    assert calls == []
    with _view(host) as view:
        with pytest.raises(DailyScopeSourceViewError):
            with _view(host):
                pytest.fail("nested account view must not run")
        with monkeypatch.context() as patch:
            patch.setattr(host.market, "_qualification_source_rights_generation",
                          host.market._qualification_source_rights_generation + 1)
            with pytest.raises(DailyScopeSourceViewError):
                view.assert_current()
        view.assert_current()
    assert host.market._qualification_source_rights_issued == {}
