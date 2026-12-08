"""CONTROLLED daily cold-reference integration; no source or Paper acceptance."""
from copy import deepcopy

import pytest

import aq_next.data.paper_daily_source_consumer as consumer
from aq_next.data.paper_daily_price_reference import DailyPriceReferenceError
from aq_next.data.paper_market_data import PaperMarketDataError
from test_daily_source_consumer_binding import (
    DAILY_FACTS_PURPOSE, _controlled_catalog, _rights, daily_source_host,
)


def _admit(host, monkeypatch):
    _bootstrap, app, resources, market, _settings, _clock, scope = host
    _controlled_catalog(monkeypatch, market, trusted_fixture_snapshot=True)
    right = _rights(app, resources, market, scope, DAILY_FACTS_PURPOSE)
    return market, right


def test_daily_reference_confirms_exact_cold_hash_without_repricing(daily_source_host, monkeypatch):
    _bootstrap, app, _resources, market, _settings, clock, _scope = daily_source_host
    _admit(daily_source_host, monkeypatch)
    before = app._runtime._ledger.snapshot()
    reference = market.price_reference_for("CN.SH.600000", "2026-09-22")
    assert reference["schema"] == "AQN-PAPER-DAILY-QUOTE-REFERENCE/1"
    assert reference["price"] == "10.5"
    assert reference["event_time"] == "2026-09-21T15:00:00+08:00"
    assert reference["valuation"]["market_input_day"] == "2026-09-21"
    assert market.price_for("CN.SH.600000", "2026-09-22", "BUY") == reference["price"]
    seen = []
    original = app._runtime._snapshot_store.load_imported_snapshot

    def load_exact(content_hash, **kwargs):
        seen.append(content_hash)
        return original(content_hash, **kwargs)

    def forbidden(*args, **kwargs):
        raise AssertionError("confirmation must not discover or select another quote")

    monkeypatch.setattr(app._runtime._snapshot_store, "load_imported_snapshot", load_exact)
    monkeypatch.setattr(consumer, "_cold_snapshot", forbidden)
    monkeypatch.setattr(market, "_latest_manual_quote", forbidden)
    clock.value = "2026-09-21T16:31:00+08:00"
    assert market.validate_price_reference(reference) is True
    assert seen == [reference["valuation"]["content_hash"]]
    assert app._runtime._ledger.snapshot() == before


def test_daily_reference_rejects_rewritten_body_and_revoked_right(daily_source_host, monkeypatch):
    market, right = _admit(daily_source_host, monkeypatch)
    reference = market.price_reference_for("CN.SH.600000", "2026-09-22")
    changed = deepcopy(reference)
    changed["price"] = "10.01"
    with pytest.raises(DailyPriceReferenceError):
        market.validate_price_reference(changed)
    market.revoke_qualification_source_rights(right)
    with pytest.raises(PaperMarketDataError, match="PAPER_QUOTE_SOURCE_INVALIDATED|PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"):
        market.validate_price_reference(reference)


def test_daily_reference_rejects_changed_saved_source(daily_source_host, monkeypatch):
    _bootstrap, _app, _resources, market, settings, _clock, _scope = daily_source_host
    _admit(daily_source_host, monkeypatch)
    reference = market.price_reference_for("CN.SH.600000", "2026-09-22")
    settings.save({"provider_id": "EFINANCE", "timeout": 8})
    with pytest.raises((PaperMarketDataError, ValueError)):
        market.validate_price_reference(reference)


def test_original_manual_quote_plan_accepts_daily_reference_for_next_open(daily_source_host, monkeypatch):
    _bootstrap, app, _resources, market, _settings, _clock, _scope = daily_source_host
    _admit(daily_source_host, monkeypatch)
    coordinator = getattr(app._runtime._coordinator, "_coordinator", app._runtime._coordinator)
    monkeypatch.setattr(coordinator, "_price_resolver", market.price_for)
    # Only the isolated lower-level Ledger control is enabled to exercise
    # quote planning. The real host stays unqualified; no READY is fabricated.
    initial = coordinator.ledger.snapshot()
    coordinator.ledger.control("controlled-quote-plan-resume", initial["version"], "resume")
    assert not app.spec.paper_fill_ready
    before = app._runtime._ledger.snapshot()
    plan = coordinator._manual_auto_quote_plan(
        instrument_id="CN.SH.600000", side="BUY", quantity=100,
        policy_id=app.spec.policy.policy_id, calendar_id=app.spec.calendar_id,
        target_date="2026-09-22", include_source_reference=True,
    )
    assert plan["quote"] == "10.5" and plan["protected_limit"] == "10.56"
    assert plan["source_reference"]["schema"] == "AQN-PAPER-DAILY-QUOTE-REFERENCE/1"
    owner_plan = coordinator._manual_plan(
        instrument_id="CN.SH.600000", side="BUY", quantity=100, limit_price=None,
        policy_id=app.spec.policy.policy_id, calendar_id=app.spec.calendar_id,
        target_date="2026-09-22", auto_quote=plan,
    )
    import hashlib
    command = "controlled-daily-cold-plan"
    request = {
        "command_key": command, "instrument_id": "CN.SH.600000", "side": "BUY", "quantity": 100,
        "limit_price": None, "policy_id": app.spec.policy.policy_id, "calendar_id": app.spec.calendar_id,
        "target_date": "2026-09-22", "pricing_mode": coordinator._MANUAL_AUTO_PRICING,
    }
    coordinator._saved_plan("manual-" + hashlib.sha256(command.encode()).hexdigest(), request, lambda: owner_plan)
    recovered = coordinator.manual_order_plans(command_key=command)
    assert len(recovered) == 1
    assert recovered[0]["pricing_basis"]["source_reference"] == plan["source_reference"]
    assert app._runtime._ledger.snapshot() == before
