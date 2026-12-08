"""CONTROLLED daily confirmation fences with original SOURCE/Lease owners."""
import pytest

from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
from aq_next.paper_account_config import inspect_account_configuration
from test_daily_preset_configuration import _derive
from test_daily_preset_execution_scope import original_host_without_background_pump
from test_daily_quote_owner import _admit
from test_daily_source_consumer_binding import daily_source_host


def test_daily_quote_commit_uses_cold_receipt_and_pins_original_rights(daily_source_host, monkeypatch):
    _bootstrap, app, _resources, market, _settings, _clock, _scope = daily_source_host
    _market, right = _admit(daily_source_host, monkeypatch)
    reference = market.price_reference_for("CN.SH.600000", "2026-09-22")
    before = app._runtime._ledger.snapshot()

    def forbidden(*_args, **_kwargs):
        raise AssertionError("daily confirmation must not require a minute provider or reprice")

    monkeypatch.setattr(market, "_require_provider", forbidden)
    monkeypatch.setattr(market, "_latest_manual_quote", forbidden)
    with market.quote_reference_commit_scope(reference, expires_at="2026-09-21T16:35:00+08:00"):
        market.assert_quote_reference_commit_current(reference, expires_at="2026-09-21T16:35:00+08:00")
        with pytest.raises(PaperMarketDataError, match="PAPER_MINUTE_SOURCE_OWNER_PINNED"):
            market.revoke_qualification_source_rights(right)
    assert app._runtime._ledger.snapshot() == before
    assert app.spec.paper_fill_ready is False


@pytest.mark.parametrize("change", ("revoke", "source", "expiry"))
def test_daily_quote_commit_refuses_changed_rights_source_and_preview_expiry(
    daily_source_host, monkeypatch, change,
):
    _bootstrap, app, _resources, market, settings, clock, _scope = daily_source_host
    _market, right = _admit(daily_source_host, monkeypatch)
    reference = market.price_reference_for("CN.SH.600000", "2026-09-22")
    before = app._runtime._ledger.snapshot()
    if change == "revoke":
        market.revoke_qualification_source_rights(right)
    elif change == "source":
        settings.save({"provider_id": "EFINANCE", "timeout": 8})
    else:
        clock.value = "2026-09-21T16:35:00+08:00"
    with pytest.raises((PaperMarketDataError, ValueError)):
        with market.quote_reference_commit_scope(reference, expires_at="2026-09-21T16:35:00+08:00"):
            pytest.fail("an invalid original reference must not reach commit")
    assert app._runtime._ledger.snapshot() == before


def test_original_manual_quote_plan_uses_registered_risk_policy_without_new_source_rights(
    daily_source_host, monkeypatch,
):
    _bootstrap, app, _resources, market, _settings, _clock, _scope = daily_source_host
    _admit(daily_source_host, monkeypatch)
    body = inspect_account_configuration(app._profile_dir)["configuration"]
    derived = _derive(body, {"risk_envelope": {"max_cash_fraction": "0.30"}}, "CONTROLLED-QUOTE-RISK")
    policy = paper_default_policy_from_manifest(derived["daily_execution_bundle"]["policy_manifest"])
    ledger = app._runtime._ledger
    ledger.policies[policy.policy_id] = policy
    ledger.bind_execution_policy(
        "CONTROLLED-QUOTE-BIND-RISK", ledger.snapshot()["version"], policy=policy,
        calendar_id=app.spec.calendar_id, calendar_days=app.spec.calendar_days,
    )
    ledger.control("CONTROLLED-LOWER-QUOTE-ONLY", ledger.snapshot()["version"], "resume")
    before = ledger.snapshot()
    coordinator = getattr(app._runtime._coordinator, "_coordinator", app._runtime._coordinator)
    monkeypatch.setattr(coordinator, "_price_resolver", market.price_for)
    selected = []
    original = market.daily_price_reference_for

    def record_policy(*args, **kwargs):
        selected.append(kwargs.get("policy"))
        return original(*args, **kwargs)

    monkeypatch.setattr(market, "daily_price_reference_for", record_policy)
    plan = coordinator._manual_auto_quote_plan(
        instrument_id="CN.SH.600000", side="BUY", quantity=100,
        policy_id=policy.policy_id, calendar_id=app.spec.calendar_id,
        target_date="2026-09-22", include_source_reference=True,
    )
    assert selected == [policy]
    assert plan["quote"] == "10.5"
    assert market.validate_price_reference(plan["source_reference"]) is True
    assert ledger.snapshot() == before
    assert app.spec.policy is not policy and app.spec.paper_fill_ready is False
