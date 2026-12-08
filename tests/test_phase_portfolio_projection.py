"""Read-only phase reference projection; no market acquisition is permitted here."""
from datetime import datetime

from aq_next.portfolio_view import indicative_portfolio
from aq_next.persistence.ledger import ClockReading
from test_paper_phase_valuation import controlled_registry, request_for


def _ledger(request, *, version=None, lots=None):
    return {
        "account_id": request.account_id,
        "version": request.ledger_version if version is None else version,
        "cash": "5000.00",
        "lots": lots if lots is not None else [{
            "instrument_id": request.instrument_ids[0], "quantity": 100,
            "cost": "900.00", "order_id": "buy-lot", "sellable_date": request.target_date,
        }],
        "orders": {},
    }


def _context(request, result, *, moment=None):
    reading = request.requested_at if moment is None else ClockReading(moment, moment, request.requested_at.origin)
    return {
        "phase_id": request.phase_id, "result": result, "reading": reading,
    }, reading


def _clock_status(reading):
    return {
        "trusted": True, "provider": reading.origin,
        "reading": {
            "lower": reading.lower.isoformat(), "upper": reading.upper.isoformat(),
            "origin": reading.origin,
        },
    }


def test_phase_projection_keeps_event_and_verification_times_separate_and_does_not_fetch():
    request = request_for("FIXED_PRICE_MATCH", ("CN.SH.600000", "CN.SZ.000001"))
    registry, source = controlled_registry()
    issued = registry.issue_phase_valuation(request)
    context, reading = _context(request, issued)
    provider = issued.as_dict()["provider_id"]
    before_reads = source["reads"]
    before_revalidates = source["revalidates"]
    view = indicative_portfolio(
        _ledger(request), {}, now=reading.upper, clock_status=_clock_status(reading),
        phase_context=context,
    )

    assert view["status"] == "INDICATIVE"
    assert view["net_asset_estimate"] == "6000.00"
    assert view["market_value_estimate"] == "1000.00"
    assert view["unrealized_pnl_estimate"] == "100.00"
    assert view["display_only"] is True and view["execution_authority"] is False
    assert view["valuation_reference"] == {
        "phase_id": "FIXED_PRICE_MATCH", "price_kind": "OFFICIAL_CLOSE",
        "status": "CURRENT", "reference_dates": [request.target_date],
        "verified_at": "2026-09-14T15:07:00+08:00",
        "valid_until": "2026-09-14T15:09:00+08:00", "provider": provider,
    }
    mark = view["positions"][0]["mark"]
    assert mark["price_kind"] == "OFFICIAL_CLOSE"
    assert mark["event_time"] == "2026-09-14T15:00:00+08:00"
    assert mark["reference_date"] == request.target_date
    assert mark["verified_at"] == view["valuation_reference"]["verified_at"]
    assert mark["valid_until"] == view["valuation_reference"]["valid_until"]
    assert "as_of" not in mark and "cache_age_seconds" not in mark
    assert source["reads"] == before_reads  # no phase producer/provider call from this GET projection
    assert source["revalidates"] > before_revalidates  # local original-owner revocation check only


def test_reference_projection_never_returns_partial_account_nav_or_falls_back_to_cached_quotes():
    request = request_for("OPEN_AUCTION", ("CN.SH.600000", "CN.SZ.000001"))
    registry, source = controlled_registry()
    issued = registry.issue_phase_valuation(request)
    context, reading = _context(request, issued)
    missing_held = _ledger(request, lots=[
        {"instrument_id": "CN.SH.600000", "quantity": 100, "cost": "900.00"},
        {"instrument_id": "CN.SZ.000002", "quantity": 200, "cost": "1800.00"},
    ])
    cached_quotes = {
        symbol: {
            "instrument_id": symbol, "price": "99.00", "as_of": "2026-09-14T15:00:00+08:00",
            "provider": "display-cache", "cache_age_seconds": 0,
            "display_only": True, "execution_evidence": False,
        }
        for symbol in ("CN.SH.600000", "CN.SZ.000002")
    }

    view = indicative_portfolio(
        missing_held, cached_quotes, now=reading.upper, clock_status=_clock_status(reading),
        phase_context=context,
    )
    assert view["status"] == "INCOMPLETE"
    assert view["net_asset_estimate"] is None
    assert view["market_value_estimate"] is None
    assert view["unrealized_pnl_estimate"] is None
    assert view["missing_instruments"] == ["CN.SH.600000", "CN.SZ.000002"]
    assert all(position["mark"] is None for position in view["positions"])
    assert source["reads"] == 1


def test_missing_or_expired_phase_result_keeps_holdings_nav_unknown():
    request = request_for("FIXED_PRICE_MATCH")
    ledger = _ledger(request)
    cached = {request.instrument_ids[0]: {
        "instrument_id": request.instrument_ids[0], "price": "88.00",
        "as_of": "2026-09-14T15:07:00+08:00", "provider": "display-cache",
        "cache_age_seconds": 0, "display_only": True, "execution_evidence": False,
    }}
    missing_view = indicative_portfolio(
        ledger, cached, now=request.requested_at.upper, clock_status=_clock_status(request.requested_at),
        phase_context={"phase_id": "FIXED_PRICE_MATCH", "result": None, "reading": request.requested_at},
    )
    assert missing_view["status"] == "INCOMPLETE"
    assert missing_view["net_asset_estimate"] is None
    assert missing_view["positions"][0]["mark"] is None

    registry, _source = controlled_registry()
    issued = registry.issue_phase_valuation(request)
    expired_at = datetime.fromisoformat("2026-09-14T15:09:01+08:00")
    expired_reading = ClockReading(expired_at, expired_at, request.requested_at.origin)
    expired_view = indicative_portfolio(
        ledger, cached, now=expired_at, clock_status=_clock_status(expired_reading),
        phase_context={"phase_id": "FIXED_PRICE_MATCH", "result": issued, "reading": expired_reading},
    )
    assert expired_view["status"] == "INCOMPLETE"
    assert expired_view["net_asset_estimate"] is None
    assert expired_view["valuation_reference"]["status"] == "PHASE_VALUATION_VERIFICATION_STALE"


def test_account_version_mismatch_and_uncertain_route_do_not_show_nav():
    request = request_for("OPEN_AUCTION")
    registry, _source = controlled_registry()
    issued = registry.issue_phase_valuation(request)
    context, reading = _context(request, issued)
    changed = _ledger(request, version=request.ledger_version + 1)
    mismatch = indicative_portfolio(
        changed, {}, now=reading.upper, clock_status=_clock_status(reading), phase_context=context,
    )
    assert mismatch["status"] == "INCOMPLETE"
    assert mismatch["net_asset_estimate"] is None

    uncertain = indicative_portfolio(
        _ledger(request), {request.instrument_ids[0]: {"price": "99.00"}},
        phase_context={"phase_uncertain": True},
    )
    assert uncertain["status"] == "INCOMPLETE"
    assert uncertain["net_asset_estimate"] is None
    assert uncertain["market_value_estimate"] is None
    assert uncertain["missing_instruments"] == [request.instrument_ids[0]]
    assert uncertain["positions"][0]["mark"] is None


def test_legacy_projection_semantics_are_unchanged_without_explicit_phase_context():
    request = request_for("FIXED_PRICE_MATCH")
    ledger = _ledger(request)
    marks = {request.instrument_ids[0]: {
        "instrument_id": request.instrument_ids[0], "price": "10.12",
        "as_of": "2026-09-14T15:00:00+08:00", "provider": "display-cache",
        "cache_age_seconds": 0, "display_only": True, "execution_evidence": False,
    }}
    view = indicative_portfolio(ledger, marks, now=request.requested_at.upper)
    assert view["status"] == "INDICATIVE"
    assert view["net_asset_estimate"] == "6012.00"
    assert "valuation_reference" not in view
    assert view["display_only"] is True and view["execution_authority"] is False
