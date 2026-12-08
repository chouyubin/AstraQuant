"""Controlled manual listing SOURCE-purpose seam; no catalog or wire calls."""
import pytest

import aq_next.data.paper_market_data as market_module
from aq_next.daily_scope_source import (
    DailyScopeSourceViewError,
    _daily_read_source_purpose_allowed,
    daily_scope_manual_source_view,
    require_daily_manual_source_rights,
)
from aq_next.data.paper_daily_listing_source import (
    LISTING_FACTS_PURPOSE,
    LISTING_SOURCE_FIELDS,
    _current_listing_rights,
    _listing_request_read_purpose_allowed,
)
from aq_next.data.paper_daily_source_rights import (
    DAILY_FACTS_PURPOSE,
    DAILY_MODEL_PURPOSE,
    RAW_DAILY_PRICE_BASIS,
    assert_daily_source_field_scope,
)
from aq_next.data.paper_market_data import PaperMarketDataError
from test_daily_preset_owner import daily_preset_host


def test_manual_listing_source_purpose_is_distinct_from_daily_fields():
    assert _daily_read_source_purpose_allowed(
        "MANUAL_NEW_ORDER", DAILY_FACTS_PURPOSE,
    )
    # This is the existing static source preflight purpose, not model-call authority.
    assert _daily_read_source_purpose_allowed(
        "MANUAL_NEW_ORDER", DAILY_MODEL_PURPOSE,
    )
    assert _daily_read_source_purpose_allowed(
        "MANUAL_NEW_ORDER", LISTING_FACTS_PURPOSE,
    )
    assert _listing_request_read_purpose_allowed({
        "daily_read_purpose": "MANUAL_NEW_ORDER",
    })
    assert _listing_request_read_purpose_allowed({})
    assert LISTING_SOURCE_FIELDS == ("f57", "f58", "f189")
    with pytest.raises(PaperMarketDataError) as listing_field:
        assert_daily_source_field_scope(
            purpose=DAILY_FACTS_PURPOSE,
            price_basis=RAW_DAILY_PRICE_BASIS,
            field="f189",
        )
    assert listing_field.value.code == "PAPER_DAILY_SOURCE_FIELD_OUT_OF_SCOPE"


def test_account_and_committed_order_keep_listing_purpose_closed():
    for read_purpose in ("ACCOUNT_OBSERVATION", "COMMITTED_ORDER"):
        assert _daily_read_source_purpose_allowed(
            read_purpose, DAILY_FACTS_PURPOSE,
        )
        assert not _daily_read_source_purpose_allowed(
            read_purpose, LISTING_FACTS_PURPOSE,
        )
        assert not _listing_request_read_purpose_allowed({
            "daily_read_purpose": read_purpose,
        })


def test_missing_root_and_source_refuse_manual_listing_before_provider_io(
    daily_preset_host, monkeypatch,
):
    host = daily_preset_host
    application = host.application
    resources = host.resources
    market = resources.snapshot_resolver.__self__
    calls = []
    monkeypatch.setattr(
        market._daily_listing_provider,
        "fetch",
        lambda *_args, **_kwargs: calls.append("fetch"),
    )

    assert resources._runtime_qualification_owner._published is None
    assert market_module._AUDITED_PIT_SOURCE_RIGHTS_CATALOG == {}
    with pytest.raises(DailyScopeSourceViewError) as missing_root:
        with daily_scope_manual_source_view(
            owner=market, resources=resources, application=application,
        ):
            require_daily_manual_source_rights(
                market, purpose=LISTING_FACTS_PURPOSE,
            )
    assert missing_root.value.code == "PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT"

    symbol = application.spec.symbols[0]
    code, exchange = symbol.split(".")
    instrument_id = f"CN.{exchange}.{code}"
    with pytest.raises(PaperMarketDataError) as missing_source:
        _current_listing_rights(market, application.spec, (instrument_id,))
    assert missing_source.value.code == "PAPER_DAILY_LISTING_SOURCE_RIGHTS_NOT_READY"
    assert market._qualification_source_rights_issued == {}
    assert calls == []
