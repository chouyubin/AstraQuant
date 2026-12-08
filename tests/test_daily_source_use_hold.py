"""D026 default production hold; no data, model or entitlement is issued."""
import pytest

from aq_next.data import paper_market_data as original
from test_daily_scope_adoption import publication_host
from test_daily_source_consumer_binding import _rights, daily_source_host


@pytest.mark.parametrize("purpose,expected", (
    ("MODEL_QUALIFICATION", "PAPER_DAILY_SOURCE_USE_EVIDENCE_PENDING"),
    ("DAILY_PAPER_FACTS", "PAPER_DAILY_SOURCE_USE_EVIDENCE_PENDING"),
    ("DAILY_LISTING_FACTS", "PAPER_DAILY_SOURCE_USE_EVIDENCE_PENDING"),
    ("DAILY_FINANCIAL_INPUT", "PAPER_DAILY_FINANCIAL_USE_EVIDENCE_PENDING"),
))
def test_default_unverified_daily_uses_do_not_issue_or_call(publication_host, purpose, expected):
    _bootstrap, app, resources, market, _settings, _clock, scope = publication_host
    assert dict(original._AUDITED_PIT_SOURCE_RIGHTS_CATALOG) == {}
    before = app._runtime._ledger.snapshot()
    issued = dict(market._qualification_source_rights_issued)
    generation = market._qualification_source_rights_generation
    assert _rights(app, resources, market, scope, purpose) is None
    assert market.last_qualification_source_rights_error == expected
    assert market._qualification_source_rights_issued == issued
    assert market._qualification_source_rights_generation == generation
    assert app._runtime._ledger.snapshot() == before
    assert not app.spec.model_ready and not app.spec.paper_fill_ready
