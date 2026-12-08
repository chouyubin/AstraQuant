"""CONTROLLED daily branch of the existing scope resolver, no Source grant."""
from datetime import datetime
from types import SimpleNamespace

import pytest

from aq_next.paper_runtime_resources import _AllMarketResearchScopeResolver, PaperRuntimeResourceError
from aq_next.persistence.ledger import ClockReading
from test_daily_close_quote_screen import _directory, _row


def _resolver(*, daily=True):
    resolver = _AllMarketResearchScopeResolver(
        symbols=("600000.SH",), catalog_binding={"catalog_digest": "a" * 64},
        quote_provider_factory=lambda: None, clock=lambda: None,
        model_client=SimpleNamespace(), research_universe_max=8,
        snapshot_ready=True, daily_close_screening=daily,
    )
    resolver.bind_schedule(SimpleNamespace(trading_days=("2026-09-26",)))
    return resolver


def _reading(value):
    moment = datetime.fromisoformat(value)
    return ClockReading(moment, moment, "CONTROLLED-CLOSE-HOST")


def test_original_schedule_day_and_actual_completion_clock_select_daily_branch():
    resolver = _resolver()
    assert resolver._clock_session(_reading("2026-09-26T16:00:00+08:00")) == ("DAILY_CLOSE", None)
    assert resolver._clock_session(_reading("2026-09-26T15:34:59+08:00")) == (None, "OUTSIDE_SESSION")
    assert resolver._clock_session(_reading("2026-09-27T16:00:00+08:00")) == (None, "OUTSIDE_SESSION")
    assert resolver._clock_session(None) == (None, "WAITING_CLOCK")
    assert _resolver(daily=False)._clock_session(_reading("2026-09-26T16:00:00+08:00")) == (None, "OUTSIDE_SESSION")


def test_host_consumes_close_screen_with_explicit_snapshot_only_metadata():
    resolver = _resolver()
    directory = _directory([_row("600000.SH", time_text="2026-09-26T07:00:00Z")])
    record = resolver._screen_authorized_directory(
        directory, as_of=datetime.fromisoformat("2026-09-26T16:00:00+08:00"),
    )
    assert record["candidate_symbols"] == ["600000.SH"]
    assert record["schema"] == "AQN-FOUR-BOARD-DAILY-CLOSE-QUOTE-SCREEN/1"
    assert record["market_input_day"] == "2026-09-26"
    assert record["knowledge_cutoff"] == directory.observed_at
    assert record["quote_input_kind"] == "POST_CLOSE_SPOT_SNAPSHOT"
    assert record["complete_daily_bar"] is False
    assert record["paper_data_eligible"] is False and record["execution_authority"] is False
    with pytest.raises(PaperRuntimeResourceError, match="DAILY_CLOSE_QUOTE_SOURCE_UNSUPPORTED"):
        resolver._screen_authorized_directory(SimpleNamespace(), as_of=datetime.fromisoformat("2026-09-26T16:00:00+08:00"))
