"""CONTROLLED completed-clock intervals, not natural-clock acceptance evidence."""
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

import aq_next.data.paper_daily_source_consumer as daily_source
from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.persistence.ledger import ClockReading
from test_daily_source_consumer_binding import daily_source_host, ControlledClock
from test_paper_daily_decision_valuation import _cold_snapshot


def test_daily_research_clock_uses_completed_lower_bound_with_nonzero_uncertainty(daily_source_host, monkeypatch):
    _bootstrap, app, resources, _market, _settings, clock, _scope = daily_source_host

    def bounded(self):
        lower = datetime.fromisoformat(self.value)
        return ClockReading(lower, lower + timedelta(seconds=1), self.provider_id)

    monkeypatch.setattr(ControlledClock, "__call__", bounded)
    monkeypatch.setattr(ControlledClock, "commit_reading", bounded)
    snapshot = resources.snapshot_store.list_model_input_candidates()["candidates"][0]
    cold = resources.snapshot_store.load_imported_snapshot(
        snapshot["content_hash"], knowledge_cutoff=datetime.fromisoformat(snapshot["knowledge_cutoff"]),
    )
    anchor = resources.research_clock()
    assert anchor == clock().lower and anchor < clock().upper
    context = app._runtime._daily_research_context(cold, anchor)
    assert context["decision_at"] == anchor.isoformat()
    assert context["target_date"] == "2026-09-22"


def _waiting_owner(snapshot, *, advancing=True):
    lower = snapshot.knowledge_cutoff - timedelta(milliseconds=100)
    values = [ClockReading(lower, lower + timedelta(milliseconds=200), "CONTROLLED_WAIT")]
    if advancing:
        values.append(ClockReading(lower + timedelta(milliseconds=200), lower + timedelta(milliseconds=400), "CONTROLLED_WAIT"))
    index = [0]

    def reading():
        value = values[min(index[0], len(values) - 1)]
        index[0] += 1
        return value

    return SimpleNamespace(_reading=reading)


def _fake_wait_time(monkeypatch):
    elapsed = [0.0]

    def sleep(duration):
        elapsed[0] += duration

    monkeypatch.setattr(daily_source, "monotonic_time", SimpleNamespace(
        monotonic=lambda: elapsed[0], sleep=sleep,
    ))
    return elapsed


def test_daily_snapshot_wait_completes_original_upper_without_rewriting_receipts(tmp_path, isolated_profile_lease_factory, monkeypatch):
    snapshot = _cold_snapshot(tmp_path, isolated_profile_lease_factory)
    times = snapshot.snapshot_at, snapshot.knowledge_cutoff
    elapsed = _fake_wait_time(monkeypatch)
    checks = []
    result = daily_source.wait_for_daily_snapshot_clock(
        _waiting_owner(snapshot), snapshot, assert_current=lambda: checks.append(True),
    )
    assert result is snapshot and (snapshot.snapshot_at, snapshot.knowledge_cutoff) == times
    assert elapsed[0] > 0 and len(checks) >= 3


def test_daily_snapshot_ready_finalizer_runs_after_the_clock_sample(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    snapshot = _cold_snapshot(tmp_path, isolated_profile_lease_factory)
    threshold = max(snapshot.snapshot_at, snapshot.knowledge_cutoff)
    events = []
    owner = SimpleNamespace(_reading=lambda: (
        events.append("clock sample")
        or ClockReading(threshold, threshold, "CONTROLLED_READY")
    ))

    result = daily_source.wait_for_daily_snapshot_clock(
        owner, snapshot,
        assert_current=lambda: events.append("separate current check"),
        on_ready=lambda: events.append("final publication check and settlement"),
    )

    assert result is snapshot
    assert events == ["clock sample", "final publication check and settlement"]


@pytest.mark.parametrize("cancel", [False, True])
def test_daily_snapshot_wait_pending_or_revoked_cannot_publish(tmp_path, isolated_profile_lease_factory, monkeypatch, cancel):
    snapshot = _cold_snapshot(tmp_path, isolated_profile_lease_factory)
    _fake_wait_time(monkeypatch)
    checks = []

    def current():
        checks.append(True)
        if cancel and len(checks) > 1:
            raise PaperMarketDataError("CONTROLLED_SOURCE_REVOKED")

    expected = "CONTROLLED_SOURCE_REVOKED" if cancel else "DAILY_DECISION_CLOCK_PENDING"
    with pytest.raises(PaperMarketDataError, match=expected):
        daily_source.wait_for_daily_snapshot_clock(
            _waiting_owner(snapshot, advancing=False), snapshot, assert_current=current,
            max_wait_seconds=0.1,
        )
