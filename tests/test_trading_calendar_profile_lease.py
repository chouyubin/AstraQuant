"""CONTROLLED lease fencing for the original cached calendar owner."""

from __future__ import annotations

from threading import get_ident

import pytest

from aq_next.data.trading_calendar import TradingCalendarError, TradingCalendarProducer
from aq_next.persistence.profile_lease import ProfileLease


def test_calendar_status_is_read_only_and_refresh_drains_under_original_lease(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    calls = []

    def controlled_source():
        calls.append("fetch")
        assert lease._active_operations.get(get_ident(), 0) >= 1
        return ("2026-10-06", "2026-10-07")

    producer = TradingCalendarProducer(
        profile, profile_lease=lease, fetch=controlled_source,
        clock=lambda: "2026-10-06T09:00:00+08:00",
    )
    try:
        assert producer.status()["status"] == "NO_CALENDAR"
        assert calls == []
        assert not producer.cache_path.exists()

        calendar, days = producer.upcoming(as_of="2026-10-06", horizon=2)
        assert calendar.source_grade == "SOURCE_VERIFIED"
        assert days == ("2026-10-06", "2026-10-07")
        assert calls == ["fetch"]
        assert producer.cache_path.is_file()

        status = producer.status()
        assert status["status"] == "CACHED"
        assert calls == ["fetch"]
    finally:
        lease.close()


def test_calendar_rejects_missing_or_foreign_lease_before_fetch(tmp_path):
    profile = tmp_path / "profile"
    foreign_root = tmp_path / "foreign"
    profile.mkdir()
    foreign_root.mkdir()
    lease = ProfileLease.acquire(profile)
    foreign = ProfileLease.acquire(foreign_root)
    calls = []
    try:
        with pytest.raises(TypeError):
            TradingCalendarProducer(profile, fetch=lambda: calls.append("fetch"))
        with pytest.raises(TradingCalendarError) as error:
            TradingCalendarProducer(
                profile, profile_lease=foreign,
                fetch=lambda: calls.append("fetch"),
            )
        assert error.value.code == "CALENDAR_PROFILE_LEASE_INVALID"
        assert calls == []
        assert sorted(path.name for path in profile.iterdir()) == [".aq-next-profile.lock"]
    finally:
        foreign.close()
        lease.close()
