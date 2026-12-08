"""Shared D018 local daily completion boundary.

The exchange after-hours fixed-price session ends at 15:30 Asia/Shanghai;
this helper only defines the earliest local instant at which a complete RAW
daily bar may qualify for the paper daily simulation.  It is not a provider
publication time, exchange-finality claim, source right, or readiness grant.
"""
from datetime import date, datetime, time, tzinfo

DAILY_COMPLETION_TIME = time(15, 35)


def daily_completion_datetime(day: date, tz: tzinfo) -> datetime:
    """Return ``day`` at the shared local daily completion instant."""
    return datetime.combine(day, DAILY_COMPLETION_TIME, tzinfo=tz)

