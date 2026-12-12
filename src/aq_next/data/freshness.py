"""Shared market observation projection; freshness never grants order authority."""

from datetime import datetime, timedelta, timezone
from typing import Any


_SHANGHAI = timezone(timedelta(hours=8))


def assess_market_freshness(
    *, source: str | None, observed_at: str | datetime | None,
    now: datetime | None = None, max_age_seconds: float | None = None,
    trading_day_gap: int | None = None, max_trading_gap: int | None = None,
) -> dict[str, Any]:
    """Naive market timestamps are Shanghai local time, like provider bars."""
    clean_source = source.strip() if isinstance(source, str) else None
    if not clean_source or clean_source.upper() == "UNKNOWN":
        clean_source = None
    result = {"source": clean_source, "observed_at": None,
              "freshness_status": "UNKNOWN", "age_seconds": None}
    try:
        observed = (observed_at if isinstance(observed_at, datetime)
                    else datetime.fromisoformat(observed_at))
    except (TypeError, ValueError):
        return result
    if observed.tzinfo is None:
        observed = observed.replace(tzinfo=_SHANGHAI)
    moment = now if now is not None else datetime.now(timezone.utc)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=_SHANGHAI)
    age = (moment.astimezone(timezone.utc) - observed.astimezone(timezone.utc)).total_seconds()
    result.update(observed_at=observed.isoformat(), age_seconds=age)
    if clean_source is None or age < 0:
        return result
    stale = ((max_age_seconds is not None and age > max_age_seconds)
             or (trading_day_gap is not None and max_trading_gap is not None
                 and trading_day_gap > max_trading_gap))
    result["freshness_status"] = "STALE" if stale else "FRESH"
    return result


def summarize_freshness_records(records) -> str:
    """Missing evidence wins over stale evidence; no evidence is UNKNOWN."""
    statuses = [record.get("freshness_status") if record else None for record in records or ()]
    if not statuses or any(status not in {"FRESH", "STALE"} for status in statuses):
        return "UNKNOWN"
    return "STALE" if "STALE" in statuses else "FRESH"
